"""The leader side of replication, driven in-process with raw sockets acting as followers.

A follower here is a plain socket that speaks the protocol by hand: PSYNC ? -1, REPLCONF
listening-port and ACK, and then reads (or pointedly does not read) the stream. No
subprocess: the leader is `listening()`'s Server stepped with `pump()`, and because pump
only calls run_once, every test that needs the heartbeat, the ACK timeout or the stale close
calls `server._tick()` after each pump itself. Every wait is a loop with a deadline, never a
fixed sleep, and every socket is closed in a finally (listening() closes the ones it opened)
so the module stays clean under -W error.
"""

import logging
import re
import selectors
import socket
import struct
import time
from collections.abc import Iterable

import pytest

import persistence
import replication
import server as server_mod
from connection import Connection, Role
from tests.test_server_lifecycle import listening, pump

PATIENCE_SECONDS = 10
PING = b"*1\r\n$4\r\nPING\r\n"
PONG = b"+PONG\r\n"
PSYNC = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"
INFO_REPLICATION = b"*2\r\n$4\r\nINFO\r\n$11\r\nreplication\r\n"
# one SET k v is these 27 bytes on the stream: the effect is the command, encoded as a RESP array
SET_K_V = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
FULLRESYNC = re.compile(rb"\+FULLRESYNC ([0-9a-f]{40}) (\d+)\r\n\$(\d+)\r\n")


def command(*argv):
    return b"*%d\r\n" % len(argv) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in argv)


class Peer:
    """A raw socket and everything it has received so far."""

    def __init__(self, sock):
        self.sock = sock
        self.sock.setblocking(False)
        self.buf = bytearray()

    def drain(self):
        # whatever the kernel holds now, never a wait; EOF and a reset both end the read
        while True:
            try:
                chunk = self.sock.recv(1 << 20)
            except BlockingIOError:
                return
            except ConnectionError:
                return
            if not chunk:
                return
            self.buf += chunk

    def send(self, data):
        self.sock.setblocking(True)
        self.sock.settimeout(PATIENCE_SECONDS)
        try:
            self.sock.sendall(data)
        finally:
            self.sock.setblocking(False)


def pump_until(server, condition, what, peers=(), tick=False):
    # pump only runs run_once, so a test that needs the replication arms of the tick asks for them here
    deadline = time.monotonic() + PATIENCE_SECONDS
    while time.monotonic() < deadline:
        pump(server, times=1)
        if tick:
            server._tick()
        for peer in peers:
            peer.drain()
        if condition():
            return
    raise AssertionError("gave up waiting for %s" % what)


def followers(server):
    return [c for c in server._connections if c.role is Role.FOLLOWER and not c.closed]


def parse_fullresync(buf):
    match = FULLRESYNC.match(bytes(buf[:200]))
    if match is None:
        return None
    replid, offset, length = match.group(1), int(match.group(2)), int(match.group(3))
    start = match.end()
    if len(buf) < start + length:
        return None
    return replid, offset, bytes(buf[start:start + length]), start + length


def attach(server, connect, listening_port=None, read_snapshot=True, leader_side=None):
    """A raw follower: optional REPLCONF listening-port, then PSYNC ? -1, then the snapshot.

    leader_side, if given, is called with the leader's end of the connection once it is accepted and
    before PSYNC, so a socket option set there is in place before the first snapshot byte is sent.
    """
    peer = Peer(connect())
    pump(server)
    if leader_side is not None:
        _on_leader_end(server, peer, leader_side)
    if listening_port is not None:
        # the order a real replica uses: REPLCONF before PSYNC, while the connection is still a client
        peer.send(command(b"REPLCONF", b"listening-port", b"%d" % listening_port))
        pump_until(server, lambda: bytes(peer.buf) == b"+OK\r\n", "REPLCONF listening-port's +OK", [peer])
        peer.buf.clear()
    peer.send(PSYNC)
    if not read_snapshot:
        pump(server)
        return peer, None
    pump_until(server, lambda: parse_fullresync(peer.buf) is not None, "the FULLRESYNC and snapshot", [peer])
    parsed = parse_fullresync(peer.buf)
    assert parsed is not None
    replid, offset, snapshot, end = parsed
    del peer.buf[:end]
    return peer, (replid, offset, snapshot)


def ask(server, client, data, peers=(), tick=False):
    """Send one command from a client Peer and return its whole reply."""
    client.buf.clear()
    client.send(data)
    pump_until(server, lambda: _one_reply(client.buf) is not None, "a reply to %r" % data[:40],
               [client, *peers], tick)
    reply = _one_reply(client.buf)
    assert reply is not None
    del client.buf[:len(reply)]
    return reply


def send_while_pumping(server, peer, data):
    # Peer.send blocks in sendall while nothing pumps the leader, so it returns only once the kernel holds
    # all of data; on macOS the two loopback buffers autotune to 1.55-2.93 MB, and a 2 MiB SET timed out
    view = memoryview(data)
    deadline = time.monotonic() + PATIENCE_SECONDS
    while view:
        if time.monotonic() > deadline:
            raise AssertionError("gave up sending %d bytes" % len(data))
        try:
            view = view[peer.sock.send(view):]
        except BlockingIOError:
            pass
        pump(server, times=1)


def _on_leader_end(server, peer, setup):
    # found by the address the leader accepted; a dup of its descriptor reaches the same socket, and is the
    # only thing closed here, so the leader's own socket object is never touched
    address = peer.sock.getsockname()
    ends = [c for c in server._connections if tuple(c.addr) == address]
    assert len(ends) == 1, "the leader has not accepted %r" % (address,)
    with socket.fromfd(ends[0].fileno(), socket.AF_INET, socket.SOCK_STREAM) as sock:
        setup(sock)


def small_send_buffer(sock):
    # the leader's end, pinned for the same reason: on Linux the accepted loopback socket's send buffer was
    # already 2626560 bytes before PSYNC, and it, not the follower's 131072, held most of the 2614080 bytes
    # of the 4194470-byte snapshot frame the kernel took on Linux 6.8
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)
    return sock


def small_receive_buffer(sock):
    # pinned so the kernel cannot autotune it: left alone, a never-read follower took about 1.4-2.6 MB of a
    # 4 MiB snapshot on macOS, which is past the 2 MiB a test needs the leader to still hold
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
    return sock


def _one_reply(buf):
    # enough of RESP for the replies these tests read: a status, an error, an integer or a bulk string
    end = buf.find(b"\r\n")
    if end < 0:
        return None
    if buf[:1] == b"$":
        length = int(buf[1:end])
        total = end + 2 + length + 2
        return bytes(buf[:total]) if len(buf) >= total else None
    return bytes(buf[:end + 2])


def info_replication(server, client, **kw):
    reply = ask(server, client, INFO_REPLICATION, **kw)
    assert reply.startswith(b"$"), reply
    body = reply.split(b"\r\n", 1)[1][:-2]
    fields = {}
    for line in body.split(b"\r\n"):
        if line and not line.startswith(b"#"):
            key, _, value = line.partition(b":")
            fields[key] = value
    return fields


def warnings_naming(caplog, sock, level=logging.WARNING):
    # a follower's address, as the leader sees it, is the ip and port the follower's socket is bound to
    port = str(sock.getsockname()[1])
    return [r for r in caplog.records
            if r.levelno == level and port in r.getMessage() and "127.0.0.1" in r.getMessage()]


def _patch_link_timeout(monkeypatch, seconds):
    # the constant lives in replication; a server module that imported it by name holds its own copy
    monkeypatch.setattr(replication, "LINK_TIMEOUT_SECONDS", seconds)
    if hasattr(server_mod, "LINK_TIMEOUT_SECONDS"):
        monkeypatch.setattr(server_mod, "LINK_TIMEOUT_SECONDS", seconds)


# --- M-001-S1: full sync --------------------------------------------------------------------


def test_M_001_S1_djzd_psync_answers_fullresync_and_a_snapshot_that_decodes_to_the_leaders_items():
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        assert ask(server, client, command(b"SET", b"s", b"v")) == b"+OK\r\n"
        assert ask(server, client, command(b"RPUSH", b"l", b"a", b"b", b"c")) == b":3\r\n"
        assert ask(server, client, command(b"SET", b"t", b"x", b"PX", b"100000")) == b"+OK\r\n"

        follower, sync = attach(server, connect)
        assert sync is not None
        replid, offset, snapshot = sync

        assert re.fullmatch(rb"[0-9a-f]{40}", replid), replid
        assert offset == 0, "nothing has been streamed yet, so the stream starts at 0"
        loaded = persistence.decode(snapshot)
        got = sorted(loaded.snapshot_items())
        assert got == sorted(server._store.snapshot_items())
        assert [(key, kind) for key, kind, _value, _deadline in got] == [
            (b"l", b"list"), (b"s", b"string"), (b"t", b"string")]
        listed = got[0][2]
        assert isinstance(listed, Iterable), listed
        assert list(listed) == [b"a", b"b", b"c"]
        assert got[1][2:] == (b"v", -1)
        assert got[2][2] == b"x" and got[2][3] > 0, "the TTL key arrives with its deadline"

        # exactly len bytes: no trailing CRLF after the snapshot, and nothing else until a write
        pump(server)
        follower.drain()
        assert bytes(follower.buf) == b"", bytes(follower.buf[:40])
        assert len(followers(server)) == 1


# --- M-001-S2: the effect stream in apply order ---------------------------------------------


def test_M_001_S2_djzd_writes_stream_in_apply_order_with_lazy_and_sweep_dels_where_they_happened():
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        store = server._store
        # a key already past its deadline before attach, so the INCR's own lookup is what expires it
        store.write(b"n", b"5", keep_ttl=False)
        store.expire_at(b"n", store.now_ms() - 1)
        follower, _sync = attach(server, connect)

        assert ask(server, client, command(b"SET", b"a", b"1"), [follower]) == b"+OK\r\n"
        assert ask(server, client, command(b"INCR", b"n"), [follower]) == b":1\r\n"
        lazy = (
            b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"
            b"*2\r\n$3\r\nDEL\r\n$1\r\nn\r\n"
            b"*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n")
        pump_until(server, lambda: len(follower.buf) >= len(lazy), "the first three effects", [follower])
        assert bytes(follower.buf) == lazy, (
            "the lazy-expiry DEL goes ahead of the INCR that found the key expired", bytes(follower.buf))
        follower.buf.clear()

        for key in (b"s1", b"s2"):
            store.write(key, b"v", keep_ttl=False)
            store.expire_at(key, store.now_ms() - 1)
        server._sweep_expired()
        assert ask(server, client, command(b"SET", b"b", b"2"), [follower]) == b"+OK\r\n"
        del1 = b"*2\r\n$3\r\nDEL\r\n$2\r\ns1\r\n"
        del2 = b"*2\r\n$3\r\nDEL\r\n$2\r\ns2\r\n"
        after = b"*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n"
        want = len(del1) + len(del2) + len(after)
        pump_until(server, lambda: len(follower.buf) >= want, "the sweep's DELs and the SET", [follower])
        got = bytes(follower.buf)
        # the sweep samples at random, so the two DELs may come in either order; both precede the SET
        assert got in (del1 + del2 + after, del2 + del1 + after), got


# --- M-001-S3: INFO replication with one follower -------------------------------------------


def test_M_001_S3_djzd_info_replication_shows_the_follower_with_its_port_and_acked_offset():
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, sync = attach(server, connect, listening_port=6380)
        assert sync is not None
        replid, _offset, _snapshot = sync
        assert ask(server, client, command(b"SET", b"k", b"v"), [follower]) == b"+OK\r\n"
        pump_until(server, lambda: len(follower.buf) >= len(SET_K_V), "the SET on the stream", [follower])
        assert bytes(follower.buf) == SET_K_V
        # the follower ACKs exactly what it read: the offset counts stream bytes, and SET_K_V is all of them
        follower.send(command(b"REPLCONF", b"ACK", b"%d" % len(SET_K_V)))
        pump(server)
        follower.drain()
        assert bytes(follower.buf) == SET_K_V, "REPLCONF ACK is answered with nothing"

        fields = info_replication(server, client)
        assert set(fields) == {
            b"role", b"connected_slaves", b"slave0", b"master_replid", b"master_repl_offset"}, fields
        assert fields[b"role"] == b"master"
        assert fields[b"connected_slaves"] == b"1"
        assert fields[b"slave0"] == (
            b"ip=127.0.0.1,port=6380,state=online,offset=%d,lag=0" % len(SET_K_V)), fields[b"slave0"]
        assert fields[b"master_replid"] == replid
        assert fields[b"master_repl_offset"] == b"%d" % len(SET_K_V)


# --- M-001-S4: a follower's snapshot is exempt from the client write limit ------------------


def test_M_001_S4_djzd_a_snapshot_past_the_write_limit_arrives_whole_while_a_client_is_still_closed():
    megabyte = bytes(range(256)) * 4096
    with listening(write_buffer_limit=2097152) as (server, connect, _listener):
        store = server._store
        for i in range(4):
            store.write(b"big%d" % i, megabyte, keep_ttl=False)
        # 4 MiB of snapshot against a 2 MiB limit and a 1 MiB high-water mark: a follower judged as a
        # client is closed before its sync completes, and one paused at high water never sends its ACK
        # both ends' kernel buffers are pinned, so the leader's write buffer keeps the snapshot less what
        # two pinned buffers hold (under 0.5 MB measured on Linux and macOS), not less what autotuning allowed
        follower, _ = attach(server, lambda: small_receive_buffer(connect()), read_snapshot=False,
                             leader_side=small_send_buffer)
        pump(server)
        attached = followers(server)
        assert len(attached) == 1, "PSYNC did not attach the connection as a follower"
        conn = attached[0]
        assert len(conn.write_buffer) > server.write_buffer_limit, (
            "the kernel took more of the snapshot than this test assumed")
        assert server._loop._selector.get_key(conn).events & selectors.EVENT_READ, (
            "a follower owing more than the high-water mark is still read")

        reader = Peer(connect())
        pump(server)
        # ten 1 MiB replies to a client that never reads: past the 2 MiB limit, so it is closed
        reader.send(command(b"GET", b"big0") * 10)
        pump_until(server, lambda: len(server._connections) == 1, "the client past the limit to be closed")
        assert followers(server) == [conn], "the follower was closed along with the client"

        pump_until(server, lambda: parse_fullresync(follower.buf) is not None,
                   "the whole snapshot", [follower])
        parsed = parse_fullresync(follower.buf)
        assert parsed is not None
        _replid, _offset, snapshot, _end = parsed
        assert sorted(persistence.decode(snapshot).snapshot_items()) == sorted(store.snapshot_items())
        assert followers(server) == [conn]


# --- M-001-S6: nothing is encoded without a follower ----------------------------------------


def test_M_001_S6_djzd_with_no_follower_a_set_encodes_no_stream_bytes_and_the_offset_stays_0(monkeypatch):
    encoded = []
    real = replication.encode_stream

    def spy(effects):
        encoded.append(effects)
        return real(effects)

    monkeypatch.setattr(replication, "encode_stream", spy)
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        assert ask(server, client, command(b"SET", b"k", b"v")) == b"+OK\r\n"
        assert encoded == [], "a write with no follower attached encoded stream bytes"
        fields = info_replication(server, client)
        assert fields.get(b"connected_slaves") == b"0", fields
        assert fields.get(b"master_repl_offset") == b"0", fields

        # the control: with a follower attached the same write does go through the encoder, so the
        # empty list above is the absence of a follower and not a spy that nothing calls
        follower, _ = attach(server, connect)
        assert ask(server, client, command(b"SET", b"k", b"w"), [follower]) == b"+OK\r\n"
        assert encoded, "the spy saw nothing even with a follower attached"
        assert info_replication(server, client, peers=[follower])[b"master_repl_offset"] == (
            b"%d" % len(command(b"SET", b"k", b"w")))


# --- M-001-S7: the follower buffer limit ----------------------------------------------------

VALUE_64K = bytes(range(256)) * 256
SETS = 512    # 512 SETs of 64 KiB is 32 MiB of values on the stream


def _write_32_mib(server, client, tick=False):
    for i in range(SETS):
        assert ask(server, client, command(b"SET", b"k%d" % i, VALUE_64K), tick=tick) == b"+OK\r\n"


def _never_reading_follower_past_the_limit_is_dropped_with_one_warning(caplog, monkeypatch):
    caplog.set_level(logging.WARNING)
    with listening(follower_buffer_limit=1048576) as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect)
        _write_32_mib(server, client)
        pump_until(server, lambda: followers(server) == [], "the follower past its limit to be dropped")
        named = warnings_naming(caplog, follower.sock)
        assert len(named) == 1, [r.getMessage() for r in named]
        assert "1048576" in named[0].getMessage(), named[0].getMessage()
        assert ask(server, client, PING) == PONG
        assert info_replication(server, client)[b"connected_slaves"] == b"0"


def _follower_whose_flush_drains_whole_stays_attached_past_one_oversize_write(caplog, monkeypatch):
    # the cap is judged after the flush attempt and never at queue time: one 2 MiB SET puts more than
    # the 1 MiB limit into the queue at once, and a socket that takes it all owes nothing afterwards
    caplog.set_level(logging.WARNING)
    with listening(follower_buffer_limit=1048576) as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect)
        real_flush = Connection.flush

        def flush_whole(self):
            if self.role is Role.FOLLOWER:
                self.write_buffer.clear()
                return True
            return real_flush(self)

        monkeypatch.setattr(Connection, "flush", flush_whole)
        value = bytes(range(256)) * 8192
        # sent while pumping: the leader still dispatches the SET whole, so its 2 MiB is queued at once
        client.buf.clear()
        send_while_pumping(server, client, command(b"SET", b"big", value))
        pump_until(server, lambda: _one_reply(client.buf) is not None, "the 2 MiB SET's reply", [client])
        assert _one_reply(client.buf) == b"+OK\r\n"
        pump(server)
        assert len(followers(server)) == 1, "a follower that owed nothing after its flush was dropped"
        assert warnings_naming(caplog, follower.sock) == []
        assert info_replication(server, client)[b"connected_slaves"] == b"1"


def _zero_limit_keeps_a_never_reading_follower_with_32_mib_queued(caplog, monkeypatch):
    caplog.set_level(logging.WARNING)
    _patch_link_timeout(monkeypatch, 3600)
    with listening(follower_buffer_limit=0) as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect)
        _write_32_mib(server, client, tick=True)
        attached = followers(server)
        assert len(attached) == 1, "PSYNC did not attach the connection as a follower"
        conn = attached[0]
        state = conn.replication_state
        assert state is not None
        assert state.stream_bytes_queued >= SETS * len(VALUE_64K), state.stream_bytes_queued
        assert warnings_naming(caplog, follower.sock) == [], (
            [r.getMessage() for r in warnings_naming(caplog, follower.sock)])
        assert info_replication(server, client, tick=True)[b"connected_slaves"] == b"1"


# --- M-001-S8: stale and broken followers ---------------------------------------------------


def _follower_silent_past_the_link_timeout_is_dropped_with_one_warning(caplog, monkeypatch):
    caplog.set_level(logging.WARNING)
    _patch_link_timeout(monkeypatch, 0.3)
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect)
        assert len(followers(server)) == 1
        pump_until(server, lambda: followers(server) == [], "the silent follower to be dropped",
                   [follower], tick=True)
        named = warnings_naming(caplog, follower.sock)
        assert len(named) == 1, [r.getMessage() for r in named]
        assert "no ACK" in named[0].getMessage(), named[0].getMessage()
        assert ask(server, client, PING) == PONG, "only the follower is closed"
        assert info_replication(server, client)[b"connected_slaves"] == b"0"


def _follower_closing_after_half_the_snapshot_is_dropped_with_one_warning(caplog, monkeypatch):
    caplog.set_level(logging.WARNING)
    megabyte = bytes(range(256)) * 4096
    with listening() as (server, connect, _listener):
        for i in range(4):
            server._store.write(b"big%d" % i, megabyte, keep_ttl=False)
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect, read_snapshot=False)
        pump_until(server, lambda: len(follower.buf) >= 2 * len(megabyte), "half the snapshot", [follower])
        follower_sock = follower.sock
        address = follower_sock.getsockname()
        # a close with unread bytes resets the connection, so the leader's next send of the rest fails
        follower_sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        follower_sock.close()
        pump_until(server, lambda: followers(server) == [], "the broken follower to be dropped", tick=True)
        port = str(address[1])
        named = [r for r in caplog.records if r.levelno == logging.WARNING
                 and port in r.getMessage() and "127.0.0.1" in r.getMessage()]
        assert len(named) == 1, [r.getMessage() for r in named]
        assert "connection lost during sync" in named[0].getMessage(), named[0].getMessage()
        assert ask(server, client, PING) == PONG, "only the follower is closed"
        assert info_replication(server, client)[b"connected_slaves"] == b"0"


def _stale_follower_check_that_raises_logs_one_error_and_ping_still_answers(caplog, monkeypatch):
    caplog.set_level(logging.WARNING)

    def broken(self, now):
        raise OSError("stale check broke")

    monkeypatch.setattr(replication.FollowerSet, "stale", broken)
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect)

        def errors():
            return [r for r in caplog.records
                    if r.levelno == logging.ERROR and "stale follower check" in r.getMessage()]

        pump_until(server, lambda: errors() != [], "the stale follower check's ERROR", [follower], tick=True)
        assert len(errors()) == 1, [r.getMessage() for r in errors()]
        assert ask(server, client, PING, peers=[follower]) == PONG


# one test function per scenario id, each case its own parametrised run so a failure still names it
@pytest.mark.parametrize("case", [
    _never_reading_follower_past_the_limit_is_dropped_with_one_warning,
    _follower_whose_flush_drains_whole_stays_attached_past_one_oversize_write,
    _zero_limit_keeps_a_never_reading_follower_with_32_mib_queued,
], ids=["never_reading_dropped", "flush_drains_whole_stays", "zero_limit_stays"])
def test_M_001_S7_djzd_the_follower_buffer_limit_is_judged_after_the_flush(case, caplog, monkeypatch):
    case(caplog, monkeypatch)


@pytest.mark.parametrize("case", [
    _follower_silent_past_the_link_timeout_is_dropped_with_one_warning,
    _follower_closing_after_half_the_snapshot_is_dropped_with_one_warning,
    _stale_follower_check_that_raises_logs_one_error_and_ping_still_answers,
], ids=["silent_past_link_timeout", "closed_mid_snapshot", "stale_check_raises"])
def test_M_001_S8_djzd_stale_and_broken_followers_are_dropped_and_a_failing_check_is_contained(
        case, caplog, monkeypatch):
    case(caplog, monkeypatch)
