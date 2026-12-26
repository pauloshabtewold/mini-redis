"""The follower side of replication, driven in-process against a fake leader the test owns.

The follower is `listening()`'s Server built with `replicaof=` naming a listening socket
this module opened, so every byte the leader would send is written here by hand: +OK,
+FULLRESYNC, the `$<len>` snapshot and then the stream. `run()` is never called, so the
test calls `server._start_replication(port)` once itself, and because pump only calls
run_once (tests/test_server_lifecycle.py's pump), every wait here also calls
`server._tick()` after each pump: the tick is where the link reconnects, ACKs and times
out. Every wait is a loop with a deadline, never a fixed sleep, and every socket is closed
in a finally so the module stays clean under -W error.
"""

import contextlib
import errno
import logging
import socket
import time

import pytest

import persistence
from connection import Role
from server import Server, build_arg_parser
from store import Store
from tests.test_replication_leader import PSYNC, Peer, command
from tests.test_server_lifecycle import listening, pump

PATIENCE_SECONDS = 10
READONLY = b"-READONLY You can't write against a read only replica.\r\n"
REPLID = b"0123456789abcdef0123456789abcdef01234567"
UNRESOLVABLE = "replica-test-host.invalid"


def _reply_end(buf, i=0):
    # where the one reply starting at i ends, or None while it is still arriving; enough RESP2 for
    # every reply these tests read, arrays included, because HELLO and KEYS answer with one
    end = buf.find(b"\r\n", i)
    if end < 0:
        return None
    kind = buf[i:i + 1]
    if kind == b"$":
        length = int(buf[i + 1:end])
        if length < 0:
            return end + 2
        total = end + 2 + length + 2
        return total if len(buf) >= total else None
    if kind == b"*":
        count = int(buf[i + 1:end])
        at = end + 2
        for _ in range(max(count, 0)):
            at = _reply_end(buf, at)
            if at is None:
                return None
        return at
    return end + 2


class FakeLeader:
    """A listening socket the test owns, and every connection a follower has opened to it."""

    def __init__(self):
        self.listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(8)
        self.listener.setblocking(False)
        self.port = self.listener.getsockname()[1]
        self.peers = []

    def poll(self):
        while True:
            try:
                sock, _addr = self.listener.accept()
            except BlockingIOError:
                break
            self.peers.append(Peer(sock))
        for peer in self.peers:
            if peer.sock.fileno() != -1:
                peer.drain()

    def close(self):
        for peer in self.peers:
            peer.sock.close()
        self.listener.close()


def drive(server, condition, what, fake=None, peers=()):
    deadline = time.monotonic() + PATIENCE_SECONDS
    while time.monotonic() < deadline:
        pump(server, times=1)
        server._tick()
        if fake is not None:
            fake.poll()
        for peer in peers:
            peer.drain()
        if condition():
            return
    raise AssertionError("gave up waiting for %s" % what)


def ask(server, client, data, fake=None):
    """Send one command from a client Peer and return its whole reply, ticking while it waits."""
    client.buf.clear()
    client.send(data)
    drive(server, lambda: _reply_end(client.buf) is not None, "a reply to %r" % data[:40], fake, [client])
    end = _reply_end(client.buf)
    reply = bytes(client.buf[:end])
    del client.buf[:end]
    return reply


def info_replication(server, client, fake=None):
    reply = ask(server, client, command(b"INFO", b"replication"), fake)
    assert reply.startswith(b"$"), reply
    body = reply.split(b"\r\n", 1)[1][:-2]
    fields = {}
    for line in body.split(b"\r\n"):
        if line and not line.startswith(b"#"):
            key, _, value = line.partition(b":")
            fields[key] = value
    return fields


def snapshot_of(*writes):
    store = Store()
    for key, value in writes:
        store.write(key, value, keep_ttl=False)
    return persistence.encode(store)


def handshake(server, fake, own_port):
    """Wait for the follower's REPLCONF and PSYNC on a fresh fake-leader connection, and return it."""
    seen = len(fake.peers)
    wanted = command(b"REPLCONF", b"listening-port", b"%d" % own_port) + PSYNC
    drive(server, lambda: len(fake.peers) > seen and len(fake.peers[-1].buf) >= len(wanted),
          "the follower's REPLCONF listening-port and PSYNC", fake)
    peer = fake.peers[-1]
    # the order a real replica uses, and the port it names is the one clients reach it on
    assert bytes(peer.buf) == wanted, bytes(peer.buf)
    peer.buf.clear()
    return peer


def full_sync(server, fake, client, own_port, blob, offset=0):
    peer = handshake(server, fake, own_port)
    peer.send(b"+OK\r\n+FULLRESYNC %s %d\r\n$%d\r\n" % (REPLID, offset, len(blob)) + blob)
    drive(server, lambda: info_replication(server, client, fake).get(b"master_link_status") == b"up",
          "master_link_status:up after the full sync", fake)
    return peer


def store_items(server):
    return sorted(server._store.snapshot_items())


class Follower:
    """listening() with replicaof aimed at a fresh FakeLeader, plus one client Peer."""

    def __init__(self, stack, replicaof=None, **settings):
        self.fake = FakeLeader()
        stack.callback(self.fake.close)
        target = replicaof if replicaof is not None else "127.0.0.1:%d" % self.fake.port
        self.server, self.connect, listener = stack.enter_context(listening(replicaof=target, **settings))
        stack.callback(self._close_link)
        self.own_port = listener.getsockname()[1]
        self.client = Peer(self.connect())
        pump(self.server)

    def _close_link(self):
        # _shutdown is what closes the link in a real process, and listening() never calls it
        link = getattr(self.server, "_leader_link", None)
        if link is not None:
            link.close()


@pytest.fixture
def stack():
    with contextlib.ExitStack() as exit_stack:
        yield exit_stack


# --- M-002-S3: a follower is read-only to clients --------------------------------------------


def _s3_readonly(stack, caplog, monkeypatch, capsys):
    f = Follower(stack)
    f.server._start_replication(f.own_port)
    full_sync(f.server, f.fake, f.client, f.own_port, snapshot_of((b"k", b"v"), (b"j", b"w")))
    before = store_items(f.server)
    assert [item[:3] for item in before] == [(b"j", b"string", b"w"), (b"k", b"string", b"v")], before

    assert ask(f.server, f.client, command(b"SET", b"k", b"x"), f.fake) == READONLY
    assert ask(f.server, f.client, command(b"FLUSHALL"), f.fake) == READONLY
    assert store_items(f.server) == before, "a refused write still reached the follower's store"

    # reads dispatch as they would on a leader
    assert ask(f.server, f.client, command(b"GET", b"k"), f.fake) == b"$1\r\nv\r\n"
    keys = ask(f.server, f.client, command(b"KEYS", b"*"), f.fake)
    assert keys.startswith(b"*2\r\n") and b"$1\r\nk\r\n" in keys and b"$1\r\nj\r\n" in keys, keys


def _s3_psync_refused(stack, caplog, monkeypatch, capsys):
    f = Follower(stack)
    f.server._start_replication(f.own_port)
    full_sync(f.server, f.fake, f.client, f.own_port, snapshot_of((b"k", b"v")))

    reply = ask(f.server, f.client, PSYNC, f.fake)
    assert reply.startswith(b"-ERR "), reply
    lowered = reply.lower()
    assert b"chained replication" in lowered and (
        b"unsupported" in lowered or b"not supported" in lowered), reply
    assert [c for c in f.server._connections if c.role is Role.FOLLOWER] == [], (
        "PSYNC on a follower attached the client as a follower")
    # still an ordinary client: a follower connection would not get a reply to PING
    assert ask(f.server, f.client, command(b"PING"), f.fake) == b"+PONG\r\n"
    assert info_replication(f.server, f.client, f.fake)[b"connected_slaves"] == b"0"


def _s3_hello_and_info(stack, caplog, monkeypatch, capsys):
    f = Follower(stack)
    f.server._start_replication(f.own_port)
    peer = full_sync(f.server, f.fake, f.client, f.own_port, snapshot_of((b"k", b"v")))

    hello = ask(f.server, f.client, command(b"HELLO"), f.fake)
    assert b"$4\r\nrole\r\n$7\r\nreplica\r\n" in hello, hello

    # the offset counts stream bytes received from FULLRESYNC's 0, so after one command it is that
    # command's encoded length, taken from the very bytes sent rather than a figure written here
    streamed = command(b"SET", b"k", b"w")
    peer.send(streamed)
    drive(f.server, lambda: ask(f.server, f.client, command(b"GET", b"k"), f.fake) == b"$1\r\nw\r\n",
          "the streamed SET to be applied", f.fake)
    fields = info_replication(f.server, f.client, f.fake)
    wanted = {
        b"role", b"master_host", b"master_port", b"master_link_status", b"master_last_io_seconds_ago",
        b"master_sync_in_progress", b"slave_repl_offset", b"connected_slaves", b"master_replid",
        b"master_repl_offset"}
    assert wanted <= set(fields), sorted(wanted - set(fields))
    assert fields[b"role"] == b"slave", fields
    assert fields[b"master_host"] == b"127.0.0.1", fields
    assert fields[b"master_port"] == b"%d" % f.fake.port, fields
    assert fields[b"master_link_status"] == b"up", fields
    assert fields[b"master_sync_in_progress"] == b"0", fields
    assert fields[b"slave_repl_offset"] == b"%d" % len(streamed), fields
    assert fields[b"connected_slaves"] == b"0", fields
    assert int(fields[b"master_last_io_seconds_ago"]) >= 0, fields


_S3_CASES = {
    "readonly": _s3_readonly,
    "psync-refused": _s3_psync_refused,
    "hello-and-info": _s3_hello_and_info,
}


@pytest.mark.parametrize("case", list(_S3_CASES))
def test_M_002_S3_djzd_a_follower_refuses_writes_and_psync_and_reports_itself_a_replica(
        case, stack, caplog, monkeypatch, capsys):
    _S3_CASES[case](stack, caplog, monkeypatch, capsys)


# --- M-002-S4: deadlines are the leader's to enforce ------------------------------------------


def test_M_002_S4_djzd_a_passed_deadline_hides_the_key_until_the_leaders_del_and_no_sweep_is_armed(stack):
    f = Follower(stack, expiry_sweep_interval=100)
    f.server._arm_periodic_tasks()
    # a follower's store only changes by the stream: a sweep of its own would delete a key the leader
    # still holds, so the DEL that removes it has to be the leader's
    assert f.server._next_sweep_at is None, "a follower armed the expiry sweep"
    f.server._start_replication(f.own_port)
    peer = full_sync(f.server, f.fake, f.client, f.own_port, snapshot_of())

    peer.send(command(b"SET", b"p", b"v", b"PX", b"1500"))
    drive(f.server, lambda: any(item[0] == b"p" for item in store_items(f.server)),
          "the streamed SET p to be applied", f.fake)
    drive(f.server, lambda: ask(f.server, f.client, command(b"GET", b"p"), f.fake) == b"$-1\r\n",
          "p to read as absent once its deadline passed", f.fake)
    # ticked for longer than the 100 ms sweep interval: a sweep that was armed after all would run here
    hidden_at = time.monotonic()
    drive(f.server, lambda: time.monotonic() - hidden_at > 0.3, "a few sweep intervals", f.fake)
    resident = [item for item in store_items(f.server) if item[0] == b"p"]
    assert len(resident) == 1 and resident[0][2] == b"v", (
        "the follower removed a key its leader has not deleted", store_items(f.server))

    peer.send(command(b"DEL", b"p"))
    drive(f.server, lambda: all(item[0] != b"p" for item in store_items(f.server)),
          "the leader's DEL to remove p", f.fake)

    # a replay of a deadline already past stores it: deleting here would run ahead of the leader's DEL
    peer.send(command(b"SET", b"q", b"v") + command(b"PEXPIREAT", b"q", b"1"))
    drive(f.server, lambda: (b"q", b"string", b"v", 1) in store_items(f.server),
          "q stored with the replayed past deadline of 1", f.fake)
    assert ask(f.server, f.client, command(b"GET", b"q"), f.fake) == b"$-1\r\n"
    assert info_replication(f.server, f.client, f.fake)[b"master_link_status"] == b"up"


# --- M-002-S7: a bad snapshot is never installed, a failing stream command is logged ----------


def _second_psync_after_a_bad_snapshot(stack, send_bad):
    f = Follower(stack)
    # the previous keyspace the follower must keep serving: a bad snapshot must not replace it
    f.server._store.write(b"k", b"old", keep_ttl=False)
    previous = store_items(f.server)
    f.server._start_replication(f.own_port)
    first = handshake(f.server, f.fake, f.own_port)
    send_bad(first, snapshot_of((b"k", b"new"), (b"other", b"x")))
    second = handshake(f.server, f.fake, f.own_port)
    assert second is not first, "the second PSYNC came on the connection that carried the bad snapshot"
    assert store_items(f.server) == previous, store_items(f.server)
    assert ask(f.server, f.client, command(b"GET", b"k"), f.fake) == b"$3\r\nold\r\n"
    assert ask(f.server, f.client, command(b"GET", b"other"), f.fake) == b"$-1\r\n"
    assert info_replication(f.server, f.client, f.fake)[b"master_link_status"] == b"down"


def _s7_truncated_snapshot(stack, caplog, monkeypatch, capsys):
    def send_half_and_close(peer, blob):
        peer.send(b"+OK\r\n+FULLRESYNC %s 0\r\n$%d\r\n" % (REPLID, len(blob)) + blob[:len(blob) // 2])
        peer.sock.close()

    _second_psync_after_a_bad_snapshot(stack, send_half_and_close)


def _s7_bad_checksum(stack, caplog, monkeypatch, capsys):
    def send_with_flipped_checksum(peer, blob):
        bad = bytearray(blob)
        bad[-1] ^= 0xFF
        # the corruption is checked here, by the decoder itself, so the case cannot pass on a blob
        # that happens to decode
        with pytest.raises(persistence.SnapshotError):
            persistence.decode(bytes(bad))
        # the connection stays open: dropping it is the follower's decision, not the leader's
        peer.send(b"+OK\r\n+FULLRESYNC %s 0\r\n$%d\r\n" % (REPLID, len(bad)) + bytes(bad))

    _second_psync_after_a_bad_snapshot(stack, send_with_flipped_checksum)


def _s7_failing_stream_command(stack, caplog, monkeypatch, capsys):
    caplog.set_level(logging.WARNING)
    f = Follower(stack)
    f.server._start_replication(f.own_port)
    # 1000 and not 0, so the offsets below are figures no other part of a message could be
    peer = full_sync(f.server, f.fake, f.client, f.own_port, snapshot_of(), offset=1000)
    set_cmd = command(b"SET", b"k", b"notanumber")
    incr_cmd = command(b"INCR", b"k")
    incr_at = 1000 + len(set_cmd)
    end = incr_at + len(incr_cmd)
    peer.send(set_cmd + incr_cmd)
    drive(f.server, lambda: info_replication(f.server, f.client, f.fake)[b"slave_repl_offset"] == b"%d" % end,
          "the offset to advance past the INCR", f.fake)

    named = [r for r in caplog.records if r.levelno == logging.WARNING and "INCR" in r.getMessage()]
    assert len(named) == 1, [r.getMessage() for r in caplog.records]
    message = named[0].getMessage()
    assert str(incr_at) in message or str(end) in message, message
    assert ask(f.server, f.client, command(b"GET", b"k"), f.fake) == b"$10\r\nnotanumber\r\n"
    assert info_replication(f.server, f.client, f.fake)[b"master_link_status"] == b"up"


_S7_CASES = {
    "truncated-snapshot": _s7_truncated_snapshot,
    "bad-checksum": _s7_bad_checksum,
    "failing-stream-command": _s7_failing_stream_command,
}


@pytest.mark.parametrize("case", list(_S7_CASES))
def test_M_002_S7_djzd_a_bad_snapshot_is_never_installed_and_a_failing_stream_command_is_logged(
        case, stack, caplog, monkeypatch, capsys):
    _S7_CASES[case](stack, caplog, monkeypatch, capsys)


# --- a full sync replaces what the follower held, it does not merge into it --------------------


def test_M_002_a_full_sync_drops_every_key_the_follower_held_that_the_leader_does_not(stack):
    f = Follower(stack)
    # what a follower restarted from its own snapshot holds: one key the leader never had and one
    # the leader has since changed, so a merge would leave the first behind and pass on the second
    f.server._store.write(b"stale", b"gone", keep_ttl=False)
    f.server._store.write(b"k", b"old", keep_ttl=False)
    f.server._start_replication(f.own_port)
    full_sync(f.server, f.fake, f.client, f.own_port, snapshot_of((b"k", b"new"), (b"leader-only", b"x")))

    assert [item[:3] for item in store_items(f.server)] == [
        (b"k", b"string", b"new"), (b"leader-only", b"string", b"x")], store_items(f.server)
    assert ask(f.server, f.client, command(b"GET", b"stale"), f.fake) == b"$-1\r\n"
    assert ask(f.server, f.client, command(b"GET", b"k"), f.fake) == b"$3\r\nnew\r\n"
    assert ask(f.server, f.client, command(b"DBSIZE"), f.fake) == b":2\r\n"


# --- M-002-S8: a bad --replicaof, an unresolvable host, a connect that raises -----------------


def _s8_bad_replicaof_refused(value, capsys):
    with pytest.raises(SystemExit) as exit_info:
        build_arg_parser().parse_args(["--replicaof", value])
    assert exit_info.value.code == 2, exit_info.value.code
    message = capsys.readouterr().err
    # the flag's own refusal and not argparse's "unrecognized arguments", which also exits 2
    assert "--replicaof" in message and "unrecognized arguments" not in message, message
    with pytest.raises(ValueError) as refusal:
        Server(0, replicaof=value)
    assert "replicaof" in str(refusal.value), str(refusal.value)


def _bad_replicaof(value):
    def case(stack, caplog, monkeypatch, capsys):
        _s8_bad_replicaof_refused(value, capsys)
    return case


def _s8_good_replicaof_parses(stack, caplog, monkeypatch, capsys):
    # the control for the refusals above: the same parser takes a HOST:PORT it should
    assert build_arg_parser().parse_args(["--replicaof", "127.0.0.1:6379"]).replicaof is not None


def _s8_unresolvable_host(stack, caplog, monkeypatch, capsys):
    caplog.set_level(logging.DEBUG)
    lookups = []
    real = socket.getaddrinfo

    def getaddrinfo(host, *args, **kwargs):
        if host == UNRESOLVABLE:
            lookups.append(time.monotonic())
            raise socket.gaierror(socket.EAI_NONAME, "nodename nor servname provided, or not known")
        return real(host, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    f = Follower(stack, replicaof="%s:6379" % UNRESOLVABLE)
    f.server._store.write(b"k", b"v", keep_ttl=False)
    f.server._start_replication(f.own_port)
    # three lookups is two retries, each after its own backoff deadline
    drive(f.server, lambda: len(lookups) >= 3, "the link to retry the lookup twice", f.fake)

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    errors = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(warnings) == 1, [r.getMessage() for r in warnings]
    assert errors == [], [r.getMessage() for r in errors]
    assert info_replication(f.server, f.client, f.fake)[b"master_link_status"] == b"down"
    assert ask(f.server, f.client, command(b"GET", b"k"), f.fake) == b"$1\r\nv\r\n"


def _s8_connect_raises_emfile(stack, caplog, monkeypatch, capsys):
    caplog.set_level(logging.WARNING)
    f = Follower(stack)
    f.server._store.write(b"k", b"v", keep_ttl=False)
    attempts = []
    real_socket = socket.socket

    class Refusing(real_socket):
        # accept() builds its socket with fileno=, which still has to work for the client already open;
        # only a new descriptor, which is what the link's connect asks for, is refused
        def __init__(self, family=-1, type=-1, proto=-1, fileno=None):
            if fileno is None:
                attempts.append(time.monotonic())
                raise OSError(errno.EMFILE, "Too many open files")
            super().__init__(family, type, proto, fileno)

    monkeypatch.setattr(socket, "socket", Refusing)

    def errors_naming(what):
        return [r for r in caplog.records if r.levelno == logging.ERROR and what in r.getMessage()]

    # exactly as run() calls it: a bare _start_replication re-raises, which is the point of the guard
    f.server._guard_task("leader link connect", lambda: f.server._start_replication(f.own_port))
    assert len(errors_naming("leader link connect")) == 1, [r.getMessage() for r in caplog.records]
    assert attempts, "the connect never asked for a socket"

    drive(f.server, lambda: errors_naming("leader link tick") != [],
          "the tick to retry the connect after the backoff deadline", f.fake)
    assert len(errors_naming("leader link tick")) == 1, [r.getMessage() for r in caplog.records]
    assert len(attempts) >= 2, "the tick logged an ERROR without retrying the connect"
    assert ask(f.server, f.client, command(b"GET", b"k"), f.fake) == b"$1\r\nv\r\n"


_S8_CASES = {
    "no-port": _bad_replicaof("127.0.0.1"),
    "port-0": _bad_replicaof("127.0.0.1:0"),
    "port-70000": _bad_replicaof("127.0.0.1:70000"),
    "empty-host": _bad_replicaof(":6379"),
    "good-replicaof-parses": _s8_good_replicaof_parses,
    "unresolvable-host": _s8_unresolvable_host,
    "connect-raises-emfile": _s8_connect_raises_emfile,
}


@pytest.mark.parametrize("case", list(_S8_CASES))
def test_M_002_S8_djzd_a_bad_replicaof_an_unresolvable_host_and_a_raising_connect_are_each_contained(
        case, stack, caplog, monkeypatch, capsys):
    _S8_CASES[case](stack, caplog, monkeypatch, capsys)
