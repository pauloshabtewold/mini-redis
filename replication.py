"""Leader-follower replication: the leader's FollowerSet and the follower's LeaderLink.

A follower connects, sends `REPLCONF listening-port <port>` and `PSYNC ? -1`, and the
leader answers `+FULLRESYNC <replid> <offset>`, then `$<len>\\r\\n` and a snapshot in the
same MRDB format `persistence.encode` writes to disk, with no trailing CRLF. Every write
after that reaches the follower as RESP arrays, in the order the leader applied them,
and the follower answers with `REPLCONF ACK <offset>` once a second. There is no partial
resync: every connect and every reconnect is a full sync, so there is no backlog to keep.

What streams is the effect list each handler returns, never the client's command. The
effects resolve on the leader what depends on its clock or on a condition: NX and XX are
already decided, relative TTLs arrive as absolute PEXPIREAT deadlines and a deadline in
the past arrives as DEL. INCR, DECR, LPUSH, RPUSH, LPOP and RPOP are the exception: they
stream as the command itself and the follower re-evaluates them against its own copy.
That reaches the leader's result only because the full sync gives the follower the
leader's exact state at the sync offset and the stream is applied in order on one
thread, so a follower answering one of them with an error has already diverged.

A follower is a server started with `--replicaof HOST:PORT`. Its LeaderLink installs the
decoded snapshot as the server's store and applies the stream through the same dispatcher
clients use, with local expiry switched off; clients read what it holds and are refused
writes. When the link fails the follower keeps what it has, serves it read-only, and
reconnects with a capped backoff to full-resync.

This module imports connection, persistence, resp and store and never server: the server
owns the sockets' lifecycle and calls in here for what to send and what to report.
"""

import enum
import errno
import logging
import os
import secrets
import socket
import time
from collections.abc import Callable

import persistence
import resp
from connection import Connection, Role
from store import ExpiryMode

# module constants and not flags: no deployment needs to tune them, and a test can monkeypatch
# a constant where a flag would add a pinned count, a coverage case and a README row
ACK_INTERVAL_SECONDS = 1
HEARTBEAT_INTERVAL_SECONDS = 1
# ten heartbeats per timeout, so a loaded loop that misses a few is not mistaken for a dead peer
LINK_TIMEOUT_SECONDS = 10
# a follower cannot ACK while it decodes the snapshot, and decode time grows with the keyspace: the
# README's figures are 64 to 78 ms to encode and 83 to 94 ms to read back 100,000 keys, and no larger
# keyspace is measured. so a follower that has not yet ACKed after its transfer gets this many link
# timeouts, a minute at the default: far past those figures, and still finite so a follower that died
# mid-sync gives its slot back
SYNC_TIMEOUT_FACTOR = 6
# doubling from the first to the cap, reset by a completed sync: the 2 s cap keeps catch-up after a
# leader restart short and measurable, and the first connect after startup does not wait at all
RECONNECT_BACKOFF_FIRST_SECONDS = 0.1
RECONNECT_BACKOFF_MAX_SECONDS = 2.0
# the bound server.py's FAILURE_REPEATS_PER_LINE sets on a periodic task, kept here because this module
# does not import server: a leader that stays down writes one line and then one per this many failures
LINK_FAILURES_PER_LINE = 100

# each attached follower holds its own copy of the snapshot in its write buffer until the kernel takes it,
# and sync is unauthenticated, so without a cap every connection the port accepts could queue one: the cap
# bounds the leader's follower memory at this many snapshots plus --follower-buffer-limit each, and past
# that limit the one batch of writes a follower is judged after. a constant and not a flag, for the
# reason the constants above give
MAX_FOLLOWERS = 8

logger = logging.getLogger(__name__)

# what INFO reports for the replication id when there is no server to ask: forty zeros is
# what Redis prints for an id that has never been set
NO_REPLID = b"0" * 40


def encode_stream(effects: list[list[bytes]]) -> bytes:
    # one multibulk of bulk strings per effect: the shape a follower's own take_commands parses,
    # so the follower reads the stream with the parser its clients already go through
    return b"".join(
        resp.encode_array([resp.encode_bulk_string(part) for part in effect])
        for effect in effects)


class FollowerState:
    """What the leader knows about one follower, kept in `conn.replication_state`.

    `stream_bytes_queued` counts every stream byte queued since the snapshot. The snapshot
    went into the write buffer first and the stream after it, and the buffer drains from
    the front, so whatever the buffer holds past that count is snapshot still unsent.
    """

    def __init__(self, now: float) -> None:
        # None until the follower says, which REPLCONF listening-port does before PSYNC
        self.listening_port: int | None = None
        self.ack_offset = 0
        # set at attach as well as at each ACK, so a follower that never ACKs times out from
        # when it attached rather than never
        self.last_ack_at = now
        self.stream_bytes_queued = 0
        # the offset the FULLRESYNC line named. a follower ACKs every second during the transfer too,
        # to keep its link timeout from firing on a long sync, and those ACKs can only repeat this
        # offset: the stream bytes past it sit behind the snapshot in the same buffer
        self.sync_offset = 0
        # True once an ACK, at any offset and sync_offset included, arrives while no snapshot byte is
        # left in the write buffer. the offset cannot tell a mid-transfer ACK from one sent after the
        # load, since both repeat sync_offset; the buffer can rule out the ACKs sent while the leader
        # still held snapshot bytes. one the kernel had taken but not delivered still counts
        self.acked = False


class FollowerSet:
    """The leader's followers, the stream offset and the replication id."""

    def __init__(self) -> None:
        # per process, so a restarted leader is told apart from the one a follower synced from
        self.replid = secrets.token_hex(20).encode("ascii")
        # stream bytes produced while at least one follower was attached: with none attached nothing
        # is encoded, so a leader nobody follows pays nothing per write
        self.offset = 0
        self._followers: set[Connection] = set()
        self._next_heartbeat_at: float | None = None

    @property
    def attached(self) -> bool:
        return bool(self._followers)

    @property
    def full(self) -> bool:
        # the module constant read at call time, so a test that monkeypatches it is obeyed; a follower
        # leaves the set when its connection closes, so a disconnect frees its slot
        return len(self._followers) >= MAX_FOLLOWERS

    def attach(self, conn: Connection, store, now: float) -> bytes:
        # the encode runs on the loop, so no write lands between the snapshot and the first stream
        # byte; the pause is the same one a save costs, and fork() is what the README rejects
        payload = persistence.encode(store)
        state = conn.replication_state
        if not isinstance(state, FollowerState):
            state = FollowerState(now)
        state.last_ack_at = now
        state.ack_offset = self.offset
        state.stream_bytes_queued = 0
        state.sync_offset = self.offset
        state.acked = False
        conn.replication_state = state
        conn.role = Role.FOLLOWER
        if not self._followers:
            self._next_heartbeat_at = now + HEARTBEAT_INTERVAL_SECONDS
        self._followers.add(conn)
        return (b"+FULLRESYNC %s %d\r\n" % (self.replid, self.offset)
                + b"$%d\r\n" % len(payload) + payload)

    def detach(self, conn: Connection) -> None:
        self._followers.discard(conn)

    def propagate(self, effects: list[list[bytes]]) -> list[Connection]:
        # no cap is judged here: queue() only extends the buffer, so a check now would count bytes
        # never offered to the kernel. the caller flushes each follower returned, and _flush judges
        if not self._followers or not effects:
            return []
        data = encode_stream(effects)
        for conn in self._followers:
            conn.queue(data)
            _state_of(conn).stream_bytes_queued += len(data)
        self.offset += len(data)
        return list(self._followers)

    def backlog(self, conn: Connection) -> int:
        # stream bytes only: the snapshot can exceed any sensible cap on its own, and a cap that
        # counted it would drop every follower of a large keyspace during its first sync
        return min(len(conn.write_buffer), _state_of(conn).stream_bytes_queued)

    def handle_replconf(self, conn: Connection, argv: list[bytes], now: float) -> bytes | None:
        # None means no reply: an ACK is never answered, as on Redis, since a reply would land in the
        # middle of the stream a follower connection is reading
        if len(argv) < 3 or len(argv) % 2 == 0:
            return resp.encode_error(b"ERR syntax error")
        state = conn.replication_state
        if not isinstance(state, FollowerState):
            state = conn.replication_state = FollowerState(now)
        option = argv[1].lower()
        if option == b"ack":
            offset = _non_negative_int(argv[2])
            if offset is None:
                return resp.encode_error(b"ERR value is not an integer or out of range")
            # every ACK, mid-transfer ones included, refreshes the link timeout and the reported offset
            state.ack_offset = offset
            state.last_ack_at = now
            if len(conn.write_buffer) <= state.stream_bytes_queued:
                state.acked = True
            return None
        if option == b"listening-port":
            port = _non_negative_int(argv[2])
            if port is None or not 1 <= port <= 65535:
                return resp.encode_error(b"ERR listening-port must be between 1 and 65535")
            state.listening_port = port
            return resp.encode_simple_string(b"OK")
        if option in (b"ip-address", b"capa"):
            # accepted and not used: a Redis replica sends these, and refusing them would refuse it
            return resp.encode_simple_string(b"OK")
        name = argv[1].replace(b"\r", b" ").replace(b"\n", b" ")
        return resp.encode_error(b"ERR Unrecognized REPLCONF option: " + name)

    def due_heartbeat(self, now: float) -> bool:
        # the PING is what lets a follower tell a silent dead leader from an idle one by its link
        # timeout; nothing is due while no follower is attached, so a lone leader encodes nothing
        if not self._followers or self._next_heartbeat_at is None:
            return False
        if now < self._next_heartbeat_at:
            return False
        self._next_heartbeat_at = now + HEARTBEAT_INTERVAL_SECONDS
        return True

    def stale(self, now: float) -> list[Connection]:
        # the module constants read at call time, so a test that monkeypatches them is obeyed
        return [conn for conn in self._followers
                if now - _state_of(conn).last_ack_at > _ack_timeout(_state_of(conn))]

    def ack_timeout(self, conn: Connection) -> float:
        # the limit stale() holds this follower to now, for the line that reports a drop
        return _ack_timeout(_state_of(conn))

    def is_syncing(self, conn: Connection) -> bool:
        # true while snapshot bytes are still in the buffer, and until an ACK arrives after the last
        # of them left it: the send_bulk INFO reports. the buffer alone empties as soon as the kernel
        # holds the snapshot's tail, and a follower that dies then has still not received the whole
        # snapshot
        state = _state_of(conn)
        return not state.acked or len(conn.write_buffer) > state.stream_bytes_queued

    def info_lines(self, now: float) -> list[bytes]:
        # Redis's field names, so redis-cli and redis-py parse them: slaveN's offset against
        # master_repl_offset is bytes behind, and lag is whole seconds since that follower's last ACK
        lines = [b"connected_slaves:%d" % len(self._followers)]
        # by connection id, so the numbering is stable between two reads; a set has no order
        for index, conn in enumerate(sorted(self._followers, key=lambda c: c.id)):
            state = _state_of(conn)
            lines.append(b"slave%d:ip=%s,port=%d,state=%s,offset=%d,lag=%d" % (
                index, str(conn.addr[0]).encode("ascii", "replace"),
                state.listening_port or 0,
                b"send_bulk" if self.is_syncing(conn) else b"online",
                state.ack_offset, int(now - state.last_ack_at)))
        lines.append(b"master_replid:" + self.replid)
        lines.append(b"master_repl_offset:%d" % self.offset)
        return lines


def _state_of(conn: Connection) -> FollowerState:
    # attach() gives every follower its state before adding it to the set, so None here is a
    # leader bug and not anything a peer sent
    state = conn.replication_state
    if state is None:
        raise RuntimeError("follower connection %d has no replication state" % conn.id)
    return state


def _ack_timeout(state: FollowerState) -> float:
    # until an ACK after the transfer, the silence may be the follower's decode and not a dead peer
    if state.acked:
        return LINK_TIMEOUT_SECONDS
    return LINK_TIMEOUT_SECONDS * SYNC_TIMEOUT_FACTOR


def _non_negative_int(field: bytes) -> int | None:
    # digits only: int() accepts '+5', ' 5' and '5_0', none of which a follower sends
    if not field or not field.isdigit() or len(field) > 19:
        return None
    return int(field)


class LinkState(enum.StrEnum):
    """Where a follower's link to its leader stands; only STREAM is `master_link_status:up`."""

    DOWN = "down"
    CONNECTING = "connecting"
    HANDSHAKE = "handshake"
    TRANSFER = "transfer"
    STREAM = "stream"


class LeaderLink:
    """A follower's one outbound connection to its leader, and its reconnect schedule.

    Not a tracked connection: it is registered with the event loop and kept out of the
    server's connection set, because the connection cap, the stalled-command sweep and the
    shutdown drain all walk that set and this is not a client. The server routes its events
    here by Role.LEADER_LINK and runs `tick` from its periodic path.

    Every failure ends in `link_lost`, which keeps the installed data and schedules a full
    resync after a backoff: the follower serves what it last synced, read-only, until the
    next sync replaces it.
    """

    def __init__(
        self,
        host: str,
        port: int,
        loop,
        install_store: Callable[[object], None],
        apply_command: Callable[[list[bytes], int], None],
    ) -> None:
        self.host = host
        self.port = port
        # the server's EventLoop, passed in rather than imported, so this module never imports server
        self._loop = loop
        self._install_store = install_store
        self._apply_command = apply_command
        self._own_port = 0
        self.state = LinkState.DOWN
        self._sock: socket.socket | None = None
        self._conn: Connection | None = None
        self.replid = NO_REPLID
        self.offset = 0
        self._payload_length: int | None = None
        # the +OK REPLCONF listening-port earns comes ahead of +FULLRESYNC, and only once
        self._awaiting_ok = False
        self._last_io_at: float | None = None
        self._next_ack_at = 0.0
        self._backoff = RECONNECT_BACKOFF_FIRST_SECONDS
        # None until start(), and again after close(): with no deadline, tick never reconnects
        self._next_attempt_at: float | None = None
        # failures since the last completed sync: the first of an episode is a WARNING, the rest DEBUG
        self._failures = 0
        self._sync_started_at = 0.0

    @property
    def is_up(self) -> bool:
        return self.state is LinkState.STREAM

    def start(self, own_port: int, now: float) -> None:
        # the first connect is immediate; only a failure waits for the backoff
        self._own_port = own_port
        self.connect(now)

    def connect(self, now: float) -> None:
        # the next attempt is scheduled before anything can raise, so a raise leaves the link DOWN and
        # retried after the backoff rather than never
        self._next_attempt_at = now + self._backoff
        try:
            addresses = socket.getaddrinfo(self.host, self.port, socket.AF_INET, socket.SOCK_STREAM)
        except (socket.gaierror, UnicodeError) as exc:
            # an OSError subclass caught on its own: a name that does not resolve yet is the leader's
            # container not being up, a routine link failure and not a fault in this server. the
            # UnicodeError is the idna encode refusing a label over 63 characters, a name that can
            # never resolve, so it waits the backoff like one
            self.link_lost(now, "cannot resolve %s: %s" % (self.host, exc))
            return
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        except BaseException:
            # socket() EMFILE: nothing to give back, and the retry waits a doubled backoff like any
            # other failed connect, or a full descriptor table is retried every 0.1 s for as long as it lasts
            self._back_off()
            raise
        try:
            sock.setblocking(False)
            error = sock.connect_ex(addresses[0][4])
            if error not in (0, errno.EINPROGRESS):
                sock.close()
                self.link_lost(now, "connect failed: %s" % os.strerror(error))
                return
            conn = Connection(sock, (self.host, self.port), role=Role.LEADER_LINK)
            self._loop.register(conn)
            try:
                # writable is how a non-blocking connect reports that it finished, either way
                self._loop.set_write_interest(conn, True)
            except BaseException:
                self._loop.unregister(conn)
                raise
        except BaseException:
            # every other failure here is this server's own (the selector), so the socket goes back
            # and the raise goes on to the caller's _guard_task to be logged as ERROR
            sock.close()
            self._back_off()
            raise
        self._sock = sock
        self._conn = conn
        self._last_io_at = now
        self.state = LinkState.CONNECTING

    def on_writable(self, conn: Connection) -> None:
        now = time.monotonic()
        if self.state is LinkState.CONNECTING:
            error = self._sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
            if error:
                self.link_lost(now, "connect failed: %s" % os.strerror(error))
                return
            self.state = LinkState.HANDSHAKE
            self._awaiting_ok = True
            conn.queue(_command(b"REPLCONF", b"listening-port", b"%d" % self._own_port)
                       + _command(b"PSYNC", b"?", b"-1"))
        self._flush(now)

    def on_readable(self, conn: Connection) -> None:
        if self.state is LinkState.CONNECTING:
            # the loop dispatches READ before WRITE, and a refused connect is reported as both: the
            # writable path reads SO_ERROR, so the failure is named for what it is and not as a close
            return self.on_writable(conn)
        now = time.monotonic()
        before = len(conn.read_buffer)
        if not conn.receive():
            self.link_lost(now, "the leader closed the connection")
            return
        if len(conn.read_buffer) > before:
            self._last_io_at = now
        self._consume(now)

    def _consume(self, now: float) -> None:
        # one state at a time until the buffer holds nothing the current state can use
        while self._conn is not None:
            if self.state is LinkState.HANDSHAKE:
                if not self._take_handshake_line(now):
                    return
            elif self.state is LinkState.TRANSFER:
                if not self._take_snapshot(now):
                    return
            elif self.state is LinkState.STREAM:
                self._take_stream()
                return
            else:
                return

    def _take_line(self) -> bytes | None:
        buffer = self._conn.read_buffer
        end = buffer.find(b"\r\n")
        if end < 0:
            return None
        line = bytes(buffer[:end])
        del buffer[:end + 2]
        return line

    def _take_handshake_line(self, now: float) -> bool:
        line = self._take_line()
        if line is None:
            return False
        if line == b"+OK" and self._awaiting_ok:
            # the answer to REPLCONF listening-port
            self._awaiting_ok = False
            return True
        fields = line.split(b" ")
        if len(fields) == 3 and fields[0] == b"+FULLRESYNC" and fields[2].isdigit():
            self.replid = fields[1]
            self.offset = int(fields[2])
            self._payload_length = None
            self._sync_started_at = now
            self.state = LinkState.TRANSFER
            return True
        # the leader's own words, cut short: an -ERR here is a chained follower or a refusal
        self.link_lost(now, "unexpected handshake reply %r" % (line[:200],))
        return False

    def _take_snapshot(self, now: float) -> bool:
        if self._payload_length is None:
            line = self._take_line()
            if line is None:
                return False
            if not (line[:1] == b"$" and line[1:].isdigit()):
                self.link_lost(now, "expected the snapshot length, got %r" % (line[:200],))
                return False
            self._payload_length = int(line[1:])
        buffer = self._conn.read_buffer
        if len(buffer) < self._payload_length:
            return False
        # exactly the declared length and no trailing CRLF, so whatever follows is the stream
        payload = bytes(buffer[:self._payload_length])
        del buffer[:self._payload_length]
        try:
            store = persistence.decode(payload)
        except persistence.SnapshotError as exc:
            # nothing installed: the follower keeps serving what it held, and resyncs after the backoff
            self.link_lost(now, "the snapshot was refused: %s" % exc)
            return False
        store.expiry_mode = ExpiryMode.HIDE
        self._install_store(store)
        # the decode ran on the loop, so any PING the leader sent meanwhile is still unread: the clock
        # is taken again after the install, or the next tick reads the decode's length as leader silence
        now = time.monotonic()
        self._last_io_at = now
        self.state = LinkState.STREAM
        # a completed sync ends the down episode, so the next failure is reported in full again
        self._failures = 0
        self._backoff = RECONNECT_BACKOFF_FIRST_SECONDS
        self._next_ack_at = now
        # the readiness line the live run and the catch-up measurement wait for
        logger.info(
            "synced with leader %s:%d: %d keys, %d snapshot bytes in %.3f seconds",
            self.host, self.port, store.live_count(), len(payload), now - self._sync_started_at)
        return True

    def _take_stream(self) -> None:
        conn = self._conn
        held_before = len(conn.read_buffer) + conn.consumed_for_incomplete_command
        try:
            # no size caps: the leader's stream is trusted, and every value in it already passed the
            # leader's own --max-value-size
            batch = conn.take_commands()
        except resp.ProtocolError as exc:
            self.link_lost(time.monotonic(), "the stream did not parse: %r" % (exc.message,))
            return
        held_after = len(conn.read_buffer) + conn.consumed_for_incomplete_command
        start = self.offset
        # the offset advances by the bytes the parse consumed, so it counts exactly what the leader
        # counted; each command's own position, for the warning that names it, is its encoded length
        self.offset += held_before - held_after
        position = start
        for argv in batch:
            position += len(_command(*argv))
            self._apply_command(argv, position)

    def has_work_due(self, now: float) -> bool:
        # the server asks before running tick under its guard: an idle tick counted there as a success
        # would clear the failure count between two raising retries and log every retry as a new ERROR
        if self.state is LinkState.DOWN:
            return self._next_attempt_at is not None and now >= self._next_attempt_at
        if self._last_io_at is not None and now - self._last_io_at > LINK_TIMEOUT_SECONDS:
            return True
        return self.state in (LinkState.TRANSFER, LinkState.STREAM) and now >= self._next_ack_at

    def tick(self, now: float) -> None:
        if self.state is LinkState.DOWN:
            if self._next_attempt_at is not None and now >= self._next_attempt_at:
                self.connect(now)
            return
        if self._last_io_at is not None and now - self._last_io_at > LINK_TIMEOUT_SECONDS:
            # the leader writes PING every second, so this long with no byte is a dead leader or link
            self.link_lost(now, "no data from the leader for more than %d seconds" % LINK_TIMEOUT_SECONDS)
            return
        if self.state in (LinkState.TRANSFER, LinkState.STREAM) and now >= self._next_ack_at:
            # in TRANSFER too, so a snapshot that takes longer than the leader's timeout to arrive
            # does not get this follower dropped for silence
            self._next_ack_at = now + ACK_INTERVAL_SECONDS
            self._conn.queue(_command(b"REPLCONF", b"ACK", b"%d" % self.offset))
            self._flush(now)

    def _flush(self, now: float) -> None:
        conn = self._conn
        if not conn.flush():
            self.link_lost(now, "could not write to the leader")
            return
        self._loop.set_write_interest(conn, bool(conn.write_buffer))

    def _drop_connection(self) -> None:
        conn, self._conn, self._sock = self._conn, None, None
        if conn is None:
            return
        try:
            self._loop.unregister(conn)
        finally:
            conn.close()

    def link_lost(self, now: float, reason: str) -> None:
        self._drop_connection()
        self.state = LinkState.DOWN
        self._payload_length = None
        self._last_io_at = None
        self._next_attempt_at = now + self._backoff
        delay = self._backoff
        self._back_off()
        self._failures += 1
        if self._failures == 1:
            logger.warning(
                "link to leader %s:%d is down: %s; serving the last synced data read-only and "
                "reconnecting in %.1f seconds, then with backoff up to %.1f; further failures are "
                "logged at DEBUG, with a count every %d, until a sync completes",
                self.host, self.port, reason, delay, RECONNECT_BACKOFF_MAX_SECONDS,
                LINK_FAILURES_PER_LINE)
        elif self._failures % LINK_FAILURES_PER_LINE == 0:
            logger.warning("link to leader %s:%d has failed %d times in a row; the latest: %s",
                           self.host, self.port, self._failures, reason)
        else:
            logger.debug("link to leader %s:%d is still down: %s", self.host, self.port, reason)

    def _back_off(self) -> None:
        # one doubling per failed attempt, whichever way it failed, so a raise and a refusal wait alike
        self._backoff = min(self._backoff * 2, RECONNECT_BACKOFF_MAX_SECONDS)

    def close(self) -> None:
        # for shutdown: no reconnect is scheduled, so a tick after this does nothing
        self._drop_connection()
        self.state = LinkState.DOWN
        self._next_attempt_at = None

    def info_lines(self, now: float) -> list[bytes]:
        # Redis's follower fields, in Redis's order; last_io is -1 while no link is open, as there
        last_io = -1 if self._last_io_at is None else int(now - self._last_io_at)
        return [
            b"master_host:" + self.host.encode("ascii", "replace"),
            b"master_port:%d" % self.port,
            b"master_link_status:" + (b"up" if self.is_up else b"down"),
            b"master_last_io_seconds_ago:%d" % last_io,
            b"master_sync_in_progress:%d" % (self.state is LinkState.TRANSFER),
            b"slave_repl_offset:%d" % self.offset,
            b"connected_slaves:0",
            b"master_replid:" + self.replid,
            b"master_repl_offset:%d" % self.offset,
        ]


def _command(*argv: bytes) -> bytes:
    return encode_stream([list(argv)])
