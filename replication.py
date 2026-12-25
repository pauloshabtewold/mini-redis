"""Leader-follower replication: the leader's side of the link.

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

This module imports connection, persistence and resp and never server: the server owns
the sockets' lifecycle and calls in here for what to send and what to report.
"""

import secrets

import persistence
import resp
from connection import Connection, ReplicationState, Role

# module constants and not flags: no deployment needs to tune them, and a test can monkeypatch
# a constant where a flag would add a pinned count, a coverage case and a README row
ACK_INTERVAL_SECONDS = 1
HEARTBEAT_INTERVAL_SECONDS = 1
# ten heartbeats per timeout, so a loaded loop that misses a few is not mistaken for a dead peer
LINK_TIMEOUT_SECONDS = 10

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
        # True once an ACK names an offset past sync_offset, which needs the snapshot loaded and a
        # stream byte read after it; the 1 s heartbeat PING supplies that byte when nothing is written.
        # an empty write buffer says only that the kernel took the rest, not that it arrived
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
            if offset > state.sync_offset:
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
        # the module constant read at call time, so a test that monkeypatches it is obeyed
        return [conn for conn in self._followers
                if now - _state_of(conn).last_ack_at > LINK_TIMEOUT_SECONDS]

    def is_syncing(self, conn: Connection) -> bool:
        # true until an ACK past the FULLRESYNC offset, and while snapshot bytes are still in the
        # buffer: the send_bulk INFO reports. the buffer alone empties as soon as the kernel holds the
        # snapshot's tail, and a follower that dies then has still not received the whole snapshot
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


def _state_of(conn: Connection) -> ReplicationState:
    # attach() gives every follower its state before adding it to the set, so None here is a
    # leader bug and not anything a peer sent
    state = conn.replication_state
    if state is None:
        raise RuntimeError("follower connection %d has no replication state" % conn.id)
    return state


def _non_negative_int(field: bytes) -> int | None:
    # digits only: int() accepts '+5', ' 5' and '5_0', none of which a follower sends
    if not field or not field.isdigit() or len(field) > 19:
        return None
    return int(field)
