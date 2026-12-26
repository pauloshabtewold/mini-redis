"""Link faults on both ends of replication: a slow snapshot decode, a host the resolver refuses
to encode, and a refused connect.

The follower cases reuse tests/test_replication_follower.py's fake leader and drive loop, and the
leader case tests/test_replication_leader.py's raw follower socket, so every wait here is the same
deadline loop and every socket is closed by the fixtures that opened it.
"""

import contextlib
import logging
import re
import socket
import time

import pytest

import persistence
import replication
from replication import LinkState
from tests.test_replication_follower import (
    REPLID,
    Follower,
    drive,
    handshake,
    snapshot_of,
)
from tests.test_replication_leader import (
    _patch_link_timeout,
    attach,
    command,
    followers,
    pump_until,
)
from tests.test_server_lifecycle import listening

SYNCED = re.compile(r"synced with leader .* in ([0-9.]+) seconds")


@pytest.fixture
def stack():
    with contextlib.ExitStack() as exit_stack:
        yield exit_stack


def test_a_decode_longer_than_the_link_timeout_leaves_the_link_up_and_is_counted_in_the_sync_time(
        stack, caplog, monkeypatch):
    # the fake leader never drops the follower, so only the follower's own clock can end the link here
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(replication, "LINK_TIMEOUT_SECONDS", 0.5)
    real = persistence.decode

    def slow_decode(payload):
        time.sleep(0.7)
        return real(payload)

    monkeypatch.setattr(persistence, "decode", slow_decode)
    f = Follower(stack)
    f.server._start_replication(f.own_port)
    peer = handshake(f.server, f.fake, f.own_port)
    blob = snapshot_of((b"k", b"v"))
    peer.send(b"+OK\r\n+FULLRESYNC %s 0\r\n$%d\r\n" % (REPLID, len(blob)) + blob)
    link = f.server._leader_link

    def synced():
        return [m for m in (SYNCED.search(r.getMessage()) for r in caplog.records) if m]

    # drive ticks after every pump, so the tick that follows the decode has run once this returns
    drive(f.server, lambda: synced() != [], "the synced line", f.fake)
    assert link.state is LinkState.STREAM, [r.getMessage() for r in caplog.records]
    assert float(synced()[0].group(1)) >= 0.7, synced()[0].group(0)


def test_an_unacked_follower_gets_the_sync_grace_and_an_acked_one_the_link_timeout(monkeypatch):
    _patch_link_timeout(monkeypatch, 0.3)
    with listening() as (server, connect, _listener):
        follower, _ = attach(server, connect)
        (conn,) = followers(server)
        state = conn.replication_state
        assert isinstance(state, replication.FollowerState)
        assert not state.acked
        # past the link timeout but inside the grace: the follower may still be decoding
        assert server._followers.stale(state.last_ack_at + 0.5) == []
        grace = replication.LINK_TIMEOUT_SECONDS * replication.SYNC_TIMEOUT_FACTOR
        # past the grace: a follower that died mid-sync still gives its slot back
        assert server._followers.stale(state.last_ack_at + grace + 0.1) == [conn]

        follower.send(command(b"REPLCONF", b"ACK", b"0"))
        pump_until(server, lambda: state.acked, "the post-transfer ACK", [follower])
        # the control: once it has loaded, silence is judged by the link timeout again
        assert server._followers.stale(state.last_ack_at + 0.5) == [conn]


def test_a_host_label_the_resolver_cannot_encode_backs_off_like_an_unresolvable_name(
        stack, caplog, monkeypatch):
    caplog.set_level(logging.WARNING)
    # a DNS label is at most 63 characters, and the idna codec raises UnicodeError past that
    f = Follower(stack, replicaof="%s.invalid:6379" % ("a" * 64))
    link = f.server._leader_link
    f.server._guard_task("leader link connect", lambda: f.server._start_replication(f.own_port))
    assert link._backoff == 2 * replication.RECONNECT_BACKOFF_FIRST_SECONDS, link._backoff
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1 and "cannot resolve" in warnings[0], warnings


def test_a_refused_connect_is_reported_as_a_failed_connect(stack, caplog, monkeypatch):
    caplog.set_level(logging.WARNING)
    # the follower first, so its own listener already holds a port when the closed one is picked: picked
    # before it, the port was free for that listener to take, and on CI it did, so the follower dialled
    # itself and was answered "unknown command 'REPLCONF'"
    f = Follower(stack, replicaof="127.0.0.1:1")
    closed = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    closed.bind(("127.0.0.1", 0))
    port = closed.getsockname()[1]
    # bound and closed without listen, so a connect to it is refused
    closed.close()
    assert port != f.own_port
    f.server._leader_link.port = port
    f.server._start_replication(f.own_port)

    def warnings():
        return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]

    drive(f.server, lambda: warnings() != [], "the link's first warning", f.fake)
    assert "connect failed" in warnings()[0], warnings()[0]
