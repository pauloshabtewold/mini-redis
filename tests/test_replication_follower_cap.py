"""A leader attaches at most replication.MAX_FOLLOWERS followers, and refuses the next PSYNC.

The helpers are the leader suite's own: raw-socket followers against an in-process Server
stepped with pump(). The keyspace is a single key, so each of the eight snapshots is small
and the module stays fast.
"""

import logging

import replication
from tests.test_replication_leader import (
    PING,
    PONG,
    PSYNC,
    Peer,
    ask,
    attach,
    command,
    followers,
    info_replication,
    pump_until,
    warnings_naming,
)
from tests.test_server_lifecycle import listening, pump

REFUSAL = b"-ERR max number of followers reached (%d)\r\n" % replication.MAX_FOLLOWERS


def test_the_cap_is_eight():
    assert replication.MAX_FOLLOWERS == 8


def test_a_psync_past_the_cap_is_refused_and_the_connection_stays_a_client(caplog):
    caplog.set_level(logging.WARNING)
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        assert ask(server, client, command(b"SET", b"k", b"v")) == b"+OK\r\n"
        attached = [attach(server, connect)[0] for _ in range(replication.MAX_FOLLOWERS)]
        assert len(followers(server)) == replication.MAX_FOLLOWERS

        extra = Peer(connect())
        pump(server)
        # a PING pipelined behind the refused PSYNC: a client that is not attached is answered as usual
        extra.send(PSYNC + PING)
        expected = REFUSAL + PONG
        pump_until(server, lambda: len(extra.buf) >= len(expected), "the refusal and the PONG",
                   [extra, *attached])
        assert bytes(extra.buf) == expected
        assert b"FULLRESYNC" not in bytes(extra.buf)
        assert len(followers(server)) == replication.MAX_FOLLOWERS
        named = warnings_naming(caplog, extra.sock)
        assert len(named) == 1, [r.getMessage() for r in caplog.records]
        assert "refusing follower" in named[0].getMessage()

        extra.buf.clear()
        assert ask(server, extra, command(b"GET", b"k"), peers=attached) == b"$1\r\nv\r\n"
        assert ask(server, client, PING, peers=attached) == PONG
        assert ask(server, client, command(b"GET", b"k"), peers=attached) == b"$1\r\nv\r\n"
        fields = info_replication(server, client, peers=attached)
        assert fields[b"connected_slaves"] == b"%d" % replication.MAX_FOLLOWERS


def test_a_follower_that_disconnects_frees_its_slot():
    with listening() as (server, connect, _listener):
        attached = [attach(server, connect)[0] for _ in range(replication.MAX_FOLLOWERS)]
        refused = Peer(connect())
        pump(server)
        refused.send(PSYNC)
        pump_until(server, lambda: bytes(refused.buf) == REFUSAL, "the refusal", [refused, *attached])

        gone = attached.pop()
        gone.sock.close()
        pump_until(server, lambda: len(followers(server)) == replication.MAX_FOLLOWERS - 1,
                   "the closed follower to be dropped", attached)

        newcomer, _sync = attach(server, connect)
        assert len(followers(server)) == replication.MAX_FOLLOWERS
        assert newcomer.sock.getsockname() in [tuple(c.addr) for c in followers(server)]


def test_psync_from_an_attached_follower_does_not_take_a_second_slot():
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect)
        follower.send(PSYNC)
        assert ask(server, client, PING, peers=[follower]) == PONG
        assert len(followers(server)) == 1
        assert info_replication(server, client, peers=[follower])[b"connected_slaves"] == b"1"
        assert b"FULLRESYNC" not in bytes(follower.buf)
