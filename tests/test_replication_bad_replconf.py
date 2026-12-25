"""A follower whose REPLCONF the leader refuses is dropped at once, with one WARNING naming why.

The helpers are the leader suite's own: raw-socket followers against an in-process Server
stepped with pump(). The waits never call server._tick(), so the stale-follower check that
runs from the tick cannot be what drops the follower here.
"""

import logging

import pytest

from tests.test_replication_leader import (
    PING,
    PONG,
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


@pytest.mark.parametrize(
    ("argv", "error"),
    [
        ((b"REPLCONF", b"ACK", b"-1"), "ERR value is not an integer or out of range"),
        ((b"REPLCONF", b"ACK", b"abc"), "ERR value is not an integer or out of range"),
        ((b"REPLCONF", b"nosuchoption", b"1"), "ERR Unrecognized REPLCONF option: nosuchoption"),
        ((b"REPLCONF", b"ACK"), "ERR syntax error"),
    ],
    ids=["ack-negative", "ack-not-a-number", "unknown-option", "missing-value"],
)
def test_a_follower_sending_a_refused_replconf_is_dropped_as_a_protocol_error(argv, error, caplog):
    caplog.set_level(logging.WARNING)
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, _ = attach(server, connect)
        assert len(followers(server)) == 1
        follower.send(command(*argv))
        pump_until(server, lambda: followers(server) == [], "the follower to be dropped", [follower])
        named = warnings_naming(caplog, follower.sock)
        assert len(named) == 1, [r.getMessage() for r in named]
        message = named[0].getMessage()
        assert "protocol error" in message, message
        assert error in message, message
        assert "no ACK" not in message, message
        assert error.encode() not in bytes(follower.buf), "the error is logged, never sent into the stream"
        assert ask(server, client, PING) == PONG, "only the follower is closed"
        assert info_replication(server, client)[b"connected_slaves"] == b"0"


def test_a_well_formed_ack_keeps_the_follower_attached(caplog):
    caplog.set_level(logging.WARNING)
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        follower, (_replid, offset, _snapshot) = attach(server, connect)
        follower.send(command(b"REPLCONF", b"ACK", b"%d" % offset))
        assert ask(server, client, PING, peers=[follower]) == PONG
        assert len(followers(server)) == 1
        assert warnings_naming(caplog, follower.sock) == []
