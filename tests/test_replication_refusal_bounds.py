"""A refused PSYNC is bounded like every other refusal: in the log, and in the write buffer.

Any client can send PSYNC, so a full leader's refusal is reachable by anyone, as fast as one
recv can carry it.
"""

import logging

import replication
import server as server_mod
from tests import test_rate_limit
from tests.test_replication_leader import PSYNC, Peer, pump_until
from tests.test_server_lifecycle import listening, pump

REFUSAL = b"-ERR max number of followers reached (0)\r\n"

# the rate-limit suite's connection whose send() always refuses, so the queue is observable
make_refusing_connection = test_rate_limit.make_refusing_connection


def test_a_flood_of_refused_psyncs_warns_once_per_refusals_per_line(monkeypatch, caplog):
    # a leader with no free slot, so every PSYNC is refused; one write carries them all, as one
    # client can send them
    monkeypatch.setattr(replication, "MAX_FOLLOWERS", 0)
    caplog.set_level(logging.DEBUG)
    flood = 2000
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        client.send(PSYNC * flood)
        pump_until(server, lambda: len(client.buf) >= len(REFUSAL) * flood,
                   "every refusal to be answered", [client])
        assert bytes(client.buf) == REFUSAL * flood
    warnings = [r for r in caplog.records
                if r.name == server_mod.logger.name and r.levelno >= logging.WARNING]
    assert len(warnings) <= 1 + flood // server_mod.REFUSALS_PER_LINE, (
        "one WARNING per refused PSYNC is a log any client can fill",
        len(warnings), [r.getMessage() for r in warnings[:3]])
    assert "refusing follower" in warnings[0].getMessage()
    assert "%d followers" % replication.MAX_FOLLOWERS in warnings[0].getMessage()


def test_a_batch_of_refused_psyncs_is_bounded_by_the_write_buffer_limit(
        monkeypatch, make_refusing_connection):
    # an intercepted reply is bytes like any other, and the intercept used to `continue` past the
    # in-loop size check that bounds one recv
    monkeypatch.setattr(replication, "MAX_FOLLOWERS", 0)
    server, conn = make_refusing_connection(write_buffer_limit=100, write_buffer_high_water=0)
    server._dispatch_batch(conn, [[b"PSYNC", b"?", b"-1"]] * 200)
    assert len(conn.write_buffer) <= 100 + len(REFUSAL), (
        "a batch of refused PSYNCs queued past the limit, so the intercept is skipping the "
        "in-loop check", len(conn.write_buffer))
    assert conn.closed, "the limit was exceeded and the connection was not closed"


def test_psync_refusals_keep_their_own_episode_so_a_connection_refusal_still_warns(
        monkeypatch, caplog):
    # a client re-sending PSYNC to a full leader inside every episode gap would otherwise hold the
    # shared episode open forever, and a later --max-connections refusal would go to DEBUG unseen
    monkeypatch.setattr(replication, "MAX_FOLLOWERS", 0)
    caplog.set_level(logging.DEBUG)
    with listening() as (server, connect, _listener):
        client = Peer(connect())
        pump(server)
        client.send(PSYNC)
        pump_until(server, lambda: len(client.buf) >= len(REFUSAL), "the refusal", [client])
        server._log_refusal(("192.0.2.1", 4242))
    warnings = [r.getMessage() for r in caplog.records
                if r.name == server_mod.logger.name and r.levelno >= logging.WARNING]
    assert any(m.startswith("refusing follower") for m in warnings), warnings
    assert any("--max-connections limit" in m for m in warnings), (
        "the PSYNC refusal's episode muted the first connection refusal", warnings)
