"""Replication between real server.py processes, read through redis-py clients at protocol=2.

A leader and its followers are separate processes started by launch_server, so the sync,
the stream and every reconnect cross a real socket and a real process boundary. Dumps
are compared only after caught_up() has seen every follower reach the leader's offset,
because a dump taken while the stream is still in flight differs for no fault of either
side. Every TTL these tests set is at least 60 s, so no key can expire between the two
dumps a comparison reads. SIGKILL, SIGSTOP and SIGCONT go through the Popen handle, every
process started here is stopped in a finally, and no other process is ever signalled.
"""

import re
import signal
import time

import pytest
import redis

from tests.conftest import launch_server, stop_server

VALUE_64K = bytes(range(256)) * 256
KEYS_32_MIB = 512    # 512 keys of 64 KiB is 32 MiB
DEADLINE_BAND_MS = 250


def client_for(port):
    return redis.Redis(host="127.0.0.1", port=port, protocol=2)


def dump(client):
    """Every key's type, value and absolute deadline, as the client reads them."""
    out = {}
    for key in client.keys("*"):
        kind = client.type(key)
        if kind == b"string":
            value = client.get(key)
        elif kind == b"list":
            value = client.lrange(key, 0, -1)
        else:
            raise AssertionError("key %r has a type these tests never write: %r" % (key, kind))
        # the deadline is taken at the midpoint of the PTTL round trip, so either side's latency
        # moves it by half the round trip at most
        before = time.time() * 1000
        pttl = client.pttl(key)
        after = time.time() * 1000
        deadline = None if pttl == -1 else (before + after) / 2 + pttl
        out[key] = (kind, value, deadline)
    return out


def dumps_equal(a, b):
    """Keys, types and values exactly; each deadline pair both None or within 250 ms."""
    if set(a) != set(b):
        return False
    for key in a:
        kind_a, value_a, deadline_a = a[key]
        kind_b, value_b, deadline_b = b[key]
        if kind_a != kind_b or value_a != value_b:
            return False
        if (deadline_a is None) != (deadline_b is None):
            return False
        if deadline_a is not None and abs(deadline_a - deadline_b) > DEADLINE_BAND_MS:
            return False
    return True


def assert_same_dump(leader, follower):
    want, got = dump(leader), dump(follower)
    assert dumps_equal(want, got), (
        "follower dump differs from the leader's",
        sorted(set(want) ^ set(got)),
        [k for k in set(want) & set(got) if want[k][:2] != got[k][:2]][:5])


def _fields(value):
    if isinstance(value, dict):
        return value
    return dict(part.split("=", 1) for part in str(value).split(","))


def slave_line(leader, port):
    """The leader's slaveN fields whose port= is this follower's listening port, or None."""
    # never slave0: followers are listed in connection-id order, and which id a follower gets is not
    # something any test here controls, so the line is found by its port
    for name, value in leader.info("replication").items():
        if re.fullmatch(r"slave\d+", name):
            fields = _fields(value)
            if int(fields.get("port", -1)) == port:
                return fields
    return None


def link_up(client, deadline_seconds=10):
    deadline = time.monotonic() + deadline_seconds
    while time.monotonic() < deadline:
        if client.info("replication").get("master_link_status") == "up":
            return
        time.sleep(0.05)
    raise AssertionError("master_link_status never reached up: %r" % client.info("replication"))


def caught_up(leader, followers):
    """followers: (client, listening port) pairs. Waits until each is at the leader's offset."""
    target = int(leader.info("replication")["master_repl_offset"])
    deadline = time.monotonic() + 5
    while True:
        behind = []
        for client, port in followers:
            own = int(client.info("replication").get("slave_repl_offset", -1))
            line = slave_line(leader, port)
            acked = -1 if line is None else int(line.get("offset", -1))
            if own < target or acked < target:
                behind.append((port, own, acked))
        if not behind:
            return target
        if time.monotonic() >= deadline:
            raise AssertionError("not caught up to %d within 5 s: %r" % (target, behind))
        time.sleep(0.05)


class Fleet:
    """Every process and client a test starts, so one finally can stop them all."""

    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.procs = []
        self.clients = []
        self.files = []
        self.count = 0

    def start(self, extra_args=(), port=None, stderr=None, name=None):
        self.count += 1
        path = self.tmp_path / ("%s.mrdb" % (name or "server%d" % self.count))
        proc, port = launch_server(path, extra_args, port=port, stderr=stderr)
        self.procs.append(proc)
        client = client_for(port)
        self.clients.append(client)
        return proc, port, client

    def follower(self, leader_port, extra_args=()):
        return self.start(["--replicaof", "127.0.0.1:%d" % leader_port, *extra_args])

    def stop(self, proc):
        if proc.poll() is None:
            # a stopped process never sees the SIGTERM stop_server sends, and would cost its kill timeout
            proc.send_signal(signal.SIGCONT)
        stop_server(proc)

    def close(self):
        for client in self.clients:
            client.close()
        for proc in self.procs:
            self.stop(proc)
        for handle in self.files:
            handle.close()


@pytest.fixture
def fleet(tmp_path):
    f = Fleet(tmp_path)
    try:
        yield f
    finally:
        f.close()


# --- M-002-S1: full sync of strings, lists and TTL keys -------------------------------------


def test_M_002_S1_djzd_a_follower_syncs_strings_lists_and_ttl_keys_to_an_equal_dump(fleet):
    _lproc, lport, leader = fleet.start()
    leader.set("s", "v")
    leader.set("n", "42")
    leader.rpush("l", "a", "b", "c")
    leader.set("t1", "x", ex=120)
    leader.set("t2", "y", px=90000)
    leader.rpush("tl", "p", "q")
    leader.expire("tl", 3600)

    _fproc, fport, follower = fleet.follower(lport)
    link_up(follower)
    assert follower.info("replication")["master_link_status"] == "up"
    caught_up(leader, [(follower, fport)])
    want = dump(leader)
    assert sorted(want) == [b"l", b"n", b"s", b"t1", b"t2", b"tl"], sorted(want)
    assert_same_dump(leader, follower)


# --- M-002-S2: every write command streams to two followers ---------------------------------


def test_M_002_S2_djzd_every_write_command_reaches_two_followers_and_their_offsets_and_dumps_match(fleet):
    _lproc, lport, leader = fleet.start()
    leader.set("before", "sync")
    _p1, port1, f1 = fleet.follower(lport)
    _p2, port2, f2 = fleet.follower(lport)
    link_up(f1)
    link_up(f2)

    leader.set("doomed", "1")
    leader.flushall()
    leader.set("a", "1")
    assert leader.set("a", "2", nx=True) is None
    leader.set("a", "3", xx=True)
    leader.set("b", "x", ex=100)
    leader.set("c", "y", px=100000)
    leader.set("b", "z", keepttl=True)
    leader.delete("c")
    leader.set("d", "5")
    leader.expire("d", 120)
    leader.pexpire("a", 90000)
    leader.set("e", "7")
    leader.pexpireat("e", int(time.time() * 1000) + 100000)
    assert leader.execute_command("INCR", "d") == 6
    assert leader.execute_command("DECR", "d") == 5
    leader.lpush("l", "a", "b")
    leader.rpush("l", "c", "d")
    assert leader.lpop("l") == b"b"
    assert leader.rpop("l") == b"d"

    target = caught_up(leader, [(f1, port1), (f2, port2)])
    assert target > 0, "the writes above never moved master_repl_offset"
    assert slave_line(leader, port1) is not None and slave_line(leader, port2) is not None
    assert sorted(dump(leader)) == [b"a", b"b", b"d", b"e", b"l"], sorted(dump(leader))
    assert_same_dump(leader, f1)
    assert_same_dump(leader, f2)


# --- M-002-S5: reconnects after a follower or the leader goes away ---------------------------


def _s5_follower_killed_and_relaunched(fleet):
    _lproc, lport, leader = fleet.start()
    fproc, _fport, follower = fleet.follower(lport)
    link_up(follower)
    for i in range(50):
        leader.set("k%d" % i, "v%d" % i, ex=300)
    fproc.kill()
    fproc.wait(timeout=5)
    for i in range(50, 100):
        leader.set("k%d" % i, "v%d" % i, ex=300)
    leader.rpush("l", *["e%d" % i for i in range(20)])

    _again, port_again, relaunched = fleet.follower(lport)
    link_up(relaunched)
    caught_up(leader, [(relaunched, port_again)])
    assert len(dump(leader)) == 101
    assert_same_dump(leader, relaunched)


def _s5_leader_relaunched_on_its_port(fleet):
    lproc, lport, leader = fleet.start(name="leader")
    leader.set("kept", "1", ex=600)
    _fproc, fport, follower = fleet.follower(lport)
    link_up(follower)

    stop_server(lproc)
    stopped_at = time.monotonic()
    deadline = stopped_at + 10
    while follower.info("replication").get("master_link_status") != "down":
        assert time.monotonic() < deadline, "the follower never noticed its leader was gone"
        time.sleep(0.05)
    # long enough that a backoff doubling from 0.1 s with no cap would next try after 12.7 s, while one
    # capped at 2 s tries at least every 2 s; the follower is polled throughout, and keeps serving
    while time.monotonic() - stopped_at < 7:
        assert follower.info("replication")["master_link_status"] == "down"
        assert follower.get("kept") == b"1"
        time.sleep(0.1)

    # same snapshot path, so the relaunched leader loads what the stopped one saved
    _again, port_again, leader_again = fleet.start(port=lport, name="leader")
    assert port_again == lport
    relaunched_at = time.monotonic()
    link_up(follower)
    assert time.monotonic() - relaunched_at < 3.5, (
        "the reconnect took longer than a backoff capped at 2 s allows")
    leader_again.set("after", "2", ex=600)
    caught_up(leader_again, [(follower, fport)])
    assert sorted(dump(leader_again)) == [b"after", b"kept"]
    assert_same_dump(leader_again, follower)


_S5_CASES = {
    "follower-killed-and-relaunched": _s5_follower_killed_and_relaunched,
    "leader-relaunched-on-its-port": _s5_leader_relaunched_on_its_port,
}


@pytest.mark.parametrize("case", list(_S5_CASES))
def test_M_002_S5_djzd_a_follower_reconnects_after_it_or_its_leader_is_relaunched(case, fleet):
    _S5_CASES[case](fleet)


# --- M-002-S6: a follower that dies mid-snapshot --------------------------------------------


def _load_32_mib(client, ttl=None):
    pipe = client.pipeline(transaction=False)
    for i in range(KEYS_32_MIB):
        pipe.set("big%d" % i, VALUE_64K, ex=ttl)
        if i % 32 == 31:
            pipe.execute()
    pipe.execute()


def test_M_002_S6_djzd_a_follower_stopped_in_send_bulk_then_killed_leaves_the_leader_serving(fleet):
    _lproc, lport, leader = fleet.start(["--snapshot-interval", "0"])
    _load_32_mib(leader)

    caught = False
    for _attempt in range(5):
        fproc, fport, _follower = fleet.follower(lport)
        seen = False
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            line = slave_line(leader, fport)
            if line is not None and line.get("state") == "send_bulk":
                seen = True
                break
            if line is not None and line.get("state") == "online":
                break
            time.sleep(0.01)
        if seen:
            fproc.send_signal(signal.SIGSTOP)
            line = slave_line(leader, fport)
            if line is not None and line.get("state") == "send_bulk":
                caught = True
        if caught:
            # still send_bulk after the stop: the snapshot is mid-flight when the follower dies
            fproc.kill()
            fproc.wait(timeout=5)
            break
        # not caught in send_bulk: this one is ended before the next fresh follower is tried
        fproc.kill()
        fproc.wait(timeout=5)
        fleet.stop(fproc)
    if not caught:
        pytest.fail("no follower out of 5 was caught in state=send_bulk before and after SIGSTOP")

    assert leader.ping() is True
    deadline = time.monotonic() + 10
    while int(leader.info("replication")["connected_slaves"]) != 0:
        assert time.monotonic() < deadline, leader.info("replication")
        assert leader.ping() is True
        time.sleep(0.05)

    _again, port_again, relaunched = fleet.follower(lport)
    link_up(relaunched, deadline_seconds=30)
    caught_up(leader, [(relaunched, port_again)])
    assert_same_dump(leader, relaunched)


# --- M-002-S9: a stalled follower past --follower-buffer-limit ------------------------------


def test_M_002_S9_djzd_a_sigstopped_follower_past_the_buffer_limit_is_dropped_and_resyncs_after_sigcont(fleet):
    err_path = fleet.tmp_path / "leader.err"
    # the child holds its own copy of the descriptor from Popen, so this handle closing when the test
    # body ends leaves the leader's stderr open for its whole life; the file is read by path below
    with open(err_path, "wb") as err:
        _lproc, lport, leader = fleet.start(
            ["--follower-buffer-limit", "1048576", "--snapshot-interval", "0"], stderr=err)
        leader.set("seed", "1")
        fproc, fport, follower = fleet.follower(lport)
        link_up(follower)

        fproc.send_signal(signal.SIGSTOP)
        _load_32_mib(leader, ttl=600)
        assert leader.ping() is True

        def warnings():
            return [line for line in err_path.read_bytes().decode(errors="replace").splitlines()
                    if line.startswith("WARNING")]

        deadline = time.monotonic() + 8
        while not any("1048576" in line and "127.0.0.1" in line for line in warnings()):
            assert time.monotonic() < deadline, ("no buffer-limit WARNING within 8 s", warnings())
            assert leader.ping() is True, "the leader stopped answering clients"
            time.sleep(0.05)
        assert not any("no ACK" in line for line in warnings()), warnings()
        assert leader.get("seed") == b"1"

        fproc.send_signal(signal.SIGCONT)
        # the follower's own link can still read up for a moment after SIGCONT, before it reads the close,
        # so the resync is judged by the leader's view: a fresh slaveN line for this port that is online
        deadline = time.monotonic() + 30
        while (slave_line(leader, fport) or {}).get("state") != "online":
            assert time.monotonic() < deadline, ("the follower never re-attached", leader.info("replication"))
            time.sleep(0.05)
        link_up(follower, deadline_seconds=30)
        caught_up(leader, [(follower, fport)])
        assert_same_dump(leader, follower)
