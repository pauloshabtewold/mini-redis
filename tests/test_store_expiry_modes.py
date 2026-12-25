"""ExpiryMode: who decides that a key past its deadline is gone.

EXPIRE is the leader's mode and today's behaviour: the lookup that finds a key past its
deadline removes it and queues the DEL a follower needs. HIDE is a follower's: the key reads
as absent and nothing is mutated, because the DEL that removes it has to come down the
stream. IGNORE is a replay's: every resident key is live, so a replayed PEXPIREAT whose
deadline has already passed still stores it. FrozenStore pins the clock so "past" is exact.
"""

from store import ExpiryMode, Store
from tests.conftest import FROZEN, FrozenStore


def _store_with_an_expired_key():
    store = FrozenStore()
    store.write(b"k", b"v", keep_ttl=False)
    store.expire_at(b"k", FROZEN - 1)
    return store


# M-001-S5-djzd
def test_M_001_S5_djzd_expire_is_the_default_and_removes_and_queues_del_as_before():
    # the leader's behaviour is the baseline both other modes are judged against, so it is pinned
    # here as well: a default that moved to HIDE would leave every leader's expired keys resident
    assert getattr(Store(), "expiry_mode", None) == ExpiryMode.EXPIRE
    store = _store_with_an_expired_key()
    assert store.has_passed(FROZEN - 1) is True
    assert store.has_passed(FROZEN) is True, "a deadline equal to now has passed, as SET PXAT now deletes"
    assert store.has_passed(FROZEN + 1) is False
    assert store.lookup(b"k") is None
    assert store.take_effects() == [[b"DEL", b"k"]]
    # removed, not hidden: switching to IGNORE cannot bring back what EXPIRE deleted
    store.expiry_mode = ExpiryMode.IGNORE
    assert store.lookup(b"k") is None


# M-001-S5-djzd
def test_M_001_S5_djzd_hide_returns_none_and_leaves_the_key_resident_with_no_effect():
    store = _store_with_an_expired_key()
    store.expiry_mode = ExpiryMode.HIDE
    assert store.lookup(b"k") is None, "HIDE reads an expired key as absent"
    assert store.take_effects() == [], (
        "a follower queues no DEL of its own: the leader's DEL is the only one that may remove it")
    assert store.has_passed(FROZEN - 1) is True
    assert store.has_passed(FROZEN + 1) is False
    # still resident: read through IGNORE, which treats every resident key as live, the value is there
    store.expiry_mode = ExpiryMode.IGNORE
    assert store.lookup(b"k") == b"v", "HIDE removed the key it was only meant to hide"
    assert store.take_effects() == []


# M-001-S5-djzd
def test_M_001_S5_djzd_ignore_returns_the_value_and_has_passed_is_false():
    store = _store_with_an_expired_key()
    store.expiry_mode = ExpiryMode.IGNORE
    assert store.lookup(b"k") == b"v"
    assert store.has_passed(FROZEN - 1) is False, "IGNORE judges no deadline as passed"
    assert store.has_passed(FROZEN) is False
    assert store.take_effects() == []
    # the counting helpers keep their wall-clock answer whatever the mode: INFO's db0 line on a
    # replaying follower must not count a key that is past its deadline as live
    assert store.live_count() == 0
    assert list(store.live_keys()) == []
