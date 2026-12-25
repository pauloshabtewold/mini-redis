"""Leader-side follower manager and follower mode.

The design is specified in full and deliberately unbuilt; the README says what it was
under "Designed and not built".
"""

from connection import Connection

# M-001 stub signatures for the leader-side tests; the implementer replaces every body below
ACK_INTERVAL_SECONDS = 1
HEARTBEAT_INTERVAL_SECONDS = 1
LINK_TIMEOUT_SECONDS = 10


def encode_stream(effects: list[list[bytes]]) -> bytes:
    return b""


class FollowerSet:
    """The leader's followers, the stream offset and the replication id."""

    def __init__(self) -> None:
        pass

    def stale(self, now: float) -> list[Connection]:
        return []
