#!/bin/sh
# replication-live-run.sh -- the live proof of replication: one leader and two followers, each in
# its own container, 20000 writes while follower2 is killed and started again, and identical data
# on all three at the end.
#
# What it does. Builds the image once, through the leader service, and starts
# docker-compose.replication.yml without building again, waits for each server's `listening on` line
# and for both followers' links, then writes n = 0..19999 against the leader, the operation chosen
# by n mod 4: SET k:n, INCR counter, RPUSH list:(n mod 100), and EXPIRE k:(n-3) 3600, which always
# names the key SET three writes earlier, so every EXPIRE lands and 5000 keys carry a TTL. follower2
# is killed after write 5000 and started after write FOLLOWER2_START_AFTER (default 10000); every
# write after that start is paced 8 ms apart, so the rest take at least 80 s and follower2 has to
# full-resync while writes continue. The writer reads follower2's INFO every 100 paced writes and
# records the write number and time of the first read that finds its link up, so the link came up at
# most 100 writes before that. After the last write it reads the leader's master_repl_offset once
# and waits up to 60 s for each follower's slave_repl_offset to reach it, then compares the three
# servers.
#
# What passing means: equal sha256 digests over each server's sorted key, type, value and has-TTL
# lines, a has-TTL count of 5000 on each, equal DBSIZE, and follower2 up before the last write.
# The digest leaves deadlines out because the three are read at different instants across the
# VM's port proxy; whether a key has a TTL is what replication must agree on.
#
# Exit status: 0 when all of that holds; 1 naming the server whose digest, has-TTL count or size
# differs, or naming follower2 when it was not up before the last write; 2 with `blocked:` when
# docker or compose is missing or the docker daemon does not answer. The transcript is tee'd to PROOF_DIR (default replication-proof/
# in the repository). Containers and volumes are removed on every way out.
set -u

here=$(cd "$(dirname "$0")" && pwd)
repo=$(dirname "$here")
compose_file="$repo/docker-compose.replication.yml"
PROOF_DIR=${PROOF_DIR:-"$repo/replication-proof"}
FOLLOWER2_START_AFTER=${FOLLOWER2_START_AFTER:-10000}
export FOLLOWER2_START_AFTER

if ! command -v docker >/dev/null 2>&1; then
    echo "blocked: docker is not on PATH, so the live run cannot start its containers"
    exit 2
fi
if ! docker compose version >/dev/null 2>&1; then
    echo "blocked: docker compose is not available, so the live run cannot start its containers"
    exit 2
fi
# `docker compose version` answers without a daemon, so a stopped VM would otherwise surface as a
# failed `compose up`, exit 1, and read as a failed proof rather than one that could not run
if ! docker info >/dev/null 2>&1; then
    echo "blocked: the docker daemon is not reachable (docker info failed), so the live run cannot start its containers"
    exit 2
fi

mkdir -p "$PROOF_DIR"
transcript="$PROOF_DIR/replication-live-run-$(date -u +%Y%m%dT%H%M%SZ).txt"
status_file=$(mktemp)

compose() {
    docker compose -f "$compose_file" "$@"
}

teardown() {
    compose down --volumes --remove-orphans >/dev/null
    rm -f "$status_file"
}
trap teardown EXIT
trap 'exit 1' INT TERM

wait_listening() {
    # the README's container loop: logs since the start, read until the line or a 60 s deadline
    service=$1
    waited=0
    until compose logs "$service" 2>&1 | grep -q 'listening on'; do
        waited=$((waited + 1))
        if [ "$waited" -gt 60 ]; then
            echo "gave up waiting for listening on from $service"
            compose logs "$service"
            return 1
        fi
        sleep 1
    done
}

live_run() {
    echo "live run started $(date -u +%Y-%m-%dT%H:%M:%SZ) on $(uname -a)"
    echo "FOLLOWER2_START_AFTER=$FOLLOWER2_START_AFTER"
    docker version --format 'docker {{.Server.Version}}'
    compose version
    # all three services share `build: .` and one image tag, so `up --build` builds that tag up to
    # three times in parallel; on a cold cache the classic builder (no buildx) races them and the
    # loser fails with "already exists, but accessing it also failed". One build, then no-build up.
    compose build leader || return 1
    compose up --no-build --detach || return 1
    for service in leader follower1 follower2; do
        wait_listening "$service" || return 1
    done
    python3 - "$compose_file" "$repo/scripts" <<'PYTHON'
import os
import subprocess
import sys
import time

compose_file, scripts = sys.argv[1], sys.argv[2]
sys.path.insert(0, scripts)
from replication_bench import Client, keyspace_digest  # noqa: E402

PORTS = {"leader": 7001, "follower1": 7002, "follower2": 7003}
WRITES = 20000
KILL_AFTER = 5000
START_AFTER = int(os.environ["FOLLOWER2_START_AFTER"])
PACE_SECONDS = 0.008
CHECK_EVERY = 100
started = time.monotonic()


def compose(*args):
    subprocess.run(["docker", "compose", "-f", compose_file, *args], check=True)


def replication(service):
    conn = Client("127.0.0.1", PORTS[service], timeout=2)
    try:
        return conn.replication()
    finally:
        conn.close()


def link_up(service):
    # a refused or reset connection is a follower that is down, which is what the writer records
    try:
        return replication(service).get("master_link_status") == "up"
    except (OSError, ConnectionError):
        return False


def wait(condition, seconds, what):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.2)
    print("FAILED: %s within %d s" % (what, seconds))
    return False


if not all(wait(lambda s=s: link_up(s), 60, "%s link up" % s) for s in ("follower1", "follower2")):
    sys.exit(1)
print("both followers linked at %.1f s" % (time.monotonic() - started))

leader = Client("127.0.0.1", PORTS["leader"])
up_at = None
paced = False
for n in range(WRITES):
    op = n % 4
    if op == 0:
        leader.call("SET", "k:%d" % n, n)
    elif op == 1:
        leader.call("INCR", "counter")
    elif op == 2:
        leader.call("RPUSH", "list:%d" % (n % 100), n)
    else:
        assert leader.call("EXPIRE", "k:%d" % (n - 3), 3600) == 1, n
    if n == KILL_AFTER:
        compose("kill", "follower2")
        print("follower2 killed after write %d at %.1f s" % (n, time.monotonic() - started))
    if n == START_AFTER:
        compose("start", "follower2")
        paced = True
        print("follower2 started after write %d at %.1f s" % (n, time.monotonic() - started))
    if paced and n > START_AFTER:
        time.sleep(PACE_SECONDS)
        if up_at is None and (n - START_AFTER) % CHECK_EVERY == 0 and link_up("follower2"):
            up_at = (n, time.monotonic() - started)
            print("follower2 link up at write %d, %.1f s" % up_at)
print("last write %d at %.1f s" % (WRITES - 1, time.monotonic() - started))
if up_at is None:
    print("FAILED: follower2 was not up before the last write")
    sys.exit(1)

target = int(leader.replication()["master_repl_offset"])
leader.close()
print("leader master_repl_offset after the last write: %d" % target)
for service in ("follower1", "follower2"):
    if not wait(lambda s=service: int(replication(s)["slave_repl_offset"]) >= target, 60,
                "%s reaching offset %d" % (service, target)):
        sys.exit(1)

results = {}
for service, port in PORTS.items():
    conn = Client("127.0.0.1", port, timeout=30)
    try:
        results[service] = keyspace_digest(conn)
        print("%s replication: %s" % (service, conn.replication()))
    finally:
        conn.close()
for service, (digest, has_ttl, size) in results.items():
    print("%s sha256 %s has-TTL %d DBSIZE %d" % (service, digest, has_ttl, size))
failed = False
for service, result in results.items():
    if result != results["leader"]:
        print("FAILED: %s differs from the leader" % service)
        failed = True
    if result[1] != 5000:
        print("FAILED: %s has %d keys with a TTL, not 5000" % (service, result[1]))
        failed = True
sys.exit(1 if failed else 0)
PYTHON
}

{ live_run; echo $? >"$status_file"; } 2>&1 | tee "$transcript"
status=$(cat "$status_file")
echo "exit status $status; transcript $transcript" | tee -a "$transcript"
exit "$status"
