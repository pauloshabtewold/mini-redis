"""Measure replication on loopback: delay to a follower, catch-up after a restart, and leader
throughput with 0, 1 and 2 followers. Every raw sample goes into the capture directory.

    .venv/bin/python scripts/replication_bench.py --out DIR [--quick]

The bench starts and kills its own servers, each on --port 0 with --snapshot-interval 0 and
its own --snapshot-path inside one temporary directory, so no run reads a snapshot an
earlier run left and nothing is written to the working directory. servers.json in DIR
lists every server it started, rewritten after each start, and every one is killed and
waited on before it exits. The counts are run parameters, not results: a figure is only
ever what a capture holds, printed with the number of samples it came from.

Stdlib only, like the server: the client below speaks just enough RESP for these reads.
"""

import argparse
import hashlib
import json
import math
import os
import platform
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

FULL = {"delay_samples": 10000, "catchup_keys": [10000, 100000], "bench_requests": 100000,
        "bench_pipelines": [1, 16], "bench_runs": 3}
QUICK = {"delay_samples": 200, "catchup_keys": [1000], "bench_requests": 10000,
         "bench_pipelines": [1], "bench_runs": 1}
BENCH_CLIENTS = 50
BIND_LINE_SECONDS = 10
# a delay sample that never arrives is a broken link, not a slow one
DELAY_SAMPLE_SECONDS = 10
# link-up and offset polls: each figure that polls can be late by up to one interval, recorded in
# the capture's definitions so a reader can weigh it
LINK_POLL_SECONDS = 0.005
BENCH_TIMEOUT_SECONDS = 600
NOT_RUN = "not run: redis-benchmark not on PATH"


class BenchFailed(Exception):
    """A measurement could not be taken; the message says which and why."""


def nearest_rank(samples: list[float], p: float) -> float:
    # the sorted sample at 1-based rank ceil(p/100*n): no interpolation, so every reported figure is
    # a value some run actually took
    if not samples:
        raise ValueError("nearest_rank needs at least one sample")
    ordered = sorted(samples)
    rank = max(1, math.ceil(p / 100 * len(ordered)))
    return ordered[rank - 1]


class Client:
    """A blocking RESP2 client: send commands, read replies, pipelined when asked."""

    def __init__(self, host: str, port: int, timeout: float = 10) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.buffer = bytearray()

    def close(self) -> None:
        self.sock.close()

    def send(self, *commands: list) -> None:
        out = bytearray()
        for argv in commands:
            parts = [part if isinstance(part, bytes) else str(part).encode() for part in argv]
            out += b"*%d\r\n" % len(parts)
            for part in parts:
                out += b"$%d\r\n%s\r\n" % (len(part), part)
        self.sock.sendall(out)

    def _line(self) -> bytes:
        while True:
            end = self.buffer.find(b"\r\n")
            if end >= 0:
                line = bytes(self.buffer[:end])
                del self.buffer[:end + 2]
                return line
            self._recv()

    def _recv(self) -> None:
        chunk = self.sock.recv(1 << 16)
        if not chunk:
            raise ConnectionError("the server closed the connection")
        self.buffer += chunk

    def reply(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest
        if kind == b"-":
            raise BenchFailed("the server answered an error: %s" % rest.decode(errors="replace"))
        if kind == b":":
            return int(rest)
        if kind == b"$":
            length = int(rest)
            if length < 0:
                return None
            while len(self.buffer) < length + 2:
                self._recv()
            value = bytes(self.buffer[:length])
            del self.buffer[:length + 2]
            return value
        if kind == b"*":
            return [self.reply() for _ in range(int(rest))]
        raise BenchFailed("unparseable reply %r" % (line[:80],))

    def call(self, *argv):
        self.send(list(argv))
        return self.reply()

    def pipeline(self, commands: list[list]) -> list:
        self.send(*commands)
        return [self.reply() for _ in commands]

    def replication(self) -> dict[str, str]:
        body = self.call("INFO", "replication").decode()
        return dict(line.split(":", 1) for line in body.split("\r\n") if ":" in line)


def keyspace_digest(conn: Client) -> tuple[str, int, int]:
    """sha256 over sorted 'key type value has-TTL' lines, the has-TTL count, and DBSIZE.

    No deadline goes into a line: two servers are read at different instants, so a TTL read
    back differs by the read latency, and whether a key has one is what replication must
    agree on. Values are hex so a byte in a key or value cannot forge a line boundary.
    """
    keys = conn.call("KEYS", "*")
    kinds = conn.pipeline([["TYPE", key] for key in keys])
    values = conn.pipeline([
        ["GET", key] if kind == b"string" else ["LRANGE", key, 0, -1]
        for key, kind in zip(keys, kinds)])
    ttls = conn.pipeline([["PTTL", key] for key in keys])
    lines = []
    for key, kind, value, ttl in zip(keys, kinds, values, ttls):
        rendered = value.hex() if isinstance(value, bytes) else ",".join(v.hex() for v in value)
        lines.append("%s %s %s %d" % (key.hex(), kind.decode(), rendered, ttl != -1))
    lines.sort()
    digest = hashlib.sha256("\n".join(lines).encode()).hexdigest()
    return digest, sum(1 for ttl in ttls if ttl != -1), conn.call("DBSIZE")


def _loadavg() -> list[float]:
    return list(os.getloadavg())


class Servers:
    """Every server this run started, its servers.json, and the kill that ends each one."""

    def __init__(self, out: Path, workdir: Path) -> None:
        self.out = out
        self.workdir = workdir
        self.started: list[dict] = []
        # every process spawned, tracked from the Popen on, so a server that never printed its bind
        # line is still killed; procs maps only the ones that did to their ports
        self.spawned: list[subprocess.Popen] = []
        self.procs: dict[int, subprocess.Popen] = {}

    def start(self, role: str, replicaof: str | None = None) -> int:
        args = [sys.executable, str(REPO_ROOT / "server.py"), "--port", "0",
                "--snapshot-interval", "0", "--snapshot-path", str(self.workdir / ("%s.mrdb" % role)),
                "--log-level", "WARNING"]
        if replicaof is not None:
            args += ["--replicaof", replicaof]
        # cwd is the temporary directory, so even a default path could not land where the bench was run
        proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                cwd=self.workdir)
        self.spawned.append(proc)
        self.started.append({"role": role, "port": None, "pid": proc.pid})
        self._write()
        ready, _, _ = select.select([proc.stdout], [], [], BIND_LINE_SECONDS)
        line = proc.stdout.readline().decode() if ready else ""
        if not line.startswith("listening on "):
            raise BenchFailed("the %s server never printed its bind line" % role)
        port = int(line.strip().rsplit(":", 1)[1])
        self.started[-1]["port"] = port
        self.procs[port] = proc
        self._write()
        return port

    def _write(self) -> None:
        (self.out / "servers.json").write_text(json.dumps(self.started, indent=1) + "\n")

    def kill(self, port: int) -> None:
        self._end(self.procs.pop(port))

    def _end(self, proc: subprocess.Popen) -> None:
        if proc.poll() is None:
            proc.kill()
        # waited on, so no killed server is left a zombie for servers.json to point at
        proc.wait()
        proc.stdout.close()

    def kill_all(self) -> None:
        # every spawned process and not only the mapped ones: a start that failed before its bind
        # line was read left a live process with no port
        self.procs.clear()
        for proc in self.spawned:
            if not proc.stdout.closed:
                self._end(proc)


def wait_link_up(port: int, deadline_seconds: float) -> int:
    """Poll until master_link_status:up and return the perf_counter_ns of the poll that saw it."""
    deadline = time.monotonic() + deadline_seconds
    conn = Client("127.0.0.1", port)
    try:
        while time.monotonic() < deadline:
            if conn.replication().get("master_link_status") == "up":
                return time.perf_counter_ns()
            time.sleep(LINK_POLL_SECONDS)
    finally:
        conn.close()
    raise BenchFailed("the follower on port %d: its link did not come up within %s s"
                      % (port, deadline_seconds))


def _ranked(samples: list[int]) -> dict:
    return {"count": len(samples), "median": nearest_rank(samples, 50), "p99": nearest_rank(samples, 99)}


def measure_delay(leader: int, follower: int, samples: int, section: dict, floor: dict) -> None:
    # per sample: from the leader's +OK for a unique SET to the first follower GET that returns it.
    # Samples are appended to the capture's own section as they are taken, so a run that fails
    # midway still keeps every raw sample it got
    writer, reader = Client("127.0.0.1", leader), Client("127.0.0.1", follower)
    section.update({"unit": "ns", "loadavg_before": _loadavg(), "samples": []})
    try:
        for index in range(samples):
            key = "delay:%d" % index
            writer.call("SET", key, "v")
            acked = time.perf_counter_ns()
            deadline = acked + DELAY_SAMPLE_SECONDS * 1_000_000_000
            while reader.call("GET", key) is None:
                if time.perf_counter_ns() > deadline:
                    raise BenchFailed("sample %d never reached the follower" % index)
            section["samples"].append(time.perf_counter_ns() - acked)
        section["loadavg_after"] = _loadavg()
        section.update(_ranked(section["samples"]))
        # the same run's floor: a follower GET of a key it already holds, on the same connection, so
        # a reader can see how much of each delay sample is that one read round trip. Nothing is
        # subtracted from the delay samples; the two are reported side by side
        floor.update({"unit": "ns", "loadavg_before": _loadavg(), "samples": []})
        for _ in range(samples):
            started = time.perf_counter_ns()
            if reader.call("GET", "delay:0") is None:
                raise BenchFailed("the follower lost delay:0 during the read round-trip floor")
            floor["samples"].append(time.perf_counter_ns() - started)
        floor["loadavg_after"] = _loadavg()
        floor.update(_ranked(floor["samples"]))
    finally:
        writer.close()
        reader.close()


def load_keys(leader: int, count: int) -> None:
    conn = Client("127.0.0.1", leader)
    try:
        conn.call("FLUSHALL")
        for start in range(0, count, 1000):
            conn.pipeline([["SET", "catchup:%d" % i, "v" * 32] for i in range(start, min(count, start + 1000))])
    finally:
        conn.close()


def measure_catchup(servers: Servers, leader: int, follower_leader: str, keys: int,
                    deadline_seconds: float) -> tuple[dict, int]:
    # the headline figure runs from just before the follower's Popen to its slave_repl_offset
    # reaching the leader's master_repl_offset read before the relaunch, so it holds interpreter
    # start, bind, the full sync and the snapshot load. Link-up alone cannot start the clock: the
    # follower reports link up only once the snapshot is installed, with its offset already taken
    # from +FULLRESYNC, so link-up to offset is one INFO round trip at any key count. The two legs
    # stay as integer start_to_link_up_ns and link_up_to_caught_up_ns, so neither hides inside the other
    load_keys(leader, keys)
    old = next(port for port in servers.procs if port != leader)
    servers.kill(old)
    before = _loadavg()
    conn = Client("127.0.0.1", leader)
    try:
        target = int(conn.replication()["master_repl_offset"])
    finally:
        conn.close()
    started = time.perf_counter_ns()
    port = servers.start("follower1", follower_leader)
    linked = wait_link_up(port, deadline_seconds)
    deadline = time.monotonic() + deadline_seconds
    follower = Client("127.0.0.1", port)
    try:
        while int(follower.replication()["slave_repl_offset"]) < target:
            if time.monotonic() > deadline:
                raise BenchFailed("the follower on port %d: its offset did not reach %d within %s s"
                                  % (port, target, deadline_seconds))
            time.sleep(LINK_POLL_SECONDS)
        caught_up = time.perf_counter_ns()
    finally:
        follower.close()
    return ({"keys": keys, "seconds": (caught_up - started) / 1e9, "count": 1,
             "link_up_to_caught_up_ns": caught_up - linked, "start_to_link_up_ns": linked - started,
             "leader_offset_target": target, "loadavg_before": before,
             "loadavg_after": _loadavg()}, port)


def _bench_order(runs: int) -> list[int]:
    # alternating, so a slow stretch of the machine lands on every follower count and not on one
    order = []
    for run in range(runs):
        order += [0, 1, 2] if run % 2 == 0 else [2, 1, 0]
    return order


def _text(stream) -> str:
    # TimeoutExpired carries bytes, or None when nothing was read, even under text=True
    if isinstance(stream, bytes):
        return stream.decode(errors="replace")
    return stream or ""


def _benchmark_once(args: list[str]) -> tuple[str, str, dict, str | None]:
    """stdout, stderr, requests/s per test, and why the run failed (None when it did not)."""
    try:
        done = subprocess.run(args, capture_output=True, text=True, timeout=BENCH_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired as exc:
        return (_text(exc.stdout), _text(exc.stderr), {},
                "timed out after %d s" % BENCH_TIMEOUT_SECONDS)
    rps = {}
    for line in done.stdout.splitlines():
        fields = [field.strip('"') for field in line.split(",")]
        if fields and fields[0] in ("SET", "GET") and len(fields) > 1:
            rps[fields[0]] = float(fields[1])
    if done.returncode != 0:
        return done.stdout, done.stderr, rps, "exit status %d" % done.returncode
    missing = [test for test in ("SET", "GET") if test not in rps]
    if missing:
        return done.stdout, done.stderr, rps, "no %s row in the CSV output" % " or ".join(missing)
    return done.stdout, done.stderr, rps, None


def measure_throughput(servers: Servers, leader: int, follower_leader: str, counts: dict,
                       out: Path, link_deadline: float, section: dict) -> None:
    binary = shutil.which("redis-benchmark")
    if binary is None:
        section["not_run"] = NOT_RUN
        return
    section["redis_benchmark"] = subprocess.run([binary, "--version"], capture_output=True,
                                                text=True, timeout=10).stdout.strip()
    runs = section["runs"] = []
    followers = [port for port in servers.procs if port != leader]
    for number, wanted in enumerate(_bench_order(counts["bench_runs"])):
        while len(followers) > wanted:
            servers.kill(followers.pop())
        while len(followers) < wanted:
            port = servers.start("follower%d" % (len(followers) + 1), follower_leader)
            wait_link_up(port, link_deadline)
            followers.append(port)
        for pipeline in counts["bench_pipelines"]:
            args = [binary, "-h", "127.0.0.1", "-p", str(leader), "-n", str(counts["bench_requests"]),
                    "-c", str(BENCH_CLIENTS), "-P", str(pipeline), "-t", "set,get", "--csv"]
            before = _loadavg()
            stdout, stderr, rps, failure = _benchmark_once(args)
            name = "redis-benchmark-%02d-f%d-P%d.txt" % (number, wanted, pipeline)
            (out / name).write_text(stdout + stderr)
            # a failed run stays in the list with its reason and stderr: it counts toward the run
            # count and the summary names it, so a figure never comes from fewer runs than it says
            runs.append({"run": number, "followers": wanted, "pipeline": pipeline,
                         "status": "failed" if failure else "ok", "reason": failure,
                         "stderr": stderr, "rps": {} if failure else rps, "args": args[1:],
                         "stdout_file": name, "loadavg_before": before, "loadavg_after": _loadavg()})
            section["run_count"] = len(runs)


def _definitions(counts: dict) -> dict:
    # what each figure is, written beside it, so a capture can be checked without this source
    return {
        "delay": {"start": "the leader's +OK reply to a unique SET has been read",
                  "stop": "the first follower GET of that key returns its value",
                  "clock": "time.perf_counter_ns", "poll_interval": "none: GETs are sent back to back",
                  "sample_count": counts["delay_samples"]},
        "read_round_trip_floor": {"start": "a follower GET of a key it already holds is sent",
                                  "stop": "its reply has been read",
                                  "clock": "time.perf_counter_ns", "poll_interval": "none",
                                  "sample_count": counts["delay_samples"]},
        "catchup": {"start": "just before the follower's Popen; the figure includes interpreter start, "
                             "bind, the full sync and the snapshot load",
                    "stop": "the first INFO poll whose slave_repl_offset is at or above the leader's "
                            "master_repl_offset read before the relaunch",
                    "clock": "time.perf_counter_ns", "poll_interval_seconds": LINK_POLL_SECONDS,
                    "sample_count": 1,
                    "start_to_link_up_ns": "from just before the follower's Popen to the first "
                                           "INFO poll that reads master_link_status:up, at the "
                                           "same poll interval",
                    "link_up_to_caught_up_ns": "from that first link-up poll to the stop poll"},
        "throughput": {"start": "redis-benchmark starts", "stop": "redis-benchmark exits",
                       "clock": "redis-benchmark's own, as its CSV prints requests/s",
                       "poll_interval": "none",
                       "sample_count": "one per run listed under throughput.runs"},
    }


def _summary(capture: dict) -> list[str]:
    lines = []
    # every figure printed as captured: a formatted figure could be rounded up, which none here may be
    for name, label in (("delay", "replication delay, leader +OK to first follower GET hit"),
                        ("read_round_trip_floor", "follower GET round trip on an existing key")):
        section = capture.get(name, {})
        if "median" in section:
            lines.append("%s: median %d ns, p99 %d ns (n=%d)"
                         % (label, section["median"], section["p99"], section["count"]))
    for entry in capture.get("catchup", []):
        lines.append("catch-up after a follower restart, relaunch to the leader's offset at %d keys: "
                     "%s s (n=%d); start to link-up %d ns, link-up to offset %d ns"
                     % (entry["keys"], entry["seconds"], entry["count"],
                        entry["start_to_link_up_ns"], entry["link_up_to_caught_up_ns"]))
    throughput = capture.get("throughput", {})
    if "not_run" in throughput:
        lines.append("throughput: " + throughput["not_run"])
    groups: dict[tuple, list[dict]] = {}
    for run in throughput.get("runs", []):
        groups.setdefault((run["followers"], run["pipeline"]), []).append(run)
    for (followers, pipeline), runs in sorted(groups.items()):
        ok = [run for run in runs if run["status"] == "ok"]
        tally = "%d of %d runs succeeded" % (len(ok), len(runs))
        for run in runs:
            if run["status"] != "ok":
                lines.append("throughput -P %d with %d followers: run %d failed: %s"
                             % (pipeline, followers, run["run"], run["reason"]))
        for test in ("GET", "SET"):
            values = [run["rps"][test] for run in ok]
            if values:
                # the values redis-benchmark printed, unformatted, so no figure here is rounded up
                lines.append("throughput %s -P %d with %d followers: %s to %s requests/s (n=%d; %s)"
                             % (test, pipeline, followers, min(values), max(values), len(values), tally))
        if not ok:
            lines.append("throughput -P %d with %d followers: no figure (%s)" % (pipeline, followers, tally))
    return lines


def _write_capture(out: Path, capture: dict) -> None:
    capture["summary"] = _summary(capture)
    (out / "capture.json").write_text(json.dumps(capture, indent=1) + "\n")


def run(args) -> int:
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    counts = QUICK if args.quick else FULL
    # complete stays false until the last measurement returns, so a capture written on the way out of
    # a failure is marked partial and still holds every raw sample already taken
    capture = {"host": list(os.uname()), "python": sys.version, "platform": platform.platform(),
               "quick": args.quick, "counts": counts, "complete": False,
               "definitions": _definitions(counts)}
    try:
        with tempfile.TemporaryDirectory(prefix="replication-bench-") as workdir:
            servers = Servers(out, Path(workdir))
            try:
                leader = servers.start("leader")
                follower_leader = args.follower_leader or "127.0.0.1:%d" % leader
                follower = servers.start("follower1", follower_leader)
                wait_link_up(follower, args.link_deadline)
                capture["delay"], capture["read_round_trip_floor"] = {}, {}
                measure_delay(leader, follower, counts["delay_samples"], capture["delay"],
                              capture["read_round_trip_floor"])
                capture["catchup"] = []
                for keys in counts["catchup_keys"]:
                    entry, follower = measure_catchup(
                        servers, leader, follower_leader, keys, args.link_deadline)
                    capture["catchup"].append(entry)
                capture["throughput"] = {}
                measure_throughput(servers, leader, follower_leader, counts, out,
                                   args.link_deadline, capture["throughput"])
                capture["complete"] = True
            finally:
                servers.kill_all()
    except BenchFailed as exc:
        capture["failure"] = str(exc)
        print("replication bench failed: %s" % exc, file=sys.stderr)
        return 1
    finally:
        _write_capture(out, capture)
    print("\n".join(capture["summary"]))
    print("capture written to %s" % (out / "capture.json"))
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--out", required=True, help="the capture directory")
    parser.add_argument("--quick", action="store_true",
                        help="small counts that finish in seconds, for the tests")
    parser.add_argument("--link-deadline", type=float, default=30, metavar="SECONDS",
                        help="how long a follower's link may take to come up, and a relaunched "
                             "follower's offset to reach the leader's; the default is 30")
    parser.add_argument("--follower-leader", metavar="HOST:PORT",
                        help="followers replicate from this address instead of the bench's own "
                             "leader; it exists for the test of the failure path")
    args = parser.parse_args(argv)
    # SIGTERM runs the finally that kills every server, where the default disposition would orphan them
    signal.signal(signal.SIGTERM, lambda signum, frame: sys.exit(1))
    return run(args)


if __name__ == "__main__":
    sys.exit(main())
