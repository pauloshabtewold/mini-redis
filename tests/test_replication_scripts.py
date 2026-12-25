"""The replication proof and measurement scripts, checked without Docker and without long runs.

scripts/replication_bench.py is imported by path only for nearest_rank, and is otherwise
run as a subprocess with subprocess.run under a 60 s timeout, so this module starts no
server itself: every server belongs to the bench, and the bench's own servers.json is what
proves it stopped them. The live Docker run is never started here; its compose file is read
as text, its script is syntax-checked with sh -n, and the one path that needs no daemon,
docker missing from PATH, is run for real.
"""

import importlib.util
import json
import os
import pathlib
import platform
import re
import socket
import subprocess
import sys
import time

import pytest

from tests.conftest import free_port

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
BENCH = REPO_ROOT / "scripts" / "replication_bench.py"
LIVE_RUN = REPO_ROOT / "scripts" / "replication-live-run.sh"
COMPOSE = REPO_ROOT / "docker-compose.replication.yml"
NOT_RUN = "not run: redis-benchmark not on PATH"
QUICK_DELAY_SAMPLES = 200
QUICK_CATCHUP_KEYS = 1000
SYSTEM_BIN_DIRS = ("/usr/bin", "/bin", "/usr/sbin", "/sbin")


def _bin_without(directory, *missing):
    """A PATH directory of symlinks to the system tools, leaving out `missing`.

    Homebrew's and /usr/local's directories are left out whole, since that is where docker
    and redis-benchmark live on a developer machine, and the names are excluded by name as
    well in case a system directory carries one.
    """
    directory.mkdir()
    for source in SYSTEM_BIN_DIRS:
        if not os.path.isdir(source):
            continue
        for name in os.listdir(source):
            target = directory / name
            # lexists, not exists: exists() follows the link, so a link made to a dangling system link
            # (/usr/bin/grub-ntldr-img on ubuntu-latest) reads as absent, and /bin, which is /usr/bin on a
            # merged-/usr system, then names it a second time and symlink_to raises FileExistsError
            if name in missing or os.path.lexists(target):
                continue
            target.symlink_to(os.path.join(source, name))
    for name in missing:
        # the precondition the scenario names, checked rather than assumed
        assert subprocess.run(["sh", "-c", "command -v %s" % name], env={"PATH": str(directory)},
                              capture_output=True, check=False).returncode != 0, "%s is still on the test PATH" % name
    return str(directory)


def _load_bench():
    spec = importlib.util.spec_from_file_location("replication_bench", BENCH)
    assert spec is not None and spec.loader is not None, "%s cannot be imported" % BENCH
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _walk(node, path=()):
    """Every (key path, value) pair in a parsed JSON document, the root included."""
    yield path, node
    if isinstance(node, dict):
        for key, value in node.items():
            yield from _walk(value, path + (str(key),))
    elif isinstance(node, list):
        for index, value in enumerate(node):
            yield from _walk(value, path + (str(index),))


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _capture_docs(out):
    docs = {}
    for path in sorted(out.rglob("*.json")):
        with open(path, encoding="utf-8") as fh:
            docs[path] = json.load(fh)
    return docs


def _sections(docs, pattern, outside=None):
    """Every JSON value whose own key matches `pattern`, the capture's sections by name.

    `outside` names ancestor keys a section may not sit under: load averages kept per
    measurement under a "load" key are not that measurement's samples.
    """
    found = []
    for doc in docs.values():
        for path, value in _walk(doc):
            if outside and any(re.search(outside, part, re.IGNORECASE) for part in path[:-1]):
                continue
            # a section nested inside one already found is part of it, not a second one
            if (path and re.search(pattern, path[-1], re.IGNORECASE)
                    and not any(value is outer or _contains(outer, value) for outer in found)):
                found.append(value)
    return found


def _contains(outer, inner):
    return any(value is inner for _path, value in _walk(outer))


def _capture_text(out):
    text = []
    for path in sorted(out.rglob("*")):
        if path.is_file():
            with open(path, encoding="utf-8", errors="replace") as fh:
                text.append(fh.read())
    return "\n".join(text)


def _listed_servers(out):
    servers_json = out / "servers.json"
    assert servers_json.is_file(), "the bench wrote no servers.json in %s" % out
    with open(servers_json, encoding="utf-8") as fh:
        doc = json.load(fh)
    servers = [value for _path, value in _walk(doc) if isinstance(value, dict) and "pid" in value]
    assert servers, "servers.json lists no server with a pid: %r" % (doc,)
    return servers


def _run_bench(cwd, out, *extra):
    env = dict(os.environ, PATH=_bin_without(cwd / "bin", "redis-benchmark"))
    started = time.monotonic()
    result = subprocess.run([sys.executable, str(BENCH), "--quick", "--out", str(out), *extra],
                            cwd=cwd, env=env, capture_output=True, text=True, timeout=60, check=False)
    return result, time.monotonic() - started


@pytest.fixture(scope="module")
def quick_run(tmp_path_factory):
    # one --quick run read by every test of its capture: the run is the expensive part, and
    # nothing a test reads from it is changed by another
    cwd = tmp_path_factory.mktemp("bench-cwd")
    out = cwd / "out"
    result, elapsed = _run_bench(cwd, out)
    return cwd, out, result, elapsed


@pytest.fixture(scope="module")
def bench():
    return _load_bench()


def _nearest_rank_median_and_p99(bench, samples, median, p99):
    assert bench.nearest_rank(samples, 50) == median
    assert bench.nearest_rank(samples, 99) == p99


def _nearest_rank_refuses_an_empty_list(bench):
    with pytest.raises(ValueError):
        bench.nearest_rank([], 50)


def _every_printed_figure_carries_its_sample_count(quick_run):
    _cwd, _out, result, _elapsed = quick_run
    assert result.returncode == 0, result.stdout + result.stderr
    figure_lines = [line for line in result.stdout.splitlines()
                    if re.search(r"median|p50|p99", line, re.IGNORECASE)]
    assert figure_lines, "the bench printed no median or p99 figure:\n%s" % result.stdout
    count = re.compile(r"\bn\s*=\s*(\d+)|\b(\d+)\s+(?:samples?|runs?)\b", re.IGNORECASE)
    for line in figure_lines:
        assert count.search(line), "figure printed without its sample count: %r" % line
    delay_counts = {int(a or b) for line in figure_lines if re.search("delay", line, re.IGNORECASE)
                    for a, b in count.findall(line)}
    assert QUICK_DELAY_SAMPLES in delay_counts, (
        "no delay figure carries its %d-sample count:\n%s" % (QUICK_DELAY_SAMPLES, result.stdout))


# M-003-S3-djzd: nearest rank is the sorted sample at 1-based rank ceil(p/100*n); one
# function for the scenario, each case its own parameter, and only the printed-figures case
# asks for the --quick run
@pytest.mark.parametrize("case", [
    "one-sample", "two-samples", "one-to-a-hundred", "ten-fives", "empty-list", "printed-figures",
])
def test_M_003_S3_djzd_nearest_rank_and_printed_sample_counts(request, case):
    rank_cases = {
        "one-sample": ([7], 7, 7),
        "two-samples": ([2, 1], 1, 2),
        "one-to-a-hundred": (list(range(100, 0, -1)), 50, 99),
        "ten-fives": ([5] * 10, 5, 5),
    }
    if case in rank_cases:
        _nearest_rank_median_and_p99(request.getfixturevalue("bench"), *rank_cases[case])
    elif case == "empty-list":
        _nearest_rank_refuses_an_empty_list(request.getfixturevalue("bench"))
    else:
        _every_printed_figure_carries_its_sample_count(request.getfixturevalue("quick_run"))


def test_M_003_S4_djzd_quick_run_without_redis_benchmark_writes_the_capture(quick_run):
    cwd, out, result, elapsed = quick_run
    assert result.returncode == 0, result.stdout + result.stderr
    assert elapsed < 30, "--quick took %.1f s" % elapsed
    docs = _capture_docs(out)
    assert docs, "the bench wrote no JSON capture in %s" % out

    # load averages recorded beside a section are three numbers of their own, not samples
    delay_lists = [value for section in _sections(docs, "delay", outside="load") for path, value in _walk(section)
                   if isinstance(value, list) and value and all(_is_number(v) for v in value)
                   and not any("load" in part.lower() for part in path)]
    assert [len(v) for v in delay_lists] == [QUICK_DELAY_SAMPLES], (
        "expected one delay sample list of %d, found lengths %r"
        % (QUICK_DELAY_SAMPLES, [len(v) for v in delay_lists]))
    assert all(v >= 0 for v in delay_lists[0])

    catchups = _sections(docs, "catch", outside="load")
    assert catchups, "the capture has no catch-up section"
    times = []
    for section in catchups:
        for path, value in _walk(section):
            keyed = any(part == str(QUICK_CATCHUP_KEYS) for part in path)
            if isinstance(value, dict) and value.get("keys") == QUICK_CATCHUP_KEYS:
                keyed = True
            if not keyed:
                continue
            for leaf_path, leaf in _walk(value):
                if (_is_number(leaf) and isinstance(leaf, float)
                        and not re.search("offset|keys|runs?$|load", "/".join(leaf_path), re.IGNORECASE)):
                    times.append(leaf)
            break
    assert len(times) == 1 and times[0] > 0, (
        "expected one %d-key catch-up time, found %r" % (QUICK_CATCHUP_KEYS, times))

    throughput = _sections(docs, "throughput")
    assert throughput, "the capture has no throughput section"
    assert NOT_RUN in json.dumps(throughput), "throughput section lacks %r" % NOT_RUN
    figures = [leaf for section in throughput for _path, leaf in _walk(section)
               if _is_number(leaf) and (isinstance(leaf, float) or leaf > 2)]
    assert figures == [], "throughput was not run and yet records figures %r" % figures

    assert not (cwd / "dump.mrdb").exists(), "the bench left dump.mrdb in its working directory"


def test_M_003_S2_djzd_capture_records_host_interpreter_load_and_run_count(quick_run):
    _cwd, out, result, _elapsed = quick_run
    assert result.returncode == 0, result.stdout + result.stderr
    text = _capture_text(out)
    hosts = {socket.gethostname(), platform.node(), os.uname().nodename}
    assert any(host and host in text for host in hosts), "the capture does not name the host"
    assert platform.python_version() in text, "the capture does not name the interpreter version"

    docs = _capture_docs(out)
    loads = [value for section in _sections(docs, "load") for _path, value in _walk(section)
             if isinstance(value, list) and len(value) == 3 and all(_is_number(v) for v in value)]
    # os.getloadavg() before and after each run: at least the one pair a --quick run makes
    assert len(loads) >= 2, "expected load averages before and after a run, found %r" % loads
    runs = [value for section in _sections(docs, r"runs?(_count)?$") for _path, value in _walk(section)
            if _is_number(value) and isinstance(value, int) and value >= 1]
    assert runs, "the capture records no run count"


def test_M_003_S5_djzd_follower_link_never_up_exits_1_naming_it_and_leaves_no_server(tmp_path):
    closed = free_port()
    out = tmp_path / "out"
    result, _elapsed = _run_bench(tmp_path, out, "--link-deadline", "2",
                                  "--follower-leader", "127.0.0.1:%d" % closed)
    assert result.returncode == 1, result.stdout + result.stderr
    servers = _listed_servers(out)
    followers = [s for s in servers if "follower" in str(s.get("role", ""))]
    assert followers, "servers.json lists no follower: %r" % servers
    message = result.stdout + result.stderr
    assert any(re.search(r"\b%d\b" % int(s["port"]), message) for s in followers), (
        "the failure does not name the follower port %r:\n%s" % ([s["port"] for s in followers], message))
    for server in servers:
        with pytest.raises(ProcessLookupError):
            os.kill(int(server["pid"]), 0)


# M-003-S1-djzd: the live run itself needs Docker and is not started here; this pins the
# compose file it brings up and that the script parses as POSIX sh
def test_M_003_S1_djzd_compose_file_and_live_run_script_are_well_formed():
    assert COMPOSE.is_file(), "%s is missing" % COMPOSE
    with open(COMPOSE, encoding="utf-8") as fh:
        text = fh.read()
    header = []
    for line in text.splitlines():
        if not line.startswith("#"):
            break
        header.append(line.lower())
    assert header, "the compose file opens with no header comment"
    assert "live run" in " ".join(header) and "deploy" in " ".join(header), header

    for service in ("leader", "follower1", "follower2"):
        assert re.search(r"(?m)^\s+%s:\s*$" % service, text), "no %s service" % service
    for port in (7001, 7002, 7003):
        assert re.search(r"127\.0\.0\.1:%d:\d+" % port, text), "port %d not published on 127.0.0.1" % port
    published = re.findall(r"""(?m)^\s*-\s*["']?([^"'\s]+:\d+)["']?\s*$""", text)
    assert all(p.startswith("127.0.0.1:") for p in published if re.fullmatch(r"[\d.:]+", p)), published
    assert len(re.findall(r"--replicaof\W+leader:6379", text)) == 2, "both followers replicate leader:6379"
    assert len(re.findall(r"--snapshot-path\W+/data/dump\.mrdb", text)) == 3
    for command in re.findall(r"(?m)^\s*command:(.*)$", text):
        assert command.strip() == "" or command.strip().startswith("["), (
            "command in shell form: %r" % command)

    assert LIVE_RUN.is_file(), "%s is missing" % LIVE_RUN
    syntax = subprocess.run(["sh", "-n", str(LIVE_RUN)], capture_output=True, text=True, check=False)
    assert syntax.returncode == 0, syntax.stderr


def test_M_003_S6_djzd_live_run_without_docker_prints_blocked_and_exits_2(tmp_path):
    env = dict(os.environ, PATH=_bin_without(tmp_path / "bin", "docker"),
               PROOF_DIR=str(tmp_path / "proof"))
    result = subprocess.run(["sh", str(LIVE_RUN)], cwd=REPO_ROOT, env=env,
                            capture_output=True, text=True, timeout=60, check=False)
    assert result.returncode == 2, result.stdout + result.stderr
    assert "blocked" in (result.stdout + result.stderr).lower()
