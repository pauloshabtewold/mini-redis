"""The replication documentation checks that need a git checkout, the network or the kept captures.

Not collected by the default run, because the name does not match test_*.py: each check here
needs something a CI runner or the unpacked source distribution does not have, a clone-able
repository for scripts/check-the-front-page.sh, pip for a build backend, or the captures kept
under ~/code/cos/proofs/cli_10753-mini-redis-replication/. Run it by path from a checkout:

    .venv/bin/python -m pytest -q tests/local_docs_replication_checks.py
"""

import os
import pathlib
import re
import subprocess
import sys
import tarfile

from tests.test_docs_replication import (
    README,
    REPO_ROOT,
    RUN_COUNT,
    THROUGHPUT_UNITS,
    TIME_UNITS,
    check_measurements_has_a_method_entry_for_each_and_carries_no_figure,
    check_readme_publishes_each_replication_figure_with_run_count_and_host,
    check_replication_blocks_carry_no_front_page_anchor,
    check_replication_quickstart_starts_three_servers_with_replicaof,
    figures_in,
    readme_links,
    readme_replication_section,
)

FRONT_PAGE = REPO_ROOT / "scripts" / "check-the-front-page.sh"
CAPTURES = pathlib.Path.home() / "code" / "cos" / "proofs" / "cli_10753-mini-redis-replication"
NUMBER = re.compile(r"-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?")
# a capture's raw reading may be in seconds, milliseconds, microseconds or nanoseconds
CAPTURE_TIME_SCALES = (1.0, 1e-3, 1e-6, 1e-9)


def _capture_numbers():
    assert CAPTURES.is_dir(), "no capture directory at %s" % CAPTURES
    numbers = []
    for path in sorted(CAPTURES.rglob("*")):
        if path.is_file():
            with open(path, encoding="utf-8", errors="replace") as handle:
                numbers.extend(float(token) for token in NUMBER.findall(handle.read()))
    assert numbers, "the capture directory %s holds no reading at all" % CAPTURES
    return numbers


def _traces(value, unit, numbers):
    """Whether some capture reading, rounded to the published precision in the published unit,
    is the published figure."""
    decimals = len(value.split(".", 1)[1]) if "." in value else 0
    published = float(value.replace(",", ""))
    half = 0.5 * 10 ** -decimals
    if unit in TIME_UNITS:
        to_seconds = TIME_UNITS[unit]
        low, high = (published - half) * to_seconds, (published + half) * to_seconds
        return any(low <= n * scale <= high for n in numbers for scale in CAPTURE_TIME_SCALES)
    assert unit in THROUGHPUT_UNITS, unit
    return any(published - half <= n <= published + half for n in numbers)


# M-004-S1-djzd
def test_M_004_S1_djzd_check_the_front_page_exits_0():
    # the suite and the sdist arms run this module's own suite, which would run this check again
    # from inside itself; the sdist arm's link check is taken by the S3 build test below instead
    env = dict(os.environ, SKIP_SUITE="1", SKIP_SDIST="1")
    env.pop("CONTAINER", None)
    result = subprocess.run(["sh", str(FRONT_PAGE)], cwd=REPO_ROOT, env=env,
                            capture_output=True, text=True, timeout=110, check=False)
    assert result.returncode == 0, "check-the-front-page.sh exited %d:\n%s%s" % (
        result.returncode, result.stdout[-3000:], result.stderr[-1000:])
    assert "FRONT PAGE CLEAN" in result.stdout
    # and the page it passed on is the one with the Replication section
    assert readme_replication_section()
    check_replication_blocks_carry_no_front_page_anchor()
    check_replication_quickstart_starts_three_servers_with_replicaof()


# M-004-S2-djzd
def test_M_004_S2_djzd_every_readme_replication_figure_traces_to_a_kept_capture():
    check_readme_publishes_each_replication_figure_with_run_count_and_host()
    check_measurements_has_a_method_entry_for_each_and_carries_no_figure()
    section = readme_replication_section()
    figures = figures_in(section)
    assert figures, "the Replication section publishes no measured figure"
    numbers = _capture_numbers()
    untraced = [(value, unit) for value, unit in figures if not _traces(value, unit, numbers)]
    assert not untraced, (
        "README.md publishes replication figures no capture under %s holds: %s"
        % (CAPTURES, untraced))
    counts = {int((m.group(1) or m.group(2)).replace(",", "")) for m in RUN_COUNT.finditer(section)}
    assert counts, "the Replication section publishes no run or sample count"
    missing = sorted(c for c in counts if float(c) not in numbers)
    assert not missing, "run or sample counts no capture records: %s" % missing


# M-004-S3-djzd
def test_M_004_S3_djzd_built_sdist_contains_replication_doc_and_every_linked_file(tmp_path):
    venv = tmp_path / "buildvenv"
    subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True, timeout=60)
    python = venv / "bin" / "python"
    subprocess.run([str(python), "-m", "pip", "install", "-q", "build"], check=True,
                   capture_output=True, timeout=60)
    dist = tmp_path / "dist"
    built = subprocess.run([str(python), "-m", "build", "--sdist", "--outdir", str(dist), str(REPO_ROOT)],
                           capture_output=True, text=True, timeout=90, check=False)
    assert built.returncode == 0, built.stdout[-2000:] + built.stderr[-2000:]
    tarballs = sorted(dist.glob("*.tar.gz"))
    assert len(tarballs) == 1, tarballs
    with tarfile.open(tarballs[0]) as archive:
        members = {name.split("/", 1)[1] for name in archive.getnames() if "/" in name}
    assert "docs/REPLICATION.md" in members, "the sdist does not carry docs/REPLICATION.md"
    links = readme_links(README.read_text())
    missing = sorted({t for t in links if t.rstrip("/") not in members})
    assert not missing, "the sdist is missing files README.md links to: %s" % missing
