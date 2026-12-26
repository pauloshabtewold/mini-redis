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
from decimal import Decimal

from tests.test_docs_replication import (
    FIGURE,
    README,
    REPO_ROOT,
    RUN_COUNT,
    THROUGHPUT_UNITS,
    TIME_UNITS,
    figures_in,
    readme_links,
    readme_replication_section,
)

FRONT_PAGE = REPO_ROOT / "scripts" / "check-the-front-page.sh"
CAPTURES = pathlib.Path.home() / "code" / "cos" / "proofs" / "cli_10753-mini-redis-replication"
# the files the runs themselves print: the bench and live-run stdout, the bench's capture.json and
# each redis-benchmark reading. Named in, not skipped out, because the same directory also holds
# what sessions wrote about the runs (reports, decision sheets, row builders, case scripts) and
# those quote the docs' figures back; the *.published.* copies are redactions of these files.
RUN_OUTPUT = re.compile(
    r"(?:bench-\d{8}T\d{6}Z\.)?stdout\.txt|capture\.json"
    r"|replication-live-run-\d{8}T\d{6}Z\.txt|redis-benchmark-\d{2}-f\d+-P\d+\.txt")


def _capture_texts():
    """The text of every run-output file RUN_OUTPUT names, so a figure only a session-written file
    carries never counts as a recording."""
    assert CAPTURES.is_dir(), "no capture directory at %s" % CAPTURES
    texts = []
    for path in sorted(CAPTURES.rglob("*")):
        if path.is_file() and RUN_OUTPUT.fullmatch(path.name):
            with open(path, encoding="utf-8", errors="replace") as handle:
                texts.append(handle.read())
    assert texts, "the capture directory %s holds no run output at all" % CAPTURES
    return texts


def _exact(value, unit):
    """A figure as a unit-free exact quantity: seconds for a time, per second for a throughput.
    Decimal, not float, so 0.072752167 s and 72752167 ns are one quantity and nothing is rounded."""
    amount = Decimal(value.replace(",", ""))
    if unit in TIME_UNITS:
        return ("seconds", amount * Decimal(str(TIME_UNITS[unit])))
    assert unit in THROUGHPUT_UNITS, unit
    return ("per second", amount)


def _recorded_figures(texts):
    """Every value-with-unit figure the captures print, matched with the same pattern the docs'
    figures are read with, so a bare number (a port, a pid, a timestamp) is never a recording."""
    recorded = {_exact(m.group(1), m.group(2)) for text in texts for m in FIGURE.finditer(text)}
    assert recorded, "the captures under %s record no figure with a unit" % CAPTURES
    return recorded


def _recorded_counts(texts):
    """Every run or sample count the captures print as one ("3 runs", "n=10000")."""
    return {int((m.group(1) or m.group(2)).replace(",", ""))
            for text in texts for m in RUN_COUNT.finditer(text)}


def _traces(value, unit, recorded):
    """Whether a capture records exactly the published figure: same quantity, no rounding window,
    no guessed unit scale."""
    return _exact(value, unit) in recorded


def test_local_docs_front_page_check_exits_0():
    """Backs the front-page scenario: the published page passes check-the-front-page.sh."""
    # the suite and the sdist arms run this module's own suite, which would run this check again
    # from inside itself; the sdist arm's link check is taken by the build test below instead
    env = dict(os.environ, SKIP_SUITE="1", SKIP_SDIST="1")
    env.pop("CONTAINER", None)
    result = subprocess.run(["sh", str(FRONT_PAGE)], cwd=REPO_ROOT, env=env,
                            capture_output=True, text=True, timeout=110, check=False)
    assert result.returncode == 0, "check-the-front-page.sh exited %d:\n%s%s" % (
        result.returncode, result.stdout[-3000:], result.stderr[-1000:])
    assert "FRONT PAGE CLEAN" in result.stdout
    # and the page it passed on is the one with the Replication section
    assert readme_replication_section()


def test_local_docs_figures_trace_to_captures():
    """Backs the published-figures scenario: every replication figure and run count in README.md
    is a reading some kept capture holds."""
    section = readme_replication_section()
    figures = figures_in(section)
    assert figures, "the Replication section publishes no measured figure"
    texts = _capture_texts()
    recorded = _recorded_figures(texts)
    untraced = [(value, unit) for value, unit in figures if not _traces(value, unit, recorded)]
    assert not untraced, (
        "README.md publishes replication figures no capture under %s holds: %s"
        % (CAPTURES, untraced))
    counts = {int((m.group(1) or m.group(2)).replace(",", "")) for m in RUN_COUNT.finditer(section)}
    assert counts, "the Replication section publishes no run or sample count"
    missing = sorted(counts - _recorded_counts(texts))
    assert not missing, "run or sample counts no capture records: %s" % missing


def test_local_docs_built_sdist_carries_every_linked_file(tmp_path):
    """Backs the source-distribution scenario: a real build carries docs/REPLICATION.md and every
    file README.md links to."""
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


def test_local_docs_trace_rejects_invented_figures():
    """The trace is only worth something if it can fail: figures and run counts no capture
    records must not trace, while every figure and count README.md publishes today must."""
    texts = _capture_texts()
    recorded = _recorded_figures(texts)
    for value, unit in (("4.1", "s"), ("120.0", "s"), ("61000", "ns")):
        assert not _traces(value, unit, recorded), "invented figure %s %s traced" % (value, unit)
    counts = _recorded_counts(texts)
    assert 7 not in counts, "invented run count 7 traced"
    section = readme_replication_section()
    for value, unit in figures_in(section):
        assert _traces(value, unit, recorded), "published figure %s %s no longer traces" % (value, unit)
    published = {int((m.group(1) or m.group(2)).replace(",", "")) for m in RUN_COUNT.finditer(section)}
    assert published <= counts, "published run counts no longer trace: %s" % sorted(published - counts)
