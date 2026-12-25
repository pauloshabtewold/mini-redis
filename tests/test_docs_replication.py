"""The replication documentation, read as text: README.md, docs/REPLICATION.md, docs/MEASUREMENTS.md.

Everything here reads files that ship in the source distribution, so the module passes or fails
the same way in a checkout and in the unpacked sdist the CI package job runs it from. The checks
that need a git checkout, the network or the kept captures under ~/code/cos/proofs live in
tests/local_docs_replication_checks.py, which is run by path.
"""

import pathlib
import re

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
README = REPO_ROOT / "README.md"
REPLICATION_DOC = REPO_ROOT / "docs" / "REPLICATION.md"
MEASUREMENTS = REPO_ROOT / "docs" / "MEASUREMENTS.md"

# the phrases scripts/check-the-front-page.sh finds its blocks by: it takes the FIRST fenced block
# holding each one, so a new block carrying one would be run in place of the block it was meant for
FRONT_PAGE_ANCHORS = ("python3 -m venv", "$ redis-cli", "pytest", "python -m build", "docker build")

FENCE = re.compile(r"```(\w*)\n(.*?)```", re.DOTALL)
TIME_UNITS = {
    "ns": 1e-9, "µs": 1e-6, "μs": 1e-6, "us": 1e-6, "microseconds": 1e-6, "microsecond": 1e-6,
    "ms": 1e-3, "milliseconds": 1e-3, "millisecond": 1e-3, "s": 1.0, "seconds": 1.0, "second": 1.0,
}
THROUGHPUT_UNITS = ("requests per second", "requests/s", "req/s", "ops/s", "rps",
                    "commands per second", "per second")
_UNIT_ALTERNATION = "|".join(
    re.escape(u) for u in sorted(list(TIME_UNITS) + list(THROUGHPUT_UNITS), key=len, reverse=True))
FIGURE = re.compile(r"(?<![\w.-])(\d[\d,]*(?:\.\d+)?)\s*(" + _UNIT_ALTERNATION + r")(?![\w/])")
RUN_COUNT = re.compile(r"\b(\d[\d,]*)\s+(?:runs?|samples?)\b|\bn\s*=\s*(\d[\d,]*)", re.IGNORECASE)
HOST = re.compile(r"macOS|Linux|Darwin|Ubuntu|Apple M\d|arm64|x86_64|Intel|AMD", re.IGNORECASE)


def _read(path):
    assert path.exists(), "%s does not exist" % path.relative_to(REPO_ROOT)
    return path.read_text()


def _is_fence_marker(line):
    """True for a line opening or closing a fenced code block (``` or ~~~)."""
    return line.strip().startswith(("```", "~~~"))


def _section(text, heading_pattern, level=2):
    """The body under the first heading of `level` matching `heading_pattern`, up to the next
    heading of that level or higher; None when no heading matches."""
    marks = "#" * level
    lines = text.splitlines()
    start = None
    in_fence = False
    for i, line in enumerate(lines):
        if _is_fence_marker(line):
            in_fence = not in_fence
        m = None if in_fence else re.match(r"^(#{1,%d}) (.+)$" % level, line)
        if start is None:
            if m and m.group(1) == marks and re.search(heading_pattern, m.group(2), re.IGNORECASE):
                start = i + 1
        elif m:
            return "\n".join(lines[start:i])
    return None if start is None else "\n".join(lines[start:])


def _subsections(text, level=3):
    """(heading, body) for every heading of `level` in `text`."""
    out = []
    current = None
    body = []
    in_fence = False
    for line in text.splitlines():
        if _is_fence_marker(line):
            in_fence = not in_fence
        m = None if in_fence else re.match(r"^(#{1,%d}) (.+)$" % level, line)
        if m:
            if current is not None:
                out.append((current, "\n".join(body)))
            current = m.group(2) if len(m.group(1)) == level else None
            body = []
        elif current is not None:
            body.append(line)
    if current is not None:
        out.append((current, "\n".join(body)))
    return out


def _flat(text):
    """Lower-cased prose with markdown emphasis and code ticks dropped and whitespace collapsed."""
    text = text.replace("`", "").replace("**", "").replace("\u2011", "-")
    return " ".join(text.split()).lower()


def readme_replication_section():
    section = _section(_read(README), r"^Replication\b")
    assert section is not None, "README.md has no '## Replication' section"
    return section


def figures_in(prose):
    """Every (value, unit) measured figure in `prose`, fenced blocks and sentences naming a
    default left out, since a flag default is a setting rather than a measurement."""
    prose = FENCE.sub("", prose)
    found = []
    for sentence in re.split(r"(?<=[.;])\s+|\n\s*\n", prose):
        if "default" in sentence.lower():
            continue
        for m in FIGURE.finditer(sentence):
            found.append((m.group(1), m.group(2)))
    return found


def figure_blocks(prose):
    """The paragraphs and tables of `prose` that carry at least one figure."""
    prose = FENCE.sub("", prose)
    return [block for block in re.split(r"\n\s*\n", prose) if figures_in(block)]


def readme_links(text):
    links = []
    for target in re.findall(r"\]\(([^)]+)\)", text):
        if target.startswith(("#", "mailto:")) or "://" in target:
            continue
        links.append(target.split("#", 1)[0])
    return links


def _check_replication_blocks_carry_no_front_page_anchor():
    text = _read(README)
    section = readme_replication_section()
    blocks = [body for _lang, body in FENCE.findall(section)]
    assert blocks, "the Replication section publishes no fenced block (diagram, quickstart, transcript)"
    for body in blocks:
        for anchor in FRONT_PAGE_ANCHORS:
            assert anchor not in body, (
                "a Replication block carries the front-page anchor %r, which the check would "
                "pick up in place of the block it belongs to:\n%s" % (anchor, body))
    # and the block each anchor resolves to, the first in the page, is still outside the section
    section_start = text.index(section)
    section_end = section_start + len(section)
    for anchor in FRONT_PAGE_ANCHORS:
        for m in FENCE.finditer(text):
            if anchor in m.group(2):
                assert not section_start <= m.start() < section_end, (
                    "the first block holding %r is inside the Replication section" % anchor)
                break


def _check_replication_quickstart_starts_three_servers_with_replicaof():
    section = readme_replication_section()
    commands = [line for _lang, body in FENCE.findall(section) for line in body.splitlines()
                if "server.py" in line]
    assert len(commands) >= 3, "the replication quickstart does not hold three server commands"
    assert sum("--replicaof" in line for line in commands) >= 2, (
        "the replication quickstart does not start two followers with --replicaof")
    assert any("master_link_status" in body or "role:" in body
               for _lang, body in FENCE.findall(section)), (
        "the Replication section carries no INFO replication transcript")


def _check_readme_publishes_each_replication_figure_with_run_count_and_host():
    section = readme_replication_section()
    figures = figures_in(section)
    assert figures, "the Replication section publishes no measured figure"
    flat = _flat(FENCE.sub("", section))
    for kind, pattern in (("delay median", r"median"), ("delay p99", r"\bp99\b"),
                          ("catch-up time", r"catch[- ]up"),
                          ("throughput", r"throughput|per second|requests/s|ops/s")):
        assert re.search(pattern, flat), "the Replication section publishes no %s" % kind
    for block in figure_blocks(section):
        assert RUN_COUNT.search(block), (
            "a published replication figure carries no run or sample count:\n%s" % block)
        assert HOST.search(block), "a published replication figure names no host:\n%s" % block


def _check_measurements_has_a_method_entry_for_each_and_carries_no_figure():
    text = _read(MEASUREMENTS)
    entries = _subsections(text, level=3)
    published = {"%s %s" % (value, unit) for value, unit in figures_in(readme_replication_section())}
    for kind, pattern in (("replication delay", r"replication delay|\bdelay\b"),
                          ("catch-up time", r"catch[- ]up"),
                          ("throughput with followers", r"throughput")):
        matching = [(heading, body) for heading, body in entries
                    if re.search(pattern, heading, re.IGNORECASE)]
        assert matching, "docs/MEASUREMENTS.md has no method entry for %s" % kind
        heading, body = matching[0]
        flat = _flat(body)
        assert "replication_bench.py" in flat, "%r does not say what to run" % heading
        assert "band" in flat and re.search(r"\bruns?\b", flat), (
            "%r does not name its kind of claim as a band of runs" % heading)
        assert "load average" in flat, "%r does not name the load average" % heading
        assert "platform" in flat or "host" in flat, "%r does not name the platform" % heading
        assert "cli_10753-mini-redis-replication" in flat or "captures" in flat, (
            "%r does not say where the captures are kept" % heading)
        squeezed = " ".join(body.split())
        for figure in published:
            assert figure not in squeezed, (
                "%r restates the published figure %r, which has one home in README.md"
                % (heading, figure))


# M-004-S1-djzd
def test_M_004_S1_djzd_replication_blocks_leave_the_front_page_anchors_alone():
    # the front-page script's own run needs a git clone and is in tests/local_docs_replication_checks.py
    _check_replication_blocks_carry_no_front_page_anchor()
    _check_replication_quickstart_starts_three_servers_with_replicaof()


# M-004-S2-djzd
def test_M_004_S2_djzd_readme_figures_carry_counts_and_host_and_measurements_carries_none():
    # the trace of each figure to a kept capture is in tests/local_docs_replication_checks.py
    _check_readme_publishes_each_replication_figure_with_run_count_and_host()
    _check_measurements_has_a_method_entry_for_each_and_carries_no_figure()


# M-004-S3-djzd
def test_M_004_S3_djzd_readme_links_replication_doc_and_every_linked_file_is_present():
    # run from the unpacked source distribution, presence here is presence in the tarball
    links = readme_links(_read(README))
    assert "docs/REPLICATION.md" in links, "README.md does not link to docs/REPLICATION.md"
    missing = sorted({t for t in links if not (REPO_ROOT / t).exists()})
    assert not missing, "README.md links to files this tree does not carry: %s" % missing


# M-004-S3-djzd
def test_M_004_S3_djzd_manifest_includes_replication_doc():
    lines = [line.split("#", 1)[0].split() for line in _read(REPO_ROOT / "MANIFEST.in").splitlines()]
    assert ["include", "docs/REPLICATION.md"] in lines, (
        "MANIFEST.in does not include docs/REPLICATION.md beside the other two docs")


# M-004-S4-djzd
def test_M_004_S4_djzd_readme_limits_names_every_replication_limit_and_both_crash_losses():
    limits = _section(_read(README), r"^Limits\b")
    assert limits is not None, "README.md has no '## Limits' section"
    rows = {row.split("|")[1].strip().strip("`"): row for row in limits.splitlines()
            if row.startswith("| `--")}
    assert "--follower-buffer-limit" in rows, "the Limits table has no --follower-buffer-limit row"
    assert "256 MiB" in rows["--follower-buffer-limit"], "--follower-buffer-limit's row lacks 256 MiB"
    assert "--replicaof" in rows, "the Limits table has no --replicaof row"
    flat = _flat(limits)
    negation = r"\b(?:no|not|nor|never|without|nothing)\b[^.]{0,80}"
    for what, pattern in (
            ("no automatic failover", negation + r"automatic failover"),
            ("no leader election", negation + r"election"),
            ("no clustering", negation + r"cluster"),
            ("no partial resync", negation + r"partial resync"),
            ("unauthenticated sync", r"unauthenticated|" + negation + r"authenticat"),
            ("acknowledged writes lost from follower buffers", r"acknowledged[^.]*follower buffers?"),
            ("acknowledged writes lost in flight", r"in flight"),
            ("writes since the leader's last snapshot", r"since (?:its|the leader's|the) last snapshot"),
            ("every follower loses them on its full resync", r"every follower[^.]*full[- ]resync"),
            ("a clean SIGTERM stop saves first", r"sigterm")):
        assert re.search(pattern, flat), "README Limits does not state %s" % what


# M-004-S4-djzd
def test_M_004_S4_djzd_replication_doc_states_both_crash_losses_and_the_sigterm_save():
    flat = _flat(_read(REPLICATION_DOC))
    for what, pattern in (
            ("acknowledged writes lost from follower buffers", r"acknowledged[^.]*follower buffers?"),
            ("acknowledged writes lost in flight", r"in flight"),
            ("the offset that shows it", r"master_repl_offset"),
            ("writes since the leader's last snapshot", r"since (?:its|the leader's|that|the) (?:last )?snapshot"),
            ("the 60 s default", r"60 s\b[^.]*default|default[^.]*60 s\b"),
            ("the flag that sets it", r"--snapshot-interval"),
            ("every follower loses them on its full resync", r"every follower[^.]*full[- ]resyncs?"),
            ("a clean SIGTERM stop saves first", r"sigterm[^.]*saves?|saves?[^.]*sigterm"),
            ("no automatic failover", r"\bno\b[^.]{0,80}failover")):
        assert re.search(pattern, flat), "docs/REPLICATION.md does not state %s" % what


def test_section_helpers_ignore_headings_inside_code_fences():
    text = "\n".join([
        "# Title",
        "## Real",
        "intro",
        "```sh",
        "## Fake",
        "### Fake sub",
        "```",
        "### Real sub",
        "after",
        "## Next",
        "tail",
    ])
    real = _section(text, r"^Real$")
    assert real is not None
    assert "## Fake" in real and "### Fake sub" in real
    assert "after" in real and "tail" not in real
    assert _section(text, r"^Fake$") is None
    subs = _subsections(real)
    headings = [heading for heading, _ in subs]
    assert "Fake sub" not in headings
    assert headings == ["Real sub"]
    assert subs[0][1] == "after"
