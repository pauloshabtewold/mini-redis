"""The release-hygiene checks for SECURITY.md and .github/workflows/ci.yml.

Not collected by the default run, because the name does not match test_*.py: neither SECURITY.md
nor .github/ ships in the source distribution whose own suite the package job runs, and the
remaining checks need zizmor, actionlint, gh, git with the network, and the solatis release scan.
Run it by path from a checkout:

    .venv/bin/python -m pytest -q tests/local_release_hygiene_checks.py

MINI_REDIS_SOLATIS_SCRIPTS names the directory the release scan runs from and
MINI_REDIS_SOLATIS_STATE_DIR the planner state directory whose ledger.md the S5 check reads.
Neither has a default, and a check that needs one fails naming the variable when it is unset.
"""

import functools
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
SECURITY_MD = REPO_ROOT / "SECURITY.md"
CI_YML = REPO_ROOT / ".github" / "workflows" / "ci.yml"
CI_YML_REL = ".github/workflows/ci.yml"
# the last commit before M-005, whose ci.yml every line not named in the M-005 change must match
BASE_COMMIT = "caaa742"
# read when a check needs them, so the checks of SECURITY.md and ci.yml alone run with neither set
SCRIPTS_ENV = "MINI_REDIS_SOLATIS_SCRIPTS"
STATE_DIR_ENV = "MINI_REDIS_SOLATIS_STATE_DIR"

# the checks AC5 names: none of them may carry a blocking finding at the release scan
NO_BLOCKING_CHECKS = (
    "secrets", "signing-files", "patterns", "osv", "osv-licenses", "actions-lite",
    "dockerfile-lite", "zizmor", "actionlint", "bandit", "public-sanitizer",
)
# the external binary each tool-backed check runs; a check whose binary is absent is unverified
CHECK_TOOLS = {
    "secrets": "gitleaks",
    "osv": "osv-scanner",
    "osv-licenses": "osv-scanner",
    "zizmor": "zizmor",
    "actionlint": "actionlint",
    "bandit": "bandit",
}
SHA_PIN = re.compile(r"^\s*-?\s*uses:\s*(?P<action>[\w.-]+/[\w.-]+)@(?P<sha>[0-9a-f]{40})"
                     r"\s+#\s*(?P<tag>v[\w.-]+)\s*$")
USES = re.compile(r"^\s*-?\s*uses:\s*(?P<ref>\S+)")
EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
PROMISED_TIME = re.compile(
    r"\bwithin\s+\d+\s*(?:business\s+|working\s+)?(?:hours?|days?|weeks?|months?)\b",
    re.IGNORECASE)


def _required_dir(name):
    value = os.environ.get(name, "")
    if not value:
        pytest.fail("%s is not set: it names a directory this check needs and has no default" % name)
    return pathlib.Path(value)


def _read(path):
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def _run(argv, cwd=REPO_ROOT, timeout=60):
    return subprocess.run(argv, cwd=cwd, capture_output=True, text=True, timeout=timeout,
                          check=False)


def _security_text():
    assert SECURITY_MD.is_file(), "no SECURITY.md at the repository root %s" % REPO_ROOT
    return _read(SECURITY_MD)


@functools.lru_cache(maxsize=1)
def _release_scan():
    """Run the release scan once per session; returns (exit code, stdout+stderr, tier results)."""
    scripts = _required_dir(SCRIPTS_ENV)
    assert scripts.is_dir(), "no solatis scripts directory at %s (%s)" % (scripts, SCRIPTS_ENV)
    state = tempfile.mkdtemp(prefix="m005-release-scan-")
    result = subprocess.run(
        [sys.executable, "-m", "skills.planner.shared.security", "scan", "--point", "release",
         "--state-dir", state, "--repo", str(REPO_ROOT)],
        cwd=scripts, capture_output=True, text=True, timeout=600, check=False)
    results_path = pathlib.Path(state) / "tier-results.json"
    assert results_path.is_file(), "the release scan wrote no tier-results.json:\n%s%s" % (
        result.stdout[-3000:], result.stderr[-2000:])
    with open(results_path, encoding="utf-8") as handle:
        tiers = json.load(handle)
    shutil.rmtree(state, ignore_errors=True)
    return result.returncode, result.stdout + result.stderr, tiers["security"]


def _blocking_lines(output):
    return [line for line in output.splitlines() if line.startswith("SECURITY BLOCKING ")]


def _owner_repo():
    url = _run(["git", "remote", "get-url", "origin"]).stdout.strip()
    match = re.search(r"github\.com[:/](?P<owner>[^/]+)/(?P<repo>[^/]+?)(?:\.git)?$", url)
    assert match is not None, "origin is not a GitHub remote: %r" % url
    return match.group("owner"), match.group("repo")


def _uses_lines(text):
    return [line for line in text.splitlines() if USES.match(line)]


def _strip_m005_changes(text):
    """The ci.yml text with exactly the M-005 additions taken out and each pin turned back into
    its @tag form, so what is left can be compared line for line with the file before M-005."""
    lines = text.splitlines()
    kept = []
    index = 0
    while index < len(lines):
        line = lines[index]
        if line.startswith("permissions:"):
            # a comment written directly above the new block belongs to it
            while kept and kept[-1].startswith("#"):
                kept.pop()
            index += 1
            while index < len(lines) and lines[index].startswith((" ", "\t")):
                index += 1
            if kept and kept[-1] == "" and index < len(lines) and lines[index] == "":
                index += 1
            continue
        if line.strip() == "persist-credentials: false":
            indent = len(line) - len(line.lstrip())
            while kept and kept[-1].strip().startswith("#") and \
                    len(kept[-1]) - len(kept[-1].lstrip()) == indent:
                kept.pop()
            # a `with:` that holds nothing else was added for this key alone
            if kept and kept[-1].strip() == "with:":
                following = lines[index + 1] if index + 1 < len(lines) else ""
                following_indent = len(following) - len(following.lstrip())
                if not following.strip() or following_indent < indent:
                    kept.pop()
            index += 1
            continue
        pin = SHA_PIN.match(line)
        if pin is not None:
            line = line[:pin.start("action")] + "%s@%s" % (pin.group("action"), pin.group("tag"))
        kept.append(line)
        index += 1
    return kept


def _checkout_steps(text):
    """Each actions/checkout step as the list of lines from its `uses:` to the next step."""
    lines = text.splitlines()
    steps = []
    for start, line in enumerate(lines):
        match = USES.match(line)
        if match is None or not match.group("ref").startswith("actions/checkout@"):
            continue
        step_indent = len(line) - len(line.lstrip(" -"))
        block = [line]
        for following in lines[start + 1:]:
            stripped = following.lstrip()
            indent = len(following) - len(stripped)
            if stripped and (stripped.startswith("- ") or indent < step_indent):
                break
            block.append(following)
        steps.append(block)
    return steps


def _s1_security_md_names_version_and_private_reporting_path():
    text = _security_text()
    lowered = text.lower()
    assert "0.1.0" in text, "SECURITY.md does not name the supported version 0.1.0"
    assert re.search(r'^version\s*=\s*"0\.1\.0"\s*$', _read(REPO_ROOT / "pyproject.toml"),
                     re.MULTILINE), "pyproject.toml no longer states version 0.1.0"
    assert re.search(r"\bmain\b", text), "SECURITY.md does not list main as supported"
    assert "private vulnerability reporting" in lowered, (
        "SECURITY.md does not name GitHub private vulnerability reporting")
    assert "security tab" in lowered, "SECURITY.md does not say where the Security tab is"
    assert "security contact request" in lowered, (
        "SECURITY.md does not give the fallback issue title 'Security contact request'")
    assert "replication" in lowered and "unauthenticated" in lowered, (
        "SECURITY.md's scope does not name the unauthenticated replication sync path")
    assert "loopback" in lowered or "trusted network" in lowered, (
        "SECURITY.md's scope does not say the sync path is meant for loopback or a trusted network")
    assert EMAIL.search(text) is None, "SECURITY.md carries an email address: %s" % (
        EMAIL.search(text))
    assert PROMISED_TIME.search(text) is None, "SECURITY.md promises a response time: %r" % (
        PROMISED_TIME.findall(text))


def _s1_release_scan_reports_no_no_security_md_finding():
    _security_text()
    _, output, tiers = _release_scan()
    hits = [line for line in output.splitlines() if "no-security-md" in line]
    assert not hits, "the release scan still reports no-security-md:\n%s" % "\n".join(hits)
    assert not [f for f in tiers["findings"] if f["rule"] == "no-security-md"]


def _s2_ci_yml_sets_read_permissions_and_drops_checkout_credentials():
    text = _read(CI_YML)
    block = re.search(r"^permissions:[ \t]*\n((?:[ \t]+.*\n?)+)", text, re.MULTILINE)
    assert block is not None, "ci.yml has no top-level permissions block"
    entries = [line.strip() for line in block.group(1).splitlines() if line.strip()]
    assert entries == ["contents: read"], "the top-level permissions block is %r" % entries
    steps = _checkout_steps(text)
    assert len(steps) == 3, "expected three actions/checkout steps, found %d" % len(steps)
    for step in steps:
        keys = [line.strip() for line in step[1:]]
        assert "with:" in keys and "persist-credentials: false" in keys, (
            "a checkout step does not set persist-credentials: false:\n%s" % "\n".join(step))
    assert ["fetch-depth: 0" in [line.strip() for line in step] for step in steps] \
        == [False, False, True], "only the front-page checkout keeps fetch-depth: 0"


def _s2_every_other_ci_yml_line_is_byte_identical():
    before = _run(["git", "show", "%s:%s" % (BASE_COMMIT, CI_YML_REL)])
    assert before.returncode == 0, before.stderr
    after = _strip_m005_changes(_read(CI_YML))
    assert after != _read(CI_YML).splitlines(), "ci.yml carries none of the M-005 changes"
    assert after == before.stdout.splitlines(), (
        "ci.yml changed beyond the permissions block, persist-credentials and the pins")


def _s2_zizmor_offline_reports_zero_findings():
    assert shutil.which("zizmor"), "zizmor is not installed"
    result = _run(["zizmor", "--offline", "--format", "json", CI_YML_REL], timeout=110)
    findings = json.loads(result.stdout or "[]")
    assert findings == [], "zizmor reports %d findings: %r" % (
        len(findings), sorted({f.get("ident") for f in findings}))
    assert result.returncode == 0, result.stderr[-2000:]


def _s2_actionlint_exits_0():
    assert shutil.which("actionlint"), "actionlint is not installed"
    result = _run(["actionlint", CI_YML_REL], timeout=110)
    assert result.returncode == 0, "actionlint exited %d:\n%s%s" % (
        result.returncode, result.stdout[-3000:], result.stderr[-1000:])
    # and it passed on the hardened file, not the one before M-005
    assert "permissions:" in _read(CI_YML)


def _s2_branch_ci_run_passes_every_job():
    changed = _run(["git", "log", "--format=%H", "%s..HEAD" % BASE_COMMIT, "--", CI_YML_REL])
    assert changed.returncode == 0, changed.stderr
    ci_commits = changed.stdout.split()
    assert ci_commits, "no commit after %s changes %s" % (BASE_COMMIT, CI_YML_REL)
    ci_commit = ci_commits[0]
    listed = _run(["gh", "run", "list", "--branch", "replication", "--workflow", "CI",
                   "--limit", "50", "--json", "databaseId,headSha,status,conclusion"])
    assert listed.returncode == 0, listed.stderr
    runs = [run for run in json.loads(listed.stdout)
            if _run(["git", "merge-base", "--is-ancestor", ci_commit, run["headSha"]])
            .returncode == 0]
    assert runs, "no CI run on branch replication carries %s" % ci_commit
    newest = runs[0]
    assert (newest["status"], newest["conclusion"]) == ("completed", "success"), newest
    viewed = _run(["gh", "run", "view", str(newest["databaseId"]), "--json", "jobs"])
    assert viewed.returncode == 0, viewed.stderr
    jobs = {job["name"]: job["conclusion"] for job in json.loads(viewed.stdout)["jobs"]}
    expected = {"test (3.11)", "test (3.13)", "test (3.14)", "package", "front-page"}
    assert expected <= set(jobs), "the run lacks jobs %r" % sorted(expected - set(jobs))
    assert {name: jobs[name] for name in expected} == dict.fromkeys(expected, "success"), jobs


def _s3_every_uses_line_is_pinned_to_a_sha_with_its_tag_comment():
    uses = _uses_lines(_read(CI_YML))
    assert len(uses) == 6, "expected six uses: lines, found %d" % len(uses)
    unpinned = [line.strip() for line in uses if SHA_PIN.match(line) is None]
    assert not unpinned, "uses: lines not pinned to a 40-hex SHA with a tag comment:\n%s" % (
        "\n".join(unpinned))


def _s3_each_pin_equals_git_ls_remote_of_its_tag():
    uses = _uses_lines(_read(CI_YML))
    assert uses, "ci.yml has no uses: line"
    for line in uses:
        pin = SHA_PIN.match(line)
        assert pin is not None, "not pinned: %s" % line.strip()
        action, tag = pin.group("action"), pin.group("tag")
        remote = _run(["git", "ls-remote", "https://github.com/%s" % action,
                       "refs/tags/%s" % tag, "refs/tags/%s^{}" % tag], timeout=60)
        assert remote.returncode == 0, remote.stderr
        refs = {}
        for row in remote.stdout.splitlines():
            sha, _, ref = row.partition("\t")
            refs[ref] = sha
        expected = refs.get("refs/tags/%s^{}" % tag) or refs.get("refs/tags/%s" % tag)
        assert expected, "git ls-remote finds no tag %s on %s" % (tag, action)
        assert pin.group("sha") == expected, "%s pins %s but %s is %s" % (
            action, pin.group("sha"), tag, expected)


def _s4_release_scan_has_no_blocking_finding_from_the_named_checks():
    _, output, tiers = _release_scan()
    blocking = [line for line in _blocking_lines(output)
                if line.split()[2].split("/", 1)[0] in NO_BLOCKING_CHECKS]
    assert not blocking, "the release scan blocks on:\n%s" % "\n".join(blocking)
    failed = sorted(name for name, check in tiers["checks"].items()
                    if name in NO_BLOCKING_CHECKS and check["status"] == "fail")
    assert not failed, "named checks fail at the release scan: %r" % failed


def _s4_absent_tool_check_is_unverified_and_never_passed():
    _, output, tiers = _release_scan()
    checks = tiers["checks"]
    unverified_listed = {line.split()[1] for line in output.splitlines()
                         if line.startswith("UNVERIFIED ")}
    for name, tool in CHECK_TOOLS.items():
        if name in checks and shutil.which(tool) is None:
            assert checks[name]["status"] == "unverified", (
                "%s runs %s, which is absent, yet its status is %r" % (
                    name, tool, checks[name]["status"]))
    for name, check in checks.items():
        if "tool missing" in check.get("reason", ""):
            assert check["status"] != "pass", "%s is reported passed with its tool missing" % name
        if check["status"] == "unverified":
            assert name in unverified_listed, "%s is unverified but not listed as such" % name
    # the stated M-005 outcome: no blocking finding from the named checks alongside it
    assert not [line for line in _blocking_lines(output)
                if line.split()[2].split("/", 1)[0] in NO_BLOCKING_CHECKS]


# M-005-S5-djzd
def test_M_005_S5_djzd_unprotected_main_or_reporting_off_is_one_blocked_on_paulos_line():
    owner, repo = _owner_repo()
    base = "repos/%s/%s" % (owner, repo)
    protection = _run(["gh", "api", "%s/branches/main/protection" % base])
    rules = _run(["gh", "api", "%s/rules/branches/main" % base])
    assert rules.returncode == 0, rules.stderr
    protected = protection.returncode == 0 or bool(json.loads(rules.stdout))
    reporting = _run(["gh", "api", "%s/private-vulnerability-reporting" % base])
    assert reporting.returncode == 0, reporting.stderr
    reporting_on = json.loads(reporting.stdout).get("enabled") is True
    off = []
    if not protected:
        off.append(("branch protection", re.compile(
            r"gh api\b[^|]*(?:-X|--method)\s+(?:PUT|POST)[^|]*%s/(?:branches/main/protection"
            r"|rulesets)" % re.escape(base))))
    if not reporting_on:
        off.append(("private vulnerability reporting", re.compile(
            r"gh api\b[^|]*(?:-X|--method)\s+PUT[^|]*%s/private-vulnerability-reporting"
            % re.escape(base))))
    if not off:
        return
    ledger = _required_dir(STATE_DIR_ENV) / "ledger.md"
    assert ledger.is_file(), "no ledger at %s (%s)" % (ledger, STATE_DIR_ENV)
    blocked = [line for line in _read(ledger).splitlines() if "blocked-on-paulos" in line]
    matching = [line for line in blocked
                if all(name in line.lower() and command.search(line) for name, command in off)]
    assert len(matching) == 1, (
        "expected one blocked-on-paulos ledger line naming %r with its gh api command, "
        "found %d of %d blocked lines" % ([name for name, _ in off], len(matching), len(blocked)))


# M-005-S1-djzd
@pytest.mark.parametrize("check", [
    pytest.param(_s1_security_md_names_version_and_private_reporting_path, id="security_md_names_version_and_private_reporting_path"),
    pytest.param(_s1_release_scan_reports_no_no_security_md_finding, id="release_scan_reports_no_no_security_md_finding"),
])
def test_M_005_S1_djzd_security_md_and_release_scan_repo_hygiene(check):
    check()


# M-005-S2-djzd
@pytest.mark.parametrize("check", [
    pytest.param(_s2_ci_yml_sets_read_permissions_and_drops_checkout_credentials, id="ci_yml_sets_read_permissions_and_drops_checkout_credentials"),
    pytest.param(_s2_every_other_ci_yml_line_is_byte_identical, id="every_other_ci_yml_line_is_byte_identical"),
    pytest.param(_s2_zizmor_offline_reports_zero_findings, id="zizmor_offline_reports_zero_findings"),
    pytest.param(_s2_actionlint_exits_0, id="actionlint_exits_0"),
    pytest.param(_s2_branch_ci_run_passes_every_job, id="branch_ci_run_passes_every_job"),
])
def test_M_005_S2_djzd_ci_yml_hardened_lints_clean_and_branch_ci_passes(check):
    check()


# M-005-S3-djzd
@pytest.mark.parametrize("check", [
    pytest.param(_s3_every_uses_line_is_pinned_to_a_sha_with_its_tag_comment, id="every_uses_line_is_pinned_to_a_sha_with_its_tag_comment"),
    pytest.param(_s3_each_pin_equals_git_ls_remote_of_its_tag, id="each_pin_equals_git_ls_remote_of_its_tag"),
])
def test_M_005_S3_djzd_every_uses_pinned_to_ls_remote_sha_of_its_tag(check):
    check()


# M-005-S4-djzd
@pytest.mark.parametrize("check", [
    pytest.param(_s4_release_scan_has_no_blocking_finding_from_the_named_checks, id="release_scan_has_no_blocking_finding_from_the_named_checks"),
    pytest.param(_s4_absent_tool_check_is_unverified_and_never_passed, id="absent_tool_check_is_unverified_and_never_passed"),
])
def test_M_005_S4_djzd_release_scan_no_blocking_and_absent_tools_unverified(check):
    check()
