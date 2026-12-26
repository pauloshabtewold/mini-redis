"""The workflow-security properties of .github/workflows/ci.yml, read as text with no network.

tests/local_release_hygiene_checks.py holds these checks too, beside ones that need git ls-remote,
zizmor or actionlint, and is run by path, so CI never ran any of them. This module is the offline
part, collected by the normal suite: a read-only token, no checkout that leaves credentials in
.git/config, and every action pinned by a full 40-hex commit SHA, so a moved tag cannot change what
runs. MANIFEST.in ships no .github, so in the unpacked sdist the CI package job runs from there is
no ci.yml to read and the module skips whole.
"""

import pathlib
import re

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
CI_YML = REPO_ROOT / ".github" / "workflows" / "ci.yml"

# keyed on the directory and not the file, so a checkout whose ci.yml was renamed or deleted fails
# below rather than skipping every check unseen
if not (REPO_ROOT / ".github").is_dir():
    pytest.skip("no .github here (the sdist ships none)", allow_module_level=True)

USES = re.compile(r"^\s*(?:-\s+)?uses:\s*(?P<ref>\S+)")
SHA_PINNED = re.compile(r"[\w.-]+/[\w./-]+@[0-9a-f]{40}")
TOP_LEVEL_PERMISSIONS = re.compile(r"^permissions:[ \t]*\n((?:[ \t]+.*\n?)+)", re.MULTILINE)


def _ci_text():
    with open(CI_YML, encoding="utf-8") as fh:
        return fh.read()


def _indent(line):
    return len(line) - len(line.lstrip(" "))


def _steps(text):
    """Every step of every job, each the list of its lines from its `- ` to the next step.

    A step list is the run of `- ` items under a `steps:` key; it ends at the first non-blank line
    indented no deeper than that key, which is the next key of the job or the next job.
    """
    lines = text.splitlines()
    steps = []
    for at, line in enumerate(lines):
        if line.strip() != "steps:":
            continue
        key_indent = _indent(line)
        item_indent = None
        for following in lines[at + 1:]:
            stripped = following.strip()
            if not stripped or stripped.startswith("#"):
                if steps and item_indent is not None:
                    steps[-1].append(following)
                continue
            if _indent(following) <= key_indent:
                break
            if stripped.startswith("- ") and (item_indent is None or _indent(following) == item_indent):
                item_indent = _indent(following)
                steps.append([following])
            elif item_indent is not None:
                steps[-1].append(following)
    return steps


def _assert_token_is_read_only(text):
    block = TOP_LEVEL_PERMISSIONS.search(text)
    assert block is not None, "ci.yml has no top-level permissions block"
    entries = [line.strip() for line in block.group(1).splitlines()
               if line.strip() and not line.strip().startswith("#")]
    assert entries == ["contents: read"], "the top-level permissions block is %r" % entries
    # a job's own permissions replace the top-level ones for that job, so one anywhere could widen
    # the token for that job while the top-level block still reads
    overrides = [line.strip() for line in text.splitlines()
                 if re.match(r"\s+permissions:", line)]
    assert not overrides, "a job sets its own permissions: %r" % overrides


def _assert_every_checkout_drops_credentials(text):
    checkouts = [step for step in _steps(text)
                 if any((m := USES.match(line)) and m.group("ref").startswith("actions/checkout@")
                        for line in step)]
    # counted against the raw text, so a step the parser failed to split out cannot go unchecked
    in_text = sum(1 for line in text.splitlines()
                  if (m := USES.match(line)) and m.group("ref").startswith("actions/checkout@"))
    assert checkouts and len(checkouts) == in_text, (
        "parsed %d checkout steps, ci.yml has %d" % (len(checkouts), in_text))
    for step in checkouts:
        assert "persist-credentials: false" in [line.strip() for line in step], (
            "a checkout step does not set persist-credentials: false:\n%s" % "\n".join(step))


def _assert_every_action_is_pinned_by_sha(text):
    refs = [m.group("ref") for line in text.splitlines() if (m := USES.match(line))]
    assert refs, "ci.yml has no uses: line"
    unpinned = [ref for ref in refs if not SHA_PINNED.fullmatch(ref)]
    assert not unpinned, "uses: not pinned to a 40-hex commit SHA: %r" % unpinned


CHECKS = {
    "read-only-token": _assert_token_is_read_only,
    "checkout-drops-credentials": _assert_every_checkout_drops_credentials,
    "actions-pinned-by-sha": _assert_every_action_is_pinned_by_sha,
}


@pytest.mark.parametrize("check", list(CHECKS))
def test_ci_yml_meets_the_workflow_security_properties(check):
    CHECKS[check](_ci_text())


def _drop_last_persist_credentials(text):
    # the last checkout, front-page, is the one with a second `with:` key, so dropping it there
    # shows the line is looked for in each step and not just somewhere in the file
    head, sep, tail = text.rpartition("          persist-credentials: false\n")
    return head + tail if sep else text


def _unpin_first_action(text):
    return re.sub(r"(uses:\s*actions/checkout@)[0-9a-f]{40}", r"\1v7", text, count=1)


def _shorten_first_pin(text):
    return re.sub(r"(uses:\s*actions/setup-python@[0-9a-f]{39})[0-9a-f]", r"\1", text, count=1)


# each one change to the real ci.yml that loses one property, and the check it must fail
MUTATIONS = {
    "contents-write": ("read-only-token",
                       lambda t: t.replace("permissions:\n  contents: read", "permissions:\n  contents: write")),
    "write-all": ("read-only-token",
                  lambda t: t.replace("permissions:\n  contents: read", "permissions: write-all")),
    "job-widens-token": ("read-only-token",
                         lambda t: t.replace("  package:\n", "  package:\n    permissions: write-all\n")),
    "checkout-keeps-credentials": ("checkout-drops-credentials", _drop_last_persist_credentials),
    "pinned-by-tag": ("actions-pinned-by-sha", _unpin_first_action),
    "39-hex-pin": ("actions-pinned-by-sha", _shorten_first_pin),
}


@pytest.mark.parametrize("mutation", list(MUTATIONS))
def test_ci_yml_check_fails_on_a_workflow_that_loses_the_property(mutation):
    check, mutate = MUTATIONS[mutation]
    text = _ci_text()
    mutated = mutate(text)
    assert mutated != text, "ci.yml no longer carries what the %s mutation changes" % mutation
    CHECKS[check](text)
    with pytest.raises(AssertionError):
        CHECKS[check](mutated)
