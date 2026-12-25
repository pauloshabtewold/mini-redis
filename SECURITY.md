# Security policy

## Supported versions

| version | supported |
| --- | --- |
| 0.1.0, the version `pyproject.toml` states | yes |
| `main` | yes |

Fixes land on `main`. There are no backports to older tags.

## Reporting a vulnerability

Please report it privately through GitHub's private vulnerability reporting: open the
repository's Security tab and choose **Report a vulnerability**.

If that option is not shown, private reporting is not switched on yet. In that case open a
public issue titled `Security contact request` that says only that you have something to
report privately, with no details of the problem, and a private channel will be arranged in
the issue.

## What to expect

An acknowledgement, and then either a fix on `main` or a written reason why the report is not
treated as a vulnerability. No response time is promised.

## Scope

In scope: the server, its command handling, its snapshot files, and the replication sync
between a leader and its followers.

Two things are by design and documented rather than vulnerabilities. The server has no
authentication, which is why it listens on loopback by default. The replication sync is
unauthenticated too, and README.md's Limits section says a follower port belongs on loopback
or a trusted network. A report that shows either reaching further than that, or any way past
the size limits, the connection cap or the rate limiter, is in scope.
