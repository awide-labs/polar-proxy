# Polar Proxy precheck suite

These scripts enforce the contribution rules documented in
[CONTRIBUTING.md](../CONTRIBUTING.md) on every pull request. They police the
*shape* of a change — commit messages, whitespace, changelog entries — not
the correctness of the code, which the `CI-*` workflows cover.

The scripts are CI-agnostic: they print findings and exit with a status.
The GitHub Actions integration lives in
[`.github/pr-comments.sh`](../.github/pr-comments.sh), which implements the
`on_warning_hook` called by `log_warning()` in `common.sh`.

## Scripts

| Script | Checks | Fails on |
|---|---|---|
| `check_commit_format.sh` | Conventional Commits compliance: type, scope, header length, body line length, mandatory `Refs:` footer | Invalid commit header, over-long header or body line, missing or duplicated `Refs:` |
| `check_trailing_whitespace.sh` | Lines added by the pull request must not end in spaces or tabs | Any added line with trailing whitespace, unless exempted by `.gitattributes` or a `Skip-trailing-whitespace: true` footer |
| `check_changelog.sh` | `POLAR_CHANGELOG.md` must be updated by commits that change user-visible behavior, and every entry must end with an issue reference | A `feat`/`fix`/`perf`/breaking commit that does not touch the changelog without a `Skip-changelog: true` footer; a malformed entry |

Each script takes a base ref and an optional current ref:

```bash
.ci/check_commit_format.sh origin/v3.0
.ci/check_commit_format.sh origin/v3.0 HEAD
```

## What is checked, and what is not

The suite validates the commits a pull request **adds**. It walks
`git log BASE..CURRENT` and looks at nothing else, so:

- a commit that is already on the base branch is never revalidated,
- existing history does not block a merge, even where it violates the
  rules today,
- the findings are about the change under review, not about the branch as a
  whole.

The same holds for the upstream code described below: it is recognised and
skipped, not judged.

## Running locally

The same checks run in CI, so they can be run before pushing:

```bash
.ci/check_commit_format.sh upstream/v3.0
.ci/check_trailing_whitespace.sh upstream/v3.0
.ci/check_changelog.sh upstream/v3.0
```

`upstream` is the `awide-labs/polar-proxy` remote. The scripts need full
history for the scope check, so use a clone that is not shallow.

## Exemptions

A commit is exempt when it did not originate in this repository. That is
decided by the commit graph, never by the author.

Three signals mark a commit as imported:

1. **It exists in the upstream history.** Polar Proxy is ProxySQL plus the
   PolarDB layer. The ProxySQL part is imported from
   [sysown/proxysql](https://github.com/sysown/proxysql). A commit that
   exists in the upstream history was written there, so this repository does
   not own its message format. The upstream branch is fetched
   automatically; this covers the bulk of the upstream code.

2. **It arrived with a merge.** The message of a commit that comes in with a
   merge was written on the other side of that merge, under whatever rules
   that side used. The scripts detect this themselves.

3. **It is listed in [`.ci/ignore-upstream.txt`](ignore-upstream.txt).** For
   the rare upstream commit whose link to the upstream history was broken by
   a rebase on the way in.

### Why the author is not consulted

Who wrote a commit says nothing about whether this repository is
responsible for it. Upstream contributions carry their original author
identity, and the same person commits to both repositories. An earlier
revision of this suite exempted commits by author address; it was replaced
because it could not tell imported code from local code, and because it had
to be edited on every upstream sync — a missed entry produced a false
failure on every subsequent pull request.

Every commit written in this repository is validated, whoever wrote it: the
upstream maintainers, the PolarDB team, and outside contributors all follow
the same rules here.

### The exemption file

[`.ci/ignore-upstream.txt`](ignore-upstream.txt) holds commit SHAs, one per
line; an abbreviated SHA works as a prefix. It is currently empty, because
every imported commit is recognised through the upstream history or through
a merge.

A commit belongs there only if it was written upstream but its link to the
upstream history is broken. Commits written in this repository do not
belong there, however old they are: they are validated, and fixing them
means fixing the commit rather than listing an exception.

To check whether a commit is already covered:

```bash
git merge-base --is-ancestor <sha> upstream/v3.0 && echo "in upstream"
```

### Updating the list

The upstream history is fetched on demand, so an upstream sync needs no
change here. Only a commit that was rewritten on the way in — a rebase
drops the commit identity the upstream history is matched on — has to be
added by hand.

Keep the list short. Every entry is a hole in the rules, so an entry that
is no longer needed should be removed.

## Offline behaviour

The upstream fetch needs network access. When it fails, the checks still
run: imported commits are then treated as local and validated, and the job
log says so. The failure mode is deliberate — an imported commit produces a
false report, while a local commit that escapes validation is a real
problem nobody noticed.

## Warnings vs errors

Errors fail the check. Warnings do not: they are recorded as workflow
annotations, added to the job summary, and posted as a pull request comment
once per distinct warning.

| Warning | Meaning |
|---|---|
| Missing scope on a `feat`/`fix`/`perf` commit | The scope is optional, but a descriptive one helps reviewers |
| Scope not previously used in this repository | May be a typo, or may be intentional |
| Commits excluded from validation by a merge | Visibility into what the merge-based exemption hid |
| `Forward-as-null` opt-out | The forward-merge bot will record the merge without porting the change |

## Relationship to the merge exemption

Commits brought in by a merge commit are excluded automatically, because
their message format is not under this repository's control. That exemption
covers the common case of merging an upstream branch.

It does not cover upstream commits that were cherry-picked, so those are
recognised through the upstream history instead.

## Adding a new check

1. Put the logic in a new script under `.ci/`, sourcing `common.sh` for
   the shared helpers (`get_commits_in_range`, `get_excluded_commits`,
   `has_true_footer`, `is_ignored_commit`, `fetch_upstream`, `log_*`).
2. Call `load_ignore_list` and `fetch_upstream` first, then skip commits
   where `is_ignored_commit` returns true, so imported work stays exempt.
3. Use `log_error` for failures and `log_warning` for advisory findings.
   Warnings reach the pull request automatically through the hook.
4. Add the script to [`.github/workflows/precheck.yml`](../.github/workflows/precheck.yml).
5. Document the rule in `CONTRIBUTING.md`.
