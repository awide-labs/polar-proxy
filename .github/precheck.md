# Polar Proxy precheck

The contribution rules documented in
[CONTRIBUTING.md](../CONTRIBUTING.md) are enforced automatically on every pull
request by the `precheck` workflow
([`workflows/precheck.yml`](workflows/precheck.yml)). It polices the *shape*
of a change — commit messages, whitespace, changelog entries — and of the
tree it leads to — TAP group registration, `POLAR_VERSION` — not the
correctness of the code, which the test workflows cover.

The check scripts themselves live in
[`.ci/`](../.ci) and are shared with the downstream fork, so they are
imported into this repository unchanged. That directory holds only the files
both forks keep in sync, so the documentation of the integration lives here,
next to the workflow and the hook that run it.

## How it works

The workflow resolves the pull request range first, then runs the shared
checks with it as their arguments:

```bash
.ci/check-commit-format.sh origin/v3.0 HEAD
.ci/check-trailing-whitespace.sh origin/v3.0 HEAD
.ci/check-changelog.sh origin/v3.0 HEAD
.ci/check-merges.sh origin/v3.0 HEAD
```

Two more checks look at the checked-out tree instead of at commits, so they
take no range and run even when the range cannot be resolved:

```bash
.ci/check-tap-groups.sh     # groups.json format, registration, group infra
.ci/check-polar-version.sh  # POLAR_VERSION vs the releases in POLAR_CHANGELOG.md
```

Each script prints its findings and exits with a status. An error fails the
check; a warning does not. The checks run as separate steps, and each of
them runs even when an earlier one failed, so one run reports every problem
instead of only the first.

Resolving the range first is not redundant. The check scripts report
`No commits found in range, skipping check` and exit with 0 when the base
ref cannot be resolved, so a missing base ref would turn the check into a
silent pass. The workflow resolves the range itself and fails the job when
the base ref is missing or when the range is empty, so the check can never
report success without having checked anything.

Warnings reach the pull request through
[`pr-comments.sh`](pr-comments.sh), which implements the `on_warning_hook`
that `.ci/common.sh` calls. The workflow points the hook at that file with
an environment variable, and `.ci/common.sh` sources it relative to the
repository root:

```yaml
env:
  CI_WARNING_HOOK: .github/pr-comments.sh
```

Every warning then becomes a workflow annotation and an entry in the job
summary. On a pull request it is also posted as a comment, once per
distinct warning: a re-run or a force-push does not repeat it.

## What is checked, and what is not

The checks validate the commits a pull request **adds**. They walk
`git log BASE..CURRENT` and look at nothing else, so:

- a commit that is already on the base branch is never revalidated,
- existing history does not block a merge, even where it violates the
  rules today,
- the findings are about the change under review, not about the branch as a
  whole.

Commits that arrive with a merge are exempt, because their message format
is not written here. `check-merges.sh` reports them, so the exemption stays
visible instead of silently skipping the work.

## Running locally

The same checks run in CI, so they can be run before pushing:

```bash
.ci/check-commit-format.sh origin/v3.0
.ci/check-trailing-whitespace.sh origin/v3.0
.ci/check-changelog.sh origin/v3.0
.ci/check-tap-groups.sh
.ci/check-polar-version.sh
```

`origin` is the `awide-labs/polar-proxy` remote. The checks need the full
history for the scope check, so use a clone that is not shallow.

The workflow can also be run by hand, with the ref to check as its input.
It then checks the commits of that ref against `origin/v3.0`:

```
gh workflow run precheck --ref v3.0 -f head_ref=my-branch
```

## Warnings vs errors

Errors fail the check. Warnings do not: they are recorded as workflow
annotations, added to the job summary, and posted as a pull request comment
once per distinct warning.

A warning can be long. `check-merges.sh` lists every commit that a merge
brought in, which is thousands of lines for a release merge. Such a warning
is put into a collapsible block, in the comment and in the job summary.

A warning that is longer still is cut off, before it is put into the block,
so that the comment keeps its closing tag and its footer: GitHub rejects a
comment body over 65536 characters, and the post would fail without a word.
The cut off warning says where the rest is, and the job log of the run
holds all of it.

| Warning | Meaning |
|---|---|
| Missing scope on a `feat`/`fix`/`perf` commit | The scope is optional, but a descriptive one helps reviewers |
| Scope not previously used in this repository | May be a typo, or may be intentional |
| Commits excluded from validation by a merge | Visibility into what the merge-based exemption hid |
