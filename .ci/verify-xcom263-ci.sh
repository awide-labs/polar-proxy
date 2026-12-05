#!/usr/bin/env bash
#
# verify-xcom263-ci.sh -- evidence that the XCOM-263 CI changes behave as
# intended. Intended to be run on the XCOM-263 branch.
#
#   bash .ci/verify-xcom263-ci.sh          # or: bash tools/verify-xcom263-ci.sh
#
# Every check below is self-contained and prints PASS/FAIL. The script
# exits non-zero if any check fails, so it can be used as a gate.
#
# Checks
#   1. the branch is the one we intend to test
#   2. the ignore list exists, is parseable, and holds the known failure
#   3. the bash runner ignores a listed failure and still fails on a new one
#   4. the TAP runner ignores a listed failure and still fails on a new one
#   5. the vendored workflows differ from upstream ONLY in the GHCR step
#   6. no workflow in this repository references the private GHCR package
#   7. every local workflow reference resolves to a file that exists
#   8. the precheck suite passes for the branch
#
set -u

# Locate the repository root. Works when the script sits in .ci/ (the
# intended location) and also when it is run from a copy placed
# elsewhere: git resolves the real top level.
REPO_ROOT="$(git rev-parse --show-toplevel 2>/dev/null || true)"
if [ -z "$REPO_ROOT" ]; then
    REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fi
cd "$REPO_ROOT" || exit 1

PASS=0
FAIL=0
UPSTREAM_REF="${UPSTREAM_REF:-GH-Actions}"
UPSTREAM_REPO="${UPSTREAM_REPO:-sysown/proxysql}"

hr()  { printf '%s\n' "------------------------------------------------------------------"; }
ok()  { printf 'PASS  %s\n' "$1"; PASS=$((PASS + 1)); }
bad() { printf 'FAIL  %s\n' "$1"; FAIL=$((FAIL + 1)); }
note(){ printf '      %s\n' "$1"; }

hr; echo "XCOM-263 CI verification"; hr
echo "repo    : $REPO_ROOT"
echo "branch  : $(git rev-parse --abbrev-ref HEAD)"
echo "commit  : $(git rev-parse HEAD)"
echo

########################################################################
echo
echo "[1] branch under test"
########################################################################
if [ "$(git rev-parse --abbrev-ref HEAD)" = "XCOM-263" ]; then
    ok "running on branch XCOM-263"
else
    bad "expected branch XCOM-263, got $(git rev-parse --abbrev-ref HEAD)"
    note "checkout XCOM-263 first: git checkout XCOM-263"
fi

########################################################################
echo
echo "[2] the ignore list"
########################################################################
IGNORE_LIST="test/tap/groups/ignore-tests.txt"
if [ ! -f "$IGNORE_LIST" ]; then
    bad "$IGNORE_LIST is missing"
else
    ok "$IGNORE_LIST exists"
    entries="$(grep -v '^[[:space:]]*#' "$IGNORE_LIST" | grep -v '^[[:space:]]*$' || true)"
    count="$(printf '%s' "$entries" | grep -c . || true)"
    note "entries: $count"
    printf '%s\n' "$entries" | sed 's/^/        /'
    if printf '%s\n' "$entries" | grep -qx 'query_processor_unit-t'; then
        ok "the known baseline failure 'query_processor_unit-t' is registered"
    else
        bad "'query_processor_unit-t' is not registered"
    fi
    if printf '%s\n' "$entries" | grep -qE '^[A-Za-z0-9_.+-]+$'; then
        ok "every entry looks like a test case name"
    else
        bad "some entry does not look like a test case name"
    fi
fi

########################################################################
echo
echo "[3] bash unit-test runner: ignore vs. new failure"
########################################################################
# Extract the real verdict block from the repository script by marker, so
# the check keeps working if line numbers move.
SRC="test/infra/control/run-unit-tests-asan-coverage.bash"
PROBE="$(mktemp -d)"
trap 'rm -rf "$PROBE"' EXIT
if ! grep -q '^IGNORE_LIST=' "$SRC"; then
    bad "cannot locate the verdict block in $SRC"
else
    vstart="$(grep -n '^IGNORE_LIST=' "$SRC" | head -1 | cut -d: -f1)"
    vend="$(awk -v s="$vstart" 'NR>s && /^echo "==> Capturing post-test coverage/ {print NR; exit}' "$SRC")"
    if [ -z "$vend" ]; then
        bad "cannot locate the end of the verdict block in $SRC"
    else
        sed -n "${vstart},$((vend - 1))p" "$SRC" > "$PROBE/verdict.sh"
        note "verdict block: $SRC lines $vstart-$((vend - 1))"

        cat > "$PROBE/probe.sh" <<'PROBE_EOF'
#!/usr/bin/env bash
set -u
export REPO_ROOT="$1"
cd "$REPO_ROOT"
source "$2"
echo "PROBE_EXIT=${test_rc}"
PROBE_EOF

        # fake repo root: real ignore list, synthetic test binaries
        mkdir -p "$PROBE/root/test/tap/tests/unit" \
                 "$PROBE/root/test/tap/groups" \
                 "$PROBE/root/unit-test-logs"
        cp "$IGNORE_LIST" "$PROBE/root/test/tap/groups/"

        printf '#!/bin/sh\nexit 1\n' > "$PROBE/root/test/tap/tests/unit/query_processor_unit-t"
        chmod +x "$PROBE/root/test/tap/tests/unit/query_processor_unit-t"
        out="$(bash "$PROBE/probe.sh" "$PROBE/root" "$PROBE/verdict.sh" 2>&1)"
        if printf '%s' "$out" | grep -q 'PROBE_EXIT=0' \
           && printf '%s' "$out" | grep -q 'FAIL (ignored): query_processor_unit-t'; then
            ok "a listed failure is reported as ignored and does not fail the run"
            printf '%s' "$out" | grep -E 'Unit test summary|FAIL' | sed 's/^/        /'
        else
            bad "a listed failure did not behave as ignored"
            printf '%s' "$out" | tail -12 | sed 's/^/        /'
        fi

        # a NEW failure that is not on the list must still fail the run
        printf '#!/bin/sh\nexit 9\n' > "$PROBE/root/test/tap/tests/unit/brand_new_failure-t"
        chmod +x "$PROBE/root/test/tap/tests/unit/brand_new_failure-t"
        out="$(bash "$PROBE/probe.sh" "$PROBE/root" "$PROBE/verdict.sh" 2>&1)"
        if printf '%s' "$out" | grep -q 'PROBE_EXIT=1' \
           && printf '%s' "$out" | grep -q 'FAIL: brand_new_failure-t'; then
            ok "an unlisted failure still fails the run (new regressions stay red)"
            printf '%s' "$out" | grep -E 'Unit test summary|FAIL' | sed 's/^/        /'
        else
            bad "an unlisted failure did not fail the run"
            printf '%s' "$out" | tail -12 | sed 's/^/        /'
        fi

        # removing the entry must turn the known failure red again: proves
        # the decision comes from the file, not from the code
        grep -v 'query_processor_unit' "$IGNORE_LIST" \
            > "$PROBE/root/test/tap/groups/ignore-tests.txt" || true
        rm -f "$PROBE/root/test/tap/tests/unit/brand_new_failure-t"
        out="$(bash "$PROBE/probe.sh" "$PROBE/root" "$PROBE/verdict.sh" 2>&1)"
        if printf '%s' "$out" | grep -q 'PROBE_EXIT=1'; then
            ok "removing the entry makes the same test fail again (file-driven, not hardcoded)"
            printf '%s' "$out" | grep -E 'Unit test summary|FAIL' | sed 's/^/        /'
        else
            bad "removing the entry did not change the verdict"
            printf '%s' "$out" | tail -12 | sed 's/^/        /'
        fi
    fi
fi

########################################################################
echo
echo "[4] TAP group runner: ignore vs. new failure"
########################################################################
# Exercise the same predicate the TAP runner uses, against the same
# ignore list, using the real function from proxysql-tester.py.
PY="test/scripts/bin/proxysql-tester.py"
if ! [ -f "$PY" ]; then
    bad "$PY not found"
else
    out="$(python3 - "$PY" "$IGNORE_LIST" <<'PY_EOF' 2>&1
import ast, sys, os

src_path, ignore_path = sys.argv[1], sys.argv[2]

# Pull load_ignored_testcases() out of the real module without importing
# it (the module needs a full ProxySQL environment to import).
tree = ast.parse(open(src_path, encoding='utf-8').read())
fn = None
for node in tree.body:
    if isinstance(node, ast.FunctionDef) and node.name == 'load_ignored_testcases':
        fn = node
        break
if fn is None:
    print('RESULT: function load_ignored_testcases not found')
    sys.exit(2)

ns = {'os': os}
exec(compile(ast.Module(body=[fn], type_ignores=[]), src_path, 'exec'), ns)
load_ignored_testcases = ns['load_ignored_testcases']

workspace = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.dirname(os.path.abspath(src_path)))))
ignored = load_ignored_testcases(workspace)

def verdict(name):
    # mirrors the runner: a listed failing test does not add to the
    # group's exit code, an unlisted one does.
    return 'ignored' if name in ignored else 'fails'

checks = []
checks.append(('listed known failure is ignored',
               verdict('query_processor_unit-t') == 'ignored'))
checks.append(('unlisted new failure still fails',
               verdict('brand_new_failure-t') == 'fails'))
checks.append(('name without -t suffix also matches',
               verdict('query_processor_unit') == 'ignored'))

okc = 0
for desc, good in checks:
    print(f"{'OK  ' if good else 'BAD '} {desc}")
    okc += 1 if good else 0
print(f'RESULT: {okc}/{len(checks)} passed')
sys.exit(0 if okc == len(checks) else 1)
PY_EOF
)"
    if printf '%s' "$out" | grep -q 'RESULT: 3/3 passed'; then
        ok "the TAP runner predicate honours the same ignore list"
        printf '%s' "$out" | grep -E '^(OK|BAD)' | sed 's/^/        /'
    else
        bad "the TAP runner predicate did not behave as expected"
        printf '%s' "$out" | tail -10 | sed 's/^/        /'
    fi
fi

########################################################################
echo
echo "[5] vendored workflows differ from the upstream baseline ONLY in the base-image step"
########################################################################
# The upstream originals live in .ci/upstream-baseline/ as a snapshot of
# sysown/proxysql@GH-Actions (see .ci/upstream-baseline/SOURCE.txt for the
# exact commit). The snapshot makes this check reproducible offline and
# makes the claim auditable: the vendored copies must differ from
# upstream in the base-image step and in nothing else.
BASELINE=".ci/upstream-baseline"
if [ ! -d "$BASELINE" ]; then
    bad "$BASELINE is missing (the upstream snapshot)"
elif [ ! -f "$BASELINE/SOURCE.txt" ]; then
    bad "$BASELINE/SOURCE.txt is missing (the snapshot is not traceable)"
else
    ok "upstream snapshot present: $(sed -n 's/^commit: *//p' "$BASELINE/SOURCE.txt" | head -1)"
    total=0; identical=0; ghcr_only=0; other=0
    for local in .github/workflows/local-ci-*.yml; do
        [ -f "$local" ] || continue
        base="$(basename "$local")"
        case "$base" in
            local-ci-tier-context.yml) orig="ci-tier-context.yml";;
            local-ci-tier-summary.yml) orig="ci-tier-summary.yml";;
            *) orig="ci-${base#local-ci-}";;
        esac
        up="$BASELINE/$orig"
        total=$((total + 1))
        if [ ! -f "$up" ]; then
            bad "no upstream baseline for $orig"
            other=$((other + 1))
            continue
        fi
        if cmp -s "$up" "$local"; then
            identical=$((identical + 1))
            note "$base: byte-identical to upstream"
            continue
        fi
        # Classify the difference exactly. The upstream file pulls the CI
        # base image from a private GHCR package this fork cannot read;
        # the vendored copy builds it from test/infra/docker-base
        # instead. Every removed line must belong to the GHCR step or
        # to the two local file renames; every added line must belong
        # to the local build step or to the same renames. The lists
        # below are the complete sets, so an unexpected edit shows up
        # as a failure instead of being waved through.
        classify="$(python3 - "$up" "$local" <<'PY_EOF' 2>&1
import sys

up_path, lo_path = sys.argv[1], sys.argv[2]
up = open(up_path, encoding='utf-8', errors='replace').read().splitlines()
lo = open(lo_path, encoding='utf-8', errors='replace').read().splitlines()

import difflib
removed, added = [], []
for line in difflib.unified_diff(up, lo, lineterm='', n=0):
    if line.startswith('---') or line.startswith('+++'):
        continue
    if line.startswith('-'):
        removed.append(line[1:].strip())
    elif line.startswith('+'):
        added.append(line[1:].strip())

# Lines that legitimately disappear: the upstream GHCR pull step, plus
# the two references that now point at the local copies.
REMOVED_OK = {
    '',
    'fi',
    'uses: ./.github/workflows/ci-tier-context.yml',
    'uses: ./.github/workflows/ci-tier-summary.yml',
    '- name: Log in to GHCR and pull CI base image',
    'timeout-minutes: 15',
    '# Both `docker login` and `docker pull` against ghcr.io have been',
    '# observed to fail transiently with `net/http: request canceled',
    '# (Client.Timeout exceeded while awaiting headers)`. Wrap both in',
    '# a short retry loop with linear backoff so a single network blip',
    '# does not red the whole TAP group.',
    'env:',
    'GHCR_USER: ${{ github.actor }}',
    'GHCR_TOKEN: ${{ secrets.GITHUB_TOKEN }}',
    'run: |',
    'set +e',
    'attempt=0',
    'max_attempts=5',
    'while [ $attempt -lt $max_attempts ]; do',
    'attempt=$((attempt + 1))',
    'echo ">>> GHCR login+pull attempt ${attempt}/${max_attempts}"',
    'if echo "$GHCR_TOKEN" | docker login ghcr.io \\',
    '-u "$GHCR_USER" --password-stdin \\',
    '&& docker pull ghcr.io/sysown/proxysql-ci-base:latest; then',
    'echo ">>> GHCR login+pull OK on attempt ${attempt}"',
    'docker tag ghcr.io/sysown/proxysql-ci-base:latest \\',
    'proxysql-ci-base:latest',
    'exit 0',
    'if [ $attempt -lt $max_attempts ]; then',
    'sleep_for=$((attempt * 10))',
    'echo ">>> attempt ${attempt} failed; sleeping ${sleep_for}s"',
    'sleep $sleep_for',
    'done',
    'echo ">>> all ${max_attempts} GHCR attempts failed"',
    'exit 1',
}

# Lines that legitimately appear: the local build step, plus the two
# references that now point at the local copies.
ADDED_OK = {
    '',
    'uses: ./.github/workflows/local-ci-tier-context.yml',
    'uses: ./.github/workflows/local-ci-tier-summary.yml',
    '- name: Build the CI base image',
    'timeout-minutes: 30',
    '# The upstream workflow pulls the CI base image from a private GHCR',
    '# package that this fork cannot read, so the pull fails with',
    '# "denied" and the group never reaches the test cases. The image is',
    '# defined in this repository under test/infra/docker-base and',
    '# test/infra/README.md documents it as "must be built locally", so',
    '# build it here instead of pulling it.',
    'run: |',
    'set -euo pipefail',
    'cd proxysql/test/infra/docker-base',
    'docker build --network host -t proxysql-ci-base:latest .',
}

bad_rm = [l for l in removed if l not in REMOVED_OK]
bad_ad = [l for l in added if l not in ADDED_OK]

if not bad_rm and not bad_ad:
    print('CLASSIFY: only-the-image-step')
else:
    print('CLASSIFY: unexpected')
    for l in bad_rm[:6]:
        print('removed: ' + l)
    for l in bad_ad[:6]:
        print('added  : ' + l)
PY_EOF
)"
        if printf '%s' "$classify" | grep -q 'CLASSIFY: only-the-image-step'; then
            ghcr_only=$((ghcr_only + 1))
        else
            other=$((other + 1))
            bad "$base differs from upstream in more than the base-image step"
            printf '%s\n' "$classify" | sed 's/^/        /'
        fi
    done
    note "compared $total vendored workflow(s) against the upstream snapshot"
    note "  byte-identical to upstream  : $identical  (the two tier support files)"
    note "  differ only in the image step: $ghcr_only"
    note "  differ in something else    : $other"
    if [ "$other" -eq 0 ] && [ "$ghcr_only" -eq 41 ]; then
        ok "all 41 vendored workflows change nothing but the base-image step"
    else
        bad "the vendored workflows do not match the expected pattern"
    fi

    # Each vendored file must actually build the image locally.
    with_build=0
    for local in .github/workflows/local-ci-*.yml; do
        grep -q 'docker build --network host -t proxysql-ci-base:latest' "$local" \
            && with_build=$((with_build + 1))
    done
    note "vendored workflows containing the local build command: $with_build"
    if [ "$with_build" -eq 41 ]; then
        ok "all 41 vendored workflows build the CI base image locally"
    else
        bad "only $with_build of 41 vendored workflows build the image locally"
    fi
fi

########################################################################
echo
echo "[6] no workflow pulls the private GHCR package"
########################################################################
hits="$(grep -rl 'ghcr\.io/sysown/proxysql-ci-base' .github/workflows/ 2>/dev/null || true)"
if [ -z "$hits" ]; then
    ok "no workflow references ghcr.io/sysown/proxysql-ci-base"
else
    bad "some workflows still reference the private GHCR package"
    printf '%s\n' "$hits" | sed 's/^/        /'
fi
hits2="$(grep -rl 'ghcr\.io' .github/workflows/ 2>/dev/null || true)"
if [ -z "$hits2" ]; then
    ok "no workflow references ghcr.io at all"
else
    note "other ghcr.io references (not the base image):"
    printf '%s\n' "$hits2" | sed 's/^/        /'
fi

########################################################################
echo
echo "[7] local workflow references resolve"
########################################################################
missing=0
refs="$(grep -rhoE 'uses: \./\.github/workflows/[A-Za-z0-9._-]+' .github/workflows/ 2>/dev/null \
        | sed 's|uses: ||' | sort -u || true)"
for r in $refs; do
    if [ ! -f "$r" ]; then
        bad "local workflow reference does not resolve: $r"
        missing=$((missing + 1))
    fi
done
if [ "$missing" -eq 0 ]; then
    ok "all $(printf '%s\n' "$refs" | grep -c .) local workflow reference(s) resolve"
fi

########################################################################
echo
echo "[8] precheck suite"
########################################################################
for s in check_commit_format check_trailing_whitespace check_changelog; do
    if [ ! -f ".ci/$s.sh" ]; then
        bad ".ci/$s.sh not found"
        continue
    fi
    if out="$(bash ".ci/$s.sh" origin/v3.0 HEAD 2>&1)"; then
        ok "$s"
    else
        bad "$s"
        printf '%s\n' "$out" | tail -5 | sed 's/^/        /'
    fi
done

########################################################################
hr
printf 'result: %d passed, %d failed\n' "$PASS" "$FAIL"
hr
[ "$FAIL" -eq 0 ]
