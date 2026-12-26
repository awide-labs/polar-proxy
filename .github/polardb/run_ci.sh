#!/usr/bin/env bash
# Entry point for the PolarDB CI pipeline.
#
# Runs the whole chain in order:
#   1. build PolarDB from the public awide-labs/polar repository
#   2. create the primary + two replica cluster
#   3. build ProxySQL with the PolarDB extension and debug tracing
#   4. run the test-c helpers, every TAP script and the unit tests
#   5. collect the ProxySQL and PolarDB logs into the ci-logs directory
#
# Steps can be skipped individually, which is what the CI uses to reuse a
# cached PolarDB build and a cached ProxySQL build:
#   --skip-polar     reuse the existing PolarDB install prefix
#   --skip-cluster   reuse the running PolarDB cluster
#   --skip-proxy     reuse the existing ProxySQL binary
#   --tests-only     run only the test phase
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./common.sh
source "$SCRIPT_DIR/common.sh"

SKIP_POLAR=0
SKIP_CLUSTER=0
SKIP_PROXY=0
TESTS_ONLY=0

for arg in "$@"; do
    case "$arg" in
    --skip-polar) SKIP_POLAR=1 ;;
    --skip-cluster) SKIP_CLUSTER=1 ;;
    --skip-proxy) SKIP_PROXY=1 ;;
    --tests-only) TESTS_ONLY=1; SKIP_POLAR=1; SKIP_CLUSTER=1; SKIP_PROXY=1 ;;
    *) ci_die "unknown argument: $arg" ;;
    esac
done

# ------------------------------------------------------------------
# Cache reuse
# ------------------------------------------------------------------

# The PolarDB install prefix is restored from the Actions cache. When the
# cached prefix already carries a usable installation, the build is skipped.
# That turns a cold run into a warm one, and the cold run still happens on
# a cache miss.
if [ "$SKIP_POLAR" != "1" ] && [ -x "$CI_POLAR_BASE_DIR/bin/postgres" ] \
    && [ -f "$CI_POLAR_BASE_DIR/share/postgresql/extension/polar_monitor--1.0.sql" ]; then
    ci_log "--- reusing the cached PolarDB installation at $CI_POLAR_BASE_DIR ---"
    SKIP_POLAR=1
fi

mkdir -p "$CI_LOG_DIR"
ci_log "PolarDB CI pipeline starting"
ci_log "  repository:  $CI_REPO_ROOT"
ci_log "  polar src:   $CI_POLAR_SRC"
ci_log "  polar prefix:$CI_POLAR_PREFIX"
ci_log "  log dir:     $CI_LOG_DIR"
ci_log "  jobs:        $CI_JOBS"

# ------------------------------------------------------------------
# Phase 1: PolarDB
# ------------------------------------------------------------------

if [ "$SKIP_POLAR" != "1" ]; then
    "$SCRIPT_DIR/build_polar.sh"
else
    ci_log "--- skipping the PolarDB build ---"
    if [ ! -x "$CI_POLAR_BASE_DIR/bin/postgres" ]; then
        ci_die "the PolarDB build was skipped but $CI_POLAR_BASE_DIR/bin/postgres is missing."
    fi
fi

# The test phase uses the PolarDB client tools, so the loader path has to
# point at the install prefix.
ci_export_polar_env

# ------------------------------------------------------------------
# Phase 2: cluster
# ------------------------------------------------------------------

if [ "$SKIP_CLUSTER" != "1" ]; then
    "$SCRIPT_DIR/build_cluster.sh"
else
    ci_log "--- skipping the cluster setup ---"
fi

if [ "$SKIP_PROXY" != "1" ] && [ -x "$CI_REPO_ROOT/src/proxysql" ] \
    && grep -aFq "POLARDB_DEBUG_WAIT_RETRY_FAULT_FILE" "$CI_REPO_ROOT/src/proxysql"; then
    ci_log "--- reusing the existing ProxySQL debug binary ---"
    SKIP_PROXY=1
fi

# ------------------------------------------------------------------
# Phase 3: ProxySQL
# ------------------------------------------------------------------

if [ "$SKIP_PROXY" != "1" ]; then
    "$SCRIPT_DIR/build_proxy.sh"
else
    ci_log "--- skipping the ProxySQL build ---"
    ci_require_proxy_binary "$CI_REPO_ROOT/src/proxysql"
fi

# ------------------------------------------------------------------
# Phase 4: tests
# ------------------------------------------------------------------

"$SCRIPT_DIR/run_tests.sh"
status=$?

# ------------------------------------------------------------------
# Phase 5: log collection
# ------------------------------------------------------------------

"$SCRIPT_DIR/collect_logs.sh" || true

ci_log "PolarDB CI pipeline finished with status $status"
exit "$status"
