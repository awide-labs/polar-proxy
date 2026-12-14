#!/usr/bin/env bash
# Collect the PolarDB and ProxySQL logs into the ci-logs directory.
#
# The workflow uploads that directory as a build artifact, so everything that helps
# diagnose a failure has to end up there:
#   - the PolarDB server logs of the primary and both replicas
#   - the ProxySQL error log of every test run
#   - the TAP output of every test group
#   - the build logs
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./common.sh
source "$SCRIPT_DIR/common.sh"

PROXYSQL_ROOT="$CI_REPO_ROOT"
POLARDB_TEST_DIR="$PROXYSQL_ROOT/test/polardb"

mkdir -p "$CI_LOG_DIR"

# A failing run can produce hundreds of megabytes of server log. The CI
# artifact has a size limit, and the interesting part of a large log is
# always at the end, so every collected file is truncated to this size.
CI_MAX_LOG_BYTES="${CI_MAX_LOG_BYTES:-10485760}"   # 10 MiB

# trim_log <file> <dest>
#
# Keeps the tail of the file, because the failure is at the end of the log.
trim_log() {
    local src="$1"
    local dest="$2"

    [ -f "$src" ] || return 0

    local size
    size=$(stat -c %s "$src" 2>/dev/null || echo 0)
    if [ "$size" -le "$CI_MAX_LOG_BYTES" ]; then
        cp -f "$src" "$dest" 2>/dev/null || true
        return 0
    fi

    tail -c "$CI_MAX_LOG_BYTES" "$src" >"$dest" 2>/dev/null || true
    # Mark the truncation so the file is not mistaken for the full log.
    printf '\n[truncated: the first %s bytes were removed by the CI log collector]\n' \
        "$((size - CI_MAX_LOG_BYTES))" >>"$dest" 2>/dev/null || true
}

# ------------------------------------------------------------------
# PolarDB server logs
# ------------------------------------------------------------------

collect_polar_logs() {
    local dest="$CI_LOG_DIR/polar-logs"
    mkdir -p "$dest"

    local dir
    for dir in "$CI_POLAR_PRIMARY_DIR" \
        "${CI_POLAR_REPLICA_DIR_PREFIX}1" \
        "${CI_POLAR_REPLICA_DIR_PREFIX}2"; do
        if [ -d "$dir" ]; then
            local name
            name="$(basename "$dir")"
            local log
            for log in "$dir"/*.log; do
                [ -f "$log" ] && trim_log "$log" "$dest/$(basename "$log")"
            done
            # The postgresql.conf and pg_hba.conf of the running cluster are
            # the first thing to check when a topology problem shows up.
            for conf in postgresql.conf pg_hba.conf; do
                [ -f "$dir/$conf" ] && cp -f "$dir/$conf" "$dest/$name.$conf" 2>/dev/null || true
            done
        fi
    done

    # The postmaster log written by pg_ctl -l.
    for log in "$CI_LOG_DIR"/polar-primary.log "$CI_LOG_DIR"/polar-polardb_ci_replica*.log; do
        [ -f "$log" ] && trim_log "$log" "$dest/$(basename "$log")"
    done

    ci_log "collected PolarDB logs into $dest"
}

# ------------------------------------------------------------------
# ProxySQL logs
# ------------------------------------------------------------------

collect_proxysql_logs() {
    local dest="$CI_LOG_DIR/proxysql-logs"
    mkdir -p "$dest"

    # The lifecycle helper keeps each ProxySQL instance in its own data
    # directory; the error log lives there.
    local runtime="${POLARDB_RUNTIME_DIR:-$CI_POLAR_CLUSTER_ROOT/runtime}"
    if [ -d "$runtime" ]; then
        local log
        while IFS= read -r log; do
            [ -n "$log" ] && trim_log "$log" "$dest/$(basename "$log")"
        done < <(find "$runtime" -maxdepth 3 -type f -name '*.log' 2>/dev/null)
    fi

    # Also collect from the runtime directory used during the test run.
    local test_runtime="$CI_POLAR_CLUSTER_ROOT/runtime"
    if [ -d "$test_runtime" ] && [ "$test_runtime" != "$runtime" ]; then
        local log
        while IFS= read -r log; do
            [ -n "$log" ] && trim_log "$log" "$dest/$(basename "$log")"
        done < <(find "$test_runtime" -maxdepth 3 -type f -name '*.log' 2>/dev/null)
    fi

    ci_log "collected ProxySQL logs into $dest"
}

# ------------------------------------------------------------------
# TAP output
# ------------------------------------------------------------------

collect_tap_output() {
    local src="$CI_LOG_DIR/test_output"
    if [ -d "$src" ]; then
        ci_log "TAP output is already under $src"
    else
        ci_warn "no TAP output directory found at $src"
    fi
}

collect_polar_logs
collect_proxysql_logs
collect_tap_output

# A short index makes the artifact navigable.
{
    echo "PolarDB CI logs"
    echo "==============="
    echo
    echo "summary.txt        pass/fail list of every test group"
    echo "*.log             per-step build and test logs"
    echo "polar-logs/       PolarDB server logs and the cluster configuration"
    echo "proxysql-logs/    ProxySQL error logs"
    echo "test_output/      TAP output produced by run_logged.sh"
} >"$CI_LOG_DIR/README.txt"

ci_log "logs collected in $CI_LOG_DIR"
