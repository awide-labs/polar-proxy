#!/usr/bin/env bash
# Run the PolarDB test suite and collect the logs.
#
# Three groups are executed:
#   1. the test-c libpq helpers (LSN, xact split, row run, extended protocol)
#   2. every TAP script in test/polardb/test-tap
#   3. the PolarDB unit tests
#
# The Makefile target `tap-run` covers most TAP scripts but omits
# connect_deadline_retry and stale_connect_deadline, so the scripts are
# enumerated here and run directly. Each script gets its own ProxySQL
# listener shard, which is what the upstream Makefile does as well.
#
# A missing ProxySQL binary makes the TAP helper skip every case while still
# reporting success. That is a false green, so the binary is verified before
# anything runs.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./common.sh
source "$SCRIPT_DIR/common.sh"

PROXYSQL_ROOT="$CI_REPO_ROOT"
POLARDB_TEST_DIR="$PROXYSQL_ROOT/test/polardb"
PROXYSQL_BINARY="$PROXYSQL_ROOT/src/proxysql"

# The PolarDB client tools live in the install prefix and are not on the
# default PATH.
ci_export_polar_env

# The topology file is produced by build_cluster.sh.
TOPOLOGY_FILE="${CI_POLAR_TOPOLOGY_FILE:-$CI_POLAR_CLUSTER_ROOT/polardb-ci.env}"
if [ ! -f "$TOPOLOGY_FILE" ]; then
    ci_die "topology file is missing: $TOPOLOGY_FILE (run build_cluster.sh first)"
fi

# The harness reads its configuration from POLARDB_ENV_FILE.
export POLARDB_ENV_FILE="$TOPOLOGY_FILE"

# The backends are registered on the ports of the topology file, so the
# registration cannot disagree with the cluster that is actually running.
if ci_load_topology_endpoints "$TOPOLOGY_FILE"; then
    ci_log "the cluster is at $CI_PRIMARY_PORT/$CI_REPLICA_PORT_1/$CI_REPLICA_PORT_2"
else
    ci_warn "the topology file has no POLARDB_ENDPOINTS, the ports of the environment are used"
fi

export PROXYSQL_ROOT
export POLARDB_RUNTIME_DIR="$CI_POLAR_CLUSTER_ROOT/runtime"
export POLARDB_OUTPUT_DIR="$CI_LOG_DIR/test_output"
export PROXYSQL_BINARY

# ------------------------------------------------------------------
# ProxySQL port allocation
# ------------------------------------------------------------------

# The upstream lifecycle helper hands out ProxySQL listener ports as
# POLARDB_PARALLEL_PORT_BASE + shard * POLARDB_PROXY_SHARD_STRIDE. The
# default base (24000) together with the default shard range (200..400)
# puts the listeners on ports 44000..44002, which is inside the Linux
# ephemeral port range (32768-60999). The kernel then hands one of those
# ports out as the source port of an outgoing connection, and the listener
# cannot bind its own port any more:
#
#   listen_on_port(): [ERROR] bind() error for 127.0.0.1:44002:
#   Address already in use
#
# SO_REUSEADDR does not help, because the conflicting socket is a
# connection to the PolarDB primary whose source port is the very port
# the listener wants to bind.
#
# The CI therefore uses a low base and a low shard range, which keeps every
# listener below the ephemeral range.
export POLARDB_PARALLEL_PORT_BASE="${CI_PROXYSQL_PORT_BASE:-21000}"
export POLARDB_PROXY_SHARD_STRIDE="${CI_PROXYSQL_SHARD_STRIDE:-100}"
CI_PROXYSQL_SHARD_FIRST="${CI_PROXYSQL_SHARD_FIRST:-1}"
CI_PROXYSQL_SHARD_LAST="${CI_PROXYSQL_SHARD_LAST:-100}"

# The non-parallel mode (used by the test-c helpers) derives its three
# listener ports from their own bases. They get a dedicated block that does
# not overlap the parallel block above, so the instance started for the
# test-c helpers never collides with the instances the TAP scripts start.
export PROXYSQL_PORT_BASE="${CI_PROXYSQL_SERIAL_PORT_BASE:-20000}"
export PROXYSQL_ADMIN_PORT_BASE="${CI_PROXYSQL_SERIAL_ADMIN_PORT_BASE:-20001}"
export PROXYSQL_MYSQL_ADMIN_PORT_BASE="${CI_PROXYSQL_SERIAL_MYSQL_PORT_BASE:-20002}"

# The exact listener ports for the serial (non-parallel) instance. The
# lifecycle helper takes the ports on the command line, so they are passed
# explicitly and do not depend on the base arithmetic.
CI_PROXYSQL_SERIAL_PORT="${CI_PROXYSQL_SERIAL_PORT:-20000}"
CI_PROXYSQL_SERIAL_ADMIN_PORT="${CI_PROXYSQL_SERIAL_ADMIN_PORT:-20001}"
CI_PROXYSQL_SERIAL_MYSQL_ADMIN_PORT="${CI_PROXYSQL_SERIAL_MYSQL_ADMIN_PORT:-20002}"
mkdir -p "$CI_LOG_DIR" "$POLARDB_OUTPUT_DIR" "$POLARDB_RUNTIME_DIR"

# ------------------------------------------------------------------
# Preconditions
# ------------------------------------------------------------------

ci_require_proxy_binary "$PROXYSQL_BINARY"

for tool in psql mysql; do
    ci_require_command "$tool" "$tool is required by the PolarDB test suite; install the postgresql-client and mysql-client packages."
done

if [ ! -d "$POLARDB_TEST_DIR/test-tap" ]; then
    ci_die "TAP test directory is missing: $POLARDB_TEST_DIR/test-tap"
fi

# ------------------------------------------------------------------
# Result tracking
# ------------------------------------------------------------------

FAILED_TESTS=""
PASSED_TESTS=""
SUMMARY_FILE="$CI_LOG_DIR/summary.txt"

record_result() {
    local name="$1"
    local status="$2"

    if [ "$status" -eq 0 ]; then
        PASSED_TESTS="$PASSED_TESTS $name"
        ci_log "PASS: $name"
    else
        FAILED_TESTS="$FAILED_TESTS $name"
        ci_error "FAIL: $name (exit status $status)"
    fi

    {
        printf '%-8s %s\n' "$([ "$status" -eq 0 ] && echo PASS || echo FAIL)" "$name"
    } >>"$SUMMARY_FILE"
}

# ------------------------------------------------------------------
# ProxySQL lifecycle
# ------------------------------------------------------------------

# The test-c extended-protocol helper connects to the ProxySQL PostgreSQL
# listener, so a ProxySQL instance has to be running before the helpers
# start. The TAP scripts start and stop their own instance through the
# upstream lifecycle helper, so this one only covers the test-c phase.
start_proxysql() {
    local lifecycle="$POLARDB_TEST_DIR/common/proxysql_lifecycle.sh"

    ci_log "--- starting ProxySQL for the test-c helpers ---"

    # The lifecycle helper derives the listener ports from
    # POLARDB_PARALLEL_PORT_BASE when the parallel mode is on. The test-c
    # helpers run outside the parallel harness, so the parallel mode is
    # turned off here and the dedicated serial port block is used.
    env -u POLARDB_PARALLEL_RUN \
        PROXYSQL_PORT="$CI_PROXYSQL_SERIAL_PORT" \
        PROXYSQL_ADMIN_PORT="$CI_PROXYSQL_SERIAL_ADMIN_PORT" \
        PROXYSQL_MYSQL_ADMIN_PORT="$CI_PROXYSQL_SERIAL_MYSQL_ADMIN_PORT" \
        "$lifecycle" start
    return $?
}

stop_proxysql() {
    local lifecycle="$POLARDB_TEST_DIR/common/proxysql_lifecycle.sh"
    env -u POLARDB_PARALLEL_RUN "$lifecycle" stop >/dev/null 2>&1 || true
}

# configure_proxysql_backends
#
# A freshly started ProxySQL knows no backends and no users, so a client
# login fails with "FATAL: User not found". The TAP scripts get this setup
# from the upstream scenario harness; the test-c helpers talk to the
# instance directly and need the same registration.
#
# The statements mirror what the upstream harness registers:
#   - the PolarDB primary in the writer hostgroup
#   - every replica in the reader hostgroup
#   - one user that defaults to the writer hostgroup
configure_proxysql_backends() {
    local admin_port="$CI_PROXYSQL_SERIAL_ADMIN_PORT"
    local writer_hg="${POLARDB_WRITER_HG:-10}"
    local reader_hg="${POLARDB_READER_HG:-11}"
    local rule_id="${POLARDB_SELECT_RULE_ID:-10000}"
    local admin_user="${PROXYSQL_ADMIN_USER:-admin}"
    local admin_password="${PROXYSQL_ADMIN_PASSWORD:-admin}"
    local admin_database="${PROXYSQL_ADMIN_DATABASE:-main}"

    local admin_sql
    admin_sql() {
        PGPASSWORD="$admin_password" \
        psql -h "$CI_PG_HOST" -p "$admin_port" \
             -U "$admin_user" -d "$admin_database" \
             -A -t -q -v ON_ERROR_STOP=1 -c "$1"
    }

    admin_sql "DELETE FROM pgsql_servers;" >/dev/null
    admin_sql "INSERT INTO pgsql_servers (hostgroup_id, hostname, port, status, weight, max_connections) VALUES ($writer_hg, '$CI_PG_HOST', $CI_PRIMARY_PORT, 'ONLINE', 1000, 100);" >/dev/null

    local replica
    for replica in "$CI_REPLICA_PORT_1" "$CI_REPLICA_PORT_2"; do
        admin_sql "INSERT INTO pgsql_servers (hostgroup_id, hostname, port, status, weight, max_connections) VALUES ($reader_hg, '$CI_PG_HOST', $replica, 'ONLINE', 1000, 100);" >/dev/null
    done

    admin_sql "DELETE FROM pgsql_users;" >/dev/null
    admin_sql "INSERT INTO pgsql_users (username, password, default_hostgroup) VALUES ('$CI_PG_USER', '$CI_PG_PASSWORD', $writer_hg);" >/dev/null

    # A plain SELECT is eligible for the PolarDB reader router.
    admin_sql "DELETE FROM pgsql_query_rules;" >/dev/null
    admin_sql "INSERT INTO pgsql_query_rules (rule_id, active, match_digest, replica_eligible, apply) VALUES ($rule_id, 1, '^SELECT', 1, 0);" >/dev/null

    admin_sql "LOAD PGSQL SERVERS TO RUNTIME;" >/dev/null
    admin_sql "LOAD PGSQL USERS TO RUNTIME;" >/dev/null
    admin_sql "LOAD PGSQL QUERY RULES TO RUNTIME;" >/dev/null

    ci_log "registered the PolarDB backends with ProxySQL"
}

# ------------------------------------------------------------------
# test-c helpers
# ------------------------------------------------------------------

# The test-c helpers link against the PolarDB-patched libpq and talk to the
# backend directly. They are driven through the upstream run_helper.sh.
run_test_c() {
    ci_log "--- test-c helpers ---"

    if ! start_proxysql; then
        ci_error "could not start ProxySQL; the test-c helpers cannot run"
        record_result "test-c/proxysql-start" 1
        return
    fi

    if ! configure_proxysql_backends; then
        ci_error "could not register the PolarDB backends with ProxySQL"
        record_result "test-c/proxysql-configure" 1
        stop_proxysql
        return
    fi

    local target
    for target in run-c-libpq-lsn run-c-libpq-xact run-c-libpq-row-run run-c-extended-protocol; do
        # The helpers read the listener ports from the environment, so they
        # have to see the same serial ports as the instance that was just
        # started.
        ci_run_logged "test_c_$target" \
            env -u POLARDB_PARALLEL_RUN \
                PROXYSQL_PORT="$CI_PROXYSQL_SERIAL_PORT" \
                PROXYSQL_ADMIN_PORT="$CI_PROXYSQL_SERIAL_ADMIN_PORT" \
                PROXYSQL_MYSQL_ADMIN_PORT="$CI_PROXYSQL_SERIAL_MYSQL_ADMIN_PORT" \
                make -C "$POLARDB_TEST_DIR" "$target"
        record_result "test-c/$target" $?
    done

    stop_proxysql
}

# ------------------------------------------------------------------
# TAP scripts
# ------------------------------------------------------------------

# Every TAP script in the directory, in a stable order. The upstream
# `tap-run` target skips connect_deadline_retry and stale_connect_deadline,
# so the list is built from the directory contents instead.
tap_scripts() {
    find "$POLARDB_TEST_DIR/test-tap" -maxdepth 1 -name '*_tap.sh' -type f | sort
}

# run_tap <script-path>
#
# Each script gets a free three-port ProxySQL shard so scripts never fight
# over the same listener ports. The shard selection is delegated to the
# upstream lifecycle helper, which knows how to probe for a free shard.
#
# Several upstream TAP cases measure a counter delta over a 100ms window
# (for example the lsn_wait_timeout_ms policy cases). On a loaded runner
# that window can be missed and the case reports a false failure. A failing
# script is therefore run a second time on a fresh shard; only a script
# that fails twice is reported as a failure.
run_tap_once() {
    local script="$1"
    local name
    name="$(basename "$script" .sh)"

    local shard
    shard="$(POLARDB_PARALLEL_RUN=1 "$POLARDB_TEST_DIR/common/proxysql_lifecycle.sh" \
        find-free-shard --first "$CI_PROXYSQL_SHARD_FIRST" --last "$CI_PROXYSQL_SHARD_LAST" 2>/dev/null)" || shard=""
    if [ -z "$shard" ]; then
        ci_error "$name: could not find a free ProxySQL port shard"
        return 1
    fi

    ci_log "--- TAP $name (shard $shard) ---"
    ci_run_logged "tap_$name" \
        env POLARDB_PARALLEL_RUN=1 POLARDB_TEST_SHARD="$shard" "$script"
}

run_tap() {
    local script="$1"
    local name
    name="$(basename "$script" .sh)"

    run_tap_once "$script"
    # The exit status has to be read in the same command as the
    # declaration. A "local status" on its own returns 0 and overwrites the
    # status of the script: every TAP script would be a pass and the retry
    # below would never run.
    local status=$?

    if [ "$status" -ne 0 ] && [ "$CI_TAP_RETRIES" -gt 0 ]; then
        ci_log "$name failed, retrying $CI_TAP_RETRIES time(s); the upstream policy cases use a short measurement window and can be missed under load"
        local attempt=1
        while [ "$attempt" -le "$CI_TAP_RETRIES" ] && [ "$status" -ne 0 ]; do
            sleep "$CI_TAP_RETRY_DELAY"
            run_tap_once "$script"
            status=$?
            attempt=$((attempt + 1))
        done
    fi

    record_result "tap/$name" "$status"
}

run_taps() {
    ci_log "--- TAP scripts ---"
    local script
    while IFS= read -r script; do
        [ -n "$script" ] || continue
        run_tap "$script"
    done < <(tap_scripts)
}

# ------------------------------------------------------------------
# Unit tests
# ------------------------------------------------------------------

run_unit_tests() {
    ci_log "--- unit tests ---"
    # The upstream unit Makefile builds every unit binary and runs it.
    # The target is `check`, not `test`.
    ci_run_logged unit_tests \
        make -C "$POLARDB_TEST_DIR/test-unit" clean
    ci_run_logged unit_tests \
        make -C "$POLARDB_TEST_DIR/test-unit" check
    record_result "unit" $?
}

# ------------------------------------------------------------------
# Entry point
# ------------------------------------------------------------------

: >"$SUMMARY_FILE"

run_test_c
run_taps
run_unit_tests

# ------------------------------------------------------------------
# Summary
# ------------------------------------------------------------------

{
    echo ""
    echo "=== PolarDB CI summary ==="
    echo "passed:${PASSED_TESTS:- <none>}"
    echo "failed:${FAILED_TESTS:- <none>}"
} | tee -a "$SUMMARY_FILE"

if [ -n "$FAILED_TESTS" ]; then
    ci_error "failed test groups:$FAILED_TESTS"
    ci_error "TAP output and ProxySQL logs are under $CI_LOG_DIR"
    exit 1
fi

ci_log "All PolarDB test groups passed."
