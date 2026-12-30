#!/bin/bash
# Runs the test/polardb/ TAP suite against the cluster brought up by
# .ci/setup-polardb-cluster.sh
set -euo pipefail

# The unit tests rebuild libproxysql.a; compile them like .ci/build.sh.
# shellcheck source=.ci/cc-env.sh
source "$(dirname "${BASH_SOURCE[0]}")/cc-env.sh"

# test/polardb's env.sh/scenario helpers call plain unqualified `psql`. The
# apt-installed postgresql-client on ubuntu:26.04 is a newer major version
# than the bundled PolarDB PG15 client and can fail/behave incompatibly
# against this custom PolarDB backend, which env.sh's role-check swallows
# silently (stderr redirected to /dev/null) - surfacing only as "topology
# unavailable". Put the matching bundled client first in PATH instead.
export POLARDB_MAJOR_VERSION="${POLARDB_MAJOR_VERSION:-17}"
POLARDB_BASE_DIR="${POLARDB_BASE_DIR:-/var/lib/polardb-ci}"
POLARDB_CI_LOG_DIR="${POLARDB_CI_LOG_DIR:-$PWD/ci-logs}"
export POLARDB_RUNTIME_DIR="${POLARDB_RUNTIME_DIR:-${TMPDIR:-/tmp}/proxysql-polardb-ci-${CI_JOB_ID:-$$}}"
export PATH="$POLARDB_BASE_DIR/tmp_polardb_pg_${POLARDB_MAJOR_VERSION}_base/bin:$PATH"
# The bundled client loads the bundled libpq, which is not on the default
# library path. Without it the client fails to start, and the readiness
# check of the ProxySQL instance never succeeds.
export LD_LIBRARY_PATH="$POLARDB_BASE_DIR/tmp_polardb_pg_${POLARDB_MAJOR_VERSION}_base/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"

# The maximum size of a collected log file. A failing run can produce
# hundreds of megabytes of server log, and the interesting part of a large
# log is always at the end.
POLARDB_CI_MAX_LOG_BYTES="${POLARDB_CI_MAX_LOG_BYTES:-10485760}"   # 10 MiB

# How many times a failing test group is run again. Several of the upstream
# policy cases measure a counter delta over a short window; on a loaded
# runner that window can be missed and the case reports a false failure.
POLARDB_CI_TEST_RETRIES="${POLARDB_CI_TEST_RETRIES:-1}"
export POLARDB_CI_TEST_RETRY_DELAY="${POLARDB_CI_TEST_RETRY_DELAY:-10}"

# How many times the ProxySQL instance of the extended-protocol helper is
# started before the group is reported as failed.
export POLARDB_CI_INSTANCE_ATTEMPTS="${POLARDB_CI_INSTANCE_ATTEMPTS:-3}"

# ------------------------------------------------------------------
# Log collection
# ------------------------------------------------------------------

# trim_log FILE DEST
#
# Keeps the tail of the file, because the failure is at the end of the log.
trim_log() {
    local src="$1"
    local dest="$2"

    [ -f "$src" ] || return 0

    local size
    size=$(stat -c %s "$src" 2>/dev/null || echo 0)
    if [ "$size" -le "$POLARDB_CI_MAX_LOG_BYTES" ]; then
        cp -f "$src" "$dest" 2>/dev/null || true
        return 0
    fi

    tail -c "$POLARDB_CI_MAX_LOG_BYTES" "$src" >"$dest" 2>/dev/null || true
    # Mark the truncation so the file is not mistaken for the full log.
    printf '\n[truncated: the first %s bytes were removed by the CI log collector]\n' \
        "$((size - POLARDB_CI_MAX_LOG_BYTES))" >>"$dest" 2>/dev/null || true
}

collect_proxysql_logs() {
    [ -d "$POLARDB_RUNTIME_DIR" ] || return 0

    local destination
    mkdir -p "$POLARDB_CI_LOG_DIR/proxysql"
    destination=$(cd "$POLARDB_CI_LOG_DIR/proxysql" && pwd)
    (cd "$POLARDB_RUNTIME_DIR" &&
        find . -type f -name proxysql.log -exec cp --parents -t "$destination" {} +)
}

# The server log of every node of the cluster. It is only there when the
# logging collector is on, which .ci/setup-polardb-cluster.sh turns on.
collect_polar_logs() {
    local dir_prefix="$POLARDB_BASE_DIR/tmp_polardb_pg_${POLARDB_MAJOR_VERSION}"
    local destination="$POLARDB_CI_LOG_DIR/polar-logs"

    local node
    for node in "$dir_prefix"_primary "$dir_prefix"_replica1 "$dir_prefix"_replica2; do
        [ -d "$node/log" ] || continue

        local name
        name=$(basename "$node")
        mkdir -p "$destination/$name"

        local log
        for log in "$node"/log/*.log; do
            [ -f "$log" ] || continue
            trim_log "$log" "$destination/$name/$(basename "$log")"
        done

        # The configuration of the running cluster is the first thing to
        # check when a topology problem shows up.
        local conf
        for conf in postgresql.conf pg_hba.conf; do
            if [ -f "$node/$conf" ]; then
                cp -f "$node/$conf" "$destination/$name.$conf" 2>/dev/null || true
            fi
        done
    done
}

collect_logs() {
    collect_proxysql_logs
    collect_polar_logs
}
trap collect_logs EXIT

export POLARDB_AUTODETECT=0
export PRIMARY_HOST=127.0.0.1
export PRIMARY_PORT="${POLARDB_CI_PRIMARY_PORT:-5432}"
export REPLICA_HOST=127.0.0.1
export REPLICA_PORT="${POLARDB_CI_REPLICA1_PORT:-5433}"
export REPLICA2_HOST=127.0.0.1
export REPLICA2_PORT="${POLARDB_CI_REPLICA2_PORT:-5434}"

export PGUSER=postgres
export PGPASSWORD=postgres
export PGUSER_DIRECT=postgres
export PGPASSWORD_DIRECT=postgres

export POLARDB_DCS_MODE=direct
export POLARDB_TIMEOUT_EDGE_TESTS=1

# The hostgroups of the PolarDB routing: the primary is the writer, the
# replicas are the readers.
export POLARDB_WRITER_HG="${POLARDB_WRITER_HG:-10}"
export POLARDB_READER_HG="${POLARDB_READER_HG:-11}"

# ------------------------------------------------------------------
# Preflight checks
# ------------------------------------------------------------------

# The TAP helpers skip every case and report success when the ProxySQL
# binary is missing, and the test-c helpers need the PolarDB-patched libpq.
# Both failures are silent, so they are checked before anything runs: a
# green run without a single test is worse than a red one.
PROXYSQL_BINARY="${PROXYSQL_BINARY:-$PWD/src/proxysql}"
POLARDB_LIBPQ_DIR="$PWD/deps/postgresql/postgresql/src/interfaces/libpq"

require_proxy_binary() {
    if [ ! -x "$PROXYSQL_BINARY" ]; then
        echo "ERROR: the ProxySQL binary is missing: $PROXYSQL_BINARY" >&2
        echo "The TAP helpers would skip every case and report success." >&2
        exit 1
    fi
}

require_patched_libpq() {
    local libpq=""
    local candidate
    for candidate in "$POLARDB_LIBPQ_DIR/libpq.so" "$POLARDB_LIBPQ_DIR/libpq.a"; do
        if [ -e "$candidate" ]; then
            libpq="$candidate"
            break
        fi
    done

    if [ -z "$libpq" ]; then
        echo "ERROR: the vendored libpq is missing: $POLARDB_LIBPQ_DIR" >&2
        echo "Build it with: make -C deps postgresql POLARDB_PROXY=1" >&2
        exit 1
    fi

    # The patched libpq provides PQgetLSN and friends; the unpatched one does
    # not, and the test-c helpers fail to link or load against it.
    local symbols
    symbols=$(nm -D "$libpq" 2>/dev/null || nm "$libpq" 2>/dev/null || true)
    case "$symbols" in
        *PQgetLSN*)
            ;;
        *)
            echo "ERROR: $libpq is not the PolarDB-patched libpq (PQgetLSN is missing)." >&2
            echo "Build it with: make -C deps postgresql POLARDB_PROXY=1" >&2
            exit 1
            ;;
    esac
}

# ------------------------------------------------------------------
# Result tracking
# ------------------------------------------------------------------

FAILED_TESTS=""
PASSED_TESTS=""
RETRIED_TESTS=""
SUMMARY_FILE="$POLARDB_CI_LOG_DIR/summary.txt"

record_result() {
    local name="$1"
    local status="$2"
    local retried="${3:-0}"

    mkdir -p "$POLARDB_CI_LOG_DIR"

    if [ "$status" -ne 0 ]; then
        FAILED_TESTS="$FAILED_TESTS $name"
        printf 'FAIL     %s\n' "$name" >>"$SUMMARY_FILE"
        return
    fi

    PASSED_TESTS="$PASSED_TESTS $name"
    if [ "$retried" -eq 1 ]; then
        # A group that fails and passes on the retry is reported as such: a
        # plain pass would hide an intermittent failure.
        RETRIED_TESTS="$RETRIED_TESTS $name"
        printf 'PASS*    %s (passed on the retry)\n' "$name" >>"$SUMMARY_FILE"
    else
        printf 'PASS     %s\n' "$name" >>"$SUMMARY_FILE"
    fi
}

# run_test NAME COMMAND
#
# A failing group is run again, because several of the upstream policy cases
# measure a counter delta over a short window that a loaded runner can miss.
# The retry is reported separately, so an intermittent failure does not look
# like a plain pass.
run_test() {
    local name="$1"
    local script="$2"

    echo "=== Running $name ==="
    local status=0
    bash -c "$script" || status=$?

    local retried=0
    local attempt=1
    while [ "$status" -ne 0 ] && [ "$attempt" -le "$POLARDB_CI_TEST_RETRIES" ]; do
        echo "=== Retrying $name (attempt $attempt of $POLARDB_CI_TEST_RETRIES) ==="
        sleep "$POLARDB_CI_TEST_RETRY_DELAY"
        retried=1
        status=0
        bash -c "$script" || status=$?
        attempt=$(( attempt + 1 ))
    done

    record_result "$name" "$status" "$retried"
}

# ------------------------------------------------------------------
# The extended-protocol helper
# ------------------------------------------------------------------

# The helper talks to ProxySQL, so it needs an instance with the PolarDB
# backends registered. The TAP scripts bring their own instance up; this one
# is started and stopped here.
#
# run_test runs the command with "bash -c", which is a new shell, so the
# function is exported to be found there.
run_extended_protocol_test() {
    local lifecycle="test/polardb/common/proxysql_lifecycle.sh"

    local admin_user="${PROXYSQL_ADMIN_USER:-admin}"
    local admin_password="${PROXYSQL_ADMIN_PASSWORD:-admin}"
    local admin_database="${PROXYSQL_ADMIN_DATABASE:-main}"

    # The instance is started the way the TAP scripts start theirs: the
    # parallel mode with a free port shard and the explicit listener ports.
    # The shard keeps the listeners away from the ports of the other test
    # groups.
    #
    # A ProxySQL instance that does not become ready in time keeps its
    # listeners, so the attempt is stopped and repeated on the next shard.
    # The TAP scripts meet the same race on a loaded machine.
    local attempt=0
    local status=1
    local mysql_admin_port=""
    local admin_port=""
    local proxy_port=""
    local data_dir=""

    # The defaults of test/polardb/common/env.sh, which the lifecycle
    # helper uses when it derives the ports of a shard.
    local base="${POLARDB_PARALLEL_PORT_BASE:-24000}"
    local stride="${POLARDB_PROXY_SHARD_STRIDE:-100}"

    while [ "$attempt" -lt "$POLARDB_CI_INSTANCE_ATTEMPTS" ]; do
        attempt=$(( attempt + 1 ))

        local shard
        shard=$(POLARDB_PARALLEL_RUN=1 "$lifecycle" find-free-shard) || shard=""
        if [ -z "$shard" ]; then
            echo "ERROR: no free ProxySQL port shard for the extended-protocol helper" >&2
            return 1
        fi

        mysql_admin_port=$((base + shard * stride))
        admin_port=$((mysql_admin_port + 1))
        proxy_port=$((mysql_admin_port + 2))

        # The data dir carries the pid and the attempt, so that a run never
        # meets the instance of an earlier one.
        data_dir="$POLARDB_RUNTIME_DIR/proxysql_test_c_$$_${attempt}"

        status=0
        POLARDB_PARALLEL_RUN=1 "$lifecycle" start \
            --data-dir "$data_dir" \
            --admin-port "$admin_port" \
            --proxy-port "$proxy_port" \
            --mysql-admin-port "$mysql_admin_port" || status=$?

        if [ "$status" -eq 0 ]; then
            break
        fi

        # The instance stays alive when it does not become ready, and it
        # holds the ports of the shard. It has to be stopped here, or the
        # next attempt meets the ports of the failed one.
        POLARDB_PARALLEL_RUN=1 "$lifecycle" stop \
            --data-dir "$data_dir" >/dev/null 2>&1 || true
        echo "WARNING: the ProxySQL instance of the extended-protocol helper did not start on shard $shard" >&2
        sleep "$POLARDB_CI_TEST_RETRY_DELAY"
    done

    if [ "$status" -ne 0 ]; then
        echo "ERROR: the ProxySQL instance of the extended-protocol helper did not start" >&2
        return 1
    fi

    admin_sql() {
        PGPASSWORD="$admin_password" \
            psql -h 127.0.0.1 -p "$admin_port" \
                 -U "$admin_user" -d "$admin_database" \
                 -A -t -q -v ON_ERROR_STOP=1 -c "$1"
    }

    # A fresh instance knows no backends and no users, so a client login
    # fails with "FATAL: User not found". The registration mirrors what the
    # upstream scenario harness does.
    admin_sql "DELETE FROM pgsql_servers;" >/dev/null
    admin_sql "INSERT INTO pgsql_servers (hostgroup_id, hostname, port, status, weight, max_connections) VALUES ($POLARDB_WRITER_HG, '$PRIMARY_HOST', $PRIMARY_PORT, 'ONLINE', 1000, 100);" >/dev/null
    admin_sql "INSERT INTO pgsql_servers (hostgroup_id, hostname, port, status, weight, max_connections) VALUES ($POLARDB_READER_HG, '$REPLICA_HOST', $REPLICA_PORT, 'ONLINE', 1000, 100);" >/dev/null
    admin_sql "INSERT INTO pgsql_servers (hostgroup_id, hostname, port, status, weight, max_connections) VALUES ($POLARDB_READER_HG, '$REPLICA2_HOST', $REPLICA2_PORT, 'ONLINE', 1000, 100);" >/dev/null

    admin_sql "DELETE FROM pgsql_users;" >/dev/null
    admin_sql "INSERT INTO pgsql_users (username, password, default_hostgroup) VALUES ('$PGUSER', '$PGPASSWORD', $POLARDB_WRITER_HG);" >/dev/null

    admin_sql "LOAD PGSQL SERVERS TO RUNTIME;" >/dev/null
    admin_sql "LOAD PGSQL USERS TO RUNTIME;" >/dev/null

    PROXYSQL_PORT="$proxy_port" \
    PROXYSQL_ADMIN_PORT="$admin_port" \
    PROXYSQL_MYSQL_ADMIN_PORT="$mysql_admin_port" \
        test/polardb/test-c/run_helper.sh extended_protocol || status=$?

    POLARDB_PARALLEL_RUN=1 "$lifecycle" stop \
        --data-dir "$data_dir" >/dev/null 2>&1 || true
    return "$status"
}
export -f run_extended_protocol_test

# ------------------------------------------------------------------
# The tests
# ------------------------------------------------------------------

require_proxy_binary
require_patched_libpq

mkdir -p "$POLARDB_CI_LOG_DIR"
: >"$SUMMARY_FILE"

for test_script in test/polardb/test-tap/*_tap.sh; do
    run_test "$test_script" "$test_script"
done

# The unit tests pass thousands of test points; the job log gets the short
# form and the full output goes to $POLARDB_CI_LOG_DIR.
run_test "polardb/test-unit" "set -o pipefail;
    make -s -C test/polardb/test-unit -j$(nproc) check 2>&1 |
        tee '$POLARDB_CI_LOG_DIR/polardb-test-unit.log' |
        awk -f .ci/short-tap.awk"

run_test "test-c/libpq_lsn" "test/polardb/test-c/run_helper.sh libpq_lsn"
run_test "test-c/libpq_xact" "test/polardb/test-c/run_helper.sh libpq_xact"
run_test "test-c/libpq_row_run" "test/polardb/test-c/run_helper.sh libpq_row_run"
run_test "test-c/extended_protocol" "run_extended_protocol_test"

{
    echo ""
    echo "=== PolarDB CI summary ==="
    echo "passed:${PASSED_TESTS}"
    echo "retried:${RETRIED_TESTS:- <none>}"
    if [ -n "$FAILED_TESTS" ]; then
        echo "failed:$FAILED_TESTS"
    else
        echo "failed: <none>"
    fi
} >>"$SUMMARY_FILE"

if [ -n "$FAILED_TESTS" ]; then
    echo "=== Failed test groups: $FAILED_TESTS ===" >&2
    echo "The logs are under $POLARDB_CI_LOG_DIR" >&2
    exit 1
fi

echo "=== All test groups passed ==="
echo "The logs are under $POLARDB_CI_LOG_DIR"
