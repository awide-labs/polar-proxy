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

collect_proxysql_logs() {
    [ -d "$POLARDB_RUNTIME_DIR" ] || return 0

    local destination
    mkdir -p "$POLARDB_CI_LOG_DIR/proxysql"
    destination=$(cd "$POLARDB_CI_LOG_DIR/proxysql" && pwd)
    (cd "$POLARDB_RUNTIME_DIR" &&
        find . -type f -name proxysql.log -exec cp --parents -t "$destination" {} +)
}
trap collect_proxysql_logs EXIT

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

status=0

run_test() {
    local name="$1"
    local script="$2"

    echo "=== Running $name ==="
    if ! bash -c "$script"; then
        status=1
    fi
}

for test_script in test/polardb/test-tap/*_tap.sh; do
    run_test "$test_script" "$test_script"
done

# The unit tests pass thousands of test points; the job log gets the short
# form and the full output goes to $POLARDB_CI_LOG_DIR.
mkdir -p "$POLARDB_CI_LOG_DIR"
run_test "polardb/test-unit" "set -o pipefail;
    make -s -C test/polardb/test-unit -j$(nproc) check 2>&1 |
        tee '$POLARDB_CI_LOG_DIR/polardb-test-unit.log' |
        awk -f .ci/short-tap.awk"

run_test "test-c/libpq_lsn" "test/polardb/test-c/run_helper.sh libpq_lsn"
run_test "test-c/libpq_xact" "test/polardb/test-c/run_helper.sh libpq_xact"
run_test "test-c/libpq_row_run" "test/polardb/test-c/run_helper.sh libpq_row_run"

exit $status
