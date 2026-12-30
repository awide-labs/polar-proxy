#!/bin/bash
# Starts the test cluster, a primary and two replicas, with the build.sh of
# the Polar sources that .ci/build-polar.sh built and installed.
set -euo pipefail

POLARDB_MAJOR_VERSION="${POLARDB_MAJOR_VERSION:-17}"
POLARDB_BASE_DIR="${POLARDB_BASE_DIR:-/var/lib/polardb-ci}"
POLAR_SRC_DIR="${POLAR_SRC_DIR:-/tmp/polar}"
POLARDB_RUN_USER="postgres"

# Pre-defined, fixed ports (override via env if a runner needs different ones).
PRIMARY_PORT="${POLARDB_CI_PRIMARY_PORT:-5432}"
REPLICA1_PORT="${POLARDB_CI_REPLICA1_PORT:-5433}"
REPLICA2_PORT="${POLARDB_CI_REPLICA2_PORT:-5434}"

# The directories build.sh --prefix=$POLARDB_BASE_DIR uses.
dir_prefix="$POLARDB_BASE_DIR/tmp_polardb_pg_${POLARDB_MAJOR_VERSION}"
bin_dir="${dir_prefix}_base/bin"
primary_dir="${dir_prefix}_primary"

if [ ! -x "$bin_dir/postgres" ]; then
    echo "ERROR: no Polar in ${dir_prefix}_base; build it with .ci/build-polar.sh" >&2
    exit 1
fi

run_as_pg() {
    runuser -u "$POLARDB_RUN_USER" -- "$@"
}

# The CI collects the server log of every node. With the logging collector
# off, the server writes to stderr, and the log of a node that failed is
# not in the artifact. The collector needs a restart, not a reload.
enable_server_logging() {
    local data_dir="$1"

    {
        echo ""
        echo "# The CI collects the server log of every node."
        echo "logging_collector = on"
        echo "log_directory = 'log'"
        echo "log_filename = 'postgresql-%Y-%m-%d_%H%M%S.log'"
    } >>"$data_dir/postgresql.conf"
}

echo "=== Initializing the cluster ==="
cd "$POLAR_SRC_DIR"
# build.sh records the primary port there for the regression tests.
touch src/Makefile.precheck
chown "$POLARDB_RUN_USER" src/Makefile.precheck
run_as_pg ./build.sh --prefix="$POLARDB_BASE_DIR" --port="$PRIMARY_PORT" --nc --wr=2

# build.sh starts the replicas on random ports and leaves transaction
# splitting off.
echo "polar_enable_xact_split = on" >>"$primary_dir/postgresql.conf"
enable_server_logging "$primary_dir"
run_as_pg "$bin_dir/pg_ctl" -D "$primary_dir" restart -w -m fast
for i in 1 2; do
    port_var="REPLICA${i}_PORT"
    replica_dir="${dir_prefix}_replica$i"
    printf 'port = %s\npolar_enable_xact_split = on\n' "${!port_var}" \
        >>"$replica_dir/postgresql.conf"
    enable_server_logging "$replica_dir"
    run_as_pg "$bin_dir/pg_ctl" -D "$replica_dir" restart -w -m fast
done

echo "=== Creating polar_monitor extension on the primary ==="
run_as_pg "$bin_dir/psql" -h127.0.0.1 -p"$PRIMARY_PORT" postgres \
    -c "CREATE EXTENSION IF NOT EXISTS polar_monitor;"

echo "=== PolarDB cluster ready ==="
echo "  primary:  127.0.0.1:$PRIMARY_PORT"
echo "  replica1: 127.0.0.1:$REPLICA1_PORT"
echo "  replica2: 127.0.0.1:$REPLICA2_PORT"
