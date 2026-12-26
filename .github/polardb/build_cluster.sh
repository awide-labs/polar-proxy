#!/usr/bin/env bash
# Create the PolarDB CI cluster: one primary and two replicas.
#
# The upstream build.sh can create a cluster, but it assigns random ports to
# the replicas and it does not create the polar_monitor extension. The test
# harness needs stable replica ports (it reads them from the topology file)
# and it needs polar_monitor on the primary (the ProxySQL PolarDB monitor
# queries polar_node_type() and polar_is_available()).
#
# Therefore this script performs the cluster setup itself, using the binaries
# from the install prefix produced by build_polar.sh.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./common.sh
source "$SCRIPT_DIR/common.sh"

ci_refuse_root

# The PolarDB client binaries need the prefix's libpq.so.5 on the loader path.
ci_export_polar_env

BIN="$CI_POLAR_BASE_DIR/bin"
for tool in initdb pg_ctl psql pg_basebackup polar-initdb.sh; do
    if [ ! -e "$BIN/$tool" ]; then
        ci_die "missing PolarDB binary: $BIN/$tool (run build_polar.sh first)"
    fi
done

PRIMARY_DIR="$CI_POLAR_PRIMARY_DIR"
DATA_DIR="$CI_POLAR_DATA_DIR"
REPLICA1_DIR="${CI_POLAR_REPLICA_DIR_PREFIX}1"
REPLICA2_DIR="${CI_POLAR_REPLICA_DIR_PREFIX}2"

# The cluster lives under its own root so that the install prefix can be
# cached without carrying the data directories along.
mkdir -p "$CI_POLAR_CLUSTER_ROOT"

stop_cluster() {
    local dir
    for dir in "$PRIMARY_DIR" "$REPLICA1_DIR" "$REPLICA2_DIR"; do
        if [ -d "$dir" ]; then
            "$BIN/pg_ctl" -D "$dir" stop -mi -m fast >/dev/null 2>&1 || true
        fi
    done
}

stop_cluster

# Remove any stale cluster state. The install prefix is kept: it holds the
# binaries, not the data.
rm -rf "$PRIMARY_DIR" "$DATA_DIR" "$REPLICA1_DIR" "$REPLICA2_DIR"
mkdir -p "$DATA_DIR"

ci_log "Initializing PolarDB primary on port $CI_PRIMARY_PORT"

# initdb with trust authentication: the cluster only listens on the runner's
# loopback interface and the CI needs a password-free connection for the
# harness.
ci_run_logged polar_initdb \
    "$BIN/initdb" -D "$PRIMARY_DIR" -k -A trust -U "$CI_PG_USER" \
    --encoding=UTF8 --locale=C

# Apply the PolarDB sample configuration, then the CI-specific settings.
# polardb.conf.sample provides the shared_preload_libraries list and the
# localfs VFS settings the PolarDB storage engine expects.
cat "$CI_POLAR_SRC/src/backend/utils/misc/polardb.conf.sample" >>"$PRIMARY_DIR/postgresql.conf"

{
    echo ""
    echo "# --- PolarDB CI settings ---"
    echo "port = $CI_PRIMARY_PORT"
    echo "listen_addresses = '127.0.0.1'"
    echo "polar_datadir = 'file-dio://$DATA_DIR'"
    echo "unix_socket_directories = '$CI_POLAR_CLUSTER_ROOT'"
    # Transaction split must be on for the LSN/RFQ tests. It is already the
    # default, but the setting is made explicit so a future default change
    # cannot silently disable the feature under test.
    echo "polar_enable_xact_split = on"
    # The harness mutates backend GUCs with ALTER SYSTEM + reload while the
    # server is running, which requires ALTER SYSTEM to stay enabled.
    echo "allow_alter_system = on"
    echo "max_connections = 200"
    echo "log_min_messages = warning"
    echo "log_destination = 'stderr'"
    echo "logging_collector = off"
} >>"$PRIMARY_DIR/postgresql.conf"

# Allow password-free local connections for the harness.
{
    echo "local   all             all                                     trust"
    echo "host    all             all             127.0.0.1/32            trust"
    echo "host    all             all             ::1/128                 trust"
    echo "host    replication     all             127.0.0.1/32            trust"
} >>"$PRIMARY_DIR/pg_hba.conf"

# polar-initdb.sh sets up the shared PolarDB storage layout for the primary.
ci_run_logged polar_initdb_shared \
    bash -c "'$BIN/polar-initdb.sh' '$PRIMARY_DIR/' '$DATA_DIR/' primary localfs"

ci_log "Starting PolarDB primary"
ci_run_logged polar_start_primary \
    "$BIN/pg_ctl" -D "$PRIMARY_DIR" -l "$CI_LOG_DIR/polar-primary.log" \
    -o "--cluster-name=polardb-ci-primary" start -w

# Wait until the primary accepts connections.
ci_log "Waiting for the primary to accept connections"
ready=0
for _ in $(seq 1 60); do
    if "$BIN/psql" -h "$CI_PG_HOST" -p "$CI_PRIMARY_PORT" -U "$CI_PG_USER" \
        -d "$CI_PG_DATABASE" -A -t -c "SELECT 1;" >/dev/null 2>&1; then
        ready=1
        break
    fi
    sleep 1
done
if [ "$ready" != "1" ]; then
    ci_error "primary did not become ready; last 60 log lines:"
    tail -60 "$CI_LOG_DIR/polar-primary.log" >&2 || true
    ci_die "PolarDB primary failed to start."
fi

# ------------------------------------------------------------------
# Replicas
# ------------------------------------------------------------------

# create_replica <dir> <port> <slot-name>
#
# A PolarDB replica shares the primary's PolarDB data directory and uses
# replica.signal to enter read-only replica mode. The upstream build.sh
# creates it with polar-initdb.sh in "replica" mode, then copies the primary
# configuration and adds the replication settings.
create_replica() {
    local dir="$1"
    local port="$2"
    local slot="$3"

    ci_log "Creating replica $slot on port $port"

    mkdir -m 700 -p "$dir"
    ci_run_logged "polar_initdb_replica_$slot" \
        bash -c "'$BIN/polar-initdb.sh' '$dir/' '$DATA_DIR/' replica localfs"

    # Copy the primary configuration. Only the *.conf files are copied; the
    # data directory stays shared.
    cp "$PRIMARY_DIR"/*.conf "$dir/"

    {
        echo ""
        echo "# --- PolarDB CI replica settings ---"
        echo "port = $port"
        echo "primary_conninfo = 'host=$CI_PG_HOST port=$CI_PRIMARY_PORT dbname=$CI_PG_DATABASE application_name=$slot'"
        echo "primary_slot_name = $slot"
        echo "hot_standby = on"
    } >>"$dir/postgresql.conf"

    touch "$dir/replica.signal"

    # Create the physical replication slot on the primary before the replica
    # starts, otherwise the replica cannot attach.
    "$BIN/psql" -h "$CI_PG_HOST" -p "$CI_PRIMARY_PORT" -U "$CI_PG_USER" \
        -d "$CI_PG_DATABASE" -A -t -c \
        "SELECT pg_create_physical_replication_slot('$slot');" >/dev/null

    ci_run_logged "polar_start_replica_$slot" \
        "$BIN/pg_ctl" -D "$dir" -l "$CI_LOG_DIR/polar-$slot.log" \
        -o "--cluster-name=polardb-ci-$slot" start -w
}

create_replica "$REPLICA1_DIR" "$CI_REPLICA_PORT_1" "polardb_ci_replica1"
create_replica "$REPLICA2_DIR" "$CI_REPLICA_PORT_2" "polardb_ci_replica2"

# ------------------------------------------------------------------
# Replica readiness
# ------------------------------------------------------------------

ci_log "Waiting for the replicas to stream from the primary"
for port in "$CI_REPLICA_PORT_1" "$CI_REPLICA_PORT_2"; do
    ok=0
    for _ in $(seq 1 90); do
        state="$("$BIN/psql" -h "$CI_PG_HOST" -p "$port" -U "$CI_PG_USER" \
            -d "$CI_PG_DATABASE" -A -t -c "SELECT pg_is_in_recovery();" 2>/dev/null | tr -d '[:space:]')"
        if [ "$state" = "t" ]; then
            ok=1
            break
        fi
        sleep 1
    done
    if [ "$ok" != "1" ]; then
        ci_error "replica on port $port did not reach recovery state"
        tail -60 "$CI_LOG_DIR/polar-primary.log" >&2 || true
        ci_die "replica on port $port failed to start."
    fi
    ci_log "replica on port $port is in recovery"
done

# ------------------------------------------------------------------
# polar_monitor extension
# ------------------------------------------------------------------

# The ProxySQL PolarDB monitor runs this query against every backend:
#   SELECT polar_node_type(), polar_is_available(), CASE WHEN pg_is_in_recovery()
#          THEN pg_last_wal_replay_lsn()::text ELSE pg_current_wal_lsn()::text END
# polar_node_type() and polar_is_available() are provided by the polar_monitor
# extension, so the primary must carry it.
ci_log "Installing the polar_monitor extension on the primary"
ci_run_logged polar_create_extension \
    "$BIN/psql" -h "$CI_PG_HOST" -p "$CI_PRIMARY_PORT" -U "$CI_PG_USER" \
    -d "$CI_PG_DATABASE" -A -t -c "CREATE EXTENSION IF NOT EXISTS polar_monitor;"

node_type="$("$BIN/psql" -h "$CI_PG_HOST" -p "$CI_PRIMARY_PORT" -U "$CI_PG_USER" \
    -d "$CI_PG_DATABASE" -A -t -c "SELECT polar_node_type();" 2>/dev/null | tr -d '[:space:]')"
if [ "$node_type" != "primary" ]; then
    ci_die "polar_node_type() returned '$node_type' on the primary, expected 'primary'. The polar_monitor extension is not working."
fi
ci_log "polar_node_type() = $node_type"

# ------------------------------------------------------------------
# Topology file
# ------------------------------------------------------------------

# The harness reads the topology from an environment file. It is written
# outside the repository so no credential-bearing file is ever created in the
# working tree.
TOPOLOGY_FILE="$CI_POLAR_CLUSTER_ROOT/polardb-ci.env"
cat >"$TOPOLOGY_FILE" <<EOF
# Generated by .github/polardb/build_cluster.sh
POLARDB_TEST_ENV=host
POLARDB_AUTODETECT=1
POLARDB_ENDPOINTS="$CI_PG_HOST:$CI_PRIMARY_PORT $CI_PG_HOST:$CI_REPLICA_PORT_1 $CI_PG_HOST:$CI_REPLICA_PORT_2"

PROXYSQL_HOST=127.0.0.1
PROXYSQL_LISTEN_HOST=127.0.0.1

PROXYSQL_ADMIN_USER=admin
PROXYSQL_ADMIN_PASSWORD=admin
PROXYSQL_ADMIN_DATABASE=main
PROXYSQL_ADMIN_PGSSLMODE=disable
PROXYSQL_MYSQL_ADMIN_USER=admin
PROXYSQL_MYSQL_ADMIN_PASSWORD=admin

POLARDB_WRITER_HG=10
POLARDB_READER_HG=11
POLARDB_SELECT_RULE_ID=10000

PGDB=$CI_PG_DATABASE
PGUSER=$CI_PG_USER
PGPASSWORD=$CI_PG_PASSWORD
PGUSER_DIRECT=$CI_PG_USER
PGPASSWORD_DIRECT=$CI_PG_PASSWORD
PGSSLMODE=disable

# The DCS is not available in CI; the harness falls back to direct SQL for
# backend GUC changes.
POLARDB_DCS_MODE=direct
POLARDB_TIMEOUT_EDGE_TESTS=0
POLARDB_RUNTIME_DIR=$CI_POLAR_CLUSTER_ROOT/runtime
POLARDB_OUTPUT_DIR=$CI_LOG_DIR/test_output
EOF

export CI_POLAR_TOPOLOGY_FILE="$TOPOLOGY_FILE"
ci_log "Topology written to $TOPOLOGY_FILE"
cat "$TOPOLOGY_FILE"

ci_log "PolarDB cluster is ready."
