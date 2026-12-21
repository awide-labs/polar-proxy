#!/usr/bin/env bash
# TAP integration test for SCRAM-SHA-256 verifiers in pgsql_users.
#
# Covers:
#   - pgsql_users.password holds the backend's SCRAM verifier, not the
#     password, and the password reaches no file in the data directory;
#   - a client logs in through the proxy with the password, and the proxy
#     logs in to the writer and the replicas under backend scram-sha-256
#     rules with the keys from that login;
#   - transaction-split warmup opens reader connections with the same keys;
#   - a wrong password, the verifier itself, an unknown user and an MD5 hash
#     under the SCRAM minimum all fail with the same error.
#

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=../common/env.sh
source "$SCRIPT_DIR/../common/env.sh"
# shellcheck source=../lib/tap_core.sh
source "$SCRIPT_DIR/../lib/tap_core.sh"
# shellcheck source=../lib/tap_polardb.sh
source "$SCRIPT_DIR/../lib/tap_polardb.sh"

PROXYSQL_BINARY="${PROXYSQL_BINARY:-$PROXYSQL_ROOT/src/proxysql}"
PROXYSQL_WRAPPER="${PROXYSQL_WRAPPER:-$SCRIPT_DIR/../common/proxysql_lifecycle.sh}"
PROXYSQL_DATA_DIR="${PROXYSQL_DATA_DIR:-$(polardb_proxy_sharded_data_dir "$POLARDB_RUNTIME_DIR/proxysql_test_polardb_scram_verifier")}"
PROXYSQL_START_LOG="${PROXYSQL_START_LOG:-${PROXYSQL_DATA_DIR}.start.log}"

SCRAM_WRITER_HG=55
SCRAM_READER_HG=56

# Dedicated backend objects so the HBA rewrite never touches the direct-SQL
# or monitor credentials.
SCRAM_USER="polardb_scram_u"
SCRAM_MD5_USER="polardb_scram_md5_u"
SCRAM_DB="polardb_scram_d"
SCRAM_TABLE="scram_split_t"
# Unique per run so the data directory scan cannot match a stale value.
SCRAM_PASSWORD="scram-pw-$$-$(date +%s)"

PLAN=15
FAIL=0
STARTED_PROXY=0
BACKEND_ROLE_CREATED=0
BACKEND_DB_CREATED=0
# Parallel arrays: endpoint, pg_hba.conf path and its backup.
HBA_ENDPOINTS=()
HBA_FILES=()
HBA_BAKS=()

hba_restore_all() {
	local i host port
	for i in "${!HBA_FILES[@]}"; do
		host=$(polardb_endpoint_host "${HBA_ENDPOINTS[$i]}")
		port=$(polardb_endpoint_port "${HBA_ENDPOINTS[$i]}")
		cp "${HBA_BAKS[$i]}" "${HBA_FILES[$i]}" >/dev/null 2>&1 || true
		polardb_direct_sql "$host" "$port" "SELECT pg_reload_conf();" >/dev/null 2>&1 || true
		rm -f "${HBA_BAKS[$i]}" >/dev/null 2>&1 || true
	done
	HBA_ENDPOINTS=()
	HBA_FILES=()
	HBA_BAKS=()
}

cleanup() {
	hba_restore_all
	if [ "$STARTED_PROXY" -eq 1 ]; then
		PROXYSQL_BINARY="$PROXYSQL_BINARY" "$PROXYSQL_WRAPPER" stop --data-dir "$PROXYSQL_DATA_DIR" >/dev/null 2>&1 || true
		STARTED_PROXY=0
	fi
	if [ "$BACKEND_DB_CREATED" -eq 1 ]; then
		polardb_direct_sql "$PRIMARY_HOST" "$PRIMARY_PORT" \
			"DROP DATABASE IF EXISTS $SCRAM_DB WITH (FORCE);" >/dev/null 2>&1 || true
	fi
	if [ "$BACKEND_ROLE_CREATED" -eq 1 ]; then
		polardb_direct_sql "$PRIMARY_HOST" "$PRIMARY_PORT" \
			"DROP ROLE IF EXISTS $SCRAM_USER;" >/dev/null 2>&1 || true
	fi
}
trap cleanup EXIT

plan "$PLAN"

polardb_require_proxysql_or_skip_all polardb
polardb_require_command_or_skip_all psql psql

# The HBA rewrite needs pg_hba.conf of every node on the local filesystem.
if [ "${POLARDB_DCS_MODE:-}" != "direct" ]; then
	diag "SCRAM verifier scenarios require POLARDB_DCS_MODE=direct in the environment"
	polardb_skip_remaining "direct HBA control not configured"
	exit 0
fi

if ! polardb_detect_topology >/dev/null 2>&1; then
	diag "PolarDB topology is not configured/detectable"
	polardb_skip_remaining "PolarDB topology unavailable"
	exit 0
fi

# Run one statement through the proxy as the given user and password.
scram_client_sql() {
	local user="$1"
	local password="$2"
	local sql="$3"
	PGPASSWORD="$password" PGSSLMODE="${PROXYSQL_PGSSLMODE:-$PGSSLMODE}" psql \
		-h "$PROXYSQL_HOST" -p "$PROXYSQL_PORT" -U "$user" -d "$SCRAM_DB" \
		-A -t -q -v ON_ERROR_STOP=1 -c "$sql" 2>&1
}

scram_client_script() {
	PGPASSWORD="$SCRAM_PASSWORD" PGSSLMODE="${PROXYSQL_PGSSLMODE:-$PGSSLMODE}" psql \
		-h "$PROXYSQL_HOST" -p "$PROXYSQL_PORT" -U "$SCRAM_USER" -d "$SCRAM_DB" \
		-A -t -q -v ON_ERROR_STOP=1 2>&1
}

# A rejected login must look like a wrong password, whatever the reason.
expect_auth_failure() {
	local user="$1"
	local password="$2"
	local desc="$3"
	local out rc
	out="$(scram_client_sql "$user" "$password" "SELECT 1;")"; rc=$?
	if [ "$rc" -ne 0 ] &&
			printf '%s' "$out" | grep -q "Access denied for user '$user'@'[^']*' (using password: YES)"; then
		ok 0 "$desc"
	else
		diag "client output: $out"
		diag "client rc: $rc"
		ok 1 "$desc"
	fi
}

_writer_server_online() {
	[ "$(admin_sql "SELECT status FROM stats_pgsql_connection_pool WHERE hostgroup=$1;" 2>/dev/null | tr -d '[:space:]')" = "ONLINE" ]
}

_role_visible_on_replicas() {
	local endpoint host port
	for endpoint in $(polardb_each_replica_endpoint); do
		host=$(polardb_endpoint_host "$endpoint")
		port=$(polardb_endpoint_port "$endpoint")
		[ "$(polardb_direct_sql "$host" "$port" \
			"SELECT count(*) FROM pg_database WHERE datname='$SCRAM_DB';" 2>/dev/null |
			tr -d '[:space:]')" = "1" ] || return 1
	done
}

# Put scram-sha-256 rules for the scenario role in front of pg_hba.conf on
# one node, reload, and check that they lead the file and nothing fails to
# parse. With the PolarDB proxy protocol the node matches rules against the
# client's address, so the rules accept any address.
hba_require_scram() {
	local endpoint="$1"
	local host port hba_file hba_bak original applied

	host=$(polardb_endpoint_host "$endpoint")
	port=$(polardb_endpoint_port "$endpoint")
	hba_file="$(polardb_direct_sql "$host" "$port" "SHOW hba_file;" 2>/dev/null | tr -d '[:space:]')"
	hba_bak="${hba_file}.polardb_scram_verifier_tap.bak"
	if [ -z "$hba_file" ] || [ ! -f "$hba_file" ] || ! cp "$hba_file" "$hba_bak" 2>/dev/null; then
		diag "cannot read or back up '$hba_file' of $endpoint"
		return 1
	fi
	HBA_ENDPOINTS+=("$endpoint")
	HBA_FILES+=("$hba_file")
	HBA_BAKS+=("$hba_bak")

	original="$(cat "$hba_bak")" || return 1
	{
		printf 'host %s %s all scram-sha-256\n' "$SCRAM_DB" "$SCRAM_USER"
		printf 'local %s %s scram-sha-256\n' "$SCRAM_DB" "$SCRAM_USER"
		printf '%s\n' "$original"
	} >"$hba_file" || return 1
	polardb_direct_sql "$host" "$port" "SELECT pg_reload_conf();" >/dev/null || return 1

	applied="$(polardb_direct_sql "$host" "$port" \
		"SELECT (count(*) FILTER (WHERE error IS NOT NULL) = 0 AND count(*) FILTER (WHERE line_number IN (1, 2) AND auth_method = 'scram-sha-256') = 2)::int FROM pg_hba_file_rules;" |
		tr -d '[:space:]')"
	if [ "$applied" != "1" ]; then
		diag "scram-sha-256 rules not applied cleanly on $endpoint"
		return 1
	fi
}

# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

if PROXYSQL_BINARY="$PROXYSQL_BINARY" "$PROXYSQL_WRAPPER" start \
	--data-dir "$PROXYSQL_DATA_DIR" \
	--admin-port "$PROXYSQL_ADMIN_PORT" \
	--proxy-port "$PROXYSQL_PORT" \
	--mysql-admin-port "$PROXYSQL_MYSQL_ADMIN_PORT" >"$PROXYSQL_START_LOG" 2>&1; then
	STARTED_PROXY=1
	ok 0 "start ProxySQL for the SCRAM verifier scenario"
else
	diag "ProxySQL start failed; log follows"
	sed 's/^/# /' "$PROXYSQL_START_LOG" 2>/dev/null || true
	ok 1 "start ProxySQL for the SCRAM verifier scenario"
	for _ in $(seq 2 "$PLAN"); do ok 1 "dependent check skipped after start failure"; done
	exit 1
fi

polardb_direct_sql "$PRIMARY_HOST" "$PRIMARY_PORT" "DROP DATABASE IF EXISTS $SCRAM_DB WITH (FORCE);" >/dev/null 2>&1 || true
polardb_direct_sql "$PRIMARY_HOST" "$PRIMARY_PORT" "DROP ROLE IF EXISTS $SCRAM_USER;" >/dev/null 2>&1 || true
if polardb_direct_sql "$PRIMARY_HOST" "$PRIMARY_PORT" \
		"SET password_encryption = 'scram-sha-256'; CREATE ROLE $SCRAM_USER LOGIN PASSWORD '$SCRAM_PASSWORD';" >/dev/null 2>&1; then
	BACKEND_ROLE_CREATED=1
else
	diag "CREATE ROLE failed for $SCRAM_USER (direct user lacks CREATEROLE?)"
	polardb_skip_remaining "direct user cannot create the scenario role"
	exit 0
fi
if polardb_direct_sql "$PRIMARY_HOST" "$PRIMARY_PORT" \
		"CREATE DATABASE $SCRAM_DB OWNER $SCRAM_USER;" >/dev/null 2>&1; then
	BACKEND_DB_CREATED=1
	ok 0 "backend scenario role and database created"
else
	diag "CREATE DATABASE failed for $SCRAM_DB (direct user lacks CREATEDB?)"
	polardb_skip_remaining "direct user cannot create the scenario database"
	exit 0
fi

SCRAM_VERIFIER="$(polardb_direct_sql "$PRIMARY_HOST" "$PRIMARY_PORT" \
	"SELECT rolpassword FROM pg_authid WHERE rolname='$SCRAM_USER';" 2>/dev/null | tr -d '[:space:]')"
case "$SCRAM_VERIFIER" in
'SCRAM-SHA-256$'*)
	ok 0 "backend stores a SCRAM-SHA-256 verifier for the scenario role"
	;;
*)
	diag "unexpected rolpassword: '$SCRAM_VERIFIER' (direct user cannot read pg_authid?)"
	polardb_skip_remaining "SCRAM verifier of the scenario role unavailable"
	exit 0
	;;
esac

hba_ok=1
if wait_until _role_visible_on_replicas -- 20 1; then
	for endpoint in "$PRIMARY_HOST:$PRIMARY_PORT" $(polardb_each_replica_endpoint); do
		hba_require_scram "$endpoint" || hba_ok=0
	done
else
	diag "scenario database never appeared on the replicas"
	hba_ok=0
fi
if [ "$hba_ok" -eq 1 ]; then
	ok 0 "backend scram-sha-256 rules applied on the primary and the replicas"
else
	polardb_skip_remaining "pg_hba.conf not accessible in direct mode"
	exit 0
fi

set_global_var "pgsql-authentication_method" "3"
set_global_var "pgsql-polardb_consistency_mode" "session_lsn"
set_global_var "pgsql-polardb_proxy_protocol" "v15"
set_global_var "pgsql-polardb_lazy_warmup_split" "1"
set_global_var "pgsql-polardb_read_target" "replica"
set_global_var "pgsql-connect_timeout_server" "5000"
admin_sql "LOAD PGSQL VARIABLES TO RUNTIME;" >/dev/null

admin_sql "DELETE FROM pgsql_servers WHERE hostgroup_id IN ($SCRAM_WRITER_HG,$SCRAM_READER_HG);" >/dev/null
admin_sql "INSERT INTO pgsql_servers (hostgroup_id, hostname, port) VALUES ($SCRAM_WRITER_HG, '$PRIMARY_HOST', $PRIMARY_PORT);" >/dev/null
for endpoint in $(polardb_each_replica_endpoint); do
	admin_sql "INSERT INTO pgsql_servers (hostgroup_id, hostname, port) VALUES ($SCRAM_READER_HG, '$(polardb_endpoint_host "$endpoint")', $(polardb_endpoint_port "$endpoint"));" >/dev/null
done
admin_sql "DELETE FROM pgsql_replication_hostgroups;" >/dev/null
admin_sql "INSERT INTO pgsql_replication_hostgroups (writer_hostgroup, reader_hostgroup, check_type, consistency_mode, txn_split_enabled, proxy_protocol) VALUES ($SCRAM_WRITER_HG, $SCRAM_READER_HG, 'polardb', 'session_lsn', 1, 'v15');" >/dev/null
admin_sql "DELETE FROM pgsql_users WHERE username IN ('$SCRAM_USER','$SCRAM_MD5_USER');" >/dev/null
admin_sql "INSERT INTO pgsql_users (username, password, default_hostgroup) VALUES ('$SCRAM_USER', '$SCRAM_VERIFIER', $SCRAM_WRITER_HG);" >/dev/null
# MD5 hash of the same password; refused while the minimum method is SCRAM.
SCRAM_MD5_HASH="md5$(printf '%s%s' "$SCRAM_PASSWORD" "$SCRAM_MD5_USER" | md5sum | cut -d' ' -f1)"
admin_sql "INSERT INTO pgsql_users (username, password, default_hostgroup) VALUES ('$SCRAM_MD5_USER', '$SCRAM_MD5_HASH', $SCRAM_WRITER_HG);" >/dev/null
admin_sql "DELETE FROM pgsql_query_rules;" >/dev/null
admin_sql "INSERT INTO pgsql_query_rules (rule_id, active, match_digest, replica_eligible, apply) VALUES ($POLARDB_SELECT_RULE_ID, 1, '^SELECT', 1, 0);" >/dev/null
admin_sql "LOAD PGSQL SERVERS TO RUNTIME;" >/dev/null
admin_sql "LOAD PGSQL USERS TO RUNTIME;" >/dev/null
admin_sql "LOAD PGSQL QUERY RULES TO RUNTIME;" >/dev/null

if wait_until _writer_server_online "$SCRAM_WRITER_HG" -- 20 1; then
	ok 0 "writer server reported ONLINE by the monitor"
else
	diag "writer server in hostgroup $SCRAM_WRITER_HG never reached ONLINE"
	polardb_skip_remaining "writer server not ONLINE"
	exit 0
fi

runtime_password="$(admin_sql "SELECT password FROM runtime_pgsql_users WHERE username='$SCRAM_USER' AND frontend=1;" | tr -d '[:space:]')"
if [ "$runtime_password" = "$SCRAM_VERIFIER" ]; then
	ok 0 "runtime_pgsql_users holds the verifier, not the password"
else
	diag "runtime password: '$runtime_password'"
	ok 1 "runtime_pgsql_users holds the verifier, not the password"
fi

# ---------------------------------------------------------------------------
# Login and backend pass-through
# ---------------------------------------------------------------------------

out="$(scram_client_script <<EOSQL
CREATE TABLE $SCRAM_TABLE (id int PRIMARY KEY, data text);
CREATE FUNCTION scram_wait_wal_flush() RETURNS void LANGUAGE plpgsql AS \$\$
DECLARE
    target pg_lsn := pg_current_wal_insert_lsn();
    deadline timestamptz := clock_timestamp() + interval '5 seconds';
BEGIN
    WHILE pg_current_wal_flush_lsn() < target AND clock_timestamp() < deadline LOOP
        PERFORM pg_sleep(0.01);
    END LOOP;
END;
\$\$;
EOSQL
)"; rc=$?
if [ "$rc" -eq 0 ]; then
	ok 0 "password login through the proxy writes on the scram-sha-256 writer"
else
	diag "client output: $out"
	diag "client rc: $rc"
	if printf '%s' "$out" | grep -q 'unrecognized configuration parameter "_polar_proxy'; then
		polardb_skip_remaining "backend rejects _polar_proxy_* startup keys (PolarDB proxy build required)"
		exit 0
	fi
	ok 1 "password login through the proxy writes on the scram-sha-256 writer"
fi

# ---------------------------------------------------------------------------
# Transaction-split warmup
# ---------------------------------------------------------------------------

# A read after a write stays on the writer until the proxy sees the write's
# WAL flushed, so each transaction waits for the flush on the writer, and
# the first read after that picks up the flushed state; the second can
# split. In the first transaction it finds a cold split pool and requests a
# warmup on the replica; in the second, in the same session, it can use the
# warmed connection. No read reaches a replica before this, as it would
# leave a pooled connection for the split read to reuse instead.
#
# The last WAL page of an open transaction is flushed only when something
# commits, so a direct commit on the writer flushes it.
flush_cmd="PGPASSWORD='$PGPASSWORD_DIRECT' psql -h '$PRIMARY_HOST' -p '$PRIMARY_PORT'"
flush_cmd+=" -U '$PGUSER_DIRECT' -d '$PGDB' -Atq -c 'SELECT pg_current_xact_id();' >/dev/null"
requested_before=$(counter PolarDB_Split_Warmup_Requested)
created_before=$(counter PolarDB_Split_Warmup_Created)
failed_before=$(counter PolarDB_Split_Warmup_Failed)
target_failed_before=$(counter PolarDB_Split_Warmup_Target_Failed)
connect_failed_before=$(counter PolarDB_Split_Warmup_Connect_Failed)
split_success_before=$(counter PolarDB_Split_Reads_Success)

split_out="$(scram_client_script <<EOSQL
SET proxysql.polardb_txn_split_warmup TO 'demand';
BEGIN;
INSERT INTO $SCRAM_TABLE VALUES (1, 'cold') ON CONFLICT (id) DO UPDATE SET data = excluded.data;
\\! $flush_cmd
/* route=primary */ SELECT scram_wait_wal_flush();
SELECT count(*) FROM $SCRAM_TABLE WHERE id = 1;
SELECT count(*) FROM $SCRAM_TABLE WHERE id = 1;
COMMIT;
SELECT pg_sleep(2);
BEGIN;
INSERT INTO $SCRAM_TABLE VALUES (2, 'warm') ON CONFLICT (id) DO UPDATE SET data = excluded.data;
\\! $flush_cmd
/* route=primary */ SELECT scram_wait_wal_flush();
SELECT count(*) FROM $SCRAM_TABLE WHERE id = 2;
SELECT count(*) FROM $SCRAM_TABLE WHERE id = 2;
COMMIT;
EOSQL
)"; split_rc=$?

requested=$(counter_delta PolarDB_Split_Warmup_Requested "$requested_before")
created=$(counter_delta PolarDB_Split_Warmup_Created "$created_before")
warmup_failed=$(( $(counter_delta PolarDB_Split_Warmup_Failed "$failed_before") +
	$(counter_delta PolarDB_Split_Warmup_Target_Failed "$target_failed_before") +
	$(counter_delta PolarDB_Split_Warmup_Connect_Failed "$connect_failed_before") ))
split_success=$(counter_delta PolarDB_Split_Reads_Success "$split_success_before")

if [ "$split_rc" -eq 0 ] && [ "$requested" -ge 1 ] && [ "$created" -ge 1 ] && [ "$warmup_failed" -eq 0 ]; then
	ok 0 "split warmup logs in to the replica with the client's SCRAM keys"
else
	diag "split output: $split_out"
	diag "split rc=$split_rc requested=$requested created=$created failed=$warmup_failed"
	diag "non-zero split counters: $(admin_sql "SELECT group_concat(Variable_Name || '=' || Variable_Value, ' ') FROM stats_pgsql_global WHERE (Variable_Name LIKE 'PolarDB_Split%' OR Variable_Name LIKE 'PolarDB_Txn%') AND Variable_Value <> '0';")"
	ok 1 "split warmup logs in to the replica with the client's SCRAM keys"
fi

if [ "$split_rc" -eq 0 ] && [ "$split_success" -ge 1 ]; then
	ok 0 "split read served by a scram-sha-256 replica"
else
	diag "split rc=$split_rc split_reads_success=$split_success"
	ok 1 "split read served by a scram-sha-256 replica"
fi

_read_served_by_replica() {
	[ "$(scram_client_sql "$SCRAM_USER" "$SCRAM_PASSWORD" "SELECT pg_is_in_recovery();" | tr -d '[:space:]')" = "t" ]
}
if wait_until _read_served_by_replica -- 20 1; then
	ok 0 "read routed to a scram-sha-256 replica succeeds"
else
	diag "last read output: $(scram_client_sql "$SCRAM_USER" "$SCRAM_PASSWORD" "SELECT pg_is_in_recovery();")"
	ok 1 "read routed to a scram-sha-256 replica succeeds"
fi

# ---------------------------------------------------------------------------
# Rejected logins
# ---------------------------------------------------------------------------

expect_auth_failure "$SCRAM_USER" "${SCRAM_PASSWORD}-wrong" "wrong password is rejected"
expect_auth_failure "$SCRAM_USER" "$SCRAM_VERIFIER" "the verifier does not work as a password"
expect_auth_failure "polardb_scram_nobody" "$SCRAM_PASSWORD" "unknown user gets the wrong-password error"
expect_auth_failure "$SCRAM_MD5_USER" "$SCRAM_PASSWORD" "MD5 hash is rejected under the SCRAM minimum"

# ---------------------------------------------------------------------------
# Nothing on disk holds the password
# ---------------------------------------------------------------------------

admin_sql "SAVE PGSQL USERS TO DISK;" >/dev/null
if [ -d "$PROXYSQL_DATA_DIR" ] && ! grep -rqaF -- "$SCRAM_PASSWORD" "$PROXYSQL_DATA_DIR"; then
	ok 0 "the password appears in no file of the ProxySQL data directory"
else
	diag "password found under $PROXYSQL_DATA_DIR: $(grep -rlaF -- "$SCRAM_PASSWORD" "$PROXYSQL_DATA_DIR" 2>/dev/null | tr '\n' ' ')"
	ok 1 "the password appears in no file of the ProxySQL data directory"
fi

hba_restore_all

if [ "$FAIL" -eq 0 ]; then
	exit 0
fi
exit 1
