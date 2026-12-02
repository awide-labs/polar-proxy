#!/usr/bin/env bash
# TAP integration test for the PolarDB transaction-wait reader failure path.
#
# A transaction-split read that reaches a reader whose LSN wait was already
# bypassed can lose its backend after the query was sent. The failure stage
# then promotes the request to a WAIT request and forwards the reader error to
# the client. That promotion used to release the client packet that still
# owned the SQL text the current query borrowed, so the request-end path read
# a freed buffer.
#
# This script drives that path with DEBUG-only fault injection and asserts
# that the proxy stays alive, returns the reader error to the client, and
# still records the failed statement.

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# shellcheck source=../common/env.sh
source "$SCRIPT_DIR/../common/env.sh"
# shellcheck source=../lib/tap_core.sh
source "$SCRIPT_DIR/../lib/tap_core.sh"
# shellcheck source=../lib/tap_polardb.sh
source "$SCRIPT_DIR/../lib/tap_polardb.sh"

PLAN=10
FAIL=0
PROXYSQL_DATA_DIR="${PROXYSQL_DATA_DIR:-$(polardb_proxy_sharded_data_dir "$POLARDB_RUNTIME_DIR/proxysql_txn_wait_reader_failure_tap")}"
export PROXYSQL_DATA_DIR
# The proxy reads this path from its environment, so it has to be exported
# before the proxy starts.
POLARDB_DEBUG_POST_SEND_OFFLINE_FILE="${POLARDB_DEBUG_POST_SEND_OFFLINE_FILE:-${PROXYSQL_DATA_DIR}.post_send_offline_fault}"
export POLARDB_DEBUG_POST_SEND_OFFLINE_FILE

WRITER_HG="$POLARDB_WRITER_HG"
READER_HG="$POLARDB_READER_HG"
SELECT_RULE_ID="$POLARDB_SELECT_RULE_ID"
TEST_TABLE="${TEST_TABLE:-$(polardb_test_identifier txn_wait_reader_failure)}"

# The request-end path reads the SQL text that the current query borrowed from
# the client packet. A released packet makes this statement unreadable.
STATEMENT_MARKER="txn_wait_reader_failure_marker"

txn_wait_trace_log() {
	printf '%s\n' "${PROXYSQL_LOG:-${PROXYSQL_DATA_DIR}/proxysql.log}"
}

txn_wait_trace_count() {
	tap_trace_count "$(txn_wait_trace_log)" "$1"
}

# The harness already registers the writer, the reader and a replica-eligible
# SELECT rule. This only switches the consistency and replica-loss policy to
# the values the failure path needs.
configure_txn_wait_failure_policy() {
	# Session LSN consistency makes the reader wait for the writer LSN.
	proxysql_admin "UPDATE global_variables SET variable_value='session_lsn' WHERE variable_name='pgsql-polardb_consistency_mode';" >/dev/null
	# A replica read target routes plain SELECTs to the reader hostgroup.
	proxysql_admin "UPDATE global_variables SET variable_value='replica' WHERE variable_name='pgsql-polardb_read_target';" >/dev/null
	# Return the reader error instead of retrying it on the writer.
	proxysql_admin "UPDATE global_variables SET variable_value='error' WHERE variable_name='pgsql-polardb_action_replica_loss';" >/dev/null
	# The v15 protocol reports the reader LSN the consistency wait needs.
	proxysql_admin "UPDATE global_variables SET variable_value='v15' WHERE variable_name='pgsql-polardb_proxy_protocol';" >/dev/null
	proxysql_admin "UPDATE global_variables SET variable_value='1' WHERE variable_name='pgsql-polardb_lazy_warmup_split';" >/dev/null
	proxysql_admin "LOAD PGSQL VARIABLES TO RUNTIME;" >/dev/null

	proxysql_admin "UPDATE pgsql_replication_hostgroups SET txn_split_enabled=1, lsn_wait_timeout_ms=100, consistency_mode='session_lsn', max_lag_bytes=-1, proxy_protocol='v15' WHERE writer_hostgroup=$WRITER_HG;" >/dev/null
	proxysql_admin "LOAD PGSQL SERVERS TO RUNTIME;" >/dev/null
}

reset_txn_wait_case_table() {
	query_proxy "DROP TABLE IF EXISTS $TEST_TABLE; CREATE TABLE $TEST_TABLE(id int PRIMARY KEY, data text);" >/dev/null
}

cleanup() {
	clear_debug_fault_file POLARDB_DEBUG_POST_SEND_OFFLINE_FILE >/dev/null 2>&1 || true
	stop_proxysql >/dev/null 2>&1 || true
}

if [ "${TXN_WAIT_READER_FAILURE_TAP_LIBRARY_ONLY:-0}" = "1" ]; then
	# shellcheck disable=SC2317
	return 0 2>/dev/null || exit 0
fi

trap cleanup EXIT

plan $PLAN

polardb_require_proxysql_or_skip_all polardb-debug
polardb_require_command_or_skip_all psql psql

topology_error_file="$(mktemp "${TMPDIR:-/tmp}/polardb-topology.XXXXXX")"
if polardb_detect_topology 2>"$topology_error_file"; then
	rm -f "$topology_error_file"
	ok 0 "detect PolarDB primary/replica topology"
	diag "topology selected: primary=$PRIMARY_HOST:$PRIMARY_PORT replica=$REPLICA_HOST:$REPLICA_PORT"
else
	topology_error="$(cat "$topology_error_file" 2>/dev/null || true)"
	rm -f "$topology_error_file"
	[ -z "${topology_error:-}" ] || diag "$topology_error"
	skip_ok "detect PolarDB primary/replica topology" "PolarDB topology unavailable"
	polardb_skip_remaining "PolarDB topology unavailable" "$PLAN"
	exit 0
fi

HARNESS_AUTODETECT="$POLARDB_AUTODETECT"
POLARDB_AUTODETECT=0
# shellcheck source=../lib/scenario_harness.sh
source "$SCRIPT_DIR/../lib/scenario_harness.sh"
POLARDB_AUTODETECT="$HARNESS_AUTODETECT"

if start_proxysql >/dev/null 2>&1; then
	ok 0 "start debug ProxySQL for the transaction-wait reader failure TAP"
else
	ok 1 "start debug ProxySQL for the transaction-wait reader failure TAP"
	polardb_skip_remaining "ProxySQL failed to start" "$PLAN"
	exit "$FAIL"
fi

if ! debug_fault_file_ready POLARDB_DEBUG_POST_SEND_OFFLINE_FILE "$PROXYSQL_DATA_DIR/proxysql_strings"; then
	skip_ok "debug post-send offline fault support is available" "requires POLARDB_DEBUG post-send offline fault support"
	polardb_skip_remaining "POLARDB_DEBUG post-send offline fault support missing" "$PLAN"
	exit 0
fi

configure_txn_wait_failure_policy
reset_txn_wait_case_table

# The reader pool has to be warm before the injected failure, otherwise the
# statement never reaches a reader and the failure stage is not entered.
warmup_replica_pool "$READER_HG" 10 >/dev/null 2>&1 || true

trace_promotion_before=$(txn_wait_trace_count "txn-wait reader failure did not classify as")
trace_release_before=$(txn_wait_trace_count "releasing reader after failure want_reuse=0")

# The offline fault is armed for the statement below: the reader loses its
# backend right after the query was sent, so the failure stage cannot classify
# the request as a wait_read and promotes it to a WAIT request.
out=$(proxy_script "\\set ON_ERROR_STOP on
BEGIN;
\\! printf '%s\\n' offline_no_error > \"\$POLARDB_DEBUG_POST_SEND_OFFLINE_FILE\"
SELECT 1 /* $STATEMENT_MARKER */;
COMMIT;" 2>&1)
rc=$?

proxysql_admin "LOAD PGSQL SERVERS TO RUNTIME;" >/dev/null 2>&1 || true
clear_debug_fault_file POLARDB_DEBUG_POST_SEND_OFFLINE_FILE >/dev/null 2>&1 || true

trace_promotion_after=$(txn_wait_trace_count "txn-wait reader failure did not classify as")
trace_release_after=$(txn_wait_trace_count "releasing reader after failure want_reuse=0")
promotion_delta=$((trace_promotion_after - trace_promotion_before))
release_delta=$((trace_release_after - trace_release_before))

proxy_alive=0
proxysql_admin "SELECT 1;" >/dev/null 2>&1 && proxy_alive=1

if [ "$promotion_delta" -ge 1 ]; then
	ok 0 "txn-wait reader failure: the request is promoted to a WAIT request when the reader is lost"
else
	diag "txn-wait reader failure: promotion trace count delta=$promotion_delta"
	ok 1 "txn-wait reader failure: the request is promoted to a WAIT request when the reader is lost"
fi

if [ "$release_delta" -ge 1 ]; then
	ok 0 "txn-wait reader failure: the temporary reader is released after the failure"
else
	diag "txn-wait reader failure: reader release trace count delta=$release_delta"
	ok 1 "txn-wait reader failure: the temporary reader is released after the failure"
fi

if [ "$proxy_alive" -eq 1 ]; then
	ok 0 "txn-wait reader failure: the proxy stays alive after the failed reader"
else
	diag "txn-wait reader failure: the proxy did not answer the admin query"
	ok 1 "txn-wait reader failure: the proxy stays alive after the failed reader"
fi

if [ "$rc" -ne 0 ] && printf '%s\n' "$out" | grep -Eqi 'ERROR|connection|closed'; then
	ok 0 "txn-wait reader failure: the reader error reaches the client"
else
	diag "txn-wait reader failure: client output: $out"
	ok 1 "txn-wait reader failure: the reader error reaches the client"
fi

# The request-end path reads the SQL text that the current query borrowed from
# the client packet. A released packet makes this log entry unreadable.
if tap_trace_checks_enabled "$(txn_wait_trace_log)"; then
	if tap_trace_has "$(txn_wait_trace_log)" "$STATEMENT_MARKER"; then
		ok 0 "txn-wait reader failure: the failed statement is still recorded"
	else
		diag "txn-wait reader failure: statement marker not found in the proxy log"
		ok 1 "txn-wait reader failure: the failed statement is still recorded"
	fi
else
	skip_ok "txn-wait reader failure: the failed statement is still recorded" "requires debug traces in the proxy log"
fi

# The request is not terminated mid-result: the failure happened before any
# row reached the client.
if tap_trace_checks_enabled "$(txn_wait_trace_log)"; then
	if tap_trace_has "$(txn_wait_trace_log)" "transaction wait-read failed after rows started"; then
		diag "txn-wait reader failure: the request was terminated after the result started"
		ok 1 "txn-wait reader failure: the request is not terminated mid-result"
	else
		ok 0 "txn-wait reader failure: the request is not terminated mid-result"
	fi
else
	skip_ok "txn-wait reader failure: the request is not terminated mid-result" "requires debug traces in the proxy log"
fi

# The transaction stays on the writer, so the next statement still works.
next_out=$(proxy_script "SELECT 42;" 2>&1)
next_rc=$?
if [ "$next_rc" -eq 0 ] && printf '%s\n' "$next_out" | grep -qx "42"; then
	ok 0 "txn-wait reader failure: the session can run the next statement"
else
	diag "txn-wait reader failure: next statement output: $next_out"
	ok 1 "txn-wait reader failure: the session can run the next statement"
fi

# The failed reader is not returned to the pool with a broken packet.
reader_online=$(proxysql_admin "SELECT COUNT(*) FROM runtime_pgsql_servers WHERE hostgroup_id=$READER_HG AND status='ONLINE';" 2>/dev/null | tr -d '[:space:]')
if [ "${reader_online:-0}" -ge 1 ]; then
	ok 0 "txn-wait reader failure: the reader hostgroup keeps a usable server"
else
	diag "txn-wait reader failure: online reader count=${reader_online:-0}"
	ok 1 "txn-wait reader failure: the reader hostgroup keeps a usable server"
fi

exit $((FAIL > 0 ? 1 : 0))
