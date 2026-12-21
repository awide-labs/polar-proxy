# PolarDB LSN Integration Test Framework

## Table of Contents

- [1. Purpose](#1-purpose)
- [2. Environment Contract](#2-environment-contract)
- [3. Topology Selection](#3-topology-selection)
- [4. DCS / Replay-Lag Control](#4-dcs--replay-lag-control)
- [5. C Helper Tests](#5-c-helper-tests)
- [6. TAP Tests](#6-tap-tests)
- [7. Unit And Coverage Targets](#7-unit-and-coverage-targets)
- [8. Optional Benchmarks](#8-optional-benchmarks)
- [9. Output And Logs](#9-output-and-logs)
- [10. Prerequisites](#10-prerequisites)

## 1. Purpose

This directory holds the manual and integration tests for Polar Proxy's Awide
Polar LSN-only session-consistency feature — the behavior a compile can't check on its
own:

- the primary reports its LSN, and the session tracks it so a client reads its own writes;
- simple-query reads get a SQL wait wrapper, while `v15_wait` extended reads get
  an in-band `W` message before their semantic Parse/Bind/Execute operation;
- all four LSN wait timeout actions behave correctly, including timeout `0`;
- a real backend timeout is told apart from a user warning that just looks like one;
- reads respect the byte-lag cap when a replica is chosen;
- both `PQexecParams` and reused `PQprepare`/`PQexecPrepared` reads preserve RYW;
- PolarDB config fields survive a save and reload.

These tests need a live Awide Polar primary/replica setup and a Polar Proxy binary built
with `POLARDB_PROXY=1`. They aren't generic CI tests unless the CI runner provides
a PolarDB topology.

## 2. Environment Contract

The committed scripts are environment-neutral. Local endpoints, credentials,
DCS commands, and optional backend-log paths belong in an untracked env file.

Recommended setup:

```bash
cp test/polardb/.env.example test/polardb/.env
# edit test/polardb/.env for the local PolarDB/ProxySQL environment
```

All Makefile-driven runners and TAP scripts source `test/polardb/common/env.sh`. The loader reads, in order:

1. `POLARDB_ENV_FILE`, if set;
2. otherwise `test/polardb/.env`, if present.

The real `.env` file is ignored by git.

Directory layout:

- `common/env.sh` loads the single untracked `test/polardb/.env`.
- `lib/tap_core.sh` provides shared TAP output and prerequisite-skip helpers.
- `lib/tap_polardb.sh` provides the reusable PolarDB TAP API: SQL wrappers,
  counters, polling, query-rule setup, fault controls, and routing assertions.
- `lib/scenario_harness.sh` provides shared topology, DCS/GUC, ProxySQL admin, logging, counter, and scenario-runner helpers.
- The active consistency modes are `off`, `eventual`, `session_lsn`, and
  `global_lsn`. Normal read placement is configured separately with
  `pgsql-polardb_read_target=primary|replica`; replica failure uses
  `pgsql-polardb_action_read_fallback=primary|error`.
- `lib/bench_harness.sh` provides benchmark-only worker, stats, and pgbench helpers.
- `test-c/run_helper.sh` is the only C-helper runner; use `make -C test/polardb run-c-*` targets in normal workflows.
- `tools/trace_analyzer.py` and `tools/coverage_summary.py` are standalone review tooling.
- `test-tap/` contains TAP integration tests.
- `test-bench/` contains manual benchmark scripts.

Shared shell helpers must have a tracked caller. A future interface may remain
reserved in production code or an architecture document when its contract is
explicit, but unused executable shell scaffolding is not treated as a test API.

## 3. Topology Selection

Preferred input is a neutral endpoint list:

```bash
POLARDB_AUTODETECT=1
POLARDB_ENDPOINTS="<primary-host>:<primary-port> <replica1-host>:<replica1-port> <replica2-host>:<replica2-port>"
```

The harness probes every endpoint with `SELECT pg_is_in_recovery()` and selects
exactly one primary plus every available replica. `REPLICA_HOST` /
`REPLICA_PORT` are kept as the first-reader compatibility endpoint for direct
checks, while ProxySQL server setup registers all endpoints in
`POLARDB_REPLICA_ENDPOINTS`. This works for both same-host/multi-port docker
layouts and multi-host hardware layouts.

Manual override is also supported:

```bash
POLARDB_AUTODETECT=0
PRIMARY_HOST=<primary-host>
PRIMARY_PORT=<primary-port>
REPLICA_HOST=<replica-host>
REPLICA_PORT=<replica-port>
# Optional second reader.
REPLICA2_HOST=<replica2-host>
REPLICA2_PORT=<replica2-port>
```

By default the manual endpoints are role-checked. Set
`POLARDB_SKIP_ROLE_CHECK=1` only for unusual environments where direct role
checking is not possible.

## 4. DCS / Replay-Lag Control

Timeout-edge tests need a way to change `polar_startup_replay_delay_size`. Configure
one of these modes in `.env`.

Polarctl-style environment:

```bash
POLARDB_DCS_MODE=polarctl
POLARDB_DCS_BIN=polarctl
POLARDB_DCS_SCOPE=<cluster-scope>
POLARDB_DCS_SUDO=0
```

Docker-style environment:

```bash
POLARDB_DCS_MODE=docker
POLARDB_DOCKER_BIN=docker
POLARDB_DOCKER_CONTAINER=<container-name>
POLARDB_DOCKER_SUDO=0
```

Direct-SQL environment, for setups without Patroni/polarctl access:

```bash
POLARDB_DCS_MODE=direct
```

In `direct` mode, `polardb_set_guc_direct_sql()` in `common/env.sh` runs
`ALTER SYSTEM SET <key> = '<value>'; SELECT pg_reload_conf();` against each
node reachable via `PGUSER_DIRECT`/`PGPASSWORD_DIRECT`, so no DCS
(Patroni/polarctl) access is required. This needs the direct-SQL role to have
enough privilege to run `ALTER SYSTEM`.

If the environment cannot provide any of the above, set:

```bash
POLARDB_DCS_MODE=none
```

Tests that require replay-lag mutation will then fail or skip according to their
own prerequisite checks.

## 5. C Helper Tests

The C helpers read normal environment variables. Build the patched vendored
libpq, bundled pgbench, and helper binaries first:

```bash
make polardb-libpq
```

Then use the PolarDB test Makefile so the command names are discoverable:

```bash
make -C test/polardb help
make -C test/polardb run-c-libpq-lsn
make -C test/polardb run-c-libpq-xact
make -C test/polardb run-c-libpq-xact ARGS=--probe-isolation-report
make -C test/polardb run-c-libpq-xact ARGS=--require-w-marker
make -C test/polardb run-c-extended-protocol QUERY="SELECT 1"
```

`run-c-extended-protocol` is a protocol probe for an already running and
configured ProxySQL frontend. Normal end-to-end coverage for that helper is in
`lsn_session_consistency_tap.sh`, which starts and configures ProxySQL before
calling the helper.

`run-c-libpq-xact ARGS=--probe-isolation-report` checks whether the direct
backend reports `default_transaction_isolation` through PostgreSQL
`ParameterStatus`. Unsupported backends return a distinct skip code so TAP can
verify ProxySQL consumption only when the backend extension is present.

`run-c-libpq-xact ARGS=--require-w-marker` checks the backend RFQ transaction
split contract directly: after an in-transaction write, the backend must be
able to emit the WAL-pending `w` marker. The normal helper run probes the same
path but skips if timing or backend support prevents observing `w`; the TAP
split suite uses a strict backend wait so missing backend support is not hidden.

`make -C test/polardb build` delegates to `make -C test polardb`, which checks for PolarDB LSN symbols in the vendored libpq before compiling bundled pgbench and the helpers. If the check fails, rebuild with
`make polardb-libpq`; the helpers must not fall back to system libpq.

`test/polardb/test-c/run_helper.sh` owns the shared C-helper mechanics: `.env` loading, helper
build, vendored libpq `LD_LIBRARY_PATH`, and execution. For `libpq_lsn`, it also
maps the detected direct topology and direct credentials to the C test's
`POLARDB_HOST`, `POLARDB_PORT`, `POLARDB_REPLICA_HOST`,
`POLARDB_REPLICA_PORT`, `POLARDB_USER`, `POLARDB_PASSWORD`, and `POLARDB_DB`
variables.

The lower-level C-helper runner is `test/polardb/test-c/run_helper.sh`; prefer the Makefile targets for normal use.

The TAP scripts share `lib/tap_core.sh`, so missing local prerequisites are reported as valid TAP `SKIP` lines with a concrete build command instead of a shell traceback.

## 6. TAP Tests

### Parallel-Ready ProxySQL Shards

TAP scripts are ProxySQL-instance isolated: set `POLARDB_TEST_SHARD=N` to shift
the default PGSQL admin, MySQL admin, and proxy listener ports by
`N * POLARDB_PROXY_SHARD_STRIDE` (default stride: `100`) and to suffix default
data directories with `.shardN`. Explicit `PROXYSQL_DATA_DIR`,
`PROXYSQL_ADMIN_PORT`, `PROXYSQL_MYSQL_ADMIN_PORT`, and `PROXYSQL_PORT` values
win for standalone TAP scripts.

This only isolates ProxySQL. Tests that mutate shared PolarDB/DCS state
(replay-lag, wait-timeout, WAL pressure, monitor freshness) should remain
sequential unless each shard is pointed at an independent backend scope, for
example a separate Docker cluster.

The Makefile also provides a conservative scheduler:

```bash
make -C test/polardb tap-parallel-list
make -C test/polardb tap-parallel-safe
make -C test/polardb tap-exclusive
make -C test/polardb tap-parallel
```

`tap-parallel-safe` runs known-safe groups concurrently with distinct
`POLARDB_TEST_SHARD`, `POLARDB_TAP_GROUP`, and backend object suffixes.
`tap-exclusive` runs backend-mutating groups sequentially. `tap-parallel` runs
both phases in that order. The legacy `tap` target remains fully sequential.

The scheduler treats exact ProxySQL port values from `.env` as base ports and
derives per-shard concrete ports. It also ignores exact `PROXYSQL_DATA_DIR`
values so parallel jobs cannot delete each other's ProxySQL state. Use
`PROXYSQL_*_PORT_BASE`, `POLARDB_PROXY_SHARD_STRIDE`, and
`POLARDB_TAP_SHARD_BASE` for custom parallel layouts.

Current group tags:

- `parallel` means the group may run with other parallel groups on one backend
  topology when it has a unique ProxySQL shard and unique backend objects.
- `backend_exclusive` means the group changes replay lag, timeout behavior, or
  backend sessions and must run alone on a shared backend topology.

Known backend-exclusive groups are `global-timeout`, `split-timeout`,
`split-failure-policy`, and `wait-timeout`. `wait-timeout` intentionally remains
sequential as one group.

To run the trace and fault-injection assertions, first build `polardb-debug`,
then run:

```bash
make -C test/polardb tap-debug-trace
```

This target rejects a normal PolarDB binary instead of silently skipping
debug-only checks. Trace assertions stay beside the TAP behavior they verify.
Each invocation gives all child TAP runs one dedicated output directory. After
the scripts finish, `tools/trace_analyzer.py --all --output-dir <that-directory>`
processes every compatible scenario directory containing `test.log`,
`proxysql.log`, and `proxysql_debug.log`. It never guesses from unrelated older
runs.

### `config_roundtrip_tap.sh`

A standalone admin/config test. It starts its own ProxySQL (via
`common/proxysql_lifecycle.sh`) and checks that:

- the `replica_eligible` column in `pgsql_query_rules` survives a save and reload;
- the columns after `replica_eligible` keep their position (nothing shifts);
- the PolarDB policy columns in `pgsql_replication_hostgroups` survive a save and reload;
- the admin and cluster views list the columns in the same order.

### `frontend_output_tap.sh`

A read-only data-integrity test for the normal synchronous frontend output
paths. It compares the exact 4096-row result from the writer with results sent
through ProxySQL using:

- ordinary buffered output;
- direct `writev`;
- row-run result forwarding;
- output coalescing;
- all three synchronous optimizations together.

The test requires the corresponding synchronous-output counters to move.

### `lsn_session_consistency_tap.sh`

The main end-to-end test. It starts ProxySQL, sets up a primary hostgroup and a
replica hostgroup, and runs through the areas below. This README is the grouped
review catalog; the script keeps short comments next to each `case_*` function
for maintainers reading the executable test body.

- **Config round-trip and wrapper safety** — query-rule columns survive save/load; an unbuildable wait wrapper stops the read before dispatch instead of sending an unwrapped replica read.
- **RYW and basic routing modes** — the session moves forward only: reads are monotonic (read-after-read never goes backward) and honor the session's own writes (read-after-write); plus `off`/`primary` modes and manual routes.
- **Extended protocol routing** — `v15_wait` carries the wait in the same backend
  pipeline as Parse/Bind/Execute; tests cover `PQexecParams`, reused prepared
  statements, manual routes, target-free reads, read-after-write routing,
  successful and error Flush boundaries, delayed-multiplex backend ownership,
  local RESET within an open Flush frame, exact transaction-status recovery,
  and conservative writer pinning for a multi-operation Sync frame. The opt-in
  replay-lag group verifies an actual `W` timeout and writer retry.
- **Proxy-protocol RFQ scope** — `v15`/`legacy`/`off` and hostgroup-override negotiation of RFQ-LSN capability.
- **Startup identity fallback** — where the RFQ startup client address comes from, and rejecting the backend connection when it cannot be formed.
- **Missing-LSN actions** — primary fallback, a warned replica route, or an error when no required RFQ LSN is available, plus the missing-LSN flags.
- **Route hints and session overrides** — `route=primary`, multi-statement queries, the session-level mode override, and `RESET ALL`.
- **Replica acquisition faults** — debug-fault coverage of the busy and unknown-LSN fallback paths, plus reset timeout after a target-ready reader skipped its wait wrapper.
- **Monitor LSN updates** — the background monitor LSN cache, kept separate from the per-query RFQ path.
- **Lag-cap and freshness routing** — the byte-lag cap, freshness checks, and cold-pool replica creation.
- **RFQ connection-profile reuse** — pooled replica connections reused or evicted by protocol compatibility.
- **Wrapper error attribution** — ordinary SQL errors and look-alike warnings are not mistaken for LSN wait timeouts.

Timeout-edge scenarios change the replica's replay lag, so they run only when you
set `POLARDB_TIMEOUT_EDGE_TESTS=1`.

### `rfq_lsn_lifecycle_tap.sh`

Checks that missing, present-zero, and positioned RFQ-LSN payloads retain their
distinct meanings across setup statements and later reads.

### `global_lsn_consistency_tap.sh`

Checks GLOBAL_LSN routing, group-LSN targets, transaction routing, split
behavior, and the writer fallback used when the group LSN is unavailable.
Its replay-lag timeout group is backend-exclusive.

### `txn_split_tap.sh`

Runs the transaction-split scenarios from `lib/scenario_harness.sh`, including
pre-write reads, warmup modes, retry routing, and reuse of a completed split
reader by a later ordinary read and transaction.

### `txn_split_failure_policy_tap.sh`

Exercises DEBUG-only split reader failures and verifies retry, writer redirect,
termination, cleanup, and routing precedence. It is backend-exclusive.

### `wait_timeout_cleanup_tap.sh`

A focused test for timeout and notice behavior. It checks:

- `warning` with a finite timeout — both when the reader catches up
  and when it returns stale rows with a warning;
- `primary` with a finite timeout — both success and primary retry;
- `error` and `disconnect` policy behavior;
- timeout `0`, which waits until the replica catches up;
- that exactly one timeout warning reaches the client after the backend consumes the
  wait target;
- that the timeout counter goes up exactly once;
- that the read is not retried when its result has already started streaming, when
  there is no known primary to fall back to, or when the primary connection is busy;
- that a warning whose text merely looks like a timeout is not counted as one unless
  the backend sends the structured timeout marker.

### `ssl_hba_tap.sh`

A backend-HBA test for client-sourced identity. The client connects to
ProxySQL over TCP while ProxySQL connects to the primary over a Unix socket.
It rewrites the primary's `pg_hba.conf` with `hostssl`/`local`/`reject` lines
scoped to a throwaway role and database, and checks that:

- an SSL client passes `hostssl`, while a plaintext client is rejected;
- an SSL client is rejected after flipping to `hostnossl`, while a plaintext
  client passes.

The proxy<->backend transport remains local and unencrypted; only frontend
SSL state changes the advertised-client HBA result. The
`polardb_ssl_startup_unit-t` component test covers key emission for a
client-sourced identity, suppression for proxy-sourced identity, and the
V15/LEGACY/plaintext distinctions.

### `scram_verifier_tap.sh`

A login test for SCRAM-SHA-256 verifiers in `pgsql_users.password`. It
creates a throwaway role and database, puts the role's `rolpassword` into
`pgsql_users`, and puts `scram-sha-256` lines for them first in
`pg_hba.conf` of the primary and the replicas. It checks that:

- a client logs in with the password, and the proxy logs in to the writer
  and the replicas without it;
- transaction-split warmup logs in to the replica, and a later split read
  uses that connection;
- a wrong password, the verifier itself, an unknown user, and an MD5 hash
  while `pgsql-authentication_method` requires SCRAM all fail with the same
  `Access denied` error;
- the password reaches no file in the ProxySQL data directory.

## 7. Unit And Coverage Targets

The PolarDB unit tests live under `test/polardb/test-unit/`. The
[unit-test guide](test-unit/README.md) explains focused tests, component tests,
HGM test domains, shared helpers, and how to add new coverage.

Build and run the complete unit set with:

```bash
make -C test/polardb/test-unit -j128 check
```

The protocol-parse unit covers the monitor health parsing helpers and the
rules for accepting monitor LSN updates. Live monitor scheduling, invalid health roles/values, and
availability-driven shun behavior are covered by the LSN TAP.

Run the full PolarDB coverage checkpoint with:

```bash
make -C test/polardb coverage
```

The coverage target builds the dedicated `-O0` gcov/debug binary, runs the TAP
trace/fault assertions and trace analyzer, runs the PolarDB units, and writes
focused reports under `COVERAGE_DIR` (default
`/tmp/proxysql-polardb-coverage`).
Coverage percentage controls default to report-only during development. Set
`POLARDB_DEDICATED_TAKEN_MIN` or `POLARDB_FUNCTION_TAKEN_MIN` explicitly when a
branch wants enforced coverage floors.

## 8. Optional Benchmarks

The benchmark directory contains two different classes of manual scripts.

Short test scenarios are the small committed baseline set and are run by
`make -C test/polardb test-cases`:

- `test-case1.sh` - eventual-consistency baseline.
- `test-case2.sh` - session-LSN mode, including `warning` and `primary` timeout variants.
- `test-case5.sh` - primary-only baseline.

`make -C test/polardb bench` is kept as a compatibility alias for the short
scenario set. Heavy `bench*` targets remain separate.

Heavier benchmark/stress scripts are explicit targets and are not part of the
short `bench` target:

- `bench1_lsn_stress.sh` - mixed-load RYW stress benchmark.
- `bench2_lsn_offload.sh` - off/lsn/primary read-after-write offload comparison.
- `bench3_replica_lag.sh` - replica-lag correctness and lag-cap benchmark.
- `bench4_loaded_primary.sh` - loaded primary vs LSN offload benchmark.
- `bench5_consistency_shapes.sh` - synthetic session/transaction shape matrix for primary, session-LSN, and split comparisons.

Run them individually:

```bash
make -C test/polardb bench1
make -C test/polardb bench2
make -C test/polardb bench3
make -C test/polardb bench4
make -C test/polardb bench5
```

Or run all five heavy benchmarks:

```bash
make -C test/polardb bench-heavy
```

Run a single `bench5` scenario shape with:

```bash
BENCH5_CASES="session-write-read:lsn" make -C test/polardb bench5
BENCH5_CASES="txn-write-read:primary txn-write-read:split" make -C test/polardb bench5
BENCH5_CASES="txn-readonly:primary txn-readonly:split txn-leading-reads-write-read:primary txn-leading-reads-write-read:split" make -C test/polardb bench5
```

For transaction cases, `split` mode enables both transaction-split reads after a
write and pre-write/read-only transaction reader waits before write evidence
exists. Use `primary` for the writer-only baseline. `txn-readonly` and
`txn-readonly-long` measure fully read-only transactions; `txn-read-write-read`
and `txn-leading-reads-write-read` measure transactions with read-only work
before the first write.

Cold transaction-reader runs may fall back to the primary for the first read and
queue lazy warmup; that is valid and is visible through `WREQ`/`WNEW` in the
summary. To compare steady-state offload, run more than one iteration and set
`BENCH5_SPLIT_WARMUP_WAIT_SEC` to give the queued reader connection time to
record before later iterations.
Use `BENCH5_PROXY_IDENTITY_MODE=proxy` when a multi-connection benchmark should
share warmed readers through ProxySQL's listener identity. Use `client` when the
backend-visible client endpoint is part of the workload contract.

For post-write split cases, `BENCH5_TXN_SPLIT_SELECT_WAIT_MS` controls the
same-session pause between a transaction write and its split-eligible read.
`BENCH5_REPLAY_LAG_BYTES` defaults to 0 so the shape matrix starts from a
no-lag baseline; set it explicitly for delayed-replica runs.
`BENCH5_TXN_SPLIT_SELECT_WAIT_MS` and `BENCH5_SPLIT_WARMUP_WAIT_SEC` both
default to 0 so split performance runs do not inject benchmark-side waits. Keep
`BENCH5_WAIT_TIMEOUT_MS` as the real backend LSN wait timeout; increasing it can
hide replica lag or missing WAL movement.

Format existing `bench5` output with the report helper. Arguments can be run
IDs, run directory names, run directory paths, or `bench5_summary.tsv` paths:

```bash
make -C test/polardb bench5-report ARGS="554"
make -C test/polardb bench5-report ARGS="554 --view all --sort speedup --desc"
make -C test/polardb bench5-report ARGS="554 --view winners --case txn-"
```

The helper reads `bench5_summary.tsv`, computes `vs_primary` for each shape,
and can filter by case/shape/mode/warmup or print only winners/neutral rows.

The heavy benchmarks are manual performance tools, not PR acceptance tests. They
should be run only in an environment where replay-lag DCS controls, backend log
paths, and bundled `pgbench` are configured.

Heavy benchmark routing defaults to writer (primary) HG `10`, reader (replica) HG `11`, and query-rule ID `10000`. Override `POLARDB_WRITER_HG`, `POLARDB_READER_HG`, or `POLARDB_SELECT_RULE_ID` in `.env` only when the local ProxySQL topology uses different IDs.

They use `PGBENCH_BIN` from `.env` only when explicitly overridden. By default,
the harness uses bundled PostgreSQL 16 `pgbench` built under
`deps/postgresql/postgresql/src/bin/pgbench/pgbench` by
`make -C test/polardb build`, so benchmark runs use the same patched libpq tree
as the PolarDB C helpers. Do not commit a local `pgbench` binary.

`test-bench/TEST_FRAMEWORK.md` documents the benchmark-specific purpose, knobs, and
promotion rule for adding or changing heavy benchmark scripts.

## 9. Output And Logs

TAP and benchmark output is written under `test/polardb/test_output/`, which is
ignored by git. ProxySQL logs default to the wrapper data directory and can be
overridden with `PROXYSQL_LOG`.

Backend log extraction is optional. Set `POLARDB_LOG_DIR` or explicit
`POLARDB_PRIMARY_LOG` / `POLARDB_REPLICA_LOG` in `.env` only when the local test
environment exposes backend logs on the filesystem.

## 10. Prerequisites

Meaningful end-to-end runs require a PolarDB backend with:

- RFQ-LSN support for `_polar_send_lsn` connections;
- `polar_xact_split_wait_lsn`;
- `polar_consistency_mode`;
- `polar_proxy_wait_timeout_ms`;
- structured timeout detail marker `polar_proxy_lsn_wait_timeout`;
- one-wait-per-read target consumption on supported PolarDB proxy builds.
