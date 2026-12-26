#!/usr/bin/env bash
# Build the ProxySQL binary with the PolarDB extension and debug tracing.
#
# The PolarDB test suite needs a binary that carries the POLARDB_DEBUG trace
# and fault-injection support, because several TAP cases assert on the trace
# output. The upstream `make polardb-debug` target produces exactly that:
# a clean POLARDB_PROXY=1 POLARDB_DEBUG=1 build.
#
# The build also produces the PolarDB-patched libpq under
# deps/postgresql, which the test-c helpers link against. The vendored
# PostgreSQL tarball and its patches are tracked in git, so the CI needs no
# network access for this step.
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./common.sh
source "$SCRIPT_DIR/common.sh"

ci_require_command make "make is required to build ProxySQL."
ci_require_command gcc "gcc is required to build ProxySQL."
ci_require_command g++ "g++ is required to build ProxySQL."
ci_refuse_root

# ccache keeps repeated CI runs cheap. It is optional: when the binary is
# missing the build simply runs without it.
if command -v ccache >/dev/null 2>&1; then
    mkdir -p "$CI_CCACHE_DIR"
    export CCACHE_DIR="$CI_CCACHE_DIR"
    ci_log "Using ccache at $CI_CCACHE_DIR"
else
    ci_warn "ccache is not available; the build will not be cached"
fi

ci_log "Building ProxySQL with POLARDB_PROXY=1 POLARDB_DEBUG=1"
ci_log "Repository: $CI_REPO_ROOT"
ci_log "Jobs: $CI_JOBS"

# The PolarDB-patched libpq has to be built before ProxySQL: deps/Makefile
# only applies polardb_libpq.patch when POLARDB_PROXY is set, and the
# resulting libpq.so is what the test-c helpers and the TAP suite link
# against. The PostgreSQL tarball and the patches are tracked in git, so
# this step needs no network access.
ci_log "Building the PolarDB-patched libpq"
ci_run_logged libpq_build \
    env POLARDB_PROXY=1 make -C "$CI_REPO_ROOT/deps" postgresql

# The other vendored dependencies are shipped as prebuilt archives. When one
# of them was produced on a host with a newer glibc than the build host, the
# final link fails with undefined references to the glibc 2.38 symbols:
#
#   undefined reference to `__isoc23_sscanf@GLIBC_2.38'
#
# Building them from source in the CI image removes that dependency on the
# state of the checkout. It costs build time, so it only happens when a
# prebuilt archive really does not match the local toolchain.
if ! ci_deps_match_local_glibc; then
    ci_warn "a vendored dependency does not match the local glibc; rebuilding the dependencies from source"
    ci_run_logged deps_build \
        env POLARDB_PROXY=1 make -C "$CI_REPO_ROOT/deps"
    ci_restore_dep_symlinks
fi

# `make polardb-debug` runs `make clean` first, so the -DPOLARDB_DEBUG=1 flag
# is applied to every object. A partial build would silently keep stale
# objects without the flag, so the clean is required, not optional.
ci_run_logged proxysql_build \
    make -C "$CI_REPO_ROOT" -j"$CI_JOBS" polardb-debug

PROXYSQL_BINARY="$CI_REPO_ROOT/src/proxysql"
if [ ! -x "$PROXYSQL_BINARY" ]; then
    ci_die "ProxySQL binary is missing after the build: $PROXYSQL_BINARY"
fi

# The TAP helper looks for this exact string to decide whether the binary
# supports the debug trace and fault-injection paths. Verify it here so a
# mis-configured build fails with a clear message instead of turning into
# skipped test cases.
if ! grep -aFq "POLARDB_DEBUG_WAIT_RETRY_FAULT_FILE" "$PROXYSQL_BINARY"; then
    ci_die "$PROXYSQL_BINARY does not contain the POLARDB_DEBUG trace/fault support. The debug TAP cases would be skipped."
fi
ci_log "Verified POLARDB_DEBUG trace support in $PROXYSQL_BINARY"

# The vendored PolarDB-patched libpq must exist for the test-c helpers.
LIBPQ_SO="$CI_REPO_ROOT/deps/postgresql/postgresql/src/interfaces/libpq/libpq.so"
if [ ! -f "$LIBPQ_SO" ]; then
    ci_die "PolarDB-patched libpq is missing: $LIBPQ_SO"
fi
if ! nm -D "$LIBPQ_SO" 2>/dev/null | grep -q 'PQgetLSN'; then
    ci_die "libpq.so is not PolarDB-patched (PQgetLSN is missing)."
fi
ci_log "Verified PolarDB-patched libpq"

ci_log "ProxySQL build complete."
