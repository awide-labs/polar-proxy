#!/usr/bin/env bash
# Shared configuration for the PolarDB CI pipeline.
#
# Every .github/polardb/*.sh script sources this file. It only defines variables
# and helper functions; it never changes the caller's working directory and
# never runs a command on its own.

# Guard against double sourcing.
if [ -n "${POLARDB_CI_COMMON_LOADED:-}" ]; then
    return 0
fi
POLARDB_CI_COMMON_LOADED=1

# Repository layout. CI_COMMON_DIR is the directory holding this file; the
# repository root is two levels up (.github/polardb/common.sh -> repo root).
CI_COMMON_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CI_DIR="$(cd "$CI_COMMON_DIR/.." && pwd)"
CI_REPO_ROOT="$(cd "$CI_DIR/.." && pwd)"
export CI_COMMON_DIR CI_DIR CI_REPO_ROOT

# PolarDB source checkout (public repository, branch POLARDB_17_STABLE).
CI_POLAR_REPO="${CI_POLAR_REPO:-https://github.com/awide-labs/polar.git}"
CI_POLAR_BRANCH="${CI_POLAR_BRANCH:-POLARDB_17_STABLE}"
CI_POLAR_SRC="${CI_POLAR_SRC:-$CI_REPO_ROOT/.github/polardb/build/polar}"

# Build and runtime directories. The PolarDB install prefix is kept separate
# from the cluster data directories so the install prefix alone can be cached.
CI_BUILD_ROOT="${CI_BUILD_ROOT:-$CI_REPO_ROOT/.github/polardb/build}"
CI_POLAR_PREFIX="${CI_POLAR_PREFIX:-$CI_BUILD_ROOT/polar-prefix}"
CI_POLAR_CLUSTER_ROOT="${CI_POLAR_CLUSTER_ROOT:-$CI_BUILD_ROOT/polar-cluster}"
CI_CCACHE_DIR="${CI_CCACHE_DIR:-$CI_BUILD_ROOT/ccache}"
export CI_BUILD_ROOT CI_POLAR_PREFIX CI_POLAR_CLUSTER_ROOT CI_CCACHE_DIR

# Log collection directory. The workflow uploads this directory as an artifact.
CI_LOG_DIR="${CI_LOG_DIR:-$CI_REPO_ROOT/.github/polardb/ci-logs}"
export CI_LOG_DIR

# Topology. The primary listens on CI_PRIMARY_PORT and the two replicas on
# fixed, distinct ports. Fixed replica ports matter: the test harness reads
# them back from the topology file, so they must not be random.
CI_PRIMARY_PORT="${CI_PRIMARY_PORT:-15432}"
CI_REPLICA_PORT_1="${CI_REPLICA_PORT_1:-15433}"
CI_REPLICA_PORT_2="${CI_REPLICA_PORT_2:-15434}"
CI_PG_HOST="${CI_PG_HOST:-127.0.0.1}"
export CI_PRIMARY_PORT CI_REPLICA_PORT_1 CI_REPLICA_PORT_2 CI_PG_HOST

# Credentials. The CI cluster is local to the runner and uses trust
# authentication, but the test harness still expects a consistent user set.
CI_PG_USER="${CI_PG_USER:-postgres}"
CI_PG_PASSWORD="${CI_PG_PASSWORD:-postgres}"
CI_PG_DATABASE="${CI_PG_DATABASE:-postgres}"
export CI_PG_USER CI_PG_PASSWORD CI_PG_DATABASE

# Build parallelism. GitHub-hosted runners have 4 vCPUs; the server used for
# local validation has 8.
CI_JOBS="${CI_JOBS:-$(nproc 2>/dev/null || echo 4)}"

# TAP retry policy.
#
# A few upstream TAP cases compare a counter delta that was sampled over a
# 100ms window. On a loaded runner the window can be missed, and the case
# reports a failure that does not reproduce. A failing script is therefore
# run once more; a script that fails twice is reported as a failure.
CI_TAP_RETRIES="${CI_TAP_RETRIES:-1}"
CI_TAP_RETRY_DELAY="${CI_TAP_RETRY_DELAY:-10}"

# Build switches. The minimal build is what upstream asks for, but it also
# disables OpenSSL, which the SSL/HBA TAP test needs. OpenSSL is therefore
# re-enabled explicitly, and ICU is disabled because the minimal build does
# not require it and its development package is not part of the base image.
CI_POLAR_MINIMAL="${CI_POLAR_MINIMAL:-on}"
CI_POLAR_DEBUG="${CI_POLAR_DEBUG:-on}"
CI_POLAR_PFSD="${CI_POLAR_PFSD:-off}"
CI_POLAR_REPLICAS="${CI_POLAR_REPLICAS:-2}"
CI_POLAR_WITH_OPENSSL="${CI_POLAR_WITH_OPENSSL:-on}"
CI_POLAR_WITH_ICU="${CI_POLAR_WITH_ICU:-off}"

# The PolarDB install prefix layout, derived the same way build.sh derives it.
CI_POLAR_BASE_DIR="$CI_POLAR_PREFIX/tmp_polardb_pg_17_base"
CI_POLAR_PRIMARY_DIR="$CI_POLAR_PREFIX/tmp_polardb_pg_17_primary"
CI_POLAR_DATA_DIR="$CI_POLAR_PREFIX/tmp_polardb_pg_17_data"
CI_POLAR_REPLICA_DIR_PREFIX="$CI_POLAR_PREFIX/tmp_polardb_pg_17_replica"
export CI_POLAR_BASE_DIR CI_POLAR_PRIMARY_DIR CI_POLAR_DATA_DIR CI_POLAR_REPLICA_DIR_PREFIX

# ------------------------------------------------------------------
# PolarDB runtime environment
# ------------------------------------------------------------------

# The PolarDB client binaries (initdb, psql, pg_ctl) link against the
# libpq.so.5 shipped in the install prefix. They do not carry an rpath for
# it, so the loader has to be pointed at the prefix explicitly. Without this
# every client fails with "error while loading shared libraries: libpq.so.5".
ci_export_polar_env() {
    export LD_LIBRARY_PATH="$CI_POLAR_BASE_DIR/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    export PATH="$CI_POLAR_BASE_DIR/bin:$PATH"
}

# ------------------------------------------------------------------
# Logging helpers
# ------------------------------------------------------------------

ci_log() {
    printf '[ci] %s\n' "$*"
}

ci_warn() {
    printf '[ci][warn] %s\n' "$*" >&2
}

ci_error() {
    printf '[ci][error] %s\n' "$*" >&2
}

ci_die() {
    ci_error "$*"
    exit 1
}

# Run a command and tee its output into the log directory. The exit status is
# preserved so a failing step fails the pipeline.
ci_run_logged() {
    local name="$1"
    shift
    local log_file="$CI_LOG_DIR/$name.log"

    mkdir -p "$CI_LOG_DIR"
    ci_log "==> $name: $*"
    {
        echo "### command: $*"
        echo "### started: $(date '+%Y-%m-%d %H:%M:%S %Z')"
    } >>"$log_file"

    # The exit status of the command is reported, not fatal: the caller
    # decides what a failure means. The errexit state of the caller is
    # restored afterwards. The shell option is global, so an unconditional
    # "set -e" here ends the whole run at the first failing command: the
    # checks after it never run and the summary stays incomplete.
    local errexit=0
    case "$-" in
        *e*) errexit=1 ;;
    esac

    set +e
    "$@" 2>&1 | tee -a "$log_file"
    local status=${PIPESTATUS[0]}

    if [ "$errexit" -eq 1 ]; then
        set -e
    fi

    {
        echo "### finished: $(date '+%Y-%m-%d %H:%M:%S %Z')"
        echo "### exit status: $status"
    } >>"$log_file"

    if [ "$status" -ne 0 ]; then
        ci_error "$name failed with exit status $status (see $log_file)"
    fi
    return "$status"
}

# ------------------------------------------------------------------
# Preflight checks
# ------------------------------------------------------------------

# ci_deps_match_local_glibc
#
# Returns 0 when every prebuilt vendored archive only references glibc
# symbols that the local toolchain provides, and 1 otherwise.
#
# The vendored deps can carry archives that were produced on a host with a
# newer glibc than the build host. The final link then fails with
# "undefined reference to `__isoc23_sscanf@GLIBC_2.38'". Comparing the
# required symbol versions against the local libc catches that before the
# expensive link step.
ci_deps_match_local_glibc() {
    local deps_dir="$CI_REPO_ROOT/deps"
    [ -d "$deps_dir" ] || return 0

    # The highest glibc version the local libc provides.
    local local_max
    local_max="$(objdump -T /lib/x86_64-linux-gnu/libc.so.6 2>/dev/null \
        | grep -o 'GLIBC_2\.[0-9]\+' | sort -u -V | tail -1 | cut -d. -f2)"
    [ -n "$local_max" ] || return 0

    local archive
    while IFS= read -r archive; do
        local needed
        needed="$(objdump -T "$archive" 2>/dev/null \
            | grep -o 'GLIBC_2\.[0-9]\+' | sort -u -V | tail -1 | cut -d. -f2)"
        [ -n "$needed" ] || continue
        if [ "$needed" -gt "$local_max" ]; then
            ci_warn "$archive requires glibc 2.$needed but the local libc provides 2.$local_max"
            return 1
        fi
    done < <(find "$deps_dir" -name '*.a' -o -name '*.so' 2>/dev/null | head -100)

    return 0
}

# ci_restore_dep_symlinks
#
# The deps tree links every extracted source directory to a fixed name, for
# example deps/curl/curl -> curl-8.16.0 and
# deps/postgresql/postgresql -> postgres-REL_16_10. The deps Makefile
# descends through those links after unpacking a tarball, and its unpack
# step starts with "rm -rf curl-*/", which removes the extracted directory
# and leaves the link dangling. The links therefore have to be restored
# after every dependency build.
ci_restore_dep_symlinks() {
    local repo="$CI_REPO_ROOT"
    local link

    while IFS= read -r link; do
        [ -n "$link" ] || continue
        [ -L "$repo/$link" ] && continue
        git -C "$repo" checkout HEAD -- "$link" >/dev/null 2>&1 || true
    done < <(git -C "$repo" ls-files -s deps 2>/dev/null | awk '$1 == 120000 {print $4}')
}

# The TAP helper treats a missing ProxySQL binary as "skip everything", which
# produces a green run with no tests executed. The CI must fail loudly in
# that case instead of reporting a false pass.
ci_require_proxy_binary() {
    local binary="$1"
    if [ ! -x "$binary" ]; then
        ci_die "ProxySQL binary is missing: $binary. The PolarDB test suite would silently skip every case; refusing to continue."
    fi
    ci_log "ProxySQL binary present: $binary"
}

ci_require_command() {
    local cmd="$1"
    local hint="${2:-}"
    if ! command -v "$cmd" >/dev/null 2>&1; then
        if [ -n "$hint" ]; then
            ci_die "required command '$cmd' is missing. $hint"
        fi
        ci_die "required command '$cmd' is missing."
    fi
}

# The topology file holds the endpoints of the cluster that was actually
# created. The ports of the environment are the ports the cluster was asked
# to use, and a run that reuses an existing cluster can differ from them.
#
# The ProxySQL backends have to be registered on the ports of the topology
# file: when they are registered on the ports of the environment instead and
# the two differ, nothing listens on the registered ports and every query
# through ProxySQL fails with "Connection refused".
ci_load_topology_endpoints() {
    local topology_file="${1:-}"

    [ -f "${topology_file}" ] || return 1

    local endpoints
    endpoints=$(sed -n 's/^POLARDB_ENDPOINTS="\(.*\)"$/\1/p' "${topology_file}" | head -1)
    if [ -z "${endpoints}" ]; then
        endpoints=$(sed -n 's/^POLARDB_ENDPOINTS=\(.*\)$/\1/p' "${topology_file}" | head -1)
    fi
    [ -n "${endpoints}" ] || return 1

    local endpoint
    local port
    local index=0
    for endpoint in ${endpoints}; do
        index=$(( index + 1 ))
        case "${endpoint}" in
            *:*) ;;
            *) return 1 ;;
        esac
        port="${endpoint##*:}"
        case "${port}" in
            ""|*[!0-9]*) return 1 ;;
        esac
        case "${index}" in
            1) CI_PRIMARY_PORT="${port}" ;;
            2) CI_REPLICA_PORT_1="${port}" ;;
            3) CI_REPLICA_PORT_2="${port}" ;;
        esac
    done

    [ "${index}" -ge 1 ] || return 1

    export CI_PRIMARY_PORT CI_REPLICA_PORT_1 CI_REPLICA_PORT_2
    return 0
}

# PostgreSQL refuses to run as root. The container entrypoint drops to an
# unprivileged user, and this check makes a misconfigured runner fail early
# with a readable message instead of a confusing initdb failure.
ci_refuse_root() {
    if [ "$(id -u)" -eq 0 ]; then
        ci_die "Refusing to run the PolarDB cluster as root. PostgreSQL/PolarDB cannot be initialized or started by root; run this job as a non-root user."
    fi
}
