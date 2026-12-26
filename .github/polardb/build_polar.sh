#!/usr/bin/env bash
# Build and install PolarDB from the public awide-labs/polar repository.
#
# The upstream build.sh does the heavy lifting: it configures, compiles,
# installs and initializes the cluster. This wrapper drives it with the flags
# the CI needs and keeps the install prefix separate from the cluster data
# directories so the prefix can be cached between runs.
#
# Usage:
#   build_polar.sh              build + install (no cluster)
#   build_polar.sh --cluster    build + install + initialize the cluster
set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=./common.sh
source "$SCRIPT_DIR/common.sh"

WITH_CLUSTER=0
for arg in "$@"; do
    case "$arg" in
    --cluster) WITH_CLUSTER=1 ;;
    *) ci_die "unknown argument: $arg" ;;
    esac
done

ci_require_command git "git is required to fetch the PolarDB source."
ci_require_command make "make is required to build PolarDB."
ci_require_command perl "perl is required by the PolarDB configure step."
ci_require_command bison "bison is required to build PolarDB."
ci_require_command flex "flex is required to build PolarDB."
ci_refuse_root

# ------------------------------------------------------------------
# Source checkout
# ------------------------------------------------------------------

ci_fetch_polar() {
    if [ -d "$CI_POLAR_SRC/.git" ]; then
        ci_log "Reusing existing PolarDB checkout at $CI_POLAR_SRC"
        ci_run_logged polar_fetch \
            git -C "$CI_POLAR_SRC" fetch --depth 1 origin "$CI_POLAR_BRANCH"
        ci_run_logged polar_reset \
            git -C "$CI_POLAR_SRC" checkout -B "$CI_POLAR_BRANCH" "origin/$CI_POLAR_BRANCH"
        return 0
    fi

    mkdir -p "$(dirname "$CI_POLAR_SRC")"
    ci_log "Cloning $CI_POLAR_REPO ($CI_POLAR_BRANCH) into $CI_POLAR_SRC"
    ci_run_logged polar_clone \
        git clone --depth 1 --branch "$CI_POLAR_BRANCH" "$CI_POLAR_REPO" "$CI_POLAR_SRC"
}

# ------------------------------------------------------------------
# Configure flags
# ------------------------------------------------------------------

# Extra configure flags are passed through build.sh --ec. Two corrections are
# required relative to a plain "-m" build:
#
#   --with-openssl   The minimal build drops OpenSSL, so the server cannot
#                    serve SSL and the SSL/HBA TAP test cannot run. The base
#                    image ships libssl-dev, so re-enabling it is cheap.
#   --without-icu    ICU is on by default in configure.ac regardless of the
#                    minimal switch, and the minimal build does not need it.
#                    Leaving it enabled fails the configure step when
#                    libicu-dev is absent.
polar_extra_configure() {
    local flags=""

    if [ "$CI_POLAR_WITH_OPENSSL" = "on" ]; then
        flags="$flags --with-openssl"
    fi
    if [ "$CI_POLAR_WITH_ICU" = "off" ]; then
        flags="$flags --without-icu"
    fi

    printf '%s' "$flags"
}

# ------------------------------------------------------------------
# Build
# ------------------------------------------------------------------

ci_build_polar() {
    local extra
    extra="$(polar_extra_configure)"
    extra="${extra# }"

    ci_log "Building PolarDB (minimal=$CI_POLAR_MINIMAL, debug=$CI_POLAR_DEBUG, pfsd=$CI_POLAR_PFSD)"
    ci_log "Extra configure flags: ${extra:-<none>}"

    local args=(
        "--prefix=$CI_POLAR_PREFIX"
        "--port=$CI_PRIMARY_PORT"
        "--debug=$CI_POLAR_DEBUG"
        "--pfsd=$CI_POLAR_PFSD"
        "--jobs=$CI_JOBS"
    )
    [ "$CI_POLAR_MINIMAL" = "on" ] && args+=("-m")
    [ -n "$extra" ] && args+=("--ec=$extra")

    # --ni skips cluster initialization; the cluster is created by
    # build_cluster.sh so that replica ports stay fixed.
    args+=("--ni")

    ci_run_logged polar_build \
        bash -c "cd '$CI_POLAR_SRC' && ./build.sh ${args[*]}"
}

# ------------------------------------------------------------------
# Entry point
# ------------------------------------------------------------------

mkdir -p "$CI_LOG_DIR" "$CI_BUILD_ROOT"

ci_fetch_polar
ci_build_polar

# The installed client binaries link against the prefix's libpq.so.5.
ci_export_polar_env

if [ ! -x "$CI_POLAR_BASE_DIR/bin/postgres" ]; then
    ci_die "PolarDB build finished but $CI_POLAR_BASE_DIR/bin/postgres is missing."
fi
if [ ! -x "$CI_POLAR_BASE_DIR/bin/initdb" ]; then
    ci_die "PolarDB build finished but $CI_POLAR_BASE_DIR/bin/initdb is missing."
fi

ci_log "PolarDB build complete."
ci_log "  base dir:   $CI_POLAR_BASE_DIR"
ci_log "  polar_monitor extension: $(test -f "$CI_POLAR_BASE_DIR/share/postgresql/extension/polar_monitor--1.0.sql" && echo present || echo MISSING)"

# The ProxySQL PolarDB monitor runs "SELECT polar_node_type(), polar_is_available(),
# ..." against the backend. That query only exists when the polar_monitor
# extension is installed, so a missing extension file is a hard error.
if [ ! -f "$CI_POLAR_BASE_DIR/share/postgresql/extension/polar_monitor--1.0.sql" ]; then
    ci_die "polar_monitor extension is missing from the PolarDB install prefix. The ProxySQL PolarDB monitor query would fail on every run."
fi

if [ "$WITH_CLUSTER" = "1" ]; then
    "$SCRIPT_DIR/build_cluster.sh"
fi
