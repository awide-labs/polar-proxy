#!/bin/bash
# Builds Polar from source with its build.sh and installs the debug binaries
# for .ci/setup-polardb-cluster.sh, which starts the test cluster.
#
# The sources are POLAR_REF (a branch or tag) of the git repository
# POLAR_REPO_URL, cloned to /tmp/polar, or the existing checkout
# POLAR_SRC_DIR.
set -euo pipefail

POLARDB_BASE_DIR="${POLARDB_BASE_DIR:-/var/lib/polardb-ci}"
POLARDB_RUN_USER="postgres"

if [ -z "${POLAR_SRC_DIR:-}" ]; then
    : "${POLAR_REPO_URL:?POLAR_REPO_URL or POLAR_SRC_DIR must be set}"
    : "${POLAR_REF:?POLAR_REF must be set with POLAR_REPO_URL}"
    # A fixed path keeps the compiler command lines, and thus the ccache
    # keys, the same in every job, whatever the job's build directory.
    POLAR_SRC_DIR=/tmp/polar
    rm -rf "$POLAR_SRC_DIR"
    echo "=== Cloning Polar $POLAR_REF ==="
    git clone -q --depth 1 --branch "$POLAR_REF" "$POLAR_REPO_URL" "$POLAR_SRC_DIR"
fi
echo "Polar commit: $(git -C "$POLAR_SRC_DIR" log -1 --format='%h %s')"

if [ "${USE_CCACHE:-0}" = "1" ]; then
    export CC="ccache gcc" CXX="ccache g++"
fi

if ! id "$POLARDB_RUN_USER" >/dev/null 2>&1; then
    useradd -m -s /bin/bash "$POLARDB_RUN_USER"
fi
# The cluster directories are created next to the installation by
# $POLARDB_RUN_USER.
mkdir -p "$POLARDB_BASE_DIR"
chown "$POLARDB_RUN_USER" "$POLARDB_BASE_DIR"

# Minimal mode drops the dependencies the proxy tests do not need, and the
# local file system replaces PolarFS. The tests use SSL connections. Some
# build.sh versions enable the PX optimizer even in minimal mode, which
# needs xerces-c; the extra flags come last, so they turn it off.
echo "=== Building Polar ==="
cd "$POLAR_SRC_DIR"
build_args=(--prefix="$POLARDB_BASE_DIR" --debug=on -m
    --ec="--with-ssl=openssl --disable-polar-px" --ni)
# The build.sh of Polar 15 has no --pfsd and never builds with PolarFS.
if grep -q -- '--pfsd=' build.sh; then
    build_args+=(--pfsd=off)
fi
./build.sh "${build_args[@]}" >/dev/null

# Polar packages create the default unix_socket_directories of their
# build, e.g. /var/run/postgresql, and the server does not start without it.
socket_dir="$(sed -n 's/^#define DEFAULT_PGSOCKET_DIR[[:space:]]*"\(.*\)"/\1/p' \
    src/include/pg_config_manual.h | head -n1)"
if [ -n "$socket_dir" ] && [ ! -d "$socket_dir" ]; then
    install -d -o "$POLARDB_RUN_USER" -g "$POLARDB_RUN_USER" -m 2775 "$socket_dir"
fi
