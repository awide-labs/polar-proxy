#!/bin/bash
# Builds src/proxysql; the arguments are passed to make, e.g. POLARDB_DEBUG=1.
set -euo pipefail

# shellcheck source=.ci/cc-env.sh
source "$(dirname "${BASH_SOURCE[0]}")/cc-env.sh"

if [ "${USE_CCACHE:-0}" = "1" ]; then
    echo "USE_CCACHE=1, enabling compiler caching"
    ccache -z
fi

make -j"$(nproc)" "$@" > /dev/null

if [ "${USE_CCACHE:-0}" = "1" ]; then
    echo "=== ccache statistics ==="
    ccache -s
fi
