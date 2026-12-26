# Sourced by the CI scripts that compile: CC and CXX run .ci/cc-wrapper.sh,
# which compiles through ccache when USE_CCACHE=1.

if [ "${USE_CCACHE:-0}" = "1" ]; then
    export CCACHE_DIR="${CCACHE_DIR:-/cache/ccache/polar-proxy}"
    export CCACHE_MAXSIZE="${CCACHE_MAXSIZE:-2G}"
    export CCACHE_COMPRESS="${CCACHE_COMPRESS:-1}"
    mkdir -p "$CCACHE_DIR"
fi

# A lot of Makefiles here do not respect CFLAGS/CXXFLAGS or can't handle multiword
# CC/CXX. So use wrapper
CC_WRAPPER_SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/cc-wrapper.sh"
CC_WRAPPER_DIR="$(mktemp -d)"
trap 'rm -rf "$CC_WRAPPER_DIR"' EXIT
ln -s "$CC_WRAPPER_SCRIPT" "$CC_WRAPPER_DIR/gcc"
ln -s "$CC_WRAPPER_SCRIPT" "$CC_WRAPPER_DIR/g++"
export PATH="$CC_WRAPPER_DIR:$PATH"
export CC=gcc CXX=g++
