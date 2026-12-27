#!/bin/bash
# Builds ProxySQL 3.0 with WITHASAN=1 NOJEMALLOC=1 and runs the unit tests
# under test/tap/tests/unit/ and test/polardb/test-unit/.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

# shellcheck source=.ci/cc-env.sh
source "${SCRIPT_DIR}/cc-env.sh"

export WITHASAN=1
export NOJEMALLOC=1

if [ "${USE_CCACHE:-0}" = "1" ]; then
    echo "USE_CCACHE=1, enabling compiler caching"
    ccache -z
fi

# shellcheck source=.ci/ci-sections.sh
source "${REPO_ROOT}/.ci/ci-sections.sh"
trap 'on_ci_section_exit' EXIT

ci_section_start build_proxy "=== Building ProxySQL (debug, ASAN) ===" collapsed
make -j"$(nproc)" build_src_debug > /dev/null
make -j"$(nproc)" -C test/polardb/test-unit OPTZ="-O0 -ggdb -DDEBUG" all > /dev/null
make -j"$(nproc)" -C test/tap/tests/unit OPTZ="-O0 -ggdb -DDEBUG" debug > /dev/null
ci_section_end build_proxy

if [ "${USE_CCACHE:-0}" = "1" ]; then
    echo "=== ccache statistics ==="
    ccache -s
fi

UNIT_TEST_LOG_DIR="ci-logs/unit-test-logs"
mkdir -p "$UNIT_TEST_LOG_DIR"

FAILED=0

run_test() {
    local dir="$1"
    local name="$2"
    shift 2
    local log="${UNIT_TEST_LOG_DIR}/${name}.log"
    echo "==> ${name}"
    if (cd "${dir}" && "$@") > "${log}" 2>&1; then
        echo "PASS: ${name}"
    else
        local rc=$?
        echo "FAIL: ${name} (rc=${rc})"
        tail -n 80 "${log}"
        FAILED=1
    fi
}

POLARDB_TESTS="$(make -s -C test/polardb/test-unit print-unit-tests | tail -n 1)"
read -ra POLARDB_UNIT_TESTS <<< "${POLARDB_TESTS}"
for t in "${POLARDB_UNIT_TESTS[@]}"; do
    # The prepare-OOM child relies on libpq's allocation failure being returned
    # as NULL rather than killed by the ASAN allocator.
    run_test test/polardb/test-unit "${t}" \
        env ASAN_OPTIONS="allocator_may_return_null=1" "../bin/${t}"
done

# strip github-specific marks
test/infra/control/run-unit-tests-asan-coverage.bash | grep -v '^::' || FAILED=1
mv unit-test-logs/* "$UNIT_TEST_LOG_DIR"/ 2>/dev/null || true

if [ "${FAILED}" -ne 0 ]; then
    exit 1
fi
