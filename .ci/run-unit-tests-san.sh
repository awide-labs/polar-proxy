#!/bin/bash
# Builds ProxySQL 3.0 with the sanitizer selected by SAN (asan or tsan) and
# runs the unit tests under test/tap/tests/unit/ and test/polardb/test-unit/.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

# shellcheck source=.ci/cc-env.sh
source "${SCRIPT_DIR}/cc-env.sh"

case "${SAN:-}" in
    asan)
        export WITHASAN=1
        ;;
    tsan)
        export WITHTSAN=1
        # Collect all races in one run; TSAN still exits non-zero when it
        # reports one.
        export TSAN_OPTIONS="${TSAN_OPTIONS:-halt_on_error=0:abort_on_error=0:second_deadlock_stack=1:history_size=7}"
        export TSAN_OPTIONS="${TSAN_OPTIONS}:allocator_may_return_null=1"
        ;;
    "")
        echo "SAN must be set to 'asan' or 'tsan'" >&2
        exit 1
        ;;
    *)
        echo "Unsupported SAN: ${SAN}" >&2
        exit 1
        ;;
esac
export NOJEMALLOC=1

if [ "${USE_CCACHE:-0}" = "1" ]; then
    echo "USE_CCACHE=1, enabling compiler caching"
    ccache -z
fi

# shellcheck source=.ci/ci-sections.sh
source "${REPO_ROOT}/.ci/ci-sections.sh"
trap 'on_ci_section_exit' EXIT

ci_section_start build_proxy "=== Building ProxySQL (debug, ${SAN^^}) ===" collapsed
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
    if [ "${SAN}" = "asan" ]; then
        run_test test/polardb/test-unit "${t}" \
            env ASAN_OPTIONS="allocator_may_return_null=1" "../bin/${t}"
    else
        run_test test/polardb/test-unit "${t}" "../bin/${t}"
    fi
done

if [ "${SAN}" = "asan" ]; then
    # strip github-specific marks
    test/infra/control/run-unit-tests-asan-coverage.bash | grep -v '^::' || FAILED=1
    mv unit-test-logs/* "$UNIT_TEST_LOG_DIR"/ 2>/dev/null || true
else
    for t in test/tap/tests/unit/*-t; do
        [ -x "${t}" ] || continue
        name="${t##*/}"
        run_test test/tap/tests/unit "${name}" "./${name}"
    done
fi

if [ "${FAILED}" -ne 0 ]; then
    exit 1
fi
