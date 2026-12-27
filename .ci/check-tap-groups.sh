#!/bin/bash
# Lints the TAP-test registration in test/tap/groups/:
#   1. lint_groups_json.py      — groups.json format and key sorting
#   2. check_groups.py --source — every TAP test source registered in
#      groups.json
#   3. lint_group_coverage.py   — group/infra consistency
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

fail=0

echo "==> tap-groups: lint_groups_json.py"
python3 test/tap/groups/lint_groups_json.py || fail=1

echo "==> tap-groups: check_groups.py --source"
python3 test/tap/groups/check_groups.py --source || fail=1

echo "==> tap-groups: lint_group_coverage.py"
python3 test/tap/groups/lint_group_coverage.py --strict || fail=1

if [ "$fail" -ne 0 ]; then
    log_error "tap-groups lint: FAILED"
    exit 1
fi
log_success "tap-groups lint: OK"
