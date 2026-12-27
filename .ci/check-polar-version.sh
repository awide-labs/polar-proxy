#!/bin/bash
# Ensure POLAR_VERSION holds an X.Y.Z.N version (VERSION_MAJOR, VERSION_MINOR,
# VERSION_PATCH and VERSION_POLAR numbers, optional VERSION_EXTRA) that is not
# lower than the newest release in POLAR_CHANGELOG.md. POLAR_VERSION holds the
# next release, or the release itself on its stamp commit.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

readonly CHANGELOG="POLAR_CHANGELOG.md"

VERSION_MAJOR="" VERSION_MINOR="" VERSION_PATCH="" VERSION_POLAR=""
VERSION_EXTRA=""
# shellcheck source=/dev/null
. ./POLAR_VERSION

for var in VERSION_MAJOR VERSION_MINOR VERSION_PATCH VERSION_POLAR; do
	if [[ ! "${!var}" =~ ^[0-9]+$ ]]; then
		log_error "check_polar_version: ${var} in POLAR_VERSION must be a number, got '${!var}'"
		exit 1
	fi
done
if [[ ! "${VERSION_EXTRA}" =~ ^[0-9A-Za-z.~+-]*$ ]]; then
	log_error "check_polar_version: VERSION_EXTRA in POLAR_VERSION has invalid characters: '${VERSION_EXTRA}'"
	exit 1
fi
VERSION="${VERSION_MAJOR}.${VERSION_MINOR}.${VERSION_PATCH}.${VERSION_POLAR}"

if [ -f "${CHANGELOG}" ]; then
	LATEST=$(sed -nE 's/^## \[([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+)\] - .*/\1/p' "${CHANGELOG}" |
		sort -t. -k1,1n -k2,2n -k3,3n -k4,4n | tail -1)
	if [ -n "${LATEST}" ] &&
	   [ "$(printf '%s\n%s\n' "${LATEST}" "${VERSION}" |
	        sort -t. -k1,1n -k2,2n -k3,3n -k4,4n | tail -1)" != "${VERSION}" ]; then
		log_error "check_polar_version: POLAR_VERSION (${VERSION}) is lower than the latest release ${LATEST} in ${CHANGELOG}."
		exit 1
	fi
fi

log_success "check_polar_version: OK (${VERSION}${VERSION_EXTRA})"
