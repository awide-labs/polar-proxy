#!/bin/bash
# Collapsible sections in CI job logs. Sourced by the CI scripts, so the
# section markers are not separate job script lines.
#
# CI_SECTIONS_HOOK names the file that implements ci_section_marker_start
# and ci_section_marker_end (see below) for the CI system running the
# script, relative to the repository root. Each CI configuration sets it to
# its own integration. Without it, only the section titles are printed.

if [[ -z "${CI_JOB_LOG_FD:-}" ]]; then
	exec {CI_JOB_LOG_FD}>&2
	export CI_JOB_LOG_FD
fi

# $1 = section id, $2 = title, $3 = true when the section starts collapsed.
ci_section_marker_start() {
	echo "$2"
}

# $1 = section id
ci_section_marker_end() {
	:
}

if [[ -n "${CI_SECTIONS_HOOK:-}" ]]; then
	_CI_SECTIONS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
	# shellcheck source=/dev/null
	source "${_CI_SECTIONS_DIR}/../${CI_SECTIONS_HOOK}"
	unset _CI_SECTIONS_DIR
fi

# Section ids are safest as [a-zA-Z0-9_]+ (avoid '.' and '-').
ci_section_make_id() {
	echo "$*" | tr -c 'a-zA-Z0-9_' '_' | sed 's/__*/_/g;s/^_//;s/_$//'
}

# $1 = collapsed on open (optional, default collapsed): true | false
#     Also accepts: 1/0, yes/no, on/off, collapsed/expanded (case-insensitive).
ci_section_collapsed() {
	local want="${1:-true}"
	want="${want,,}"
	case "$want" in
	true | 1 | yes | on | collapsed) echo true ;;
	false | 0 | no | off | expanded) echo false ;;
	*)
		echo "ci_section_start: invalid collapsed=$1 (use true/false)" >&2
		return 1
		;;
	esac
}

# $1 = section id (use ci_section_make_id for dynamic strings with '.' or '-').
# $2 = one-line title shown in the job log
# $3 = collapsed on open (optional, default collapsed), see ci_section_collapsed
#
# Examples:
#   ci_section_start build_polar "=== Building Polar ==="      # collapsed
#   ci_section_start run_tests "=== Running tests ===" false  # expanded
#   ci_section_start run_tests "=== Running tests ===" expanded
ci_section_start() {
	local section_name="$1"
	local section_header="$2"
	local collapsed
	collapsed="$(ci_section_collapsed "${3:-true}")" || return 1
	_CURRENT_CI_SECTION="$section_name"
	_CURRENT_CI_SECTION_HEADER="$section_header"
	ci_section_marker_start "$section_name" "$section_header" "$collapsed" >&"$CI_JOB_LOG_FD"
}

ci_section_end() {
	local section_name="$1"
	ci_section_marker_end "$section_name" >&"$CI_JOB_LOG_FD"
	_CURRENT_CI_SECTION=""
	_CURRENT_CI_SECTION_HEADER=""
}

# Close the open section on early exit. Log section name if it failed.
# trap 'on_ci_section_exit' EXIT
#
# on_ci_section_exit must be the first command in the trap handler.
on_ci_section_exit() {
	local exit_code=$?
	local current_section="${_CURRENT_CI_SECTION:-}"
	local header="${_CURRENT_CI_SECTION_HEADER:-}"
	if [[ -n "$current_section" ]]; then
		ci_section_end "$current_section"
		if [[ "$exit_code" -ne 0 ]]; then
			if [[ -z $header ]]; then
				header=$current_section
			fi
			echo -e "\e[91mERROR: section '$header' failed with code: $exit_code\e[0m" >&2
		fi
	fi
}
