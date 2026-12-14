#!/bin/bash
# Common functions for CI check scripts
#
# This file contains shared utility functions used by multiple CI check
# scripts. Source this file in your script to use these functions.

# CI_WARNING_HOOK names the file that implements on_warning_hook (see
# log_warning below) for the CI system running the checks, relative to the
# repository root. Each CI configuration sets it to its own integration.
if [ -n "${CI_WARNING_HOOK:-}" ]; then
  _COMMON_SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  # shellcheck source=/dev/null
  source "${_COMMON_SCRIPT_DIR}/../${CI_WARNING_HOOK}"
  unset _COMMON_SCRIPT_DIR
fi

# Conventional Commits regex patterns
# Valid header forms: type:, type!:, type(scope):, type(scope)!:
# Invalid: type!(scope): — '!' must follow the full scope, not precede it
readonly CC_HEADER_SUFFIX="(\\([^)]+\\)!|\\([^)]+\\)|!)?"
readonly CC_HEADER_BASE="^[a-z]+${CC_HEADER_SUFFIX}:"
readonly CC_HEADER_WITH_DESC="${CC_HEADER_BASE}[[:space:]]+.+"
readonly CC_HEADER_BREAKING="^[a-z]+(\\([^)]+\\)!|!):"

readonly CC_SED_HEADER="^([a-z]+)${CC_HEADER_SUFFIX}:"
readonly CC_SED_TYPE_EXTRACT="${CC_SED_HEADER}.*"
readonly CC_SED_DESC_EXTRACT="${CC_SED_HEADER}[[:space:]]+"

# ANSI color escapes used by log_* helpers.
readonly LOG_ERROR_COLOR=$'\033[0;91m'
readonly LOG_SUCCESS_COLOR=$'\033[0;32m'
readonly LOG_WARNING_COLOR=$'\033[1;33m'
readonly LOG_RESET_COLOR=$'\033[0m'

log_error() {
  echo -e "${LOG_ERROR_COLOR}$*${LOG_RESET_COLOR}"
}

log_success() {
  echo -e "${LOG_SUCCESS_COLOR}$*${LOG_RESET_COLOR}"
}

# Log-only warning: colored on the job log, but never routed to on_warning_hook.
# Use for expected, non-actionable notices that would otherwise spam MRs.
log_warning_local() {
  echo -e "${LOG_WARNING_COLOR}$*${LOG_RESET_COLOR}"
}

log_warning() {
  log_warning_local "$*"

  # Call optional hook for CI-specific warning handlers if available
  # This allows CI-specific integrations (e.g., posting to MRs/PRs)
  # without coupling this CI-agnostic code to any specific platform
  if type on_warning_hook &>/dev/null; then
    on_warning_hook "$*"
  fi
}

# Get list of commits in a range
# Usage: get_commits_in_range BASE_REF CURRENT_REF [FORMAT]
#   FORMAT: git log format string (default: "%H %s" for SHA and subject)
# Returns: commit list via stdout, empty if no commits
get_commits_in_range() {
  local base="${1:-}"
  local current="${2:-HEAD}"
  local format="${3:-%H %s}"

  if [ -z "${base}" ]; then
    return 1
  fi

  git log --format="${format}" "${base}..${current}" 2>/dev/null || true
}

# Get full commit message body
# Usage: get_commit_body COMMIT_SHA
# Returns: full commit message via stdout
get_commit_body() {
  local commit_sha="${1:-}"
  if [ -z "${commit_sha}" ]; then
    return 1
  fi
  git log -1 --format="%B" "${commit_sha}" 2>/dev/null
}

# Check if a commit message has a "KEY: true" footer, case-insensitively.
# The line counts only if it is in the footer block: every paragraph after
# its own consists of "Token: value" footers alone. Prose that mentions the
# footer mid-message does not trigger it, while a prose line next to the
# footer ("..., so\nSkip-changelog: true") or a separate "Refs:" paragraph
# after it still work. Not "git log --format=%(trailers)": git ignores a
# last paragraph that has a prose line among the footers.
# Usage: has_true_footer COMMIT_SHA KEY
# Returns: 0 if the footer is present, 1 otherwise
has_true_footer() {
  local commit_sha="${1:-}"
  local key="${2:-}"
  if [ -z "${commit_sha}" ] || [ -z "${key}" ]; then
    return 1
  fi
  get_commit_body "${commit_sha}" |
    awk -v key="${key}" '
      BEGIN { npara = 0; blank = 1 }
      NF {
        if (blank)
          npara++
        blank = 0
        lines[npara] = lines[npara] $0 "\n"
        if ($0 !~ /^([A-Za-z][A-Za-z0-9-]*|BREAKING CHANGE):[[:space:]]/)
          prose[npara] = 1
        next
      }
      { blank = 1 }
      END {
        want = "^" tolower(key) ":[[:space:]]*true[[:space:]]*$"
        for (p = npara; p >= 1; p--) {
          n = split(lines[p], l, "\n")
          for (i = 1; i <= n; i++)
            if (tolower(l[i]) ~ want)
              exit 0
          if (prose[p])
            exit 1
        }
        exit 1
      }
    '
}

# Extract commit type from Conventional Commits format
# Usage: extract_commit_type COMMIT_MESSAGE
# Returns: commit type via stdout (empty if not found)
extract_commit_type() {
  local commit_msg="${1:-}"
  if [ -z "${commit_msg}" ]; then
    return 1
  fi

  if echo "${commit_msg}" | grep -qE "${CC_HEADER_BASE}"; then
    echo "${commit_msg}" | sed -E "s/${CC_SED_TYPE_EXTRACT}/\\1/"
  fi
}

# Check if a commit is a merge commit
# Usage: is_merge_commit COMMIT_SHA
# Returns: 0 if merge commit, 1 otherwise
is_merge_commit() {
  local commit_sha="${1:-}"
  if [ -z "${commit_sha}" ]; then
    return 1
  fi
  git log -1 --format="%P" "${commit_sha}" 2>/dev/null | \
    grep -qE "^[0-9a-f]+ " || return 1
}

# Get all commits brought in by a merge commit
# Usage: get_merge_commits COMMIT_SHA
# Returns: list of commit SHAs via stdout (empty if not a merge or no commits)
get_merge_commits() {
  local commit_sha="${1:-}"
  if [ -z "${commit_sha}" ]; then
    return 1
  fi

  # Check if it's a merge commit (has multiple parents)
  local parents
  parents=$(git log -1 --format="%P" "${commit_sha}" 2>/dev/null)
  if [ -z "${parents}" ]; then
    return 1
  fi

  # Count parents (space-separated)
  local parent_count
  parent_count=$(echo "${parents}" | wc -w)
  if [ "${parent_count}" -lt 2 ]; then
    return 1
  fi

  # Get first parent (the branch being merged into)
  local first_parent
  first_parent=$(echo "${parents}" | cut -d' ' -f1)

  # Get second parent (the branch being merged)
  local second_parent
  second_parent=$(echo "${parents}" | cut -d' ' -f2)

  # Get all commits in second parent that are not in first parent
  git log --format="%H" "${first_parent}..${second_parent}" \
    2>/dev/null || true
}

# Get list of commits to exclude (commits brought by top-level merges)
# Top-level merges are validated, but their brought commits (including nested
# merges) are excluded.
# Usage: get_excluded_commits BASE_REF CURRENT_REF
# Returns: newline-separated list of commit SHAs via stdout
get_excluded_commits() {
  local base_ref="${1:-}"
  local current_ref="${2:-HEAD}"

  if [ -z "${base_ref}" ]; then
    return 1
  fi

  # Get all commit SHAs in the range
  local commits
  commits=$(get_commits_in_range "${base_ref}" "${current_ref}" "%H")

  if [ -z "${commits}" ]; then
    return 0
  fi

  # Step 1: Collect all commits brought by any merge in the range
  local -a all_brought_commits=()
  local sha
  while IFS= read -r sha; do
    if [ -z "$sha" ]; then
      continue
    fi
    if is_merge_commit "$sha"; then
      local brought
      brought=$(get_merge_commits "$sha")
      if [ -n "$brought" ]; then
        local brought_sha
        while IFS= read -r brought_sha; do
          if [ -n "$brought_sha" ]; then
            all_brought_commits+=("$brought_sha")
          fi
        done <<< "$brought"
      fi
    fi
  done <<< "${commits}"

  # Step 2: Identify top-level merges (merges not brought by another merge)
  # and output commits to skip (brought by top-level merges + nested merges)
  while IFS= read -r sha; do
    if [ -z "$sha" ]; then
      continue
    fi
    if is_merge_commit "$sha"; then
      # Check if this merge is brought by another merge (nested merge)
      if is_commit_excluded "$sha" "all_brought_commits"; then
        # This is a nested merge - skip it, don't process its brought commits
        echo "$sha"
        continue
      fi
      # This is a top-level merge - output its brought commits to skip
      local brought
      brought=$(get_merge_commits "$sha")
      if [ -n "$brought" ]; then
        local brought_sha
        while IFS= read -r brought_sha; do
          if [ -n "$brought_sha" ]; then
            echo "$brought_sha"
          fi
        done <<< "$brought"
      fi
    fi
  done <<< "$commits"
}

# Check if a commit is in the excluded list
# Usage: is_commit_excluded COMMIT_SHA EXCLUDED_ARRAY
# Returns: 0 if excluded, 1 otherwise
is_commit_excluded() {
  local commit_sha="${1:-}"
  local excluded_array_name="${2:-}"

  if [ -z "${commit_sha}" ] || [ -z "${excluded_array_name}" ]; then
    return 1
  fi

  # Use indirect array reference (check count first for set -u with empty array)
  local count
  eval "count=\${#${excluded_array_name}[@]}"
  if [ "${count}" -eq 0 ]; then
    return 1
  fi

  local excluded_array
  eval "excluded_array=(\"\${${excluded_array_name}[@]}\")"

  local excluded
  for excluded in "${excluded_array[@]}"; do
    if [ "${commit_sha}" = "${excluded}" ]; then
      return 0
    fi
  done
  return 1
}
