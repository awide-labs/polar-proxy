#!/bin/bash
# Shared helpers for the Polar Proxy precheck suite.
#
# The scripts in this directory are CI-agnostic: they print findings and exit
# with a status. The GitHub Actions integration lives in
# .github/pr-comments.sh, which implements the on_warning_hook called by
# log_warning() below. Warnings never fail a check; errors always do.

unset _COMMON_SCRIPT_DIR

# Directory holding this file. The ignore list sits next to it, so the path
# must be resolved here rather than at call time: common.sh is sourced by
# the check scripts, so ${BASH_SOURCE[0]} inside a function called from
# another script points at the caller, not at this file.
_COMMON_SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Conventional Commits header patterns.
# Valid header forms: type:, type!:, type(scope):, type(scope)!:
# Invalid: type!(scope): - the '!' must follow the full scope, not precede it.
readonly CC_HEADER_SUFFIX="(\\([^)]+\\)!|\\([^)]+\\)|!)?"
readonly CC_HEADER_BASE="^[a-z]+${CC_HEADER_SUFFIX}:"
readonly CC_HEADER_WITH_DESC="${CC_HEADER_BASE}[[:space:]]+.+"
readonly CC_HEADER_BREAKING="^[a-z]+(\\([^)]+\\)!|!):"

readonly CC_SED_HEADER="^([a-z]+)${CC_HEADER_SUFFIX}:"
readonly CC_SED_TYPE_EXTRACT="${CC_SED_HEADER}.*"
readonly CC_SED_DESC_EXTRACT="${CC_SED_HEADER}[[:space:]]+"

# ANSI color escapes used by the log_* helpers. Raw bytes (via $'...') so
# they can also be embedded in other output unchanged.
readonly LOG_ERROR_COLOR=$'\033[0;31m'
readonly LOG_SUCCESS_COLOR=$'\033[0;32m'
readonly LOG_WARNING_COLOR=$'\033[1;33m'
readonly LOG_RESET_COLOR=$'\033[0m'

log_error() {
  echo -e "${LOG_ERROR_COLOR}$*${LOG_RESET_COLOR}"
}

log_success() {
  echo -e "${LOG_SUCCESS_COLOR}$*${LOG_RESET_COLOR}"
}

# Log-only warning: colored on the job log, but never routed to
# on_warning_hook. Use for expected, non-actionable notices that would
# otherwise spam PRs.
log_warning_local() {
  echo -e "${LOG_WARNING_COLOR}$*${LOG_RESET_COLOR}"
}

log_warning() {
  local warning_msg="$*"

  # Always print to console with colored output
  log_warning_local "${warning_msg}"

  # Call optional hook for CI-specific warning handlers if available
  # This allows CI-specific integrations (e.g., posting to MRs/PRs)
  # without coupling this CI-agnostic code to any specific platform
  if type on_warning_hook &>/dev/null; then
    on_warning_hook "${warning_msg}"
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

  # Check if this is a merge commit (has multiple parents)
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
  done <<< "${commits}"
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

# ---------------------------------------------------------------------------
# Upstream / exemption handling
# ---------------------------------------------------------------------------
#
# A commit is exempt from the precheck rules when it did not originate in
# this repository. There is exactly one question to answer: "where did this
# commit come from?"
#
# The answer is decided by the commit graph, never by the author. Who
# authored a commit says nothing about whether this repository is
# responsible for it: upstream contributions arrive with their original
# author identity, and the same person may commit to both repositories.
# Author-based exemption was therefore replaced by a structural one.
#
# Three signals mark a commit as imported:
#
#   1. It is an ancestor of the upstream branch. Polar Proxy is ProxySQL plus
#      the PolarDB layer; the ProxySQL part is imported from
#      sysown/proxysql. A commit that exists in the upstream history was
#      written there, so this repository does not own its message format.
#      This is the main signal and it covers the bulk of the upstream code.
#
#   2. It was brought in by a merge. The message of a commit that arrives
#      with a merge was written on the other side of that merge, under
#      whatever rules that side used.
#
#   3. It is listed explicitly in the exemption file, for the rare upstream
#      commit that was rebased or otherwise rewritten in a way that broke its
#      link to the upstream history.
#
# Commits written in this repository are validated no matter who wrote
# them: the upstream team, the PolarDB team, and outside contributors all
# follow the same rules here.

# Name of the remote used to reach the upstream repository.
readonly UPSTREAM_REMOTE="upstream"
readonly UPSTREAM_URL="https://github.com/sysown/proxysql.git"
readonly UPSTREAM_BRANCH="v3.0"

# Reference that holds the upstream branch tip, once it has been fetched.
readonly UPSTREAM_REF="refs/remotes/${UPSTREAM_REMOTE}/${UPSTREAM_BRANCH}"

# Commits known to be imported, loaded once per run.
PRECHECK_UPSTREAM_COMMITS=()

# Load the exemption list. The file lists commits that are exempt from the
# precheck rules, one per line, with optional "#" comments and blank lines.
#
# An entry is a full or abbreviated commit SHA. It is used for the rare
# upstream commit whose link to the upstream history was broken by a
# rebase, and for any commit that predates the precheck suite.
#
# The path can be overridden with PRECHECK_IGNORE_FILE.
# Usage: load_ignore_list
# Sets: PRECHECK_IGNORE_SHAS (array)
load_ignore_list() {
  PRECHECK_IGNORE_SHAS=()

  # The exemption file lives next to common.sh by default.
  # PRECHECK_IGNORE_FILE overrides the location for testing.
  local ignore_file="${PRECHECK_IGNORE_FILE:-}"
  if [ -z "${ignore_file}" ]; then
    ignore_file="${_COMMON_SELF_DIR}/ignore-upstream.txt"
  fi

  if [ ! -f "${ignore_file}" ]; then
    return 0
  fi

  local line
  while IFS= read -r line || [ -n "${line}" ]; do
    # Strip comments and surrounding whitespace
    line="${line%%#*}"
    line="$(echo "${line}" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//')"
    [ -z "${line}" ] && continue

    PRECHECK_IGNORE_SHAS+=("${line}")
  done < "${ignore_file}"
}

# Fetch the upstream branch so its history can be compared against this
# repository. Only the commit graph is needed, so blobs are filtered out.
# The upstream repository is public: no credentials are required.
# Usage: fetch_upstream
# Returns: 0 if the upstream history is available, 1 otherwise
fetch_upstream() {
  # Already fetched in this run.
  if [ -n "${PRECHECK_UPSTREAM_FILE}" ] && [ -f "${PRECHECK_UPSTREAM_FILE}" ]; then
    return 0
  fi

  # The temporary file is removed when the calling script exits, however it
  # exits.
  if [ -z "${PRECHECK_UPSTREAM_TRAP_SET:-}" ]; then
    trap cleanup_upstream EXIT
    PRECHECK_UPSTREAM_TRAP_SET=1
  fi

  if git rev-parse --verify --quiet "${UPSTREAM_REF}" >/dev/null 2>&1; then
    load_upstream_commits
    return 0
  fi

  if ! git remote get-url "${UPSTREAM_REMOTE}" >/dev/null 2>&1; then
    git remote add "${UPSTREAM_REMOTE}" "${UPSTREAM_URL}" 2>/dev/null || return 1
  fi

  # --filter=blob:none keeps the download to the commit graph. The fetch is
  # best effort: without it the checks still run, they just cannot tell
  # imported commits from local ones.
  if ! git fetch --quiet --filter=blob:none --no-tags "${UPSTREAM_REMOTE}" \
        "${UPSTREAM_BRANCH}:${UPSTREAM_REF}" 2>/dev/null; then
    return 1
  fi

  load_upstream_commits
}

# Sorted file holding the upstream commit SHAs. The file is searched instead
# of an in-memory array: the upstream history has tens of thousands of
# commits, and a linear scan over an array for every commit in the range
# would dominate the runtime of the check.
PRECHECK_UPSTREAM_FILE=""

# Load the set of commits that exist in the upstream history.
# Usage: load_upstream_commits
# Sets: PRECHECK_UPSTREAM_FILE (path)
load_upstream_commits() {
  PRECHECK_UPSTREAM_FILE=""

  if ! git rev-parse --verify --quiet "${UPSTREAM_REF}" >/dev/null 2>&1; then
    return 1
  fi

  local tmp
  tmp="$(mktemp "${TMPDIR:-/tmp}/precheck-upstream.XXXXXX")" || return 1
  if ! git rev-list "${UPSTREAM_REF}" > "${tmp}" 2>/dev/null; then
    rm -f "${tmp}"
    return 1
  fi

  sort -u "${tmp}" -o "${tmp}" 2>/dev/null || true
  PRECHECK_UPSTREAM_FILE="${tmp}"

  [ -s "${PRECHECK_UPSTREAM_FILE}" ]
}

# Release the upstream commit set.
# Usage: cleanup_upstream
cleanup_upstream() {
  if [ -n "${PRECHECK_UPSTREAM_FILE}" ] && [ -f "${PRECHECK_UPSTREAM_FILE}" ]; then
    rm -f "${PRECHECK_UPSTREAM_FILE}"
  fi
  PRECHECK_UPSTREAM_FILE=""
}

# Check whether a commit SHA is on the exemption list.
# Usage: is_ignored_sha COMMIT_SHA
# Returns: 0 if exempt, 1 otherwise
is_ignored_sha() {
  local commit_sha="${1:-}"

  if [ -z "${commit_sha}" ]; then
    return 1
  fi

  local ignored
  for ignored in "${PRECHECK_IGNORE_SHAS[@]:-}"; do
    [ -z "${ignored}" ] && continue
    # A full SHA must match exactly; an abbreviated SHA is a prefix match.
    case "${commit_sha}" in
      "${ignored}"*) return 0 ;;
    esac
  done
  return 1
}

# Check whether a commit was imported from the upstream repository, that is
# whether it exists in the upstream history.
# Usage: is_upstream_commit COMMIT_SHA
# Returns: 0 if the commit comes from upstream, 1 otherwise
is_upstream_commit() {
  local commit_sha="${1:-}"

  if [ -z "${commit_sha}" ]; then
    return 1
  fi

  # Without the upstream history there is no way to tell, so the commit is
  # treated as local and validated. Failing closed is the safe choice: an
  # imported commit produces a false report, while a local commit that
  # escapes validation produces a real problem nobody noticed.
  if [ -z "${PRECHECK_UPSTREAM_FILE}" ] || [ ! -f "${PRECHECK_UPSTREAM_FILE}" ]; then
    return 1
  fi

  grep -qxF "${commit_sha}" "${PRECHECK_UPSTREAM_FILE}"
}

# Check whether a commit is exempt from validation, either because it came
# from upstream or because it is listed explicitly.
# Usage: is_ignored_commit COMMIT_SHA
# Returns: 0 if exempt, 1 otherwise
is_ignored_commit() {
  local commit_sha="${1:-}"

  if [ -z "${commit_sha}" ]; then
    return 1
  fi

  is_ignored_sha "${commit_sha}" && return 0
  is_upstream_commit "${commit_sha}" && return 0

  return 1
}
