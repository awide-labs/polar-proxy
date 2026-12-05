#!/bin/bash
# Check if POLAR_CHANGELOG.md needs to be updated based on Conventional Commits
#
# This script analyzes commits in a range to determine if they contain
# user-visible changes (feat, fix, perf, or BREAKING CHANGE) and verifies
# that POLAR_CHANGELOG.md has been updated accordingly. Changelog entries
# added in commits that do not require an update are still validated for
# format.
#
# POLAR_CHANGELOG.md documents the changes Polar Proxy makes on top of
# ProxySQL. The upstream CHANGELOG.md is not edited in this repository.
#
# Commits imported from upstream ProxySQL are ignored: they exist in the
# history of sysown/proxysql or arrived with a merge, so they do not
# belong in this repository's changelog. Every commit written here is
# checked, whoever wrote it. See .ci/ignore-upstream.txt.
#
# Usage: check_changelog.sh BASE_REF [CURRENT_REF]
#   BASE_REF: Base commit/ref to compare against (required)
#   CURRENT_REF: Current commit/ref (optional, defaults to HEAD)

set -euo pipefail

# Source common functions
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "${SCRIPT_DIR}/common.sh"

# Regex for numbered release heading: ## [<version>] - YYYY-MM-DD
readonly RELEASE_HEADING_PATTERN='^## \[.+\] - [0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])$'

readonly CHANGELOG="POLAR_CHANGELOG.md"

# Issue reference(s) in parentheses, comma-separated when multiple
readonly CHANGELOG_ISSUE_REFS='\([A-Z]+-[0-9]+(,[[:space:]]*[A-Z]+-[0-9]+)*\)'
readonly CHANGELOG_ISSUE_END_RE="${CHANGELOG_ISSUE_REFS}(\\.|\\:)?\$"
readonly CHANGELOG_ISSUE_SUBLIST_RE="${CHANGELOG_ISSUE_REFS}:\$"

# Types that require a changelog entry, per CONTRIBUTING.md.
readonly CHANGELOG_REQUIRED_TYPES="feat fix perf"

# Check whether a commit modifies the changelog
# Usage: commit_modifies_changelog COMMIT_SHA
# Returns: 0 if modified, 1 otherwise
commit_modifies_changelog() {
  local commit_sha="${1:-}"

  if [ -z "${commit_sha}" ]; then
    return 1
  fi

  # Scope `git show` to the changelog path so non-empty output means it was
  # modified. Avoids a SIGPIPE/pipefail bug when piping a long file list
  # into `grep -q`.
  [ -n "$(git show --name-only --format="" "${commit_sha}" -- \
          "${CHANGELOG}" 2>/dev/null)" ]
}

# Check changelog entry format for a specific commit
# Each paragraph starting with '- ' must end with an issue reference on the
# first line or on a wrapped continuation line. Sub-items (indented '- ')
# must not carry issue references.
# Usage: check_changelog_entry_format COMMIT_SHA
# Returns: 0 if valid, 1 if invalid (with errors printed)
check_changelog_entry_format() {
  local commit_sha="${1:-}"

  if [ -z "${commit_sha}" ]; then
    return 1
  fi

  # Indented changelog sub-item: "  - item"
  is_changelog_sub_item() {
    [[ "${1}" =~ ^[[:space:]]+-[[:space:]] ]]
  }

  # Indented continuation of paragraph text (not a sub-item)
  is_changelog_continuation() {
    [ -n "${1}" ] && [[ "${1}" =~ ^[[:space:]]+.+ ]] && ! is_changelog_sub_item "${1}"
  }

  # Get the diff for the changelog file in this commit (added lines only)
  local diff_output
  diff_output=$(git show --format="" --no-color "${commit_sha}" -- \
                "${CHANGELOG}" 2>/dev/null | \
                grep '^+' | grep -v '^+++' | sed 's/^+//' || true)

  if [ -z "${diff_output}" ]; then
    # No additions to changelog
    return 0
  fi

  # Process the diff to find paragraphs starting with '- '
  # A paragraph is a block starting with '- ' and continuing with indented
  # continuation lines or sub-items (lines starting with '  - ')
  local in_paragraph=false
  local current_paragraph=""
  local paragraph_start_line=""
  local issue_candidate=""
  local has_issue=false
  local invalid_entries=()
  local subitem_issue_entries=()
  local missing_space_entries=()
  local line_num=0

  while IFS= read -r line || [ -n "${line}" ]; do
    line_num=$((line_num + 1))

    if [ -z "${line}" ] || is_changelog_continuation "${line}" || \
       is_changelog_sub_item "${line}"; then
      if [ "${in_paragraph}" = "true" ]; then
        current_paragraph+=$'\n'"${line}"

        if is_changelog_sub_item "${line}"; then
          if echo "${line}" | grep -qE "${CHANGELOG_ISSUE_REFS}"; then
            subitem_issue_entries+=("${line}")
          fi
        elif is_changelog_continuation "${line}"; then
          # Only wrapped continuation lines may carry the paragraph issue ref
          local trimmed
          trimmed="${line#"${line%%[![:space:]]*}"}"
          if [ -n "${trimmed}" ] && [ "${has_issue}" != "true" ]; then
            issue_candidate="${line}"
          fi
        fi
      fi
    else
      # If we were in a paragraph, validate it now
      if [ "${in_paragraph}" = "true" ]; then
        local para="${current_paragraph}"

        if [ "${has_issue}" != "true" ] && [ -n "${issue_candidate}" ]; then
          has_issue=true
        fi

        if [ "${has_issue}" != "true" ]; then
          invalid_entries+=("line ${paragraph_start_line}: ${para}")
        fi

        in_paragraph=false
        current_paragraph=""
        has_issue=false
        issue_candidate=""
      fi

      # Start a new paragraph
      if [[ "${line}" =~ ^-[[:space:]] ]]; then
        in_paragraph=true
        current_paragraph="${line}"
        paragraph_start_line="${line_num}"
        has_issue=false
        issue_candidate=""

        if echo "${line}" | grep -qE "${CHANGELOG_ISSUE_REFS}"; then
          has_issue=true
        fi
      fi
    fi
  done <<< "$(printf '%s\n' "${diff_output}")"

  # Validate the last paragraph
  if [ "${in_paragraph}" = "true" ]; then
    if [ "${has_issue}" != "true" ] && [ -n "${issue_candidate}" ]; then
      has_issue=true
    fi
    if [ "${has_issue}" != "true" ]; then
      invalid_entries+=("line ${paragraph_start_line}: ${current_paragraph}")
    fi
  fi

  # A "-item" without a space after the dash is not a list item.
  while IFS= read -r line; do
    [ -z "${line}" ] && continue
    if [[ "${line}" =~ ^-[[:space:]]?[^[:space:]] ]] && \
       ! [[ "${line}" =~ ^-[[:space:]] ]]; then
      missing_space_entries+=("${line}")
    fi
  done < <(echo "${diff_output}" | grep -E '^-' || true)

  local failed=0

  if [ ${#invalid_entries[@]} -gt 0 ]; then
    echo "  ✗ changelog entries without an issue reference:"
    local entry
    for entry in "${invalid_entries[@]}"; do
      echo "      ${entry}"
    done
    failed=1
  fi

  if [ ${#subitem_issue_entries[@]} -gt 0 ]; then
    echo "  ✗ changelog sub-items must not carry an issue reference:"
    local entry
    for entry in "${subitem_issue_entries[@]}"; do
      echo "      ${entry}"
    done
    failed=1
  fi

  if [ ${#missing_space_entries[@]} -gt 0 ]; then
    echo "  ✗ changelog list items need a space after the dash:"
    local entry
    for entry in "${missing_space_entries[@]}"; do
      echo "      ${entry}"
    done
    failed=1
  fi

  return "${failed}"
}

# Determine whether a commit requires a changelog entry.
# Usage: commit_requires_changelog COMMIT_SHA
# Returns: 0 if required, 1 otherwise
commit_requires_changelog() {
  local commit_sha="${1:-}"

  if [ -z "${commit_sha}" ]; then
    return 1
  fi

  local full_msg
  full_msg=$(get_commit_body "${commit_sha}")

  # A BREAKING CHANGE footer or a '!' in the type marks a breaking change.
  if echo "${full_msg}" | grep -qE "^BREAKING[ -]CHANGE:"; then
    return 0
  fi

  local subject
  subject=$(git log -1 --format="%s" "${commit_sha}" 2>/dev/null)

  # type!: or type(scope)!:
  if echo "${subject}" | grep -qE "^[a-z]+(\([^)]+\))?!:"; then
    return 0
  fi

  # feat:, fix:, perf: and their scoped variants
  local commit_type
  commit_type=$(extract_commit_type "${subject}")
  case " ${CHANGELOG_REQUIRED_TYPES} " in
    *" ${commit_type} "*) return 0 ;;
  esac

  return 1
}

usage() {
  echo "Usage: $0 BASE_REF [CURRENT_REF]"
  echo ""
  echo "  BASE_REF: Base commit/ref to compare against (required)"
  echo "  CURRENT_REF: Current commit/ref (optional, defaults to HEAD)"
  exit 1
}

main() {
  local base_ref="${1:-}"
  local current_ref="${2:-HEAD}"

  if [ -z "${base_ref}" ]; then
    log_error "Error: BASE_REF is required"
    echo ""
    usage
  fi

  echo "Base ref: ${base_ref}"
  echo "Current ref: ${current_ref}"
  echo ""

  load_ignore_list
  fetch_upstream || log_warning_local "Could not reach the upstream history; imported commits cannot be told apart from local ones"

  local commits
  commits=$(get_commits_in_range "${base_ref}" "${current_ref}" "%H")

  if [ -z "${commits}" ]; then
    log_warning "No commits found in range, skipping check"
    exit 0
  fi

  local excluded_commits=()
  local excluded_sha
  while IFS= read -r excluded_sha; do
    if [ -n "${excluded_sha}" ]; then
      excluded_commits+=("${excluded_sha}")
    fi
  done <<< "$(get_excluded_commits "${base_ref}" "${current_ref}")"

  echo "Checking changelog requirements..."
  echo "---"

  local -a missing_changelog=()
  local -a bad_format=()
  local checked=0
  local ignored=0

  local commit_sha
  while IFS= read -r commit_sha; do
    if [ -z "${commit_sha}" ]; then
      continue
    fi

    if is_commit_excluded "$commit_sha" "excluded_commits"; then
      continue
    fi

    if is_ignored_commit "$commit_sha"; then
      ignored=$((ignored + 1))
      continue
    fi

    checked=$((checked + 1))

    # Validate the format of any changelog lines the commit added, whether
    # or not the commit requires a changelog entry.
    if commit_modifies_changelog "$commit_sha"; then
      if ! check_changelog_entry_format "$commit_sha"; then
        bad_format+=("${commit_sha:0:8}")
      fi
    fi

    # A commit that requires an entry must touch the changelog, unless it
    # opts out explicitly.
    if commit_requires_changelog "$commit_sha"; then
      if ! commit_modifies_changelog "$commit_sha"; then
        if has_true_footer "$commit_sha" "Skip-changelog"; then
          log_success "  ✓ ${commit_sha:0:8} (Skip-changelog)"
        else
          missing_changelog+=("${commit_sha:0:8}")
        fi
      else
        log_success "  ✓ ${commit_sha:0:8} (changelog updated)"
      fi
    fi
  done <<< "${commits}"

  echo "---"
  echo "Checked ${checked} commit(s), ignored ${ignored} imported commit(s)"

  local failed=0

  if [ ${#missing_changelog[@]} -gt 0 ]; then
    echo ""
    log_error "✗ ${#missing_changelog[@]} commit(s) need a ${CHANGELOG} entry:"
    echo ""
    local c
    for c in "${missing_changelog[@]}"; do
      echo "  - ${c}"
    done
    echo ""
    echo "Add the entry under '## [Unreleased]' in ${CHANGELOG}, in the same"
    echo "commit. If the change is not user-visible, add a"
    echo "\"Skip-changelog: true\" footer to the commit message."
    failed=1
  fi

  if [ ${#bad_format[@]} -gt 0 ]; then
    echo ""
    log_error "✗ ${#bad_format[@]} commit(s) added malformed changelog entries:"
    echo ""
    local c
    for c in "${bad_format[@]}"; do
      echo "  - ${c}"
    done
    echo ""
    echo "Each entry must end with an issue reference in parentheses,"
    echo "e.g. (XCOM-1234). Sub-items must not carry one."
    failed=1
  fi

  if [ "${failed}" -ne 0 ]; then
    exit 1
  fi

  log_success "✓ Changelog requirements satisfied"
  exit 0
}

main "$@"
