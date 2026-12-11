#!/bin/bash
# Check that PR commits do not add lines ending in spaces or tabs, in code,
# documentation and tests alike. Trailing whitespace is invisible in the
# pull request diff view, so review does not catch it.
#
# Files whose whitespace attribute in .gitattributes is unset (-whitespace)
# or excludes blank-at-eol / trailing-space (e.g. expected test outputs
# *.out, vendored sources) are exempt, the same files `git diff --check`
# leaves alone. In *.md files, exactly two trailing spaces after text are
# allowed: that is a Markdown hard line break.
#
# Pre-existing violations are grandfathered: only lines added by direct
# PR commits are checked. Merge commits are checked for the lines they add
# themselves (conflict resolutions and the like, as shown by
# `git diff-tree --cc`); commits brought by merges are skipped. A commit
# that has to add trailing whitespace verbatim (e.g. importing third-party
# code) can opt out with a "Skip-trailing-whitespace: true" footer.
#
# Commits imported from upstream ProxySQL are ignored: they exist in the
# history of sysown/proxysql or arrived with a merge. Every commit written
# here is checked, whoever wrote it. See .ci/ignore-upstream.txt.
#
# Usage: check_trailing_whitespace.sh BASE_REF [CURRENT_REF]
#   BASE_REF: Base commit/ref to compare against (required)
#   CURRENT_REF: Current commit/ref (optional, defaults to HEAD)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=common.sh
source "${SCRIPT_DIR}/common.sh"

readonly SKIP_FOOTER='Skip-trailing-whitespace'

usage() {
  echo "Usage: $0 BASE_REF [CURRENT_REF]"
  echo ""
  echo "  BASE_REF: Base commit/ref to compare against (required)"
  echo "  CURRENT_REF: Current commit/ref (optional, defaults to HEAD)"
  exit 1
}

# Emit one "path<TAB>lineno<TAB>text" line per line added by COMMIT_SHA
# that ends in a space or a tab (optionally followed by CR), empty output
# if none. Regular commits are diffed against their parent, merge commits
# with --cc, so only lines differing from every parent count as added.
# Usage: scan_commit_lines COMMIT_SHA
scan_commit_lines() {
  local commit_sha="${1:-}"
  local -a diff_opts

  if is_merge_commit "${commit_sha}"; then
    diff_opts=(--cc)
  else
    # -M: rename detection, so a renamed file's pre-existing (grandfathered)
    # content is not re-reported as additions.
    diff_opts=(-M -r)
  fi

  # core.quotePath=false: keep non-ASCII paths unquoted, as check-attr
  # expects them.
  git -c core.quotePath=false diff-tree --no-color --no-ext-diff -p --unified=0 \
    "${diff_opts[@]}" "${commit_sha}" |
    awk '
      # File header: track the current path; /dev/null (deletion) resets it.
      # Header lines only appear between "diff " and the first hunk, so an
      # added line that happens to start with "+++ b/" is not mistaken for one.
      /^diff / { in_header = 1; path = ""; next }
      # Git appends a tab to the header when the path contains a space.
      in_header && /^\+\+\+ b\// {
        path = substr($0, 7)
        sub(/\t$/, "", path)
        next
      }
      in_header && !/^@@/ { next }

      # Hunk header: "@@ -a +c @@" for one parent, "@@@ -a -b +c @@@" for
      # two, and so on. The new-file range is field nparents + 2.
      /^@@/ {
        in_header = 0
        match($0, /^@+/)
        nparents = RLENGTH - 1
        added = ""
        for (i = 1; i <= nparents; i++)
          added = added " " $i
        split($0, f, " ")
        newstart = f[3 + nparents]
        sub(/^\+/, "", newstart)
        split(newstart, r, ",")
        lineno = r[1]
        next
      }

      # Added line: only report when the content ends in space or tab.
      /^\+/ {
        line = substr($0, 2)
        if (line ~ /[ \t\r]$/)
          printf "%s\t%d\t%s\n", path, lineno, line
        lineno++
        next
      }

      # Context line: advances the line counter.
      /^ / { lineno++; next }
    '
}

# Check whether the whitespace attribute of PATH exempts it from the
# blank-at-eol / trailing-space checks.
# Usage: file_exempt_from_whitespace PATH
# Returns: 0 if exempt, 1 otherwise
file_exempt_from_whitespace() {
  local path="${1:-}"

  if [ -z "${path}" ]; then
    return 1
  fi

  # An unset whitespace attribute (-whitespace) disables the check for the
  # file, the same way `git diff --check` treats it.
  local attr
  attr=$(git check-attr whitespace -- "${path}" 2>/dev/null || true)
  case "${attr}" in
    *":unset") return 0 ;;
    *":-whitespace") return 0 ;;
  esac

  # An explicit -trailing-space / -blank-at-eol also exempts the file.
  if git check-attr whitespace -- "${path}" 2>/dev/null |
       grep -qE 'whitespace:.*-(trailing-space|blank-at-eol)'; then
    return 0
  fi

  return 1
}

# Report the violations of one commit.
# Usage: report_commit_violations COMMIT_SHA
report_commit_violations() {
  local commit_sha="${1:-}"
  local -a violations=()

  while IFS=$'\t' read -r path lineno text; do
    if [ -z "${path:-}" ]; then
      continue
    fi

    # Markdown hard line break: exactly two trailing spaces after text.
    case "${path}" in
      *.md)
        if [[ "${text}" =~ [^[:space:]][[:space:]][[:space:]]$ ]]; then
          continue
        fi
        ;;
    esac

    if file_exempt_from_whitespace "${path}"; then
      continue
    fi

    violations+=("${path}:${lineno}: ${text}")
  done < <(scan_commit_lines "${commit_sha}")

  if [ ${#violations[@]} -gt 0 ]; then
    local subject
    subject=$(git log -1 --format="%s" "${commit_sha}" 2>/dev/null)
    echo "  ✗ ${commit_sha:0:8} - ${subject}"
    local v
    for v in "${violations[@]}"; do
      echo "      ${v}"
    done
    return 1
  fi

  return 0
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

  echo "Checking added lines for trailing whitespace..."
  echo "---"

  local checked=0
  local ignored=0
  local -a bad_commits=()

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

    # A commit may opt out explicitly.
    if has_true_footer "$commit_sha" "$SKIP_FOOTER"; then
      local subject
      subject=$(git log -1 --format="%s" "$commit_sha" 2>/dev/null)
      log_success "  ✓ ${commit_sha:0:8} - ${subject} (Skip-trailing-whitespace)"
      continue
    fi

    checked=$((checked + 1))
    if ! report_commit_violations "$commit_sha"; then
      bad_commits+=("${commit_sha:0:8}")
    fi
  done <<< "${commits}"

  echo "---"
  echo "Checked ${checked} commit(s), ignored ${ignored} imported commit(s)"

  if [ ${#bad_commits[@]} -gt 0 ]; then
    echo ""
    log_error "✗ ${#bad_commits[@]} commit(s) add lines with trailing whitespace:"
    echo ""
    local c
    for c in "${bad_commits[@]}"; do
      echo "  - ${c}"
    done
    echo ""
    echo "Strip the trailing spaces or tabs. To keep them verbatim, add a"
    echo "\"${SKIP_FOOTER}: true\" footer to the commit message."
    echo ""
    echo "Before pushing, the same check runs locally:"
    echo "  git diff --check upstream/v3.0"
    exit 1
  fi

  log_success "✓ No trailing whitespace introduced"
  exit 0
}

main "$@"
