#!/bin/bash
# GitHub Actions integration for CI warnings
#
# Implements the on_warning_hook called by log_warning() in .ci/common.sh.
# The workflow sets CI_WARNING_HOOK to the path of this file, and
# .ci/common.sh sources it relative to the repository root. Every warning
# becomes a workflow annotation and an entry in the job summary. On pull
# requests it is also posted as a PR comment, once per distinct warning.
#
# Environment:
#   GH_TOKEN:  *** allowed to comment on pull requests (optional; without
#              it, or with the read-only token of a fork PR, no comment is
#              posted)
#   PR_NUMBER: number of the pull request to comment on (optional)
#   GITHUB_*:  set by GitHub Actions

# A warning can be longer than a comment body or an annotation: the
# check-merges.sh warning lists every commit a merge brought in, which is
# thousands of lines for a release merge. GitHub rejects a comment body
# over 65536 characters, and the post would then fail without a word, so
# the message is cut off here. The full text stays in the job log.
readonly GITHUB_MESSAGE_MAX_CHARS=58000

# The annotation carries the message in the escaped form of a workflow
# command, where a line break takes four characters, so the escaped form
# can be longer than the message and gets its own limit.
readonly GITHUB_ANNOTATION_MAX_CHARS=60000

# A warning with more lines than this is put into a collapsible block, so a
# pull request with a long list stays readable.
readonly GITHUB_DETAILS_LINE_THRESHOLD=20

on_warning_hook() {
  local message="${1:-}"
  [ -n "${message}" ] || return 0

  local script_name
  # The script that called log_warning. A negative index is not usable
  # here: it means "the last element of the array", but bash 3.2, the
  # version macOS ships, does not support negative array indices and
  # fails with "bad substitution". The explicit index works on every
  # version.
  local source_index
  source_index=$(( ${#BASH_SOURCE[@]} - 1 ))
  script_name=$(basename "${BASH_SOURCE[${source_index}]}" 2>/dev/null || echo "CI script")

  # The message is cut off before it is used, so that the annotation, the
  # job summary and the comment all stay within their limits.
  if [ "${#message}" -gt "${GITHUB_MESSAGE_MAX_CHARS}" ]; then
    message=$(_github_truncate_message "${message}")
  fi

  _github_annotate_warning "${script_name}" "${message}"

  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    printf '### :warning: %s\n\n%s\n\n' "${script_name}" \
      "$(_github_format_warning "${message}")" \
      >> "${GITHUB_STEP_SUMMARY}"
  fi

  if [ -n "${GH_TOKEN:-}" ] && [ -n "${PR_NUMBER:-}" ] \
     && command -v gh &>/dev/null; then
    _github_post_warning_to_pr "${script_name}" "${message}"
  fi
}

# Usage: _github_count_lines MESSAGE
# The number of lines of the message. A message that ends with a newline
# does not get an extra empty line counted.
_github_count_lines() {
  printf '%s' "${1:-}" | awk 'END { print NR }'
}

# Usage: _github_format_warning MESSAGE
# Puts a long warning into a collapsible block, so a pull request with a
# long list stays readable.
_github_format_warning() {
  local message="${1:-}"

  local line_count
  line_count=$(_github_count_lines "${message}")

  if [ "${line_count}" -le "${GITHUB_DETAILS_LINE_THRESHOLD}" ]; then
    # Single-line messages read better as a bold quote.
    if [ "${line_count}" -le 1 ]; then
      printf '> **%s**' "${message}"
    else
      printf '%s' "${message}"
    fi
    return 0
  fi

  printf '<details>\n<summary>%s lines</summary>\n\n' "${line_count}"
  printf '%s\n\n' "${message}"
  printf '</details>'
}

# Usage: _github_truncate_message MESSAGE
# Cuts the message off and points at the job log, which holds the whole
# warning.
#
# A substring is used rather than a pipe into head: head closes the pipe as
# soon as it has read enough, and the writer on the other end gets SIGPIPE.
# Under the set -euo pipefail of the check scripts that kills the script
# with exit code 141, before the warning is posted at all.
_github_truncate_message() {
  local message="${1:-}"

  local note
  note=$'\n'"... (truncated, the full warning is in the job log of the run)"

  printf '%s%s' "${message:0:$(( GITHUB_MESSAGE_MAX_CHARS - ${#note} ))}" "${note}"
}

# Usage: _github_annotate_warning TITLE MESSAGE
_github_annotate_warning() {
  local title="${1}" message="${2}"

  # Workflow command escaping: % first, then line breaks.
  local escaped
  escaped="${message//'%'/%25}"
  escaped="${escaped//$'\r'/%0D}"
  escaped="${escaped//$'\n'/%0A}"

  # A line break takes four characters in the escaped form, so the escaped
  # message can be longer than the message itself. It has to fit as well.
  if [ "${#escaped}" -gt "${GITHUB_ANNOTATION_MAX_CHARS}" ]; then
    escaped=$(_github_truncate_escaped "${escaped}" \
      $(( GITHUB_ANNOTATION_MAX_CHARS - 64 )))
    escaped="${escaped}"$'\n'"... (truncated, the full warning is in the job log of the run)"
  fi

  title="${title//'%'/%25}"
  title="${title//','/%2C}"
  title="${title//':'/%3A}"
  echo "::warning title=${title}::${escaped}"
}

# Usage: _github_truncate_escaped ESCAPED MAX_CHARS
# Cuts the escaped message to the limit. The cut can land inside an escape
# sequence, so an incomplete tail is removed: a sequence is a percent sign
# and two more characters.
_github_truncate_escaped() {
  local escaped="${1}" limit="${2}"

  escaped="${escaped:0:${limit}}"

  local tail
  while [ -n "${escaped}" ]; do
    tail="${escaped: -1}"
    if [ "${tail}" = "%" ]; then
      escaped="${escaped%?}"
      continue
    fi
    tail="${escaped: -2}"
    case "${tail}" in
      "%2"|"%0") escaped="${escaped%??}" ;;
      *) break ;;
    esac
  done

  printf '%s' "${escaped}"
}

# Usage: _github_post_warning_to_pr SCRIPT_NAME MESSAGE
_github_post_warning_to_pr() {
  local script_name="${1}" message="${2}"

  local formatted_message
  formatted_message=$(_github_format_warning "${message}")

  # The marker identifies the warning across runs, so a re-run or a
  # force-push does not post the same warning again.
  local marker
  marker="<!-- ci-warning:$(printf '%s\n%s' "${script_name}" "${message}" \
    | _github_warning_normalize | sha256sum | cut -c1-16) -->"

  local repo="${GITHUB_REPOSITORY:?}"

  # The comments are read into a variable and matched with case, rather
  # than piped into grep: grep -q stops at the first match and closes the
  # pipe, and under pipefail the SIGPIPE of gh would make the pipeline
  # fail, so a warning would be posted again.
  local existing_comments
  existing_comments=$(gh api --paginate "repos/${repo}/issues/${PR_NUMBER}/comments" \
    --jq '.[].body' 2>/dev/null || true)
  case "${existing_comments}" in
    *"${marker}"*)
      echo -e "\033[2m(Note: duplicate warning, skipping PR comment)\033[0m" >&2
      return 0
      ;;
  esac

  # GITHUB_SERVER_URL is always set by Actions, so a fallback for it
  # would never be used and would only hide a missing value.
  local run_url="${GITHUB_SERVER_URL}/${GITHUB_REPOSITORY}/actions/runs/${GITHUB_RUN_ID}"
  local body
  body=$(cat <<EOF
${marker}
### :warning: CI warning

${formatted_message}

**Source:** \`${script_name}\`
**Job:** [\`${GITHUB_JOB:-unknown}\`](${run_url})

*This warning does not fail the check, but please take a look.*
EOF
)

  if ! gh api "repos/${repo}/issues/${PR_NUMBER}/comments" \
       -f body="${body}" >/dev/null 2>&1; then
    echo -e "\033[2m(Note: failed to post the warning as a PR comment)\033[0m" >&2
  fi
}

# Collapse the volatile bits so the same logical warning dedupes across runs:
# commit SHAs change on every force-push.
_github_warning_normalize() {
  sed -E 's/[0-9a-f]{7,40}/HASH/g'
}
