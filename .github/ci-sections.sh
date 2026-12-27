#!/bin/bash
# GitHub Actions log groups for .ci/ci-sections.sh, which sources this file
# when a workflow sets CI_SECTIONS_HOOK to it. GitHub always shows a group
# collapsed, so the collapsed argument is ignored.

ci_section_marker_start() {
	echo "::group::$2"
}

ci_section_marker_end() {
	echo "::endgroup::"
}
