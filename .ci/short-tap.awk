#!/usr/bin/awk -f
# Shortens the output of TAP test programs: drops the passed test points and
# prints how many points of each program passed and failed instead. Failed,
# skipped and TODO points, diagnostics and any other output stay.

function summary() {
    if (passed + failed > 0)
        printf "# %d passed, %d failed\n", passed, failed
    passed = failed = 0
}

/^ok [0-9]+/ && tolower($0) !~ /# *(skip|todo)/ { passed++; next }
/^not ok [0-9]+/ { failed++ }
/^==> |^Test took / { summary() }
# Every topology the PolarDB unit tests commit replaces the previous one, and
# the host group manager logs each replaced server: hundreds of lines that say
# nothing about the result.
/Removed server at address/ { next }
{ print }
END { summary() }
