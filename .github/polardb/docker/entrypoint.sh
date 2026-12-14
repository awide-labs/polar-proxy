#!/usr/bin/env bash
# Container entrypoint for the PolarDB CI job.
#
# Two jobs:
#   1. make the mounted workspace writable by the unprivileged build user
#   2. drop root before any PostgreSQL or PolarDB process is started
#
# PostgreSQL refuses to initialize or run as root, so the drop has to happen
# before the cluster setup runs.
set -uo pipefail

CI_USER="${CI_USER:-ci}"
CI_GROUP="${CI_GROUP:-ci}"
CI_WORKSPACE="${CI_WORKSPACE:-/workspace/polar-proxy}"

if [ "$(id -u)" -ne 0 ]; then
    exec "$@"
fi

# Give the build user ownership of the directories the job writes to. The
# cache directory is mounted separately and may be owned by the runner user.
#
# Only the directories that are actually written are touched. A recursive
# chown of the whole workspace would also change the ownership of the
# upstream source tree, which the build writes into (for example the test
# helper binaries under test/polardb/polardb/bin), and that would leave the
# checkout unusable for the next job.
for dir in "$CI_WORKSPACE/.github/polardb/build" \
           "$CI_WORKSPACE/.github/polardb/ci-logs"; do
    if [ -e "$dir" ]; then
        chown -R "$CI_USER:$CI_GROUP" "$dir" 2>/dev/null || true
    fi
done

mkdir -p "$CI_WORKSPACE/.github/polardb/build" \
    "$CI_WORKSPACE/.github/polardb/ci-logs" "$CCACHE_DIR"
chown -R "$CI_USER:$CI_GROUP" "$CI_WORKSPACE/.github/polardb/build" \
    "$CI_WORKSPACE/.github/polardb/ci-logs" "$CCACHE_DIR" 2>/dev/null || true

# The build writes into the checkout itself, so the unprivileged user has to
# own the directories the build and the test helpers write into. Only the
# write targets are adjusted, not the whole tree.
for dir in "$CI_WORKSPACE/src" "$CI_WORKSPACE/test/polardb/polardb" "$CI_WORKSPACE/deps"; do
    if [ -d "$dir" ]; then
        chown -R "$CI_USER:$CI_GROUP" "$dir" 2>/dev/null || true
    fi
done

# The cluster writes to a shared memory segment; the container needs the
# SysV IPC limit raised for the PolarDB background workers.
if [ -w /proc/sys/kernel/shmmax ]; then
    sysctl -w kernel.shmmax=268435456 >/dev/null 2>&1 || true
fi

exec setpriv --reuid="$CI_USER" --regid="$CI_GROUP" --init-groups --inh-caps=-all "$@"
