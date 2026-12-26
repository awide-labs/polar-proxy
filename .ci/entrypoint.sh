#!/bin/bash
# Adapted from polar's .../docker/utils/entrypoint.sh.
set -e

BUILDER_USER="${BUILDER_USER:-builder}"
BUILDER_UID="${BUILDER_UID:-1000}"
BUILDER_GROUP="${BUILDER_GROUP:-builder}"
BUILDER_GID="${BUILDER_GID:-1000}"

groupadd -g "$BUILDER_GID" "$BUILDER_GROUP" 2>/dev/null || true
useradd -m -u "$BUILDER_UID" -g "$BUILDER_GID" -s /bin/bash "$BUILDER_USER" 2>/dev/null || true

trap : TERM INT
sleep infinity &
wait
