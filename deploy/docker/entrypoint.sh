#!/bin/bash
# Copyright (c) 2026 Aryamind SARL. All rights reserved.
#
# Onde Store Docker entrypoint (08.01 Phase 2).
#
# All runtime config is delivered via CLI flags so the same image can be
# parameterised by the Helm Deployment, the docker-compose service, or
# the systemd unit file without rebaking. The license key is sourced
# from the STORE_LICENSE_KEY environment variable (08.01 Phase 3); the
# Java entrypoint also accepts an explicit --license-key=... argument
# which wins over the env var.

set -euo pipefail

DATA_DIR="${ONDE_STORE_DATA_DIR:-/var/onde}"
PORT="${ONDE_STORE_PORT:-7000}"
NODE_ID="${ONDE_STORE_NODE_ID:-node-0}"
PRODUCER_ID="${ONDE_STORE_PRODUCER_ID:-default}"
SHARD_ID="${ONDE_STORE_SHARD_ID:-0}"
TLS_ENABLED="${ONDE_STORE_TLS:-true}"

mkdir -p "$DATA_DIR"

if [ -z "${STORE_LICENSE_KEY:-}" ]; then
  echo "FATAL: STORE_LICENSE_KEY env var is unset. Inject it via your"
  echo "       orchestrator secret store (Helm: licenseKeySecret;"
  echo "       docker-compose: env_file; systemd: EnvironmentFile)."
  exit 2
fi

exec java -jar store-server.jar \
  --port="$PORT" \
  --data-dir="$DATA_DIR" \
  --node-id="$NODE_ID" \
  --producer-id="$PRODUCER_ID" \
  --shard-id="$SHARD_ID" \
  --tls="$TLS_ENABLED" \
  "$@"
