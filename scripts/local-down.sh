#!/usr/bin/env bash
# Stop the local stack started by scripts/local-up.sh. --wipe also deletes all local data volumes.
set -euo pipefail
cd "$(dirname "$0")/.."
ARGS=(down)
[ "${1:-}" = "--wipe" ] && ARGS+=(-v)
docker compose -f docker-compose.prod.yml -f loadtest/docker-compose.verify.yml --env-file .env.local "${ARGS[@]}"
