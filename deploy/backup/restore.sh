#!/usr/bin/env bash
# Restore PostgreSQL from a backup.
#
#   deploy/backup/restore.sh <file.dump | s3 key> [--target-db NAME] [--yes]
#
# Default target is a SCRATCH database (hookshield_restore_check): restores and compares row
# counts with the live DB without touching it. This is the monthly restore drill.
#
# To replace the live database use:  --target-db hookshield --yes
# The backup is first restored into hookshield_restore_tmp. Only if that succeeds is the app
# stopped and the databases swapped by RENAME (seconds of downtime). The previous live database
# is kept as hookshield_pre_restore_<UTC stamp> so a bad restore can be rolled back; drop it
# once you are satisfied.
set -euo pipefail
cd "$(dirname "$0")/../.."
set -a; . ./.env; set +a
SRC="${1:?backup file or s3 key required}"; shift
TARGET="hookshield_restore_check"; YES=0
while [ $# -gt 0 ]; do
  case "$1" in
    --target-db) TARGET="$2"; shift 2 ;;
    --yes) YES=1; shift ;;
    *) echo "unknown arg $1" >&2; exit 1 ;;
  esac
done
[[ "$TARGET" =~ ^[a-z_][a-z0-9_]*$ ]] || { echo "invalid db name" >&2; exit 1; }
COMPOSE=(docker compose -f docker-compose.prod.yml --env-file .env)
PSQL=("${COMPOSE[@]}" exec -T postgres psql -v ON_ERROR_STOP=1 -U postgres -qtA)

# Fetch from the object store if not a local file.
if [ ! -f "$SRC" ]; then
  mkdir -p backups/restore
  docker run --rm -v "$PWD/backups/restore:/out" -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION \
    ${BACKUP_AWS_NETWORK:+--network "$BACKUP_AWS_NETWORK"} \
    amazon/aws-cli:2.22.0 ${BACKUP_S3_ENDPOINT:+--endpoint-url "$BACKUP_S3_ENDPOINT"} \
    s3 cp "$BACKUP_S3_BUCKET/$(basename "$SRC")" "/out/$(basename "$SRC")" --only-show-errors
  SRC="backups/restore/$(basename "$SRC")"
fi

LIVE=0
if [ "$TARGET" = "hookshield" ]; then
  [ "$YES" = 1 ] || { echo "Refusing to replace the live database without --yes" >&2; exit 1; }
  LIVE=1
  TARGET="hookshield_restore_tmp"
fi

"${PSQL[@]}" -d postgres -c "DROP DATABASE IF EXISTS $TARGET WITH (FORCE)"
"${PSQL[@]}" -d postgres -c "CREATE DATABASE $TARGET OWNER hookshield"
# The extension is created by the superuser up front. Its own archive entries (CREATE/COMMENT
# ON EXTENSION) are filtered out: the app role cannot own or comment on it.
"${PSQL[@]}" -d "$TARGET" -c "CREATE EXTENSION IF NOT EXISTS vector"
TOC="$(mktemp)"
"${COMPOSE[@]}" exec -T postgres pg_restore --list < "$SRC" | grep -vE ' EXTENSION - vector| COMMENT - EXTENSION vector' > "$TOC"
"${COMPOSE[@]}" exec -T postgres sh -c "cat > /tmp/restore.toc" < "$TOC"
# --no-owner + --role: every restored object is owned by the non-superuser app role.
"${COMPOSE[@]}" exec -T postgres pg_restore -U postgres -d "$TARGET" --no-owner --role=hookshield \
  --exit-on-error --use-list=/tmp/restore.toc < "$SRC"
rm -f "$TOC"

echo "Row counts (restored vs live):"
for t in tenants tenant_provider_configs webhook_deliveries error_clusters dlq_incident_reports flyway_schema_history; do
  r=$("${PSQL[@]}" -d "$TARGET" -c "SELECT count(*) FROM $t")
  l=$("${PSQL[@]}" -d hookshield -c "SELECT count(*) FROM $t" 2>/dev/null || echo "-")
  printf '  %-26s restored=%-8s live=%s\n' "$t" "$r" "$l"
done

if [ "$LIVE" = 1 ]; then
  KEEP="hookshield_pre_restore_$(date -u +%Y%m%dT%H%M%SZ)"
  echo "Restore succeeded. Stopping app and swapping databases (previous DB kept as $KEEP)..."
  "${COMPOSE[@]}" stop app
  "${PSQL[@]}" -d postgres -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname IN ('hookshield','hookshield_restore_tmp') AND pid <> pg_backend_pid()" >/dev/null
  "${PSQL[@]}" -d postgres -c "ALTER DATABASE hookshield RENAME TO $KEEP"
  "${PSQL[@]}" -d postgres -c "ALTER DATABASE hookshield_restore_tmp RENAME TO hookshield"
  "${COMPOSE[@]}" start app
  echo "App restarting. Roll back with:"
  echo "  docker compose -f docker-compose.prod.yml stop app"
  echo "  ... psql: ALTER DATABASE hookshield RENAME TO hookshield_bad; ALTER DATABASE $KEEP RENAME TO hookshield;"
  echo "  docker compose -f docker-compose.prod.yml start app"
fi
