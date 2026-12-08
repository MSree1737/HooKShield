#!/usr/bin/env bash
# Nightly backup: PostgreSQL (pg_dump custom format) + Redis (AOF/RDB copy) -> object store.
# Run from the deploy directory (cron/systemd, see DEPLOY.md). Needs .env with BACKUP_* + AWS_*.
#
# - pg_dump runs inside the postgres container as the superuser (consistent snapshot, no
#   downtime). Custom format is compressed and restorable selectively with pg_restore.
# - Redis holds only caches, dedupe markers and rate-limit buckets (the DB is the source of
#   truth), so its copy is a convenience: BGSAVE, then the RDB + AOF directory are archived.
# - Upload uses the official aws-cli image, so nothing is installed on the host. Works with S3,
#   Cloudflare R2, Backblaze B2, MinIO (set BACKUP_S3_ENDPOINT for non-AWS).
# - Retention: objects older than BACKUP_RETENTION_DAYS are deleted after a successful upload.
#   (An object-store lifecycle rule is a good second guard.)
set -euo pipefail
cd "$(dirname "$0")/../.."
set -a; . ./.env; set +a
: "${BACKUP_S3_BUCKET:?BACKUP_S3_BUCKET not set}"
RETENTION_DAYS="${BACKUP_RETENTION_DAYS:-14}"
LOCAL_DIR="${BACKUP_LOCAL_DIR:-$PWD/backups}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
COMPOSE=(docker compose -f docker-compose.prod.yml --env-file .env)
mkdir -p "$LOCAL_DIR"
umask 077

log() { echo "$(date -u +%FT%TZ) backup: $*"; }

# 1. PostgreSQL
PG_FILE="$LOCAL_DIR/hookshield-pg-$STAMP.dump"
"${COMPOSE[@]}" exec -T postgres pg_dump -U postgres -d hookshield -Fc --no-owner > "$PG_FILE"
# Integrity check: the archive's table of contents must be readable.
"${COMPOSE[@]}" exec -T postgres pg_restore --list < "$PG_FILE" > /dev/null
log "postgres dump ok ($(du -h "$PG_FILE" | cut -f1))"

# 2. Redis snapshot copy
LASTSAVE_BEFORE=$("${COMPOSE[@]}" exec -T redis redis-cli LASTSAVE | tr -d '\r')
"${COMPOSE[@]}" exec -T redis redis-cli BGSAVE > /dev/null
for _ in $(seq 1 60); do
  [ "$("${COMPOSE[@]}" exec -T redis redis-cli LASTSAVE | tr -d '\r')" != "$LASTSAVE_BEFORE" ] && break
  sleep 1
done
REDIS_FILE="$LOCAL_DIR/hookshield-redis-$STAMP.tar.gz"
"${COMPOSE[@]}" exec -T redis sh -c 'cd /data && tar czf - dump.rdb appendonlydir 2>/dev/null' > "$REDIS_FILE"
log "redis snapshot ok ($(du -h "$REDIS_FILE" | cut -f1))"

# 3. Upload
AWS=(docker run --rm -v "$LOCAL_DIR:/backups:ro"
     -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_DEFAULT_REGION
     ${BACKUP_AWS_NETWORK:+--network "$BACKUP_AWS_NETWORK"}
     amazon/aws-cli:2.22.0 ${BACKUP_S3_ENDPOINT:+--endpoint-url "$BACKUP_S3_ENDPOINT"})
for f in "$PG_FILE" "$REDIS_FILE"; do
  "${AWS[@]}" s3 cp "/backups/$(basename "$f")" "$BACKUP_S3_BUCKET/$(basename "$f")" --only-show-errors
done
log "uploaded to $BACKUP_S3_BUCKET"

# 4. Retention (remote + local)
CUTOFF="$(date -u -d "-$RETENTION_DAYS days" +%Y%m%dT%H%M%SZ)"
"${AWS[@]}" s3 ls "$BACKUP_S3_BUCKET/" | awk '{print $4}' | grep -E '^hookshield-(pg|redis)-[0-9TZ]+\.' | while read -r key; do
  ts="$(echo "$key" | grep -oE '[0-9]{8}T[0-9]{6}Z')"
  if [[ "$ts" < "$CUTOFF" ]]; then
    "${AWS[@]}" s3 rm "$BACKUP_S3_BUCKET/$key" --only-show-errors && log "pruned $key"
  fi
done
find "$LOCAL_DIR" -name 'hookshield-*' -mtime +3 -delete
log "done"
