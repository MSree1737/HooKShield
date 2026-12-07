#!/usr/bin/env bash
# Deploy an app image with automatic rollback. Run on the VM from the deploy dir (/opt/hookshield).
#
#   deploy/scripts/deploy.sh ghcr.io/<owner>/hookshield:<git-sha>
#
# 1. Remember the image currently running (.deployed-image, falling back to .env).
# 2. Point HOOKSHIELD_IMAGE at the new image, pull it, `up -d` (data services untouched unless
#    their definition changed; kafka-init re-runs idempotently).
# 3. Wait for the app container's healthcheck (readiness = DB + Redis) and, if HEALTH_URL is set,
#    for the public health endpoint through Caddy.
# 4. If it is not healthy within HEALTH_TIMEOUT seconds: put the previous image back, `up -d`,
#    wait for health again, exit 1 (CI marks the deploy failed).
#
# Downtime: the single app container is replaced, so ingress returns 502 for ~15-30s. Webhook
# providers (Stripe, GitHub, Shopify) retry failed deliveries, so nothing is lost; see DEPLOY.md.
set -euo pipefail
cd "$(dirname "$0")/../.."
NEW="${1:?image required, e.g. ghcr.io/owner/hookshield:sha}"
HEALTH_TIMEOUT="${HEALTH_TIMEOUT:-180}"
COMPOSE_FILES="${COMPOSE_FILES:--f docker-compose.prod.yml}"
# shellcheck disable=SC2206
DC=(docker compose $COMPOSE_FILES --env-file .env)
log() { echo "$(date -u +%FT%TZ) deploy: $*"; }

current_image() {
  if [ -s .deployed-image ]; then cat .deployed-image
  else grep -E '^HOOKSHIELD_IMAGE=' .env | cut -d= -f2- ; fi
}
set_image() {
  if grep -qE '^HOOKSHIELD_IMAGE=' .env; then sed -i "s#^HOOKSHIELD_IMAGE=.*#HOOKSHIELD_IMAGE=$1#" .env
  else echo "HOOKSHIELD_IMAGE=$1" >> .env; fi
}
wait_healthy() {
  local cid status
  for _ in $(seq 1 "$HEALTH_TIMEOUT"); do
    cid="$("${DC[@]}" ps -q app 2>/dev/null || true)"
    status="$( [ -n "$cid" ] && docker inspect -f '{{.State.Health.Status}}' "$cid" 2>/dev/null || echo none)"
    if [ "$status" = "healthy" ]; then
      if [ -z "${HEALTH_URL:-}" ] || curl -fsS --max-time 5 ${HEALTH_RESOLVE:+--resolve "$HEALTH_RESOLVE"} "$HEALTH_URL" >/dev/null; then
        return 0
      fi
    fi
    sleep 1
  done
  return 1
}

PREV="$(current_image)"
log "current image: ${PREV:-<none>}"
log "new image:     $NEW"

set_image "$NEW"
if [ "${SKIP_PULL:-0}" != 1 ]; then
  if ! "${DC[@]}" pull app; then
    log "pull failed; keeping $PREV"; set_image "$PREV"; exit 1
  fi
fi
# `up` itself fails when the app never becomes healthy (Caddy depends on it). That must lead
# to the rollback below, not abort the script under `set -e`.
UP_OK=1
"${DC[@]}" up -d --no-build --remove-orphans || UP_OK=0

if [ "$UP_OK" = 1 ] && wait_healthy; then
  echo "$NEW" > .deployed-image
  log "healthy on $NEW"
  # Keep the previous image for fast rollback; prune anything older.
  docker image prune -f --filter "until=168h" >/dev/null || true
  exit 0
fi

log "NOT healthy (up_ok=$UP_OK, timeout ${HEALTH_TIMEOUT}s); recent app logs:"
"${DC[@]}" logs --tail 40 app || true
if [ -z "$PREV" ] || [ "$PREV" = "$NEW" ]; then
  log "no previous image to roll back to"; exit 1
fi
log "rolling back to $PREV"
set_image "$PREV"
"${DC[@]}" up -d --no-build || true
if wait_healthy; then
  log "rollback healthy on $PREV"
else
  log "ROLLBACK ALSO UNHEALTHY - manual intervention needed"
fi
exit 1
