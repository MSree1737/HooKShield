#!/usr/bin/env bash
# Create a tenant and one provider config with a freshly generated HMAC secret, the URL its
# webhooks are delivered to, and a secret HookShield signs those deliveries with.
#
#   scripts/create-tenant.sh "<tenant name>" <PROVIDER> [signature header] [rate/s] [burst] [target URL]
#   scripts/create-tenant.sh "Acme Corp" GITHUB X-Hub-Signature-256 500 1000 https://hooks.acme.com/github
#
# The prod profile has no default target and ignores targets named in requests, so without a
# target URL this integration's webhooks are rejected (400) until target_endpoint is set.
#
# Default headers: STRIPE -> Stripe-Signature, GITHUB -> X-Hub-Signature-256,
# SHOPIFY -> X-Shopify-Hmac-Sha256, others -> X-Signature.
# Prints the secrets ONCE: hmac_secret goes into the provider's webhook settings; outbound_signing_secret
# goes to the subscriber, which verifies webhook-signature (Standard Webhooks) with it.
# Run from the deploy directory (where docker-compose.prod.yml and .env live).
set -euo pipefail
NAME="${1:?tenant name required}"
PROVIDER="$(echo "${2:?provider required (e.g. STRIPE, GITHUB, SHOPIFY)}" | tr '[:lower:]' '[:upper:]')"
case "$PROVIDER" in
  STRIPE)  DEFAULT_HEADER="Stripe-Signature" ;;
  GITHUB)  DEFAULT_HEADER="X-Hub-Signature-256" ;;
  SHOPIFY) DEFAULT_HEADER="X-Shopify-Hmac-Sha256" ;;
  *)       DEFAULT_HEADER="X-Signature" ;;
esac
HEADER="${3:-$DEFAULT_HEADER}"
RATE="${4:-500}"
BURST="${5:-1000}"
TARGET="${6:-}"
[[ "$PROVIDER" =~ ^[A-Z0-9_]{1,50}$ ]] || { echo "invalid provider" >&2; exit 1; }
[[ "$HEADER" =~ ^[A-Za-z0-9-]{1,100}$ ]] || { echo "invalid header name" >&2; exit 1; }
[[ "$RATE" =~ ^[0-9]+$ && "$BURST" =~ ^[0-9]+$ ]] || { echo "rate/burst must be integers" >&2; exit 1; }
if [[ -n "$TARGET" ]]; then
  [[ "$TARGET" =~ ^https://[^[:space:]]{1,490}$ ]] || { echo "target must be an https:// URL (max 500 chars)" >&2; exit 1; }
else
  echo "warning: no target URL; set tenant_provider_configs.target_endpoint before this integration can deliver" >&2
fi

SECRET="whsec_$(openssl rand -hex 32)"
OUTBOUND_SECRET="whsec_$(openssl rand -base64 32)"   # Standard Webhooks format: base64 key after whsec_
COMPOSE=(docker compose -f docker-compose.prod.yml --env-file .env)

# psql variables (-v) are quoted by psql (:'var'), so names/secrets cannot inject SQL.
TENANT_ID=$("${COMPOSE[@]}" exec -T postgres psql -qtA -v ON_ERROR_STOP=1 -U postgres -d hookshield \
  -v name="$NAME" -v provider="$PROVIDER" -v secret="$SECRET" -v header="$HEADER" \
  -v rate="$RATE" -v burst="$BURST" -v target="$TARGET" -v outbound="$OUTBOUND_SECRET" <<'SQL'
WITH t AS (
  INSERT INTO tenants (name, rate_limit_per_second, burst_capacity)
  VALUES (:'name', :'rate'::int, :'burst'::int)
  ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
  RETURNING id
)
INSERT INTO tenant_provider_configs
  (tenant_id, provider_name, hmac_secret, header_signature_key, target_endpoint, outbound_signing_secret)
SELECT id, :'provider', :'secret', :'header', NULLIF(:'target', ''), :'outbound' FROM t
RETURNING tenant_id;
SQL
)
echo "tenant_id=$TENANT_ID"
echo "provider=$PROVIDER"
echo "signature_header=$HEADER"
echo "hmac_secret=$SECRET"
echo "target_endpoint=${TARGET:-<not set>}"
echo "outbound_signing_secret=$OUTBOUND_SECRET"
echo "ingest_url=https://\${HOOKSHIELD_DOMAIN}/api/v1/webhooks/ingest/$TENANT_ID/$(echo "$PROVIDER" | tr '[:upper:]' '[:lower:]')"
