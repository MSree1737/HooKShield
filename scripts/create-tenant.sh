#!/usr/bin/env bash
# Create a tenant and one provider config with a freshly generated HMAC secret.
#
#   scripts/create-tenant.sh "<tenant name>" <PROVIDER> [signature header] [rate/s] [burst]
#   scripts/create-tenant.sh "Acme Corp" GITHUB X-Hub-Signature-256 500 1000
#
# Default headers: STRIPE -> Stripe-Signature, GITHUB -> X-Hub-Signature-256,
# SHOPIFY -> X-Shopify-Hmac-Sha256, others -> X-Signature.
# Prints the tenant ID and secret ONCE; paste the secret into the provider's webhook settings.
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
[[ "$PROVIDER" =~ ^[A-Z0-9_]{1,50}$ ]] || { echo "invalid provider" >&2; exit 1; }
[[ "$HEADER" =~ ^[A-Za-z0-9-]{1,100}$ ]] || { echo "invalid header name" >&2; exit 1; }
[[ "$RATE" =~ ^[0-9]+$ && "$BURST" =~ ^[0-9]+$ ]] || { echo "rate/burst must be integers" >&2; exit 1; }

SECRET="whsec_$(openssl rand -hex 32)"
COMPOSE=(docker compose -f docker-compose.prod.yml --env-file "${COMPOSE_ENV_FILE:-.env}")

# psql variables (-v) are quoted by psql (:'var'), so names/secrets cannot inject SQL.
TENANT_ID=$("${COMPOSE[@]}" exec -T postgres psql -qtA -v ON_ERROR_STOP=1 -U postgres -d hookshield \
  -v name="$NAME" -v provider="$PROVIDER" -v secret="$SECRET" -v header="$HEADER" \
  -v rate="$RATE" -v burst="$BURST" <<'SQL'
WITH t AS (
  INSERT INTO tenants (name, rate_limit_per_second, burst_capacity)
  VALUES (:'name', :'rate'::int, :'burst'::int)
  ON CONFLICT (name) DO UPDATE SET name = EXCLUDED.name
  RETURNING id
)
INSERT INTO tenant_provider_configs (tenant_id, provider_name, hmac_secret, header_signature_key)
SELECT id, :'provider', :'secret', :'header' FROM t
RETURNING tenant_id;
SQL
)
echo "tenant_id=$TENANT_ID"
echo "provider=$PROVIDER"
echo "signature_header=$HEADER"
echo "hmac_secret=$SECRET"
echo "ingest_url=https://\${HOOKSHIELD_DOMAIN}/api/v1/webhooks/ingest/$TENANT_ID/$(echo "$PROVIDER" | tr '[:upper:]' '[:lower:]')"
