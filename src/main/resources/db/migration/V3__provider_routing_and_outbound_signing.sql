-- Routing and outbound signing belong to the tenant's provider integration, not to the request.
--
-- target_endpoint: where this tenant's webhooks from this provider are delivered. Providers
--   (Stripe, GitHub, Shopify) cannot add a query parameter or header naming a target, and the
--   provider signature does not cover the URL, so a request-supplied target could be swapped by
--   anyone replaying a captured request. When set, it always wins. Same size as
--   webhook_deliveries.target_endpoint.
-- outbound_signing_secret: HookShield signs what it forwards (Standard Webhooks:
--   webhook-id / webhook-timestamp / webhook-signature) so the subscriber can verify it.
--   NULL = deliveries for this integration are not signed.
ALTER TABLE tenant_provider_configs
    ADD COLUMN IF NOT EXISTS target_endpoint         VARCHAR(500),
    ADD COLUMN IF NOT EXISTS outbound_signing_secret VARCHAR(255);
