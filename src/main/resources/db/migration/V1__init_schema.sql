-- HookShield baseline schema (PostgreSQL 16 + pgvector).
-- Applied by Flyway on startup; Hibernate runs with ddl-auto=validate.
--
-- CREATE EXTENSION needs a superuser (or the extension to be pre-created).
-- In docker-compose.prod.yml the extension is created by the Postgres init
-- script as the superuser, so this statement is a no-op for the app role.
CREATE EXTENSION IF NOT EXISTS vector;

-- 1. Tenants
CREATE TABLE IF NOT EXISTS tenants (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name                  VARCHAR(100) NOT NULL UNIQUE,
    rate_limit_per_second INT NOT NULL DEFAULT 500,
    burst_capacity        INT NOT NULL DEFAULT 1000,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 2. Per-tenant provider config (HMAC secret + signature header)
CREATE TABLE IF NOT EXISTS tenant_provider_configs (
    id                   UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id            UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    provider_name        VARCHAR(50)  NOT NULL,
    hmac_secret          VARCHAR(255) NOT NULL,
    header_signature_key VARCHAR(100) NOT NULL,
    is_active            BOOLEAN NOT NULL DEFAULT TRUE,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_tenant_provider UNIQUE (tenant_id, provider_name)
);

-- 3. Delivery audit log. idempotency_hash UNIQUE is the source of truth for dedupe.
CREATE TABLE IF NOT EXISTS webhook_deliveries (
    id                UUID PRIMARY KEY,
    tenant_id         UUID NOT NULL REFERENCES tenants(id),
    provider          VARCHAR(50)  NOT NULL,
    external_event_id VARCHAR(150),
    idempotency_hash  VARCHAR(64)  NOT NULL,
    payload           JSONB        NOT NULL,
    status            VARCHAR(30)  NOT NULL,
    retry_count       INT          NOT NULL DEFAULT 0,
    target_endpoint   VARCHAR(500) NOT NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT now(),
    version           BIGINT       NOT NULL DEFAULT 0,
    CONSTRAINT idx_deliveries_idempotency_hash UNIQUE (idempotency_hash)
);

-- 4. Semantic error clusters (1536-dim embeddings)
CREATE TABLE IF NOT EXISTS error_clusters (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    cluster_name          VARCHAR(200) NOT NULL,
    failure_category      VARCHAR(50)  NOT NULL,
    signature_embedding   vector(1536) NOT NULL,
    recommended_action    TEXT,
    is_safe_to_autoreplay BOOLEAN NOT NULL DEFAULT FALSE,
    total_occurrences     INT     NOT NULL DEFAULT 1,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 5. DLQ incident reports
CREATE TABLE IF NOT EXISTS dlq_incident_reports (
    id                     UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    delivery_id            UUID NOT NULL REFERENCES webhook_deliveries(id) ON DELETE CASCADE,
    cluster_id             UUID REFERENCES error_clusters(id),
    http_status_code       INT,
    raw_error_message      TEXT,
    ai_root_cause_analysis TEXT,
    ai_confidence_score    INT,
    resolved               BOOLEAN NOT NULL DEFAULT FALSE,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_deliveries_tenant_status ON webhook_deliveries (tenant_id, status);
CREATE INDEX IF NOT EXISTS idx_deliveries_created_at    ON webhook_deliveries (created_at);
CREATE INDEX IF NOT EXISTS idx_incidents_delivery       ON dlq_incident_reports (delivery_id);
CREATE INDEX IF NOT EXISTS idx_incidents_cluster        ON dlq_incident_reports (cluster_id);
-- HNSW works on an empty table (ivfflat needs data to build useful lists).
CREATE INDEX IF NOT EXISTS idx_error_clusters_embedding
    ON error_clusters USING hnsw (signature_embedding vector_cosine_ops);
