# HookShield: Enterprise Multi-Tenant Webhook Ingestion & AI DLQ Hub

[![Java 21](https://img.shields.io/badge/Java-21-orange.svg)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot 3.3.5](https://img.shields.io/badge/Spring%20Boot-3.3.5-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft%20Mode-black.svg)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20%2B%20pgvector-blue.svg)](https://github.com/pgvector/pgvector)
[![Redis](https://img.shields.io/badge/Redis-7%20Redisson-red.svg)](https://redis.io/)
[![Spring AI](https://img.shields.io/badge/Spring%20AI-1.0.0--M6-green.svg)](https://spring.io/projects/spring-ai)

**HookShield** is a distributed, high-throughput, multi-tenant webhook ingestion and dead-letter queue (DLQ) triage hub designed for low-latency ingress under traffic spikes. Measured numbers (and how far they are from the original `<15ms` / 10,000+ RPS design goals) are in [`loadtest/RESULTS.md`](loadtest/RESULTS.md).

It features:
- **Durable Fast-Ack**: HMAC-SHA256 verification (Stripe `t=`/`v1=` with replay tolerance, GitHub, Shopify), then per-tenant Redis rate limiting; `202` is returned only after Kafka confirms the write.
- **Deduplication**: SHA-256 event hash enforced by a PostgreSQL UNIQUE constraint (Redis is only a fast-path cache). Delivery is at-least-once; under normal operation each event is dispatched once, and subscribers can dedupe on `X-HookShield-Delivery-ID`.
- **Virtual Thread Dispatcher**: Project Loom lightweight virtual threads powering outbound `RestClient` calls.
- **Resilience4j Circuit Breaker & Durable Multi-Tier Retries**: `retry-1m` -> `retry-5m` -> `retry-15m` -> DLQ; waiting records stay in Kafka (partition pause), so retries survive restarts. Non-retryable 4xx go straight to the DLQ.
- **Intelligent DLQ Triage with Spring AI & `pgvector`**: 1536-dimensional semantic cosine similarity clustering (`<=>`) combined with structured LLM failure root-cause diagnoses (`FailureDiagnosis`).
- **Selective & Bulk Replay Engine**: Replay webhooks by error cluster, tenant, or individual delivery IDs with audit tracking.

> [!TIP]
> **Detailed Documentation**:
> - [Comprehensive Platform & Component Deep Dive (`HOOKSHIELD_DOCUMENTATION.md`)](file:///Users/msri/Documents/Trash%20from%20me/HookShield/HOOKSHIELD_DOCUMENTATION.md) — Explains why this platform exists, end-to-end data flow, detailed breakdown of all 10 core components, and operational runbook.
> - [System Architecture Specification (`ARCHITECTURE.md`)](file:///Users/msri/Documents/Trash%20from%20me/HookShield/ARCHITECTURE.md) — Technical specifications, sequence diagrams, and mathematical formulation of `pgvector` cosine clustering.

---

## Architecture Diagram

```mermaid
flowchart TD
    Client["Webhook Provider (Stripe, GitHub, Shopify)"] -->|POST /api/v1/webhooks/ingest| IngressCtrl["WebhookIngressController (Java 21 Virtual Threads)"]

    subgraph Tier1["Tier 1: Ingestion Gateway (<15ms SLA)"]
        IngressCtrl --> HMAC["HmacSignatureVerifier (Constant-Time)"]
        IngressCtrl --> RateLimiter["RateLimitingService (Redis Token Bucket)"]
        IngressCtrl --> Cache["TenantSecretCacheService (Redis + PG Fallback)"]
        IngressCtrl -->|202 Accepted + Delivery-ID| Client
        IngressCtrl -->|Async Publish| RawTopic[("Kafka: webhook-inbound-raw")]
    end

    subgraph Tier2["Tier 2: Inbound Deduplication & Persistence"]
        RawTopic --> InboundCons["InboundConsumer"]
        InboundCons --> Idemp["IdempotencyService (Atomic Redis SET NX)"]
        InboundCons -->|Audit Log| PGDelivery[("PostgreSQL: webhook_deliveries")]
        InboundCons --> DispatchTopic[("Kafka: webhook-dispatch-queue")]
    end

    subgraph Tier3["Tier 3: Dispatch & Non-Blocking Retries"]
        DispatchTopic --> DispatchCons["DispatchConsumer (Virtual Threads)"]
        DispatchCons --> CB{"Resilience4j Circuit Breaker"}
        CB -->|CLOSED / HALF-OPEN| Outbound["Subscriber Target HTTP Endpoint"]
        CB -->|OPEN| Retry1m[("Kafka: webhook-retry-1m")]

        Outbound -->|Fail: Attempt 0| Retry1m
        Retry1m --> Retry5m[("Kafka: webhook-retry-5m")]
        Retry5m --> Retry15m[("Kafka: webhook-retry-15m")]
        Retry15m --> DLQ[("Kafka: webhook-dead-letter-queue")]
    end

    subgraph Tier4["Tier 4: Spring AI & Semantic Vector Clustering"]
        DLQ --> DlqCons["DlqConsumer"]
        DlqCons --> VectorService["EmbeddingModel (1536-dim)"]
        VectorService --> VectorQuery["PostgreSQL pgvector (<=> Cosine Distance <= 0.12)"]
        VectorQuery -->|Cluster Exists| IncOccurrences["Increment Cluster Occurrences"]
        VectorQuery -->|New Failure Signature| SpringAI["Spring AI ChatClient (LLM Diagnosis)"]
        SpringAI --> FailDiag["FailureDiagnosis (Record)"]
        FailDiag --> SaveCluster[("PostgreSQL: error_clusters")]
        SaveCluster --> IncidentReport[("PostgreSQL: dlq_incident_reports")]
        FailDiag -->|Safe to Auto-Replay| AutoReplay["Automated 30-min Cooling Replay"]
    end

    subgraph Tier5["Tier 5: Operational Replay Engine"]
        ReplayAPI["POST /api/v1/dlq/replay"] --> DlqReplayService["DlqReplayService"]
        DlqReplayService --> ClearLock["Release Idempotency Locks"]
        DlqReplayService --> UpdateStatus["Set Status to REPLAYED"]
        DlqReplayService --> RawTopic
    end
```

---

## Technical Stack & Configuration

| Component | Technology | Version | Purpose |
| :--- | :--- | :--- | :--- |
| **Language Runtime** | Java OpenJDK | 21+ | Project Loom Virtual Threads (`spring.threads.virtual.enabled=true`) |
| **Framework** | Spring Boot | 3.3.5 | Core inversion of control, Actuator, JPA, Web MVC |
| **Message Broker** | Apache Kafka | 3.7+ (KRaft) | High-throughput distributed log, Zookeeper-less |
| **Relational & Vector DB** | PostgreSQL | 16+ with `pgvector` | Persistent audit logs & vector embeddings |
| **Distributed Cache/Lock** | Redis / Redisson | 7.x / 3.38.0 | Token bucket rate limiting, distributed idempotency |
| **Fault Tolerance** | Resilience4j | 2.2.0 | Outbound host circuit breaker & metrics |
| **AI / Embeddings** | Spring AI | 1.0.0-M6 | ChatClient LLM triage & 1536-dim vector embeddings |
| **Observability** | Micrometer & Prometheus | Latest | Custom latency timers & counter metrics |
| **Testing** | JUnit 5 & Testcontainers | 1.20.1 | PostgreSQL (pgvector), Redis, Kafka integration tests |

---

## Production deployment

Single-VM Docker Compose deployment (Caddy HTTPS, CI/CD with rollback, backups): see [`DEPLOY.md`](DEPLOY.md).

## Quickstart & Local Setup

### 1. Prerequisites
- Docker & Docker Compose
- Java 21+ JDK
- Apache Maven 3.9+

### 2. Start Infrastructure
Run the complete containerized stack (PostgreSQL with `pgvector`, Redis 7, and Kafka KRaft):

```bash
docker compose up -d
```

Verify services are healthy:
```bash
docker compose ps
```

### 3. Build & Run HookShield

```bash
# Build the application
mvn clean package -DskipTests

# Run the Spring Boot application
java -jar target/hookshield-1.0.0-SNAPSHOT.jar
```

Alternatively, run directly with Maven:
```bash
mvn spring-boot:run
```

---

## API Endpoints Reference

### 1. Ingestion Endpoint
- **URL**: `POST /api/v1/webhooks/ingest/{tenantId}/{provider}`
- **Headers**:
  - `Stripe-Signature` (or `X-Hub-Signature-256`, `X-Shopify-Hmac-Sha256`)
  - Event ID (deduplication key) is read where each provider puts it: Stripe's body `id` (`evt_...`), `X-GitHub-Delivery`, `X-Shopify-Webhook-Id`; otherwise `X-Event-ID`, `webhook-id` or `svix-id`. With none, it is derived from the body, so identical retries are still deduplicated.
  - `Content-Type`: `application/json`
- **Routing**: deliveries go to the integration's `tenant_provider_configs.target_endpoint`. A `targetEndpoint` query parameter or `X-HookShield-Target-Endpoint` header is honoured only when no target is configured and `hookshield.ingest.allow-request-target` is on (dev only; provider signatures don't cover the URL, so a replayed request could redirect it).
- **Outbound signing**: when the integration has an `outbound_signing_secret` (`whsec_<base64>`), each delivery carries [Standard Webhooks](https://www.standardwebhooks.com/) headers `webhook-id` (the delivery ID, stable across retries), `webhook-timestamp` and `webhook-signature`, verifiable with the `standardwebhooks` or `svix` libraries.
- **Response**: HTTP `202 Accepted`
  - Response Header: `X-HookShield-Delivery-ID: <UUID>`
  - Response Header: `X-Ingestion-Latency-Ms: <duration>`
  ```json
  {
    "deliveryId": "c7117e65-27a3-41bb-bfa8-eb34d3183aa1",
    "status": "ACCEPTED",
    "message": "Webhook successfully queued for asynchronous ingestion and dispatch",
    "receivedAt": "2026-10-06T10:00:00Z"
  }
  ```

### 2. List Semantic Error Clusters
- **URL**: `GET /api/v1/dlq/clusters`
- **Response**: HTTP `200 OK`
  ```json
  [
    {
      "id": "e44d0398-356c-48c6-a664-5a3311bb87cd",
      "clusterName": "Cluster [EPHEMERAL_NETWORK] - Connection reset by peer",
      "failureCategory": "EPHEMERAL_NETWORK",
      "totalOccurrences": 48,
      "isSafeToAutoReplay": true,
      "recommendedAction": "Wait for upstream subscriber recovery and re-dispatch.",
      "createdAt": "2026-10-06T09:30:00Z",
      "updatedAt": "2026-10-06T10:05:00Z"
    }
  ]
  ```

### 3. Paginated Incident Search within a Cluster
- **URL**: `GET /api/v1/dlq/incidents?clusterId={clusterId}&page=0&size=20`
- **Response**: HTTP `200 OK` (Spring Page JSON)

### 4. Bulk DLQ Replay
- **URL**: `POST /api/v1/dlq/replay`
- **Payload**:
  ```json
  {
    "clusterId": "e44d0398-356c-48c6-a664-5a3311bb87cd",
    "tenantId": "00000000-0000-0000-0000-000000000001",
    "deliveryIds": ["c7117e65-27a3-41bb-bfa8-eb34d3183aa1"]
  }
  ```
- **Response**: HTTP `200 OK`
  ```json
  {
    "replayedCount": 1,
    "message": "Successfully triggered replay for 1 webhooks",
    "replayedIds": ["c7117e65-27a3-41bb-bfa8-eb34d3183aa1"]
  }
  ```

---

## Observability & Prometheus Metrics

Access Prometheus metrics at:
`GET http://localhost:8080/actuator/prometheus`

Custom metric instruments include:
- `webhooks.ingested.total` (tags: `tenant`, `provider`): Real-time counter of accepted webhooks.
- `webhooks.deduplicated.count`: Total duplicate events dropped by the distributed idempotency engine.
- `webhooks.dlq.routed.count` (tags: `category`): Count of webhooks permanently routed to the DLQ.
- `webhooks.dispatch.latency`: Outbound HTTP dispatch roundtrip timer with 50th, 90th, 95th, and 99th percentiles.

---

## Running Automated Tests

Run the full test suite including unit tests and Spring Boot integration tests:

```bash
mvn test
```

### Running Testcontainers End-to-End Suite
When Docker is running locally or in CI/CD, `WebhookPipelineIntegrationTest` will automatically start live PostgreSQL (with pgvector), Redis, and Kafka containers:

```bash
mvn test -Dtest=WebhookPipelineIntegrationTest
```
