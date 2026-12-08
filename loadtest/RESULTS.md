# Load test results (2026-12-07)

**Environment - read this first.** Measured in a 2 vCPU / 7 GB sandbox where k6, Caddy, the app,
Kafka, PostgreSQL, Redis and the test subscriber all share the same two cores. That is *half* the
CPU of the target VM (4 vCPU / 8 GB) and k6 itself competes for it. The sandbox's storage also makes
Kafka slow: a raw `kafka-producer-perf-test` (no HookShield code) gave **p50 12-22 ms, p99 98-170 ms**
for acks=all at 200 msg/s. Treat these as a pessimistic lower bound; re-run `loadtest/run.sh` on the VM.

Request path measured: k6 -> Caddy (TLS) -> HMAC verify -> rate limit -> JSON/target checks ->
Kafka produce **waiting for acks=all** -> 202. Every request uses a unique event, signed, 1 subscriber.

| Offered rate | Achieved | p50 | p95 | p99 | 202s | Dropped by k6 | App-internal p50 / p99 |
|---|---|---|---|---|---|---|---|
| 100 req/s | 100 | 77 ms | 211 ms | 287 ms | 100 % | 0 | 58 / 245 ms |
| 250 req/s | 249 | 124 ms | 326 ms | 466 ms | 100 % | 0 | 92 / 398 ms |
| 500 req/s | 493 | 279 ms | 883 ms | 1366 ms | 100 % | 203 (0.9 %) | 159 / 993 ms |
| 750 req/s | 479 | 531 ms | 1969 ms | 2393 ms | 48.6 % | 10 738 | saturated |
| 5 req/s (idle baseline) | 5 | 26 ms | 46 ms | 68 ms | 100 % | 0 | 17 / 60 ms |

**Maximum sustainable rate in this sandbox: ~250 webhooks/s end to end.** Ingress accepts bursts up
to ~490 req/s, but the inbound consumer then drains at ~233 msg/s with PostgreSQL at ~91 % CPU (one
insert per webhook), so a backlog builds above ~250/s and drains afterwards.

**Against the design goals (<15 ms ingress, 10 000+ RPS): both missed on this hardware.**
- Latency: the idle-baseline app time (17 ms p50) is almost entirely the Kafka broker ack
  (`spring_kafka_template` avg 15.4 ms). The original code reached low latency by *not waiting* for
  Kafka, which meant a 202 could be returned for a webhook that was then lost. Waiting is the
  correct trade; on a VM with normal SSD storage the broker ack is typically low single-digit ms.
- Throughput: 10 000 RPS on one 4-vCPU VM running all components is not realistic with a database
  write per webhook. Scaling paths are in DEPLOY.md (bigger VM, data services on their own VM,
  batching inbound inserts).

**Correctness under load:** 58 101 deliveries reached the subscriber, 0 duplicates. When the
single-threaded test subscriber choked (161 I/O errors), the per-host circuit breaker opened and
diverted ~47 000 deliveries to the retry tiers (shortened to 20 s for verification) and then to the
DLQ - expected behaviour; nothing was lost and the DLQ is bulk-replayable.

Reproduce: `loadtest/run.sh <tenant_id> <secret> "100 250 500 750" 45s` (see loadtest/verify.sh for setup).

## Update: batched inbound inserts (2026-12-08)

The bottleneck above (one insert, one commit and one serial Kafka ack per webhook in the inbound
consumer) is gone: the consumer now takes up to 100 records per poll and does one Redis MGET, one
tenant query, one `INSERT ... SELECT unnest(...) ON CONFLICT DO NOTHING RETURNING id`, and sends all
dispatch records before waiting for their acks together. The UNIQUE constraint still decides
duplicates; a failing batch is reprocessed record by record.

**Inbound drain benchmark.** 20 000 webhooks preloaded into `webhook-inbound-raw` with the app
stopped, then the app started and timed until all 20 000 rows existed (first to last `created_at`).
Same machine (8-core laptop, Docker Desktop), same containers, dispatch to the in-app mock
subscriber running concurrently, two runs each:

| Version | Run 1 | Run 2 |
|---|---|---|
| Before (a20995c, per-record) | 403 rows/s (49.6 s) | 410 rows/s (48.8 s) |
| After (batched) | 2 777 rows/s (7.2 s) | 2 935 rows/s (6.8 s) |

All 80 000 deliveries reached DISPATCHED, none duplicated. Integration tests cover the batch path
(`DeliveryLedgerBatchIntegrationTest`, including 4 concurrent consumers racing on the same events).

**What this does not show.** It measures the inbound consumer alone, on different hardware from the
table above. The end-to-end ceiling (HTTP ingress -> Kafka -> inbound -> dispatch) has not been
re-measured; the earlier run had ingress itself saturating near 490 req/s on 2 vCPU, so expect the
limit to move to ingress and dispatch. Re-run `loadtest/run.sh` on the target VM.
