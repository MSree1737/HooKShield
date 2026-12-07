# HookShield – Production Runbook (single VM, Docker Compose)

One Ubuntu LTS VM (sized for 4 vCPU / 8 GB) runs everything: Caddy (HTTPS), the app, Kafka (KRaft,
single node), PostgreSQL 16 + pgvector, Redis. No managed services, no Kubernetes.

```
Internet ──443/80──> Caddy ──> app:8080  (POST /api/v1/webhooks/ingest/*  — HMAC-authenticated)
                          └──> app:8081  (GET /actuator/health only)
                          └──> app:8080  (dashboard + /api/v1/dashboard + /api/v1/dlq: basic auth + admin token)
app ──(backend network, internal: no internet)──> postgres:5432, redis:6379, kafka:9092
```

Only ports 80/443 are published. Docker-published ports bypass ufw, so the data services publish
**nothing** and sit on an `internal` network. Optional Prometheus/Grafana bind to `127.0.0.1`.

| Service  | Memory limit | Notes |
|----------|--------------|-------|
| app      | 2 GB  | heap = 75 % of limit, exits on OOM (Docker restarts it) |
| postgres | 2 GB  | shared_buffers 512 MB, max_connections 60 |
| kafka    | 1.5 GB | heap 768 MB, rest is page cache |
| redis    | 512 MB | maxmemory 384 MB, noeviction, AOF everysec |
| caddy    | 128 MB | |
| *total*  | ~6.1 GB | leaves ~1.9 GB for the OS; 2 GB swap as a safety net |

---

## 0. Try it locally first (one command)
Requires Docker Desktop (give it at least 6 GB RAM in Settings → Resources). From the repo root:
```bash
scripts/local-up.sh      # builds the image from the real Dockerfile, starts the full prod stack + a test
                         # subscriber, creates a tenant, runs 20 end-to-end checks (~3–6 min first time)
scripts/local-down.sh    # stop; add --wipe to delete local data
```
Then open https://localhost (accept the certificate warning: it's Caddy's local CA) and log in with the
`admin` password the script prints. Local secrets live in `.env.local` (git-ignored) and are never used
on the VM. Note: the dashboard's "simulate" feature is disabled in the prod profile, on purpose.

## 1. First-time setup

### 1.1 DNS and VM
1. Create the VM (Ubuntu 22.04/24.04 LTS). Point an **A record** for your domain (e.g. `hooks.example.com`) at its public IP. Caddy needs it to obtain the certificate.
2. Bootstrap (as root). Creates the `deploy` user, keys-only SSH, ufw 22/80/443, fail2ban, unattended upgrades, Docker, swap, and the backup timer:
   ```bash
   curl -fsSLo setup.sh https://raw.githubusercontent.com/MSree1737/HooKShield/main/deploy/vm/setup.sh
   sudo DEPLOY_USER=deploy DEPLOY_PUBKEY="ssh-ed25519 AAAA... you@laptop" bash setup.sh
   ```
   **Before logging out**, open a second terminal and confirm `ssh deploy@<vm>` works (root and password logins are now disabled).

### 1.2 Secrets on the VM
```bash
ssh deploy@<vm>
cd /opt/hookshield
# copy .env.example from the repo, then:
cp .env.example .env && chmod 600 .env && nano .env
```
- Generate each password/token with `openssl rand -base64 36 | tr -d '/+=' | cut -c1-40`.
- `ADMIN_PASSWORD_HASH`: `docker run --rm caddy:2.8-alpine caddy hash-password --plaintext '<password>'`. Paste it **inside single quotes** (the hash contains `$`).
- `KAFKA_CLUSTER_ID`: generate once with `docker run --rm apache/kafka:3.7.0 /opt/kafka/bin/kafka-storage.sh random-uuid`, then never change it.
- AI: set `OPENAI_API_KEY`, **or** `HOOKSHIELD_AI_MOCK_ENABLED=true` for rule-based triage without OpenAI. With neither, the app refuses to start (on purpose).
- `.env` never leaves the VM: CI syncs everything except it.

### 1.3 GitHub
Repository → Settings:
- **Secrets → Actions**: `VM_HOST` (IP or hostname), `VM_USER` (`deploy`), `VM_SSH_KEY` (a private key whose public half is in `~deploy/.ssh/authorized_keys`, ideally a dedicated deploy key), `VM_SSH_KNOWN_HOSTS` (output of `ssh-keyscan -t ed25519 <vm>`).
- **Variables → Actions**: `HOOKSHIELD_DOMAIN` (e.g. `hooks.example.com`).
- **Environments**: create `production` (optionally require a reviewer before deploys).
- Images go to `ghcr.io/<owner>/hookshield`. The deploy job logs the VM into GHCR with the job token, so the package can stay private.

### 1.4 First deploy
Push to `main` (or run the **Deploy** workflow manually). The workflow: tests (including the Testcontainers end-to-end suite) → builds and pushes `ghcr.io/<owner>/hookshield:<sha>` → rsyncs `docker-compose.prod.yml`, `deploy/`, `scripts/` → runs `deploy/scripts/deploy.sh <image>` on the VM.

Then, on the VM:
```bash
cd /opt/hookshield
curl -fsS https://<domain>/actuator/health                      # {"status":"UP",...}
scripts/create-tenant.sh "Acme Corp" GITHUB                      # prints tenant_id + secret ONCE
sudo systemctl start hookshield-backup.timer                     # backups need .env, so start after it exists
deploy/backup/backup.sh                                          # first backup now, and check it lands in the bucket
```
Configure the provider (GitHub/Stripe/Shopify) with the printed ingest URL and secret. Requests must name their subscriber via `X-HookShield-Target-Endpoint` (or `?targetEndpoint=`), **https only** in prod. Restrict targets with `HOOKSHIELD_DISPATCH_ALLOWED_HOSTS` if you know them.

### 1.5 Monitoring (cheapest reasonable)
- **Uptime (free):** create an HTTP(S) monitor in UptimeRobot or Better Stack on `https://<domain>/actuator/health`, expecting keyword `"UP"`, at a 1–5 min interval, with email/Telegram alerts. This catches VM, Caddy, app and DB/Redis failures (readiness includes them), and certificate expiry.
- **Logs:** `docker compose -f docker-compose.prod.yml logs -f app` (rotated: 5 × 10 MB per container). Caddy access logs are JSON on stdout.
- **Metrics (optional, ~450 MB RAM):** `docker compose -f docker-compose.prod.yml --env-file .env --profile monitoring up -d`, then `ssh -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 deploy@<vm>` and open http://localhost:3000 (Grafana; Prometheus is pre-wired). Useful series: `webhooks_ingested_total`, `webhooks_dlq_routed_count_total`, `webhooks_dispatch_latency_seconds`, `http_server_requests_seconds`, `spring_kafka_template_seconds`, `resilience4j_circuitbreaker_state`.
- **Watch weekly:** the `webhook-parking-lot` topic should stay empty (see §6), and backups should appear in the bucket.

---

## 2. Deploy
Merge to `main`. That's it. `deploy.sh`:
1. records the running image (`.deployed-image`),
2. sets `HOOKSHIELD_IMAGE` in `.env` to the new tag, pulls it, runs `docker compose up -d` (data services are only recreated if their definition changed; `kafka-init` re-runs idempotently),
3. waits up to 180 s for the app healthcheck (readiness = DB + Redis) **and** the public health URL through Caddy,
4. on failure, **rolls back automatically** to the previous image and fails the workflow.

**Downtime:** the single app container is replaced, so ingress returns 502 for about 15–30 s per deploy. Stripe, GitHub and Shopify retry failed webhook deliveries, so events are delayed, not lost. Zero-downtime would need two app replicas plus a Caddy health-checked upstream (about 2 GB more RAM).

Manual deploy of a specific image (on the VM):
```bash
cd /opt/hookshield && deploy/scripts/deploy.sh ghcr.io/<owner>/hookshield:<sha>
```

## 3. Rollback
- **Automatic:** a deploy that is not healthy within 180 s rolls itself back (tested with a deliberately broken image: back to healthy in about 60 s).
- **Manual** (healthy but wrong behaviour): redeploy the previous tag. Tags are git SHAs, see the Actions history or `docker image ls ghcr.io/<owner>/hookshield`:
  ```bash
  deploy/scripts/deploy.sh ghcr.io/<owner>/hookshield:<previous-sha>
  ```
- **Database migrations are forward-only.** Before merging a migration that drops or renames something, make it backward compatible (expand, then contract in a later release), or take a backup first (§5) so you can restore if you must roll back the code.

## 4. Rotating secrets
Edit `.env` on the VM, then apply. Each needs a restart of only the listed services:

| Secret | Steps |
|---|---|
| `HOOKSHIELD_DB_PASSWORD` (app role) | `docker compose -f docker-compose.prod.yml exec postgres psql -U postgres -c "ALTER ROLE hookshield PASSWORD '<new>'"` → update `.env` → `docker compose ... up -d app` |
| `POSTGRES_SUPERUSER_PASSWORD` | `... exec postgres psql -U postgres -c "ALTER ROLE postgres PASSWORD '<new>'"` → update `.env` (used by backups; the env var only matters on first init) |
| `REDIS_PASSWORD` | update `.env` → `docker compose ... up -d redis app` (Redis only holds caches/markers; a few seconds of 503s while both restart) |
| `ADMIN_PASSWORD_HASH`, `HOOKSHIELD_ADMIN_PROXY_TOKEN` | update `.env` → `docker compose ... up -d caddy app` |
| `OPENAI_API_KEY` | update `.env` → `docker compose ... up -d app`, then revoke the old key at OpenAI |
| Tenant HMAC secret | `scripts/create-tenant.sh` creates new configs. To rotate an existing one, `UPDATE tenant_provider_configs SET hmac_secret='<new>' WHERE ...`, then `docker compose ... exec redis redis-cli DEL tenant:provider:config:<tenantId>:<PROVIDER>` (the cache TTL is 1 h otherwise). Stripe can sign with two secrets during rotation (multiple `v1=` are accepted). |
| VM deploy SSH key | add the new public key to `~deploy/.ssh/authorized_keys`, update `VM_SSH_KEY` in GitHub, remove the old key |

`docker compose ...` above means `docker compose -f docker-compose.prod.yml --env-file .env`.

## 5. Backups and restore
- **What:** nightly at 02:30 UTC (systemd timer): `pg_dump -Fc` of the `hookshield` DB (checked with `pg_restore --list`) and a Redis RDB/AOF archive, uploaded to `BACKUP_S3_BUCKET` and kept for `BACKUP_RETENTION_DAYS` (default 14). Any S3-compatible store works: AWS S3, Cloudflare R2 or Backblaze B2 (set `BACKUP_S3_ENDPOINT`). Add a bucket lifecycle rule as a second retention guard. Logs: `journalctl -u hookshield-backup`.
- **Not backed up:** Kafka. In-flight messages live only on the Kafka volume (see §7). PostgreSQL is the system of record.
- **Monthly restore drill** (non-destructive: restores into a scratch DB and compares row counts with live):
  ```bash
  deploy/backup/restore.sh hookshield-pg-<STAMP>.dump        # local file or object-store key
  ```
- **Real restore** (replace the live DB):
  ```bash
  deploy/backup/restore.sh hookshield-pg-<STAMP>.dump --target-db hookshield --yes
  ```
  It restores into `hookshield_restore_tmp` first. Only if that succeeds does it stop the app, swap the databases by `RENAME`, and start the app. The previous DB is kept as `hookshield_pre_restore_<stamp>` (the script prints rollback commands). Drop it when satisfied. All objects are owned by the non-superuser `hookshield` role.
  *Tested end to end:* upload to an S3-compatible store, recovery of an emptied database, drill counts matching live, post-backup rows removed by a point-in-time restore, app healthy afterwards.

## 6. Common failures

| Symptom | Likely cause | Fix |
|---|---|---|
| App restarts in a loop with `OPENAI_API_KEY is not set` | no key and mock mode off | set a key, or `HOOKSHIELD_AI_MOCK_ENABLED=true` |
| `docker compose ... config`: `set X in .env` | a required variable is missing | add it to `.env` |
| Caddy restarts: `parsing caddyfile tokens for 'email'` | `ACME_EMAIL` empty | set it |
| Caddy: `base64-decoding password` / admin login always 401 | hash not in single quotes in `.env` (`$` got interpolated) | `ADMIN_PASSWORD_HASH='$2a$14$...'` |
| No certificate / TLS errors | DNS not pointing at the VM yet, or port 80 blocked | `dig <domain>`, `ufw status`; `docker compose logs caddy` |
| Ingest returns 503 `Temporarily unable to accept webhooks` | Kafka did not confirm the write within 5 s | `docker compose ps kafka`, `logs kafka`, disk space (`df -h`) |
| Ingest 401 `Invalid cryptographic signature` | wrong secret, wrong header, or Stripe timestamp older than 300 s (clock skew) | compare with `scripts/create-tenant.sh` output; check `timedatectl` |
| Ingest 400 `Invalid target endpoint` | target is not https, resolves to a private IP, or is not in `HOOKSHIELD_DISPATCH_ALLOWED_HOSTS` | fix the target or the allow-list |
| Many deliveries in DLQ at once, `Circuit breaker for host X is OPEN` in logs | that subscriber was down or overloaded. While the breaker is open, retries move through the tiers without calling the host, so an outage longer than ~21 min (1+5+15) ends in the DLQ | fix the subscriber, then bulk replay by cluster/tenant: `POST /api/v1/dlq/replay`. Safe-to-retry failures are also auto-replayed once after 30 min |
| `webhook-parking-lot` has records | a record failed for 15 min for infrastructure reasons (DB/Kafka down) or was undeserializable | inspect: `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic webhook-parking-lot --from-beginning --property print.headers=true`; fix the cause; republish manually if needed |
| App OOM-killed / `ExitOnOutOfMemoryError` | heap too small for the load | raise the app memory limit (and VM size) or lower `HOOKSHIELD_KAFKA_CONSUMER_CONCURRENCY` |
| Disk filling | Kafka retention (7 d main, 30 d DLQ), Postgres growth, local backups | `docker system df`; lower retention in `deploy/kafka/create-topics.sh` + `kafka-configs.sh --alter`; archive old `webhook_deliveries` |

## 7. Kafka on a single broker: what it does and does not guarantee
- **Replication factor 1.** If the Kafka volume or the VM disk is lost, every message not yet consumed (inbound, dispatch, retry tiers, DLQ) is lost. Rows already in PostgreSQL survive and are in the nightly backup. Rows stuck in `RECEIVED`/`RETRYING` after such a loss need a manual requeue (there is no tool for that yet).
- **Acked ≠ fsynced.** Kafka acknowledges once the write is in the OS page cache. Container or app restarts lose nothing (tested: a delivery waiting in a retry tier survived an app restart), but a **power loss or kernel crash** can lose the last few seconds of acknowledged writes, i.e. webhooks that already got a 202. Forcing `log.flush.interval.messages=1` closes that at a large throughput cost. The real fix is 3 brokers (RF=3, `min.insync.replicas=2`) on separate machines.
- **No availability during broker downtime.** While Kafka is down, ingress returns 503 and providers retry later.
- **Retries wait in Kafka:** each tier topic is paused until its head record is due, so pending retries survive deploys.
- **Scaling path:** bigger VM → move Postgres/Kafka to their own VM (hostnames are env vars) → 3-broker Kafka + Postgres replica → managed services. The app is stateless (dedupe in Postgres, retries in Kafka, schedules in Postgres), so more app instances behind Caddy work once the data services live elsewhere.

## 8. Measured performance
See [`loadtest/RESULTS.md`](loadtest/RESULTS.md). In a 2-vCPU sandbox (everything plus k6 on two cores) it sustained about 250 webhooks/s end to end, with p99 466 ms at that rate. **Re-measure on the real VM** (`loadtest/run.sh`), because the sandbox's Kafka storage alone added 12–22 ms per ack.

## 9. Not verified
- `deploy/vm/setup.sh` has not been run on a real VM (shellcheck-clean only). Run it on a fresh VM and keep a second SSH session open.
- The GitHub Actions workflows have not run (actionlint-clean). The first push will be their first run.
- The multi-stage `Dockerfile` build stage could not reach Maven Central from the sandbox. The image was built from the same jar with an identical runtime stage. CI builds the real Dockerfile.
- Let's Encrypt issuance with a real domain (tested only with Caddy's local CA for `localhost`).
- Real OpenAI calls (tests ran with `HOOKSHIELD_AI_MOCK_ENABLED=true`).
- Performance on the target 4 vCPU / 8 GB VM.
- DNS-rebinding between the SSRF check and the HTTP client's own DNS lookup is not closed. Pinning the resolved IP in the client would close it; `HOOKSHIELD_DISPATCH_ALLOWED_HOSTS` is the practical mitigation.
