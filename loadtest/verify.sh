#!/usr/bin/env bash
# End-to-end verification against the running prod-profile stack (+ loadtest/docker-compose.verify.yml).
# Usage: loadtest/verify.sh <tenant_id> <hmac_secret> <admin_user:admin_pass>
set -uo pipefail
cd "$(dirname "$0")/.."
TENANT="$1"; SECRET="$2"; ADMIN="$3"
DC=(docker compose -f docker-compose.prod.yml -f loadtest/docker-compose.verify.yml --env-file .env)
CADDY_IP=$(docker inspect hookshield-caddy-1 --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
send() { docker run --rm --network hookshield_edge -e CADDY_IP="$CADDY_IP" -v "$PWD/loadtest/send.py:/send.py:ro" python:3.12-alpine python /send.py "$@"; }
sql()  { "${DC[@]}" exec -T postgres psql -U postgres -d hookshield -qtA -c "$1"; }
sink() { docker run --rm --network hookshield_edge curlimages/curl:8.11.1 -s "$@"; }
pass=0; fail=0
check() { if [ "$2" = "$3" ]; then echo "  PASS $1 ($2)"; pass=$((pass+1)); else echo "  FAIL $1: got '$2' want '$3'"; fail=$((fail+1)); fi; }
wait_status() { # delivery_id status timeout_s
  for _ in $(seq 1 "$3"); do [ "$(sql "SELECT status FROM webhook_deliveries WHERE id='$1'")" = "$2" ] && return 0; sleep 1; done; return 1; }
RUN=$(date +%s)
sink -X POST http://sink:9000/reset >/dev/null

echo "1. Valid webhook"
read -r st id < <(send ingest "$TENANT" github "$SECRET" "evt_valid_$RUN" "http://sink:9000/hook")
check "valid -> 202" "$st" 202
wait_status "$id" DISPATCHED 30; check "valid delivered" "$(sql "SELECT status FROM webhook_deliveries WHERE id='$id'")" DISPATCHED

echo "2. Duplicate (same event sent 5x, 3 of them concurrently)"
send ingest "$TENANT" github "$SECRET" "evt_dup_$RUN" "http://sink:9000/hook" '{"order":42}' >/tmp/d1
send ingest "$TENANT" github "$SECRET" "evt_dup_$RUN" "http://sink:9000/hook" '{"order":42}' >/tmp/d2
for i in 3 4 5; do send ingest "$TENANT" github "$SECRET" "evt_dup_$RUN" "http://sink:9000/hook" '{"order":42}' >/tmp/d$i & done; wait
check "all 5 accepted" "$(cat /tmp/d1 /tmp/d2 /tmp/d3 /tmp/d4 /tmp/d5 | awk '$1==202' | wc -l | tr -d ' ')" 5
sleep 8
check "one DB row for the event" "$(sql "SELECT count(*) FROM webhook_deliveries WHERE external_event_id='evt_dup_$RUN'")" 1
check "subscriber received 2 unique deliveries total (valid + dup)" "$(sink http://sink:9000/stats | python3 -c 'import json,sys;print(json.load(sys.stdin)["unique"])')" 2
check "subscriber saw no duplicate deliveries" "$(sink http://sink:9000/stats | python3 -c 'import json,sys;print(json.load(sys.stdin)["duplicates"])')" 0

echo "3. Bad signature"
read -r st _ < <(send ingest "$TENANT" github "$SECRET" "evt_bad_$RUN" "http://sink:9000/hook" --bad-sig)
check "bad signature -> 401" "$st" 401
check "nothing stored" "$(sql "SELECT count(*) FROM webhook_deliveries WHERE external_event_id='evt_bad_$RUN'")" 0

echo "4. SSRF: target pointing at Postgres / metadata"
read -r st _ < <(send ingest "$TENANT" github "$SECRET" "evt_ssrf_$RUN" "http://postgres:5432/")
check "internal target -> 400" "$st" 400
read -r st _ < <(send ingest "$TENANT" github "$SECRET" "evt_ssrf2_$RUN" "http://169.254.169.254/latest/meta-data/")
check "metadata target -> 400" "$st" 400

echo "5. Downstream 500: retry-1m -> 5m -> 15m -> DLQ (tiers shortened to 20s), app RESTARTED mid-retry"
read -r st fid < <(send ingest "$TENANT" github "$SECRET" "evt_fail_$RUN" "http://sink:9000/hook?status=500")
check "failing webhook accepted" "$st" 202
for _ in $(seq 1 30); do [ "$(sql "SELECT retry_count FROM webhook_deliveries WHERE id='$fid'")" = "1" ] && break; sleep 1; done
echo "  restarting app while delivery waits in retry tier 1..."
"${DC[@]}" restart app >/dev/null 2>&1
for _ in $(seq 1 120); do "${DC[@]}" ps app --format '{{.Status}}' | grep -q healthy && break; sleep 1; done
wait_status "$fid" DEAD_LETTER 150
check "reached DEAD_LETTER after restart" "$(sql "SELECT status FROM webhook_deliveries WHERE id='$fid'")" DEAD_LETTER
check "retry_count" "$(sql "SELECT retry_count FROM webhook_deliveries WHERE id='$fid'")" 3
for _ in $(seq 1 30); do [ "$(sql "SELECT count(*) FROM dlq_incident_reports WHERE delivery_id='$fid'")" = "1" ] && break; sleep 1; done
check "AI triage opened 1 incident" "$(sql "SELECT count(*) FROM dlq_incident_reports WHERE delivery_id='$fid'")" 1
check "subscriber saw 4 attempts (1 + 3 retries)" "$(sink http://sink:9000/stats | python3 -c 'import json,sys;print(json.load(sys.stdin)["by_status"].get("500",0))')" 4
echo "  incident: $(sql "SELECT http_status_code||' | '||left(ai_root_cause_analysis,70) FROM dlq_incident_reports WHERE delivery_id='$fid'")"

echo "6. 404 skips retry tiers"
read -r st nid < <(send ingest "$TENANT" github "$SECRET" "evt_404_$RUN" "http://sink:9000/hook?status=404")
wait_status "$nid" DEAD_LETTER 30
check "404 -> DEAD_LETTER with 0 retries" "$(sql "SELECT status||'/'||retry_count FROM webhook_deliveries WHERE id='$nid'")" "DEAD_LETTER/0"

echo "7. Operator replay through the admin API after fixing the subscriber"
sql "UPDATE webhook_deliveries SET target_endpoint='http://sink:9000/hook' WHERE id='$fid'" >/dev/null
read -r st body < <(send admin POST /api/v1/dlq/replay "$ADMIN" "{\"deliveryIds\":[\"$fid\"]}")
check "replay API -> 200" "$st" 200
wait_status "$fid" DISPATCHED 30
check "replayed delivery dispatched" "$(sql "SELECT status FROM webhook_deliveries WHERE id='$fid'")" DISPATCHED
check "incident resolved" "$(sql "SELECT bool_and(resolved) FROM dlq_incident_reports WHERE delivery_id='$fid'")" t

echo "8. Nothing parked"
check "parking-lot topic empty" "$("${DC[@]}" exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic webhook-parking-lot 2>/dev/null | awk -F: '{s+=$3} END{print s+0}')" 0

echo; echo "RESULT: $pass passed, $fail failed"
[ "$fail" = 0 ]
