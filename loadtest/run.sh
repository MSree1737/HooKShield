#!/usr/bin/env bash
# Step through fixed arrival rates; print one summary line per step.
#   loadtest/run.sh <tenant_id> <secret> "100 250 500" [duration]
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1
TENANT="$1"; SECRET="$2"; RATES="$3"; DUR="${4:-60s}"
CADDY_IP=$(docker inspect hookshield-caddy-1 --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}')
mkdir -p loadtest/results
printf '%-6s %-8s %-8s %-8s %-8s %-9s %-8s %-10s %-10s\n' rate achieved p50_ms p95_ms p99_ms ok_202 dropped srv_p50 srv_p99
for R in $RATES; do
  OUT="loadtest/results/rate-$R.json"
  docker run --rm --network hookshield_edge -v "$PWD/loadtest:/lt" \
    -e RATE="$R" -e DURATION="$DUR" -e TENANT="$TENANT" -e SECRET="$SECRET" -e CADDY_IP="$CADDY_IP" \
    grafana/k6:0.55.0 run --quiet --summary-export "/lt/results/rate-$R.json" /lt/ingest.js >/dev/null 2>&1
  python3 - "$OUT" "$R" <<'PY'
import json, sys
m = json.load(open(sys.argv[1]))["metrics"]
d = m["http_req_duration"]; s = m.get("ingest_server_latency_ms", {})
reqs = m["http_reqs"]
dropped = m.get("dropped_iterations", {}).get("count", 0)
ok = m["accepted_202"]["value"] * 100
print(f'{sys.argv[2]:<6} {reqs["rate"]:<8.0f} {d["p(50)"]:<8.1f} {d["p(95)"]:<8.1f} {d["p(99)"]:<8.1f} {ok:<8.2f}% {dropped:<8.0f} {s.get("p(50)",0):<10.1f} {s.get("p(99)",0):<10.1f}')
PY
  sleep 20   # let consumers drain between steps
done
