// k6 load test for the HookShield ingress endpoint (through Caddy, TLS, HMAC-signed).
//   RATE=500 DURATION=60s TENANT=... SECRET=... CADDY_IP=... k6 run loadtest/ingest.js
import http from 'k6/http';
import crypto from 'k6/crypto';
import { check } from 'k6';
import { Trend, Rate } from 'k6/metrics';

const RATE = parseInt(__ENV.RATE || '200');
const DOMAIN = __ENV.DOMAIN || 'localhost';
const TARGET = __ENV.TARGET || 'http://sink:9000/hook';
const serverLatency = new Trend('ingest_server_latency_ms', true); // X-Ingestion-Latency-Ms
const accepted = new Rate('accepted_202');

export const options = {
  hosts: __ENV.CADDY_IP ? { [DOMAIN]: __ENV.CADDY_IP } : {},
  insecureSkipTLSVerify: true,         // local Caddy internal CA
  discardResponseBodies: true,
  scenarios: {
    ingest: {
      executor: 'constant-arrival-rate',
      rate: RATE, timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: Math.min(RATE, 400), maxVUs: 1500,
    },
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max', 'avg'],
};

export default function () {
  const id = `lt_${__VU}_${__ITER}_${Date.now()}`;
  const body = JSON.stringify({ event: 'order.created', id, amount: 1999, items: [{ sku: 'A1', qty: 2 }] });
  const sig = 'sha256=' + crypto.hmac('sha256', __ENV.SECRET, body, 'hex');
  const res = http.post(`https://${DOMAIN}/api/v1/webhooks/ingest/${__ENV.TENANT}/github`, body, {
    headers: {
      'Content-Type': 'application/json',
      'X-Hub-Signature-256': sig,
      'X-Event-ID': id,
      'X-HookShield-Target-Endpoint': TARGET,
    },
  });
  accepted.add(res.status === 202);
  check(res, { '202': (r) => r.status === 202 });
  const ms = res.headers['X-Ingestion-Latency-Ms'];
  if (ms !== undefined) serverLatency.add(parseFloat(ms));
}
