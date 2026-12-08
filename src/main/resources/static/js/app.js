/**
 * HookShield Enterprise Hub - Frontend Logic & Live Telemetry
 */

const STATE = {
  activeTab: 'overview',
  autoRefresh: true,
  refreshInterval: null,
  tenants: [],
  selectedTenant: null,
  selectedProvider: null,
  deliveries: [],
  currentDeliveryPage: 0,
  currentStatusFilter: '',
  clusters: [],
  activeDrawerDeliveryId: null
};

// Preset Webhook Payloads
const PRESETS = {
  stripe_payment: {
    provider: 'STRIPE',
    endpoint: 'http://localhost:8080/api/v1/webhooks/mock-subscriber',
    status: 200,
    payload: JSON.stringify({
      id: "evt_1P0" + Math.random().toString(36).substring(2, 9),
      object: "event",
      api_version: "2024-06-20",
      type: "payment_intent.succeeded",
      data: {
        object: {
          id: "pi_" + Math.random().toString(36).substring(2, 10),
          amount: 8900,
          currency: "usd",
          status: "succeeded",
          customer: "cus_demo991"
        }
      }
    }, null, 2)
  },
  github_push: {
    provider: 'GITHUB',
    endpoint: 'http://localhost:8080/api/v1/webhooks/mock-subscriber',
    status: 200,
    payload: JSON.stringify({
      ref: "refs/heads/main",
      repository: {
        id: 987654321,
        name: "microservices-core",
        full_name: "enterprise/microservices-core"
      },
      head_commit: {
        id: Math.random().toString(36).substring(2, 12),
        message: "fix(ingestion): boost Kafka throughput to 10k rps with Virtual Threads",
        author: { name: "Distributed Architect", email: "arch@hookshield.io" }
      }
    }, null, 2)
  },
  shopify_order: {
    provider: 'SHOPIFY',
    endpoint: 'http://localhost:8080/api/v1/webhooks/mock-subscriber',
    status: 200,
    payload: JSON.stringify({
      id: Math.floor(Math.random() * 9000000000) + 1000000000,
      email: "billing@enterprise-client.com",
      currency: "USD",
      total_price: "249.99",
      line_items: [
        { title: "HookShield Cloud Enterprise License", quantity: 1, price: "249.99" }
      ]
    }, null, 2)
  },
  subscriber_503: {
    provider: 'STRIPE',
    endpoint: 'http://localhost:8080/api/v1/webhooks/mock-subscriber?status=503',
    status: 503,
    payload: JSON.stringify({
      event: "outage.test.event",
      description: "Downstream subscriber returns HTTP 503 Service Unavailable to trigger non-blocking retry tier",
      attempt: 1,
      timestamp: new Date().toISOString()
    }, null, 2)
  },
  auth_failure: {
    provider: 'STRIPE',
    endpoint: 'http://localhost:8080/api/v1/webhooks/mock-subscriber?status=401',
    status: 401,
    payload: JSON.stringify({
      event: "auth.failure.test",
      description: "Downstream subscriber returns HTTP 401 Unauthorized - Triggers Spring AI Auth Failure DLQ triage",
      apiKeyStatus: "EXPIRED"
    }, null, 2)
  }
};

// Stage Inspector Metadata
// Stage descriptions for the pipeline inspector. Each claim is checked against the code it names;
// timings are the project's own measurements (loadtest/RESULTS.md), not targets.
const STAGE_METADATA = {
  1: {
    tag: "STAGE 1: INGRESS",
    tech: "WebhookIngressController.java",
    title: "Authenticate, rate-limit, validate",
    desc: "Looks up the tenant's provider integration (Redis cache, PostgreSQL on a miss), verifies the provider's HMAC signature with a constant-time comparison, then applies the tenant's token-bucket rate limit. Unsigned requests are rejected before they can spend the tenant's quota. The body must be JSON and the delivery target comes from the integration's config.",
    sla: "17 ms p50 at idle, including the Kafka ack (load test, 2-vCPU sandbox)",
    broker: "Redis cache of integration config (1 h TTL)",
    sec: "Constant-time HMAC; Stripe timestamps must be within 300 s",
    fail: "401 bad signature or inactive integration · 429 rate limit · 400 bad body or target"
  },
  2: {
    tag: "STAGE 2: DURABLE ACK",
    tech: "WebhookProducerService.java · KafkaConfig.java",
    title: "202 only after Kafka has the webhook",
    desc: "Publishes to webhook-inbound-raw and waits for the broker to confirm the write (acks=all, idempotent producer, zstd) before answering 202. A 202 therefore means the webhook is stored, not merely received.",
    sla: "The broker ack is most of the ingest time",
    broker: "Kafka topic webhook-inbound-raw",
    sec: "acks=all · idempotent producer",
    fail: "503 + Retry-After if Kafka does not confirm within 5 s; the provider retries"
  },
  3: {
    tag: "STAGE 3: DEDUPE & LEDGER",
    tech: "InboundConsumer.java · DeliveryLedgerService.java",
    title: "One row per event, enforced by the database",
    desc: "Hashes tenant, provider, payload and the provider's own event id (SHA-256). A UNIQUE constraint on that hash in PostgreSQL decides what is a duplicate, across threads and instances. Redis only caches hashes already processed (24 h) to skip a query; losing Redis costs queries, never a duplicate.",
    sla: "One multi-row insert per batch of up to 100 (inbound drain ~2,800/s in a local benchmark)",
    broker: "PostgreSQL webhook_deliveries, UNIQUE(idempotency_hash)",
    sec: "At-least-once delivery with deduplication (not exactly-once)",
    fail: "Duplicates are dropped and counted; input is acked only after dispatch is queued"
  },
  4: {
    tag: "STAGE 4: DISPATCH",
    tech: "DispatchConsumer.java · WebhookDispatcherService.java",
    title: "Deliver, signed, behind a per-host circuit breaker",
    desc: "Consumes webhook-dispatch-queue and POSTs to the integration's target with RestClient on virtual threads. The target is re-checked against internal addresses at send time, and deliveries are signed (Standard Webhooks headers) when the integration has a signing secret.",
    sla: "Connect timeout 5 s, read timeout 10 s",
    broker: "Kafka topic webhook-dispatch-queue",
    sec: "Circuit breaker per host: 20-call window, opens at 50% failures for 30 s",
    fail: "5xx, 408, 425, 429 go to a retry tier; other 4xx go straight to the DLQ"
  },
  5: {
    tag: "STAGE 5: RETRY TIERS",
    tech: "RetryConsumers.java",
    title: "Delayed retries that survive restarts",
    desc: "Failed deliveries move through webhook-retry-1m, -5m and -15m. Each record carries its due time; when the head record is not due, the tier pauses its partitions (nack with a delay) instead of sleeping, so nothing is lost on restart and no rebalance is triggered.",
    sla: "Delays 1 min, 5 min, 15 min (hookshield.retry.delays)",
    broker: "Kafka topics webhook-retry-1m / 5m / 15m",
    sec: "Due time in the X-Retry-Next-Epoch-Ms header",
    fail: "After the third retry the delivery goes to the DLQ"
  },
  6: {
    tag: "STAGE 6: DLQ TRIAGE",
    tech: "DlqConsumer.java · AiDiagnosticService.java",
    title: "Group failures so they are handled once",
    desc: "Describes the failure (status, endpoint, error message with ids masked), embeds it, and joins the nearest cluster within cosine distance 0.12. Otherwise it is diagnosed (by an LLM if one is configured, else by rules) and starts a new cluster. Cluster creation is locked so concurrent failures cannot split a cluster.",
    sla: "Same cluster if cosine distance <= 0.12",
    broker: "PostgreSQL error_clusters (pgvector, HNSW index)",
    sec: "Replay-safe categories auto-replay once after 30 min",
    fail: "Other categories wait for a manual replay from the Clusters tab"
  }
};

// ============================================================================
// Initialization
// ============================================================================
document.addEventListener('DOMContentLoaded', () => {
  initTabs();
  initAutoRefresh();
  initPipelineInspector();
  initSimulator();
  initTableFilter();
  initDrawer();

  // Initial Data Fetch
  fetchTenants();
  fetchOverview();
  fetchDeliveries();
  fetchClusters();
});

// ============================================================================
// Tab Management
// ============================================================================
function initTabs() {
  const tabs = document.querySelectorAll('.nav-tab');
  tabs.forEach(tab => {
    tab.addEventListener('click', () => {
      const target = tab.dataset.tab;
      tabs.forEach(t => t.classList.remove('active'));
      tab.classList.add('active');

      document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
      const activePane = document.getElementById(`pane-${target}`);
      if (activePane) activePane.classList.add('active');

      STATE.activeTab = target;

      // Refresh specific tab data immediately upon switch
      if (target === 'deliveries') fetchDeliveries();
      if (target === 'clusters') fetchClusters();
      if (target === 'overview') fetchOverview();
    });
  });
}

function initAutoRefresh() {
  const toggle = document.getElementById('auto-refresh-toggle');
  if (!toggle) return;

  function setTimer() {
    if (STATE.autoRefresh) {
      STATE.refreshInterval = setInterval(() => {
        if (STATE.activeTab === 'overview') fetchOverview();
        if (STATE.activeTab === 'deliveries') fetchDeliveries(STATE.currentDeliveryPage, false);
        if (STATE.activeTab === 'clusters') fetchClusters();
      }, 3000);
    } else {
      clearInterval(STATE.refreshInterval);
    }
  }

  toggle.addEventListener('change', (e) => {
    STATE.autoRefresh = e.target.checked;
    setTimer();
    showToast(STATE.autoRefresh ? "Live polling stream enabled (3s)" : "Live polling stream paused", "info");
  });

  setTimer();
}

// ============================================================================
// Interactive Pipeline Inspector
// ============================================================================
function initPipelineInspector() {
  const nodes = document.querySelectorAll('.flow-node');
  nodes.forEach(node => {
    node.addEventListener('click', () => {
      const stageNum = parseInt(node.dataset.node, 10);
      nodes.forEach(n => n.classList.remove('active'));
      node.classList.add('active');
      renderInspector(stageNum);
    });
  });
  renderInspector(1);
}

function renderInspector(stageNum) {
  const meta = STAGE_METADATA[stageNum];
  if (!meta) return;

  const stageTag = document.getElementById('inspector-stage-tag');
  const techTag = document.getElementById('inspector-tech-tag');
  const title = document.getElementById('inspector-title');
  const desc = document.getElementById('inspector-desc');
  const sla = document.getElementById('inspector-sla');
  const broker = document.getElementById('inspector-broker');
  const sec = document.getElementById('inspector-sec');
  const fail = document.getElementById('inspector-fail');

  if (stageTag) stageTag.innerText = meta.tag;
  if (techTag) techTag.innerText = meta.tech;
  if (title) title.innerText = meta.title;
  if (desc) desc.innerText = meta.desc;
  if (sla) sla.innerText = meta.sla;
  if (broker) broker.innerText = meta.broker;
  if (sec) sec.innerText = meta.sec;
  if (fail) fail.innerText = meta.fail;
}

// ============================================================================
// Telemetry & Overview API
// ============================================================================
async function fetchOverview() {
  try {
    const res = await fetch('/api/v1/dashboard/overview');
    if (!res.ok) return;
    const data = await res.json();

    document.getElementById('stat-total-deliveries').innerText = Number(data.totalDeliveries).toLocaleString();
    document.getElementById('stat-dispatched').innerText = Number(data.dispatchedCount).toLocaleString();
    document.getElementById('stat-retrying').innerText = Number(data.retryingCount).toLocaleString();
    document.getElementById('stat-dlq').innerText = Number(data.deadLetterCount).toLocaleString();
    document.getElementById('stat-clusters').innerText = Number(data.totalClusters).toLocaleString();
    document.getElementById('stat-sla').innerText =
      data.deliverySuccessPct == null ? 'n/a' : data.deliverySuccessPct + '%';
    const latency = document.getElementById('stat-ingest-latency');
    if (latency) {
      latency.innerText = data.avgIngestionLatencyMs == null
        ? 'No webhooks accepted since start'
        : `Avg ingest ${data.avgIngestionLatencyMs} ms (${Number(data.ingestSamples).toLocaleString()} since start)`;
    }
    STATE.aiMode = { diagnosis: data.diagnosisMode, embedding: data.embeddingMode };
    const aiPill = document.getElementById('ai-mode-pill');
    if (aiPill) aiPill.innerText = `${data.diagnosisMode} · ${data.embeddingMode}`;
    renderHealth(data);

    // Update Tab Badges
    const clusterBadge = document.getElementById('badge-cluster-count');
    if (clusterBadge) clusterBadge.innerText = data.totalClusters;

  } catch (err) {
    console.warn("Error fetching overview telemetry:", err);
  }
}

// Header status, from live checks of each dependency (GET /overview -> systemHealth).
function renderHealth(data) {
  const health = data.systemHealth || {};
  const down = Object.entries(health).filter(([, c]) => !c.up).map(([name]) => name);
  const text = document.getElementById('health-status-text');
  const pill = document.getElementById('system-health-pill');
  if (text) text.innerText = down.length ? `Degraded: ${down.join(', ')}` : 'All systems operational';
  if (pill) pill.classList.toggle('degraded', down.length > 0);
  document.querySelectorAll('[data-health]').forEach(badge => {
    const c = health[badge.dataset.health];
    if (!c) return;
    badge.title = c.detail;
    const dot = badge.querySelector('.engine-indicator');
    if (dot) dot.classList.toggle('down', !c.up);
  });
}

// ============================================================================
// Tenants & Providers API
// ============================================================================
async function fetchTenants() {
  try {
    const res = await fetch('/api/v1/dashboard/tenants');
    if (!res.ok) return;
    STATE.tenants = await res.json();

    const tenantSelect = document.getElementById('sim-tenant-select');
    if (tenantSelect) {
      tenantSelect.innerHTML = STATE.tenants.map(t => 
        `<option value="${t.id}">${t.name} (${t.rateLimitPerSecond} req/s)</option>`
      ).join('');

      tenantSelect.addEventListener('change', () => onTenantChange());
      if (STATE.tenants.length > 0) {
        onTenantChange();
      }
    }

    renderTenantPolicies();
  } catch (err) {
    console.error("Error loading tenants:", err);
  }
}

function onTenantChange() {
  const tenantSelect = document.getElementById('sim-tenant-select');
  const providerSelect = document.getElementById('sim-provider-select');
  const tenantId = tenantSelect.value;

  const tenant = STATE.tenants.find(t => t.id === tenantId);
  STATE.selectedTenant = tenant;

  if (tenant && providerSelect) {
    providerSelect.innerHTML = tenant.providers.map(p => 
      `<option value="${p.providerName}">${p.providerName} (Key: ${p.headerSignatureKey})</option>`
    ).join('');

    STATE.selectedProvider = tenant.providers[0];
  }
}

function renderTenantPolicies() {
  const container = document.getElementById('tenants-policy-container');
  if (!container) return;

  container.innerHTML = STATE.tenants.map(t => `
    <div class="tenant-card">
      <div class="tenant-card-head">
        <h3 class="tenant-name">${escapeHtml(t.name)}</h3>
        <span class="system-pill"><span class="status-dot"></span>Active tenant</span>
      </div>
      <div class="tenant-facts">
        <div class="tenant-fact"><span class="tenant-fact-label">Tenant ID</span><span class="mono-cell">${escapeHtml(t.id)}</span></div>
        <div class="tenant-fact"><span class="tenant-fact-label">Rate limit</span><span class="tenant-fact-value">${t.rateLimitPerSecond} req/s</span></div>
        <div class="tenant-fact"><span class="tenant-fact-label">Burst capacity</span><span class="tenant-fact-value">${t.burstCapacity} tokens</span></div>
      </div>
      <h4 class="tenant-section-label">Provider integrations</h4>
      <div class="provider-grid">
        ${t.providers.map(p => `
          <div class="provider-card">
            <div class="provider-card-head">
              <span class="provider-tag">${escapeHtml(p.providerName)}</span>
              <span class="signing-chip ${p.outboundSigningEnabled ? 'on' : 'off'}">${p.outboundSigningEnabled ? 'Signed deliveries' : 'Unsigned deliveries'}</span>
            </div>
            <dl class="provider-props">
              <dt>Signature header</dt><dd class="mono-cell">${escapeHtml(p.headerSignatureKey)}</dd>
              <dt>Inbound secret</dt><dd class="mono-cell">${escapeHtml(p.maskedSecret)}</dd>
              <dt>Delivers to</dt><dd class="mono-cell">${p.targetEndpoint ? escapeHtml(p.targetEndpoint) : '<span class="muted-note">Default target (not configured)</span>'}</dd>
            </dl>
          </div>
        `).join('')}
      </div>
    </div>
  `).join('');
}

function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

// ============================================================================
// Webhook Simulator
// ============================================================================
function initSimulator() {
  const form = document.getElementById('webhook-simulator-form');
  const payloadArea = document.getElementById('sim-payload');
  const formatBtn = document.getElementById('btn-format-json');
  const randomBtn = document.getElementById('btn-randomize-id');
  const resetEndpointBtn = document.getElementById('btn-reset-endpoint');

  // Load default preset
  loadPreset('stripe_payment');

  // Preset Buttons
  document.querySelectorAll('.preset-btn').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.preset-btn').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      const presetKey = btn.dataset.preset;
      loadPreset(presetKey);
    });
  });

  // Action Buttons
  if (formatBtn && payloadArea) {
    formatBtn.addEventListener('click', () => {
      try {
        const parsed = JSON.parse(payloadArea.value);
        payloadArea.value = JSON.stringify(parsed, null, 2);
        showToast("JSON formatted cleanly", "info");
      } catch (e) {
        showToast("Invalid JSON payload", "error");
      }
    });
  }

  if (randomBtn && payloadArea) {
    randomBtn.addEventListener('click', () => {
      try {
        const parsed = JSON.parse(payloadArea.value);
        if (parsed.id) {
          parsed.id = "evt_" + Math.random().toString(36).substring(2, 10);
        } else {
          parsed.eventId = "evt_" + Math.random().toString(36).substring(2, 10);
        }
        payloadArea.value = JSON.stringify(parsed, null, 2);
        showToast("New unique Event ID generated", "info");
      } catch (e) {
        showToast("Unable to inject event ID", "error");
      }
    });
  }

  if (resetEndpointBtn) {
    resetEndpointBtn.addEventListener('click', () => {
      const endpointInput = document.getElementById('sim-endpoint');
      if (endpointInput) {
        endpointInput.value = 'http://localhost:8080/api/v1/webhooks/mock-subscriber';
        showToast("Destination reset to built-in mock subscriber", "info");
      }
    });
  }

  if (form) {
    form.addEventListener('submit', async (e) => {
      e.preventDefault();
      await executeSimulation();
    });
  }
}

function loadPreset(key) {
  const preset = PRESETS[key];
  if (!preset) return;

  const payloadArea = document.getElementById('sim-payload');
  const endpointInput = document.getElementById('sim-endpoint');
  const providerSelect = document.getElementById('sim-provider-select');
  const statusCodeSelect = document.getElementById('sim-status-code');

  if (payloadArea) payloadArea.value = preset.payload;
  if (endpointInput) endpointInput.value = preset.endpoint;
  if (providerSelect) providerSelect.value = preset.provider;
  if (statusCodeSelect) statusCodeSelect.value = preset.status || 200;
}

async function executeSimulation() {
  const tenantSelect = document.getElementById('sim-tenant-select');
  const providerSelect = document.getElementById('sim-provider-select');
  const endpointInput = document.getElementById('sim-endpoint');
  const payloadArea = document.getElementById('sim-payload');
  const statusCodeSelect = document.getElementById('sim-status-code');
  const submitBtn = document.getElementById('sim-submit-btn');
  const traceBadge = document.getElementById('live-trace-badge');

  const tenantId = tenantSelect.value;
  const provider = providerSelect.value;
  const targetEndpoint = endpointInput.value;
  const payload = payloadArea.value;
  const simulateStatusCode = parseInt(statusCodeSelect.value, 10);

  submitBtn.disabled = true;
  submitBtn.innerHTML = `<span>⏳ Ingesting to Kafka...</span>`;
  if (traceBadge) traceBadge.innerText = "Ingesting...";

  try {
    const res = await fetch('/api/v1/dashboard/simulate', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        tenantId,
        provider,
        targetEndpoint,
        payload,
        simulateStatusCode
      })
    });

    const data = await res.json();
    renderSimulationResult(data);

    if (data.success) {
      showToast(`Accepted (202) in ${data.roundTripMs} ms`, "success");
      followDelivery(data.deliveryId);
      fetchOverview();
    } else {
      showToast(`Ingest answered ${data.httpStatus || 'error'}: ${data.message}`, "error");
      if (traceBadge) traceBadge.innerText = data.httpStatus ? `Rejected (${data.httpStatus})` : 'Failed';
    }
  } catch (err) {
    showToast("Network error executing simulation", "error");
    console.error(err);
  } finally {
    submitBtn.disabled = false;
    submitBtn.innerHTML = `<span class="btn-icon"></span><span>Ingest & Dispatch Webhook</span>`;
  }
}

const INGEST_REJECTIONS = {
  400: 'The body or target endpoint was rejected (not JSON, too large, or the target failed the SSRF check).',
  401: 'Signature check failed, or this tenant/provider integration is missing or inactive.',
  413: 'The body is larger than hookshield.ingest.max-payload-bytes.',
  429: "This tenant's rate limit is exhausted. Wait a second and retry.",
  503: 'Kafka did not confirm the write in time; a real provider would retry.'
};

function renderSimulationResult(data) {
  const resultBox = document.getElementById('simulation-result-box');
  if (!resultBox) return;

  if (!data || !data.success) {
    const status = data && data.httpStatus ? data.httpStatus : null;
    resultBox.innerHTML = `
      <div class="result-card-badge error">${status ? status + ' from POST /ingest' : 'Not sent'}</div>
      <p class="result-message">${escapeHtml(data && data.message ? data.message : 'Unknown failure')}</p>
      ${status && INGEST_REJECTIONS[status] ? `<p class="result-hint">${INGEST_REJECTIONS[status]}</p>` : ''}
    `;
    return;
  }

  resultBox.innerHTML = `
    <div class="result-card-badge success">202 Accepted by POST /ingest</div>

    <div class="metric-row">
      <span class="metric-key">Round trip (measured)</span>
      <span class="metric-val latency-badge">${data.roundTripMs} ms</span>
    </div>
    <div class="metric-row">
      <span class="metric-key">Ingress handling, incl. Kafka ack</span>
      <span class="metric-val">${data.ingressMs != null ? data.ingressMs + ' ms' : 'n/a'}</span>
    </div>
    <div class="metric-row">
      <span class="metric-key">Delivery ID</span>
      <span class="metric-val" style="word-break: break-all;">
        ${data.deliveryId}
        <button class="text-copy-btn" onclick="copyText('${data.deliveryId}', 'Delivery ID copied!')" style="margin-left: 0.5rem;">Copy</button>
      </span>
    </div>
    ${data.eventIdHeader ? `
    <div class="metric-row">
      <span class="metric-key">Event-id header sent</span>
      <span class="metric-val">${escapeHtml(data.eventIdHeader)}</span>
    </div>` : ''}
    <div class="metric-row" style="flex-direction: column; align-items: flex-start; gap: 0.25rem;">
      <div style="display: flex; justify-content: space-between; width: 100%;">
        <span class="metric-key">${escapeHtml(data.headerName)}</span>
        <button class="text-copy-btn" onclick="copyText('${escapeHtml(data.signature)}', 'Signature copied!')">Copy</button>
      </div>
      <span class="metric-val" style="font-size: 0.72rem; word-break: break-all; text-align: left;">${escapeHtml(data.signature)}</span>
    </div>

    <div class="trace-timeline">
      <div class="trace-title">Live delivery trace</div>
      <div id="sim-trace">
        <div class="trace-item">
          <span class="trace-time">${data.roundTripMs} ms</span>
          <span class="trace-desc">POST /ingest answered 202: signature valid, rate limit passed, Kafka confirmed the write</span>
        </div>
        <div class="trace-item pending" id="sim-trace-waiting">
          <span class="trace-time">...</span>
          <span class="trace-desc">Waiting for the inbound consumer to record it</span>
        </div>
      </div>
      <div class="trace-footnote">Times are when this page observed each status (it polls every 0.6 s).</div>
    </div>
  `;
}

// Follows a just-sent delivery through the real pipeline by polling its status.
const STATUS_TEXT = {
  RECEIVED: d => 'Recorded as RECEIVED: passed dedupe, row written, forwarded to dispatch',
  DISPATCHED: d => `Delivered (DISPATCHED) to ${escapeHtml(d.targetEndpoint)}`,
  RETRYING: d => `Subscriber failed; queued in retry tier ${d.retryCount} of 3`,
  DEAD_LETTER: d => 'Dead-lettered: not retryable or retries exhausted; sent to DLQ triage',
  REPLAYED: d => 'Replayed'
};
const FINAL_STATUSES = ['DISPATCHED', 'DEAD_LETTER', 'RETRYING'];

async function followDelivery(deliveryId) {
  const token = (STATE.traceToken = (STATE.traceToken || 0) + 1);
  const started = performance.now();
  const badge = document.getElementById('live-trace-badge');
  if (badge) badge.innerText = 'Following delivery';
  let lastStatus = null;

  for (let attempt = 0; attempt < 20; attempt++) {
    await new Promise(r => setTimeout(r, 600));
    if (token !== STATE.traceToken) return; // a newer simulation took over

    let delivery = null;
    try {
      const res = await fetch(`/api/v1/dashboard/deliveries/${deliveryId}`);
      if (res.ok) delivery = await res.json();
    } catch (e) { /* keep polling */ }

    if (delivery && delivery.status !== lastStatus) {
      lastStatus = delivery.status;
      appendTraceItem(((performance.now() - started) / 1000).toFixed(1) + ' s',
        (STATUS_TEXT[delivery.status] || (() => delivery.status))(delivery));
      if (FINAL_STATUSES.includes(delivery.status)) {
        removeTraceWaiting();
        if (delivery.status === 'RETRYING') {
          appendTraceItem('', 'Stopped following here; the retry tier fires later. See Delivery Stream.');
        }
        if (badge) badge.innerText = delivery.status;
        fetchDeliveries(0, false);
        fetchOverview();
        if (delivery.status === 'DEAD_LETTER') setTimeout(fetchClusters, 1500);
        return;
      }
    }
  }
  removeTraceWaiting();
  appendTraceItem('', lastStatus
    ? `Still ${lastStatus} after 12 s; check Delivery Stream for later changes.`
    : 'No delivery record after 12 s. If this event id was sent before, it was dropped as a duplicate (by design); otherwise check the app log.');
  if (badge) badge.innerText = lastStatus || 'No record';
}

function appendTraceItem(time, text) {
  const trace = document.getElementById('sim-trace');
  if (!trace) return;
  const item = document.createElement('div');
  item.className = 'trace-item';
  item.innerHTML = `<span class="trace-time">${time}</span><span class="trace-desc">${text}</span>`;
  const waiting = document.getElementById('sim-trace-waiting');
  trace.insertBefore(item, waiting);
}

function removeTraceWaiting() {
  const waiting = document.getElementById('sim-trace-waiting');
  if (waiting) waiting.remove();
}

// ============================================================================
// Deliveries Stream & Audit Log
// ============================================================================
function initTableFilter() {
  document.querySelectorAll('.filter-btn').forEach(btn => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.filter-btn').forEach(b => b.classList.remove('active'));
      btn.classList.add('active');
      STATE.currentStatusFilter = btn.dataset.status;
      STATE.currentDeliveryPage = 0;
      fetchDeliveries();
    });
  });

  const searchInput = document.getElementById('deliveries-search');
  const clearBtn = document.getElementById('clear-search-btn');
  const refreshBtn = document.getElementById('btn-refresh-deliveries');

  if (searchInput) {
    searchInput.addEventListener('input', (e) => {
      const val = e.target.value.trim();
      if (clearBtn) clearBtn.style.display = val ? 'block' : 'none';
      filterDeliveriesLocally(val.toLowerCase());
    });
  }

  if (clearBtn && searchInput) {
    clearBtn.addEventListener('click', () => {
      searchInput.value = '';
      clearBtn.style.display = 'none';
      filterDeliveriesLocally('');
    });
  }

  if (refreshBtn) {
    refreshBtn.addEventListener('click', () => {
      fetchDeliveries(STATE.currentDeliveryPage, true);
      showToast("Refreshed deliveries stream", "info");
    });
  }
}

async function fetchDeliveries(page = 0, showLoading = true) {
  STATE.currentDeliveryPage = page;
  const tbody = document.getElementById('deliveries-table-body');
  if (showLoading && tbody && tbody.children.length === 0) {
    tbody.innerHTML = `<tr><td colspan="8" style="text-align: center; color: var(--text-dim); padding: 3rem;"><div class="table-loader-spinner"></div><div style="margin-top: 0.75rem;">Loading delivery logs...</div></td></tr>`;
  }

  try {
    let url = `/api/v1/dashboard/deliveries?page=${page}&size=25`;
    if (STATE.currentStatusFilter) {
      url += `&status=${STATE.currentStatusFilter}`;
    }

    const res = await fetch(url);
    if (!res.ok) return;
    const data = await res.json();
    STATE.deliveries = data.content || [];

    renderDeliveriesTable(STATE.deliveries);
  } catch (err) {
    console.warn("Error fetching deliveries:", err);
  }
}

function renderDeliveriesTable(list) {
  const tbody = document.getElementById('deliveries-table-body');
  if (!tbody) return;

  if (!list || list.length === 0) {
    tbody.innerHTML = `<tr><td colspan="8" style="text-align: center; color: var(--text-dim); padding: 3rem;">No webhook deliveries recorded yet. Use the Webhook Studio to dispatch one!</td></tr>`;
    return;
  }

  tbody.innerHTML = list.map(d => {
    const dateFormatted = new Date(d.createdAt).toLocaleTimeString();
    return `
      <tr onclick="openDrawer('${d.id}')">
        <td class="mono-cell">
          ${d.id.substring(0, 8)}...
          <span class="table-copy-icon" onclick="event.stopPropagation(); copyText('${d.id}', 'Delivery ID copied!')" title="Copy Full Delivery ID">📋</span>
        </td>
        <td><span class="provider-tag">${d.provider}</span></td>
        <td><span class="status-tag ${d.status}">${d.status}</span></td>
        <td style="text-align: center; font-weight: 700; color: ${d.retryCount > 0 ? 'var(--color-warning)' : 'inherit'};">${d.retryCount}</td>
        <td style="color: var(--text-muted); font-size: 0.82rem;">${d.tenantName}</td>
        <td class="mono-cell" style="max-width: 220px; overflow: hidden; text-overflow: ellipsis;">${d.targetEndpoint}</td>
        <td style="color: var(--text-dim); font-size: 0.8rem;">${dateFormatted}</td>
        <td style="text-align: right;">
          <button type="button" class="text-action-btn" onclick="event.stopPropagation(); openDrawer('${d.id}')">View Details ➔</button>
        </td>
      </tr>
    `;
  }).join('');
}

function filterDeliveriesLocally(query) {
  if (!query) {
    renderDeliveriesTable(STATE.deliveries);
    return;
  }
  const filtered = STATE.deliveries.filter(d => 
    d.id.toLowerCase().includes(query) ||
    d.provider.toLowerCase().includes(query) ||
    d.status.toLowerCase().includes(query) ||
    d.targetEndpoint.toLowerCase().includes(query) ||
    (d.tenantName && d.tenantName.toLowerCase().includes(query))
  );
  renderDeliveriesTable(filtered);
}

// ============================================================================
// Payload Drawer Modal
// ============================================================================
function initDrawer() {
  const overlay = document.getElementById('drawer-overlay');
  const closeBtn = document.getElementById('drawer-close-btn');
  const copyHashBtn = document.getElementById('btn-copy-hash');
  const copyPayloadBtn = document.getElementById('btn-copy-payload');
  const replayBtn = document.getElementById('btn-drawer-replay');

  if (overlay) {
    overlay.addEventListener('click', (e) => {
      if (e.target === overlay) closeDrawer();
    });
  }
  if (closeBtn) closeBtn.addEventListener('click', closeDrawer);

  if (copyHashBtn) {
    copyHashBtn.addEventListener('click', () => {
      const hash = document.getElementById('drawer-hash').innerText;
      copyText(hash, "Idempotency hash copied!");
    });
  }

  if (copyPayloadBtn) {
    copyPayloadBtn.addEventListener('click', () => {
      const code = document.getElementById('drawer-payload-code').innerText;
      copyText(code, "JSON payload copied!");
    });
  }

  if (replayBtn) {
    replayBtn.addEventListener('click', async () => {
      if (!STATE.activeDrawerDeliveryId) return;
      showToast("Dispatching replay request to Kafka...", "info");
      try {
        const res = await fetch('/api/v1/dlq/replay', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ deliveryIds: [STATE.activeDrawerDeliveryId] })
        });
        const data = await res.json();
        showToast(`Replayed delivery ${STATE.activeDrawerDeliveryId.substring(0, 8)}... successfully!`, "success");
        closeDrawer();
        fetchOverview();
        fetchDeliveries();
      } catch (e) {
        showToast("Replay failed", "error");
      }
    });
  }
}

function openDrawer(deliveryId) {
  const delivery = STATE.deliveries.find(d => d.id === deliveryId);
  if (!delivery) return;

  STATE.activeDrawerDeliveryId = delivery.id;

  document.getElementById('drawer-delivery-id').innerText = delivery.id;
  document.getElementById('drawer-status').className = `status-tag ${delivery.status}`;
  document.getElementById('drawer-status').innerText = delivery.status;
  document.getElementById('drawer-provider').innerText = delivery.provider;
  document.getElementById('drawer-tenant').innerText = delivery.tenantName;
  document.getElementById('drawer-endpoint').innerText = delivery.targetEndpoint;
  document.getElementById('drawer-retries').innerText = delivery.retryCount;
  document.getElementById('drawer-hash').innerText = delivery.idempotencyHash;

  let formattedJson = delivery.payload;
  try {
    formattedJson = JSON.stringify(JSON.parse(delivery.payload), null, 2);
  } catch (e) {}

  document.getElementById('drawer-payload-code').innerText = formattedJson;

  document.getElementById('drawer-overlay').classList.add('open');
}

function closeDrawer() {
  const overlay = document.getElementById('drawer-overlay');
  if (overlay) overlay.classList.remove('open');
  STATE.activeDrawerDeliveryId = null;
}

// ============================================================================
// AI DLQ Clusters & Replay
// ============================================================================
async function fetchClusters() {
  try {
    const res = await fetch('/api/v1/dlq/clusters');
    if (!res.ok) return;
    STATE.clusters = await res.json();

    renderClusters(STATE.clusters);
  } catch (err) {
    console.warn("Error fetching clusters:", err);
  }
}

function renderClusters(clusters) {
  const grid = document.getElementById('clusters-grid');
  if (!grid) return;

  if (!clusters || clusters.length === 0) {
    grid.innerHTML = `
      <div style="grid-column: 1/-1; text-align: center; padding: 3rem; background: var(--bg-input); border-radius: var(--radius-lg); border: 1px solid var(--border-subtle);">
        <div style="font-size: 2.75rem; margin-bottom: 0.75rem;">🎉</div>
        <h3 style="font-size: 1.25rem; font-weight: 700; color: var(--text-strong);">Dead-Letter Queue is Clean!</h3>
        <p style="color: var(--text-muted); font-size: 0.9rem; margin-top: 0.35rem; max-width: 500px; margin-left: auto; margin-right: auto; line-height: 1.5;">
          No dead-lettered failures yet. When a delivery is dead-lettered, it is grouped here with similar failures.
        </p>
      </div>
    `;
    return;
  }

  grid.innerHTML = clusters.map(c => `
    <div class="cluster-card">
      <div>
        <div class="cluster-badge-row">
          <span class="category-tag ${c.failureCategory}">${c.failureCategory}</span>
          <span class="cluster-occurrences">🔥 ${c.totalOccurrences} occurrences</span>
        </div>
        <h3 class="cluster-name">${escapeHtml(c.clusterName)}</h3>
        <div class="cluster-meta">Grouped by cosine similarity in pgvector${STATE.aiMode ? ' · ' + escapeHtml(STATE.aiMode.embedding) : ''}</div>
        <div class="cluster-remediation">
          <strong>Recommended remediation</strong>${STATE.aiMode ? ` <span class="cluster-source">(${escapeHtml(STATE.aiMode.diagnosis)})</span>` : ''}<br>
          ${escapeHtml(c.recommendedAction)}
        </div>
      </div>
      <div class="cluster-footer">
        <span style="font-size: 0.78rem; font-weight: 600; color: ${c.safeToAutoReplay ? 'var(--color-success)' : 'var(--color-warning)'};">
          ${c.safeToAutoReplay ? '✓ Safe for Auto-Replay' : '⚠️ Manual Authorization Required'}
        </span>
        <button class="replay-btn" onclick="triggerReplay('${c.id}')">
          <span>🔁 Replay Cluster</span>
        </button>
      </div>
    </div>
  `).join('');
}

async function triggerReplay(clusterId) {
  showToast("Dispatching cluster replay to Kafka...", "info");
  try {
    const res = await fetch('/api/v1/dlq/replay', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ clusterId })
    });

    const data = await res.json();
    showToast(`Replayed ${data.replayedCount} webhooks successfully!`, "success");
    fetchOverview();
    fetchDeliveries();
    fetchClusters();
  } catch (err) {
    showToast("Replay execution failed", "error");
    console.error(err);
  }
}

// ============================================================================
// Clipboard & Toast Utilities
// ============================================================================
function copyText(text, successMsg = "Copied to clipboard!") {
  navigator.clipboard.writeText(text).then(() => {
    showToast(successMsg, "info");
  }).catch(() => {
    showToast("Failed to copy", "error");
  });
}

function showToast(message, type = "info") {
  const container = document.getElementById('toast-container');
  if (!container) return;

  const toast = document.createElement('div');
  toast.className = `toast ${type}`;
  toast.innerHTML = `
    <span>${type === 'success' ? '✓' : type === 'error' ? '✕' : 'ℹ'}</span>
    <span>${message}</span>
  `;

  container.appendChild(toast);
  setTimeout(() => {
    toast.style.opacity = '0';
    toast.style.transform = 'translateY(10px)';
    toast.style.transition = '0.3s ease';
    setTimeout(() => toast.remove(), 300);
  }, 3500);
}
