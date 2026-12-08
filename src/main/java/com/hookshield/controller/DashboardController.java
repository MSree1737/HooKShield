package com.hookshield.controller;

import com.hookshield.domain.entity.Tenant;
import com.hookshield.domain.entity.TenantProviderConfig;
import com.hookshield.domain.entity.WebhookDelivery;
import com.hookshield.domain.enums.DeliveryStatus;
import com.hookshield.domain.record.*;
import com.hookshield.repository.ErrorClusterRepository;
import com.hookshield.repository.TenantProviderConfigRepository;
import com.hookshield.repository.TenantRepository;
import com.hookshield.repository.WebhookDeliveryRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hookshield.config.SpringAiConfig;
import com.hookshield.service.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Controller powering HookShield operator dashboard, live telemetry,
 * audit explorer, and interactive webhook simulation.
 */
@RestController
@RequestMapping("/api/v1/dashboard")
public class DashboardController {

    private static final Logger log = LoggerFactory.getLogger(DashboardController.class);

    private final WebhookDeliveryRepository deliveryRepository;
    private final TenantRepository tenantRepository;
    private final TenantProviderConfigRepository providerConfigRepository;
    private final ErrorClusterRepository clusterRepository;
    private final TenantSecretCacheService secretCacheService;
    private final RateLimitingService rateLimitingService;
    private final WebhookProducerService producerService;
    private final MetricsService metricsService;
    private final SystemHealthService systemHealthService;
    private final SpringAiConfig.AiMode aiMode;
    private final ObjectMapper objectMapper;
    private final boolean simulateEnabled;
    private final int serverPort;

    private static final HttpClient LOOPBACK = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(3))
        .build();

    public DashboardController(WebhookDeliveryRepository deliveryRepository,
                               TenantRepository tenantRepository,
                               TenantProviderConfigRepository providerConfigRepository,
                               ErrorClusterRepository clusterRepository,
                               TenantSecretCacheService secretCacheService,
                               RateLimitingService rateLimitingService,
                               WebhookProducerService producerService,
                               MetricsService metricsService,
                               SystemHealthService systemHealthService,
                               SpringAiConfig.AiMode aiMode,
                               ObjectMapper objectMapper,
                               @org.springframework.beans.factory.annotation.Value(
                                   "${hookshield.dashboard.simulate-enabled:true}") boolean simulateEnabled,
                               @org.springframework.beans.factory.annotation.Value(
                                   "${local.server.port:${server.port:8080}}") int serverPort) {
        this.simulateEnabled = simulateEnabled;
        this.serverPort = serverPort;
        this.systemHealthService = systemHealthService;
        this.aiMode = aiMode;
        this.objectMapper = objectMapper;
        this.deliveryRepository = deliveryRepository;
        this.tenantRepository = tenantRepository;
        this.providerConfigRepository = providerConfigRepository;
        this.clusterRepository = clusterRepository;
        this.secretCacheService = secretCacheService;
        this.rateLimitingService = rateLimitingService;
        this.producerService = producerService;
        this.metricsService = metricsService;
    }

    /**
     * Aggregated telemetry overview: deliveries by state, cluster count, and system health status.
     */
    @GetMapping("/overview")
    public ResponseEntity<OverviewStatsResponse> getOverview() {
        long total = deliveryRepository.count();
        long dispatched = deliveryRepository.countByStatus(DeliveryStatus.DISPATCHED);
        long retrying = deliveryRepository.countByStatus(DeliveryStatus.RETRYING);
        long deadLetter = deliveryRepository.countByStatus(DeliveryStatus.DEAD_LETTER);
        long replayed = deliveryRepository.countByStatus(DeliveryStatus.REPLAYED);
        long clusters = clusterRepository.count();

        // Of the deliveries that have settled (delivered or given up on), the share delivered.
        long settled = dispatched + deadLetter;
        Double deliverySuccessPct = settled > 0 ? Math.round(dispatched * 10000.0 / settled) / 100.0 : null;

        MetricsService.LatencySnapshot ingest = metricsService.ingestLatency();
        Double avgIngestMs = ingest.count() > 0 ? Math.round(ingest.meanMs() * 10.0) / 10.0 : null;

        Map<String, SystemHealthService.ComponentHealth> health = systemHealthService.check();
        boolean allHealthy = health.values().stream().allMatch(SystemHealthService.ComponentHealth::up);

        return ResponseEntity.ok(new OverviewStatsResponse(
            total,
            dispatched,
            retrying,
            deadLetter,
            replayed,
            clusters,
            deliverySuccessPct,
            avgIngestMs,
            ingest.count(),
            allHealthy,
            health,
            aiMode.diagnosisLabel(),
            aiMode.embeddingLabel()
        ));
    }

    /**
     * Paginated audit stream of all webhook deliveries.
     */
    @GetMapping("/deliveries")
    public ResponseEntity<Page<DeliverySummaryResponse>> getDeliveries(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "25") int size,
            @RequestParam(required = false) String status,
            @RequestParam(required = false) UUID tenantId) {

        PageRequest pageRequest = PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "createdAt"));
        Page<WebhookDelivery> deliveries;

        if (status != null && !status.isBlank() && tenantId != null) {
            try {
                DeliveryStatus ds = DeliveryStatus.valueOf(status.toUpperCase());
                deliveries = deliveryRepository.findByTenantIdAndStatusWithTenant(tenantId, ds, pageRequest);
            } catch (IllegalArgumentException e) {
                deliveries = deliveryRepository.findAllWithTenant(pageRequest);
            }
        } else if (status != null && !status.isBlank()) {
            try {
                DeliveryStatus ds = DeliveryStatus.valueOf(status.toUpperCase());
                deliveries = deliveryRepository.findByStatusWithTenant(ds, pageRequest);
            } catch (IllegalArgumentException e) {
                deliveries = deliveryRepository.findAllWithTenant(pageRequest);
            }
        } else {
            deliveries = deliveryRepository.findAllWithTenant(pageRequest);
        }

        return ResponseEntity.ok(deliveries.map(DashboardController::toSummary));
    }

    /** One delivery, so the studio can follow a webhook it just sent through the pipeline. */
    @GetMapping("/deliveries/{id}")
    public ResponseEntity<DeliverySummaryResponse> getDelivery(@PathVariable UUID id) {
        return deliveryRepository.findByIdWithTenant(id)
            .map(DashboardController::toSummary)
            .map(ResponseEntity::ok)
            .orElse(ResponseEntity.notFound().build());
    }

    private static DeliverySummaryResponse toSummary(WebhookDelivery d) {
        return new DeliverySummaryResponse(
            d.getId(),
            d.getTenant() != null ? d.getTenant().getId() : null,
            d.getTenant() != null ? d.getTenant().getName() : "Unknown",
            d.getProvider(),
            d.getExternalEventId(),
            d.getIdempotencyHash(),
            d.getStatus() != null ? d.getStatus().name() : "UNKNOWN",
            d.getRetryCount(),
            d.getTargetEndpoint(),
            d.getPayload(),
            d.getCreatedAt(),
            d.getUpdatedAt()
        );
    }

    /**
     * Tenants and configured active providers with masked HMAC secrets.
     */
    @GetMapping("/tenants")
    public ResponseEntity<List<TenantConfigResponse>> getTenants() {
        List<Tenant> tenants = tenantRepository.findAll(Sort.by(Sort.Direction.ASC, "name"));
        List<TenantProviderConfig> configs = providerConfigRepository.findAllActiveWithTenant();

        Map<UUID, List<TenantProviderConfig>> configsByTenant = configs.stream()
            .collect(Collectors.groupingBy(c -> c.getTenant().getId()));

        List<TenantConfigResponse> result = tenants.stream().map(t -> {
            List<TenantProviderConfig> providerConfigs = configsByTenant.getOrDefault(t.getId(), Collections.emptyList());
            List<TenantConfigResponse.ProviderConfigItem> items = providerConfigs.stream().map(c ->
                new TenantConfigResponse.ProviderConfigItem(
                    c.getId(),
                    c.getProviderName(),
                    c.getHeaderSignatureKey(),
                    maskSecret(c.getHmacSecret()),
                    c.isActive(),
                    c.getTargetEndpoint(),
                    c.getOutboundSigningSecret() != null && !c.getOutboundSigningSecret().isBlank()
                )
            ).toList();

            return new TenantConfigResponse(
                t.getId(),
                t.getName(),
                t.getRateLimitPerSecond(),
                t.getBurstCapacity(),
                items
            );
        }).toList();

        return ResponseEntity.ok(result);
    }

    /**
     * Dev/demo only: signs a webhook the way the chosen provider would and POSTs it to this
     * server's real ingest endpoint, so it goes through exactly what a provider's request goes
     * through (signature check, rate limit, event-id extraction, routing, Kafka ack). The response
     * reports what that endpoint actually answered.
     *
     * <p>It signs with the tenant's real secret, so in prod it would let anyone with dashboard
     * access forge webhooks. Disabled by hookshield.dashboard.simulate-enabled=false (prod).
     */
    @PostMapping("/simulate")
    public ResponseEntity<SimulationResponse> simulateWebhook(@RequestBody SimulationRequest request) {
        if (!simulateEnabled) {
            return ResponseEntity.notFound().build();
        }
        if (request.tenantId() == null || request.provider() == null || request.provider().isBlank()) {
            return ResponseEntity.badRequest().body(SimulationResponse.rejected("Choose a tenant and a provider"));
        }
        Optional<TenantSecretCacheService.CachedProviderConfig> configOpt =
            secretCacheService.getConfig(request.tenantId(), request.provider());
        if (configOpt.isEmpty()) {
            return ResponseEntity.badRequest().body(SimulationResponse.rejected(
                "No active configuration found for specified tenant and provider"));
        }
        TenantSecretCacheService.CachedProviderConfig config = configOpt.get();

        String provider = request.provider().toUpperCase(Locale.ROOT);
        String payload = request.payload() != null && !request.payload().isBlank()
            ? request.payload()
            : "{\"event\":\"simulation.test\",\"timestamp\":\"" + Instant.now() + "\"}";

        // Each provider's own signature format.
        String signature = switch (provider) {
            case "STRIPE" -> HmacSignatureVerifier.stripeHeader(payload, config.hmacSecret(), Instant.now().getEpochSecond());
            case "GITHUB" -> "sha256=" + HmacSignatureVerifier.computeHmacSha256Hex(payload, config.hmacSecret());
            case "SHOPIFY" -> Base64.getEncoder().encodeToString(HmacSignatureVerifier.computeHmacSha256(payload, config.hmacSecret()));
            default -> HmacSignatureVerifier.computeHmacSha256Hex(payload, config.hmacSecret());
        };
        // Providers that identify the event in a header send a fresh id, as the real provider does.
        String eventIdHeader = switch (provider) {
            case "GITHUB" -> "X-GitHub-Delivery";
            case "SHOPIFY" -> "X-Shopify-Webhook-Id";
            default -> null;
        };

        String targetEndpoint = request.targetEndpoint() != null && !request.targetEndpoint().isBlank()
            ? request.targetEndpoint()
            : "http://localhost:" + serverPort + "/api/v1/webhooks/mock-subscriber";
        if (request.simulateStatusCode() != null && request.simulateStatusCode() != 200) {
            targetEndpoint += (targetEndpoint.contains("?") ? "&" : "?") + "status=" + request.simulateStatusCode();
        }

        HttpRequest.Builder http = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + serverPort
                + "/api/v1/webhooks/ingest/" + request.tenantId() + "/" + provider.toLowerCase(Locale.ROOT)))
            .timeout(Duration.ofSeconds(10))
            .header("Content-Type", "application/json")
            .header(config.headerSignatureKey(), signature)
            .header("X-HookShield-Target-Endpoint", targetEndpoint)
            .POST(HttpRequest.BodyPublishers.ofString(payload, StandardCharsets.UTF_8));
        if (eventIdHeader != null) {
            http.header(eventIdHeader, UUID.randomUUID().toString());
        }

        long start = System.nanoTime();
        HttpResponse<String> response;
        try {
            response = LOOPBACK.send(http.build(), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(503).body(SimulationResponse.rejected("Interrupted"));
        } catch (Exception e) {
            log.warn("Simulation could not reach the ingest endpoint: {}", e.getMessage());
            return ResponseEntity.status(502).body(SimulationResponse.rejected(
                "Could not reach the ingest endpoint: " + e.getMessage()));
        }
        long roundTripMs = (System.nanoTime() - start) / 1_000_000;

        int status = response.statusCode();
        UUID deliveryId = response.headers().firstValue("X-HookShield-Delivery-ID").map(UUID::fromString).orElse(null);
        Long ingressMs = response.headers().firstValue("X-Ingestion-Latency-Ms").map(Long::valueOf).orElse(null);
        String message;
        try {
            var body = objectMapper.readTree(response.body());
            message = body.hasNonNull("error") ? body.get("error").asText()
                : body.hasNonNull("message") ? body.get("message").asText() : response.body();
        } catch (Exception e) {
            message = response.body();
        }

        return ResponseEntity.ok(new SimulationResponse(
            status == 202, status, deliveryId, roundTripMs, ingressMs,
            signature, config.headerSignatureKey(), eventIdHeader, message));
    }

    private String maskSecret(String secret) {
        if (secret == null || secret.length() <= 8) return "••••••••";
        return secret.substring(0, 5) + "••••••••" + secret.substring(secret.length() - 3);
    }
}
