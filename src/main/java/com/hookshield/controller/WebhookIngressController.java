package com.hookshield.controller;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.domain.record.WebhookIngestResponse;
import com.hookshield.service.*;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.*;

/**
 * Ingestion gateway. Order matters for security and cost:
 * <ol>
 *   <li>Tenant/provider config lookup (Redis cache, PostgreSQL fallback)</li>
 *   <li>HMAC signature verification - unauthenticated requests stop here and cannot consume
 *       the tenant's rate-limit budget</li>
 *   <li>Per-tenant rate limit</li>
 *   <li>Body (size, JSON) and target endpoint validation (SSRF guard). The target comes from the
 *       tenant's provider integration; see {@link #resolveTarget}</li>
 *   <li>Publish to Kafka and wait for the broker ack, then 202</li>
 * </ol>
 * No CORS: providers call server-to-server, and the dashboard is same-origin.
 */
@RestController
@RequestMapping("/api/v1/webhooks")
public class WebhookIngressController {

    private static final Logger log = LoggerFactory.getLogger(WebhookIngressController.class);

    /**
     * Inbound headers never forwarded to subscribers: hop-by-hop headers, credentials, the
     * provider signatures (they authenticate the provider to HookShield, not to the subscriber),
     * proxy metadata, and HookShield control headers.
     */
    private static final Set<String> NON_FORWARDED_HEADERS = Set.of(
        "host", "content-length", "connection", "keep-alive", "transfer-encoding", "te", "trailer",
        "upgrade", "proxy-authorization", "proxy-connection", "authorization", "cookie",
        "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "x-forwarded-port", "x-real-ip", "via",
        "forwarded", "stripe-signature", "x-hub-signature", "x-hub-signature-256",
        "x-shopify-hmac-sha256", "x-signature", "x-hookshield-target-endpoint", "expect",
        // HookShield sets these itself when it signs a delivery; an inbound copy must not reach the subscriber.
        "webhook-id", "webhook-timestamp", "webhook-signature", "svix-id", "svix-timestamp", "svix-signature",
        "x-hookshield-delivery-id"
    );

    private final TenantSecretCacheService secretCacheService;
    private final RateLimitingService rateLimitingService;
    private final WebhookProducerService producerService;
    private final MetricsService metricsService;
    private final OutboundTargetValidator targetValidator;
    private final ObjectMapper objectMapper;
    private final String defaultTarget;
    private final int maxPayloadBytes;
    private final long signatureToleranceSeconds;
    private final boolean allowRequestTarget;

    public WebhookIngressController(TenantSecretCacheService secretCacheService,
                                    RateLimitingService rateLimitingService,
                                    WebhookProducerService producerService,
                                    MetricsService metricsService,
                                    OutboundTargetValidator targetValidator,
                                    ObjectMapper objectMapper,
                                    @Value("${hookshield.dispatch.default-target:}") String defaultTarget,
                                    @Value("${hookshield.ingest.max-payload-bytes:1048576}") int maxPayloadBytes,
                                    @Value("${hookshield.ingest.signature-tolerance-seconds:300}") long signatureToleranceSeconds,
                                    @Value("${hookshield.ingest.allow-request-target:false}") boolean allowRequestTarget) {
        this.secretCacheService = secretCacheService;
        this.rateLimitingService = rateLimitingService;
        this.producerService = producerService;
        this.metricsService = metricsService;
        this.targetValidator = targetValidator;
        this.objectMapper = objectMapper;
        this.defaultTarget = defaultTarget;
        this.maxPayloadBytes = maxPayloadBytes;
        this.signatureToleranceSeconds = signatureToleranceSeconds;
        this.allowRequestTarget = allowRequestTarget;
    }

    @PostMapping(
        value = "/ingest/{tenantId}/{provider}",
        consumes = MediaType.ALL_VALUE,
        produces = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<?> ingestWebhook(
            @PathVariable UUID tenantId,
            @PathVariable String provider,
            @RequestBody(required = false) String rawPayload,
            @RequestParam(required = false) String targetEndpoint,
            HttpServletRequest request) {

        long startTime = System.nanoTime();

        // 1. Tenant provider configuration
        Optional<TenantSecretCacheService.CachedProviderConfig> configOpt =
            secretCacheService.getConfig(tenantId, provider);
        if (configOpt.isEmpty()) {
            log.warn("Ingestion rejected: No active configuration for tenant {} and provider {}", tenantId, provider);
            return error(HttpStatus.UNAUTHORIZED, "Tenant or provider configuration not found or inactive");
        }
        TenantSecretCacheService.CachedProviderConfig config = configOpt.get();

        // 2. Signature first: only the configured header for this provider is accepted.
        String payloadContent = rawPayload != null ? rawPayload : "";
        if (payloadContent.length() > maxPayloadBytes) {
            return error(HttpStatus.PAYLOAD_TOO_LARGE, "Payload exceeds " + maxPayloadBytes + " bytes");
        }
        String signatureHeaderValue = request.getHeader(config.headerSignatureKey());
        boolean validSignature = HmacSignatureVerifier.verify(
            payloadContent, config.hmacSecret(), signatureHeaderValue,
            System.currentTimeMillis() / 1000, signatureToleranceSeconds);
        if (!validSignature) {
            log.warn("HMAC verification failed for tenant {} and provider {} (header {} {})",
                tenantId, provider, config.headerSignatureKey(), signatureHeaderValue == null ? "missing" : "present");
            return error(HttpStatus.UNAUTHORIZED, "Invalid cryptographic signature");
        }

        // 3. Rate limit (authenticated traffic only)
        if (!rateLimitingService.tryAcquire(tenantId, config.rateLimitPerSecond(), config.burstCapacity())) {
            log.warn("Tenant {} exceeded configured rate limit ({} req/s, burst {})",
                tenantId, config.rateLimitPerSecond(), config.burstCapacity());
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                .header(HttpHeaders.RETRY_AFTER, "1")
                .body(Map.of("error", "Rate limit quota exceeded for tenant"));
        }

        // 4a. Body must be JSON (stored as jsonb; a non-JSON body would fail downstream forever)
        if (payloadContent.isBlank()) {
            return error(HttpStatus.BAD_REQUEST, "Empty payload");
        }
        JsonNode body;
        try {
            body = objectMapper.readTree(payloadContent);
        } catch (Exception e) {
            return error(HttpStatus.BAD_REQUEST, "Payload must be valid JSON");
        }

        // 4b. Target endpoint + SSRF guard
        String resolvedTargetEndpoint = resolveTarget(config, tenantId, provider, targetEndpoint,
            request.getHeader("X-HookShield-Target-Endpoint"));
        Optional<String> targetProblem = targetValidator.check(resolvedTargetEndpoint);
        if (targetProblem.isPresent()) {
            log.warn("Rejected target endpoint for tenant {}: {}", tenantId, targetProblem.get());
            return error(HttpStatus.BAD_REQUEST, "Invalid target endpoint: " + targetProblem.get());
        }

        // Dedupe key: the provider's own event id, so its retries of one event are recognised.
        String externalEventId = ProviderEventIds.resolve(provider, request::getHeader, body, payloadContent);
        if (externalEventId.length() > 150) {
            return error(HttpStatus.BAD_REQUEST, "Event ID longer than 150 characters");
        }

        Map<String, String> forwardedHeaders = new HashMap<>();
        Enumeration<String> headerNames = request.getHeaderNames();
        if (headerNames != null) {
            while (headerNames.hasMoreElements()) {
                String header = headerNames.nextElement();
                if (!NON_FORWARDED_HEADERS.contains(header.toLowerCase(Locale.ROOT))) {
                    forwardedHeaders.put(header, request.getHeader(header));
                }
            }
        }

        UUID deliveryId = UUID.randomUUID();
        WebhookIngestPayload ingestPayload = new WebhookIngestPayload(
            deliveryId, tenantId, provider, externalEventId, payloadContent,
            resolvedTargetEndpoint, forwardedHeaders, 0, Instant.now());

        // 5. Durable fast-ack: wait for the broker (acks=all) before answering 202. A 202 must mean
        //    "stored"; if Kafka cannot confirm, the provider gets 503 and retries on its side.
        try {
            producerService.await(producerService.sendInboundRaw(ingestPayload, false), "ingest of " + deliveryId);
        } catch (WebhookProducerService.PublishFailedException e) {
            log.error("Ingest of {} not confirmed by Kafka: {}", deliveryId, e.getMessage());
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "5")
                .body(Map.of("error", "Temporarily unable to accept webhooks; retry later"));
        }

        metricsService.incrementIngested(tenantId.toString(), provider);
        long elapsedNanos = System.nanoTime() - startTime;
        metricsService.recordIngestLatency(elapsedNanos);
        long latencyMillis = elapsedNanos / 1_000_000;
        return ResponseEntity.status(HttpStatus.ACCEPTED)
            .header("X-HookShield-Delivery-ID", deliveryId.toString())
            .header("X-Ingestion-Latency-Ms", String.valueOf(latencyMillis))
            .body(WebhookIngestResponse.accepted(deliveryId));
    }

    /**
     * The integration's configured target always wins. The provider signature covers the body, not
     * the URL or headers, so a target named in the request could be changed by anyone replaying a
     * captured request; it is only honoured when nothing is configured and
     * hookshield.ingest.allow-request-target is on (dev/simulation; off in prod).
     */
    private String resolveTarget(TenantSecretCacheService.CachedProviderConfig config, UUID tenantId,
                                 String provider, String queryTarget, String headerTarget) {
        String requested = !isBlank(queryTarget) ? queryTarget : headerTarget;
        if (!isBlank(config.targetEndpoint())) {
            if (!isBlank(requested) && !requested.equals(config.targetEndpoint())) {
                log.warn("Ignoring request-supplied target for tenant {} provider {}: integration has a configured target",
                    tenantId, provider);
            }
            return config.targetEndpoint();
        }
        if (!isBlank(requested)) {
            if (allowRequestTarget) {
                return requested;
            }
            log.warn("Ignoring request-supplied target for tenant {} provider {}: request targets are disabled",
                tenantId, provider);
        }
        return defaultTarget;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static ResponseEntity<Map<String, String>> error(HttpStatus status, String message) {
        return ResponseEntity.status(status).body(Map.of("error", message));
    }
}
