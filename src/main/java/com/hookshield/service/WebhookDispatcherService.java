package com.hookshield.service;

import com.hookshield.config.KafkaConfig;
import com.hookshield.domain.enums.DeliveryStatus;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.repository.WebhookDeliveryRepository;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestClient;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Dispatcher executing outbound HTTP calls to subscriber endpoints using Spring RestClient
 * on Java 21 Virtual Threads, integrated with Resilience4j circuit breakers and non-blocking retry pipelines.
 */
@Service
public class WebhookDispatcherService {

    private static final Logger log = LoggerFactory.getLogger(WebhookDispatcherService.class);

    private final RestClient restClient;
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final WebhookProducerService producerService;
    private final WebhookDeliveryRepository deliveryRepository;
    private final MetricsService metricsService;
    private final OutboundTargetValidator targetValidator;
    private final TenantSecretCacheService providerConfigs;
    private final TransactionTemplate transactionTemplate;
    private final List<Duration> retryDelays;

    private static final String[] RETRY_TOPICS = {
        KafkaConfig.TOPIC_RETRY_1M, KafkaConfig.TOPIC_RETRY_5M, KafkaConfig.TOPIC_RETRY_15M
    };

    public WebhookDispatcherService(RestClient subscriberRestClient,
                                    CircuitBreakerRegistry circuitBreakerRegistry,
                                    WebhookProducerService producerService,
                                    WebhookDeliveryRepository deliveryRepository,
                                    MetricsService metricsService,
                                    OutboundTargetValidator targetValidator,
                                    TenantSecretCacheService providerConfigs,
                                    PlatformTransactionManager transactionManager,
                                    @Value("${hookshield.retry.delays:1m,5m,15m}") List<Duration> retryDelays) {
        if (retryDelays.size() != RETRY_TOPICS.length) {
            throw new IllegalArgumentException("hookshield.retry.delays must have exactly "
                + RETRY_TOPICS.length + " entries (one per retry tier), got " + retryDelays);
        }
        this.retryDelays = List.copyOf(retryDelays);
        this.restClient = subscriberRestClient;
        this.circuitBreakerRegistry = circuitBreakerRegistry;
        this.producerService = producerService;
        this.deliveryRepository = deliveryRepository;
        this.metricsService = metricsService;
        this.targetValidator = targetValidator;
        this.providerConfigs = providerConfigs;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    /**
     * Dispatches the webhook payload to the subscriber endpoint with circuit breaker evaluation.
     */
    public void dispatch(WebhookIngestPayload payload) {
        // Kafka is at-least-once: a redelivered record whose dispatch already succeeded is skipped,
        // so a crash/rebalance after delivery does not send the webhook to the subscriber twice.
        if (deliveryRepository.findStatusById(payload.deliveryId())
                .map(DeliveryStatus.DISPATCHED::equals).orElse(false)) {
            log.debug("Delivery {} already DISPATCHED; skipping redelivered record", payload.deliveryId());
            return;
        }

        String targetEndpoint = payload.targetEndpoint();

        // Re-check at send time: DNS may now point the host at an internal address.
        var targetProblem = targetValidator.check(targetEndpoint);
        if (targetProblem.isPresent()) {
            log.warn("Blocked dispatch of {}: {}", payload.deliveryId(), targetProblem.get());
            handleDispatchFailure(payload, "Blocked target endpoint: " + targetProblem.get(), 400);
            return;
        }

        String host = extractHost(targetEndpoint);
        CircuitBreaker circuitBreaker = circuitBreakerRegistry.circuitBreaker(host);

        // Circuit Breaker Fast-Fail Divert: if OPEN, divert directly to retry topic without network call
        if (CircuitBreaker.State.OPEN.equals(circuitBreaker.getState()) ||
            CircuitBreaker.State.FORCED_OPEN.equals(circuitBreaker.getState())) {
            log.warn("Circuit breaker for host {} is OPEN. Diverting webhook {} directly to retry pipeline.",
                host, payload.deliveryId());
            handleDispatchFailure(payload, "Circuit Breaker OPEN for host: " + host, 503);
            return;
        }

        // Looked up outside the circuit breaker: a config/DB failure is ours, not the subscriber's,
        // and propagates so the record is redelivered.
        String signingSecret = providerConfigs.getConfig(payload.tenantId(), payload.provider())
            .map(TenantSecretCacheService.CachedProviderConfig::outboundSigningSecret)
            .orElse(null);

        Timer.Sample timerSample = metricsService.startDispatchTimer();

        try {
            circuitBreaker.executeRunnable(() -> executeOutboundCall(restClient, targetEndpoint, payload, signingSecret));
        } catch (CallNotPermittedException e) {
            metricsService.stopDispatchTimer(timerSample);
            log.warn("Call not permitted by circuit breaker for host {}: {}", host, e.getMessage());
            handleDispatchFailure(payload, "Circuit breaker tripped open: " + e.getMessage(), 503);
            return;
        } catch (HttpServerErrorException e) {
            metricsService.stopDispatchTimer(timerSample);
            log.warn("Downstream subscriber {} returned server error {}: {}",
                targetEndpoint, e.getStatusCode(), e.getMessage());
            handleDispatchFailure(payload, e.getMessage(), e.getStatusCode().value());
            return;
        } catch (HttpClientErrorException e) {
            metricsService.stopDispatchTimer(timerSample);
            log.warn("Downstream subscriber {} returned client error {}: {}",
                targetEndpoint, e.getStatusCode(), e.getMessage());
            handleDispatchFailure(payload, e.getMessage(), e.getStatusCode().value());
            return;
        } catch (Exception e) {
            metricsService.stopDispatchTimer(timerSample);
            log.warn("Outbound dispatch failed for delivery {}: {} ({})", payload.deliveryId(), e.getMessage(), e.getClass().getName());
            handleDispatchFailure(payload, e.getMessage(), 500);
            return;
        }

        // Delivered. Kept outside the try so a DB error here is not mistaken for a subscriber failure;
        // it propagates and the record is redelivered (subscribers dedupe on X-HookShield-Delivery-ID).
        metricsService.stopDispatchTimer(timerSample);
        markDeliverySuccess(payload);
    }

    private void executeOutboundCall(RestClient restClient, String endpoint, WebhookIngestPayload payload,
                                     String signingSecret) {
        String body = payload.rawPayload() != null ? payload.rawPayload() : "{}";
        restClient.post()
            .uri(endpoint)
            .contentType(MediaType.APPLICATION_JSON)
            .headers(httpHeaders -> {
                if (payload.headers() != null) {
                    for (Map.Entry<String, String> entry : payload.headers().entrySet()) {
                        // Avoid overriding host / content-length headers
                        if (!HttpHeaders.HOST.equalsIgnoreCase(entry.getKey()) &&
                            !HttpHeaders.CONTENT_LENGTH.equalsIgnoreCase(entry.getKey())) {
                            httpHeaders.add(entry.getKey(), entry.getValue());
                        }
                    }
                }
                String deliveryId = payload.deliveryId().toString();
                httpHeaders.set("X-HookShield-Delivery-ID", deliveryId);
                if (signingSecret != null) {
                    // Signed per attempt: the timestamp is this attempt's, the id is stable across retries.
                    long timestamp = Instant.now().getEpochSecond();
                    httpHeaders.set(OutboundSigner.HEADER_ID, deliveryId);
                    httpHeaders.set(OutboundSigner.HEADER_TIMESTAMP, String.valueOf(timestamp));
                    httpHeaders.set(OutboundSigner.HEADER_SIGNATURE,
                        OutboundSigner.sign(signingSecret, deliveryId, timestamp, body));
                }
            })
            .body(body)
            .retrieve()
            .toBodilessEntity();
    }

    public void markDeliverySuccess(WebhookIngestPayload payload) {
        transactionTemplate.executeWithoutResult(status ->
            deliveryRepository.updateStatus(payload.deliveryId(), DeliveryStatus.DISPATCHED)
        );
        log.info("Successfully delivered webhook {} to {}", payload.deliveryId(), payload.targetEndpoint());
    }

    /**
     * 4xx responses that will not change on retry (bad request, auth, not found, gone,
     * unprocessable...) skip the retry tiers. 408 Request Timeout, 425 Too Early and
     * 429 Too Many Requests are transient and are retried.
     */
    static boolean isRetryable(int statusCode) {
        if (statusCode >= 400 && statusCode < 500) {
            return statusCode == 408 || statusCode == 425 || statusCode == 429;
        }
        return true;
    }

    /**
     * Non-blocking multi-tier retry routing (delays from hookshield.retry.delays, default 1m,5m,15m):
     * Attempt 0 -> webhook-retry-1m, 1 -> webhook-retry-5m, 2 -> webhook-retry-15m, >= 3 -> DLQ.
     * Each send is confirmed by the broker before returning, so the caller can safely ack its input.
     */
    public void handleDispatchFailure(WebhookIngestPayload payload, String errorMessage, int statusCode) {
        int currentAttempt = payload.retryCount();

        if (currentAttempt < RETRY_TOPICS.length && isRetryable(statusCode)) {
            int nextAttempt = currentAttempt + 1;
            String topic = RETRY_TOPICS[currentAttempt];
            long nextScheduled = Instant.now().toEpochMilli() + retryDelays.get(currentAttempt).toMillis();
            transactionTemplate.executeWithoutResult(status ->
                deliveryRepository.updateStatusAndRetryCount(payload.deliveryId(), DeliveryStatus.RETRYING, nextAttempt)
            );
            producerService.await(
                producerService.sendRetry(topic, payload.withRetryCount(nextAttempt), nextScheduled),
                "retry of " + payload.deliveryId());
            log.info("Routed delivery {} to {} (attempt {}) after HTTP {}",
                payload.deliveryId(), topic, nextAttempt, statusCode);
        } else {
            transactionTemplate.executeWithoutResult(status ->
                deliveryRepository.updateStatus(payload.deliveryId(), DeliveryStatus.DEAD_LETTER)
            );
            producerService.await(producerService.sendDlq(payload, errorMessage, statusCode),
                "DLQ routing of " + payload.deliveryId());
            log.warn("Delivery {} routed to DLQ after attempt {} (HTTP {}, retryable={})",
                payload.deliveryId(), currentAttempt, statusCode, isRetryable(statusCode));
        }
    }

    public static String extractHost(String endpoint) {
        try {
            URI uri = URI.create(endpoint);
            String host = uri.getHost();
            return host != null ? host : "unknown-host";
        } catch (Exception e) {
            return "unknown-host";
        }
    }
}
