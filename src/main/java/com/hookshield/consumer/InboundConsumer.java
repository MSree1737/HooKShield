package com.hookshield.consumer;

import com.hookshield.config.KafkaConfig;
import com.hookshield.domain.entity.Tenant;
import com.hookshield.domain.enums.DeliveryStatus;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.repository.TenantRepository;
import com.hookshield.service.DeliveryLedgerService;
import com.hookshield.service.IdempotencyService;
import com.hookshield.service.MetricsService;
import com.hookshield.service.WebhookProducerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Tier 2: deduplicate, persist the audit row, forward to the dispatch queue.
 *
 * <p>Delivery semantics: the input record is acknowledged only after the dispatch record is
 * confirmed by the broker. Any exception propagates to the container's error handler, which
 * retries with back-off and finally parks the record; nothing is dropped. Redeliveries are
 * safe because the ledger recognises the same deliveryId.
 */
@Component
public class InboundConsumer {

    private static final Logger log = LoggerFactory.getLogger(InboundConsumer.class);

    private final IdempotencyService idempotencyService;
    private final DeliveryLedgerService ledgerService;
    private final TenantRepository tenantRepository;
    private final WebhookProducerService producerService;
    private final MetricsService metricsService;

    public InboundConsumer(IdempotencyService idempotencyService,
                           DeliveryLedgerService ledgerService,
                           TenantRepository tenantRepository,
                           WebhookProducerService producerService,
                           MetricsService metricsService) {
        this.idempotencyService = idempotencyService;
        this.ledgerService = ledgerService;
        this.tenantRepository = tenantRepository;
        this.producerService = producerService;
        this.metricsService = metricsService;
    }

    @KafkaListener(
        topics = KafkaConfig.TOPIC_INBOUND_RAW,
        groupId = KafkaConfig.CONSUMER_GROUP_INBOUND,
        containerFactory = KafkaConfig.RECORD_FACTORY
    )
    public void processInbound(@Payload WebhookIngestPayload payload,
                               @Header(name = "X-HookShield-Replay", required = false) byte[] replayHeader,
                               Acknowledgment ack) {
        boolean isReplay = replayHeader != null && "true".equals(new String(replayHeader, StandardCharsets.UTF_8));
        String hash = idempotencyService.computeHash(
            payload.tenantId(), payload.provider(), payload.rawPayload(), payload.externalEventId());

        // 1. Fast path: Redis knows this event was already forwarded.
        if (!isReplay && idempotencyService.isKnownProcessed(hash)) {
            metricsService.incrementDeduplicated();
            log.info("Duplicate webhook dropped (cache) deliveryId={} hash={}", payload.deliveryId(), hash);
            ack.acknowledge();
            return;
        }

        // 2. Tenant may have been deleted after ingress accepted the request: permanent, not retryable.
        Tenant tenant = tenantRepository.findById(payload.tenantId()).orElse(null);
        if (tenant == null) {
            log.error("Dropping delivery {}: tenant {} no longer exists", payload.deliveryId(), payload.tenantId());
            ack.acknowledge();
            return;
        }

        // 3. Authoritative dedupe via the UNIQUE(idempotency_hash) constraint.
        DeliveryLedgerService.Result result = ledgerService.recordReceived(payload, tenant, hash);
        switch (result.outcome()) {
            case DUPLICATE -> {
                metricsService.incrementDeduplicated();
                idempotencyService.markProcessed(hash);
                log.info("Duplicate webhook dropped (db) deliveryId={} hash={}", payload.deliveryId(), hash);
                ack.acknowledge();
                return;
            }
            case SAME_DELIVERY -> {
                if (!isReplay && result.currentStatus() == DeliveryStatus.DISPATCHED) {
                    // Redelivery of a record whose dispatch already succeeded.
                    idempotencyService.markProcessed(hash);
                    ack.acknowledge();
                    return;
                }
                // Redelivery before dispatch was forwarded, or an operator/auto replay: forward again.
            }
            case NEW -> { /* forward below */ }
        }

        // 4. Forward and wait for the broker before acknowledging the input.
        producerService.await(producerService.sendDispatchQueue(payload), "dispatch of " + payload.deliveryId());
        idempotencyService.markProcessed(hash);
        ack.acknowledge();
        log.debug("Persisted delivery {} ({}) and forwarded to dispatch queue", payload.deliveryId(), result.outcome());
    }
}
