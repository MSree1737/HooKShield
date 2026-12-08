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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Tier 2: deduplicate, persist the audit row, forward to the dispatch queue.
 *
 * <p>Consumes in batches (up to {@code max.poll.records}). The fast path costs a fixed number of
 * round trips per batch: one Redis MGET, one tenant query, the ledger's batch insert, every
 * dispatch record sent at once and awaited together, one pipelined Redis write. Previously each
 * webhook paid three database round trips, its own commit and a serial Kafka ack.
 *
 * <p>Delivery semantics are unchanged: the batch is acknowledged only after every dispatch
 * record is confirmed by the broker. If the fast path fails, the batch is processed again one
 * record at a time (every step is idempotent); a record that still fails is reported by index,
 * so the error handler commits the records before it and retries, then parks, only that one.
 */
@Component
public class InboundConsumer {

    private static final Logger log = LoggerFactory.getLogger(InboundConsumer.class);
    private static final LogAccessor LOG_ACCESSOR = new LogAccessor(InboundConsumer.class);
    private static final String REPLAY_HEADER = "X-HookShield-Replay";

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

    private record Item(WebhookIngestPayload payload, String hash, boolean replay) {}

    @KafkaListener(
        topics = KafkaConfig.TOPIC_INBOUND_RAW,
        groupId = KafkaConfig.CONSUMER_GROUP_INBOUND,
        containerFactory = KafkaConfig.BATCH_FACTORY
    )
    public void processInbound(List<ConsumerRecord<String, WebhookIngestPayload>> records, Acknowledgment ack) {
        boolean undeserializable = records.stream().anyMatch(r -> r.value() == null);
        if (!undeserializable) {
            try {
                processBatch(records);
                ack.acknowledge();
                return;
            } catch (RuntimeException e) {
                log.warn("Inbound batch of {} failed ({}); processing it one record at a time",
                    records.size(), e.toString());
            }
        }
        processOneByOne(records);
        ack.acknowledge();
    }

    private void processBatch(List<ConsumerRecord<String, WebhookIngestPayload>> records) {
        List<Item> items = new ArrayList<>(records.size());
        for (ConsumerRecord<String, WebhookIngestPayload> r : records) {
            WebhookIngestPayload p = r.value();
            items.add(new Item(p, hashOf(p), isReplay(r)));
        }

        // 1. Fast path: Redis knows these events were already forwarded.
        Set<String> known = idempotencyService.knownProcessed(
            items.stream().filter(i -> !i.replay()).map(Item::hash).toList());

        // 2. Tenants deleted after ingress accepted the request: permanent, not retryable.
        Set<UUID> tenantIds = new HashSet<>();
        items.forEach(i -> tenantIds.add(i.payload().tenantId()));
        Set<UUID> liveTenants = new HashSet<>();
        tenantRepository.findAllById(tenantIds).forEach(t -> liveTenants.add(t.getId()));

        List<Item> pending = new ArrayList<>();
        for (Item i : items) {
            if (!i.replay() && known.contains(i.hash())) {
                metricsService.incrementDeduplicated();
                log.info("Duplicate webhook dropped (cache) deliveryId={} hash={}", i.payload().deliveryId(), i.hash());
            } else if (!liveTenants.contains(i.payload().tenantId())) {
                log.error("Dropping delivery {}: tenant {} no longer exists", i.payload().deliveryId(), i.payload().tenantId());
            } else {
                pending.add(i);
            }
        }
        if (pending.isEmpty()) {
            return;
        }

        // 3. Authoritative dedupe via the UNIQUE(idempotency_hash) constraint, one INSERT for the batch.
        List<DeliveryLedgerService.Result> results = ledgerService.recordReceivedBatch(
            pending.stream().map(i -> new DeliveryLedgerService.Entry(i.payload(), i.hash())).toList());

        List<Item> forward = new ArrayList<>();
        List<String> markOnly = new ArrayList<>();
        for (int k = 0; k < pending.size(); k++) {
            Item i = pending.get(k);
            DeliveryLedgerService.Result result = results.get(k);
            switch (result.outcome()) {
                case DUPLICATE -> {
                    metricsService.incrementDeduplicated();
                    markOnly.add(i.hash());
                    log.info("Duplicate webhook dropped (db) deliveryId={} hash={}", i.payload().deliveryId(), i.hash());
                }
                case SAME_DELIVERY -> {
                    if (!i.replay() && result.currentStatus() == DeliveryStatus.DISPATCHED) {
                        markOnly.add(i.hash()); // redelivery of a record whose dispatch already succeeded
                    } else {
                        forward.add(i);         // redelivered before forwarding, or a replay
                    }
                }
                case NEW -> forward.add(i);
            }
        }

        // 4. Send every dispatch record, then wait for all broker acks before acknowledging the batch.
        List<CompletableFuture<?>> sends = new ArrayList<>(forward.size());
        for (Item i : forward) {
            sends.add(producerService.sendDispatchQueue(i.payload()));
        }
        producerService.await(CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)),
            "dispatch of " + forward.size() + " deliveries");

        List<String> processed = new ArrayList<>(markOnly);
        forward.forEach(i -> processed.add(i.hash()));
        idempotencyService.markProcessed(processed);
        log.debug("Inbound batch: {} records, {} forwarded to dispatch", records.size(), forward.size());
    }

    private void processOneByOne(List<ConsumerRecord<String, WebhookIngestPayload>> records) {
        for (int index = 0; index < records.size(); index++) {
            ConsumerRecord<String, WebhookIngestPayload> r = records.get(index);
            if (r.value() == null) {
                DeserializationException cause = SerializationUtils.getExceptionFromHeader(
                    r, SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, LOG_ACCESSOR);
                throw new BatchListenerFailedException("Undeserializable inbound record",
                    cause != null ? cause : new DeserializationException("Undeserializable inbound record", null, false, null),
                    index);
            }
            try {
                processOne(r.value(), isReplay(r));
            } catch (RuntimeException e) {
                throw new BatchListenerFailedException("Inbound record failed: " + e.getMessage(), e, index);
            }
        }
    }

    /** The original per-record pipeline, used when the batch path fails. */
    private void processOne(WebhookIngestPayload payload, boolean isReplay) {
        String hash = hashOf(payload);

        if (!isReplay && idempotencyService.isKnownProcessed(hash)) {
            metricsService.incrementDeduplicated();
            log.info("Duplicate webhook dropped (cache) deliveryId={} hash={}", payload.deliveryId(), hash);
            return;
        }

        Tenant tenant = tenantRepository.findById(payload.tenantId()).orElse(null);
        if (tenant == null) {
            log.error("Dropping delivery {}: tenant {} no longer exists", payload.deliveryId(), payload.tenantId());
            return;
        }

        DeliveryLedgerService.Result result = ledgerService.recordReceived(payload, tenant, hash);
        switch (result.outcome()) {
            case DUPLICATE -> {
                metricsService.incrementDeduplicated();
                idempotencyService.markProcessed(hash);
                log.info("Duplicate webhook dropped (db) deliveryId={} hash={}", payload.deliveryId(), hash);
                return;
            }
            case SAME_DELIVERY -> {
                if (!isReplay && result.currentStatus() == DeliveryStatus.DISPATCHED) {
                    idempotencyService.markProcessed(hash);
                    return;
                }
            }
            case NEW -> { /* forward below */ }
        }

        producerService.await(producerService.sendDispatchQueue(payload), "dispatch of " + payload.deliveryId());
        idempotencyService.markProcessed(hash);
    }

    private String hashOf(WebhookIngestPayload p) {
        return idempotencyService.computeHash(p.tenantId(), p.provider(), p.rawPayload(), p.externalEventId());
    }

    private static boolean isReplay(ConsumerRecord<?, ?> record) {
        Header h = record.headers().lastHeader(REPLAY_HEADER);
        return h != null && "true".equals(new String(h.value(), StandardCharsets.UTF_8));
    }
}
