package com.hookshield.consumer;

import com.hookshield.config.KafkaConfig;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.service.WebhookDispatcherService;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Dispatch consumer.
 *
 * <p>Consumes the dispatch queue in batches (up to max.poll.records). Records are grouped by
 * partition key ({@code tenant:provider:eventId}); groups run in parallel on virtual threads,
 * records inside a group run in order. One slow subscriber therefore no longer serialises the
 * whole partition, while per-entity ordering is preserved. The batch is acknowledged only when
 * every record has been delivered or routed to a retry tier / DLQ (with broker confirmation).
 */
@Component
public class DispatchConsumer {

    private static final Logger log = LoggerFactory.getLogger(DispatchConsumer.class);

    private final WebhookDispatcherService dispatcherService;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public DispatchConsumer(WebhookDispatcherService dispatcherService) {
        this.dispatcherService = dispatcherService;
    }

    @KafkaListener(
        topics = KafkaConfig.TOPIC_DISPATCH_QUEUE,
        groupId = KafkaConfig.CONSUMER_GROUP_DISPATCH,
        containerFactory = KafkaConfig.BATCH_FACTORY
    )
    public void processDispatchBatch(List<ConsumerRecord<String, WebhookIngestPayload>> records, Acknowledgment ack) {
        // Process everything up to the first undeserializable record, then hand that record to
        // the error handler (it is parked; the rest of the batch is redelivered).
        int firstBad = -1;
        for (int i = 0; i < records.size(); i++) {
            if (records.get(i).value() == null) {
                firstBad = i;
                break;
            }
        }
        List<ConsumerRecord<String, WebhookIngestPayload>> good =
            firstBad < 0 ? records : records.subList(0, firstBad);

        dispatchInParallel(good);

        if (firstBad >= 0) {
            ConsumerRecord<String, WebhookIngestPayload> bad = records.get(firstBad);
            DeserializationException cause = SerializationUtils.getExceptionFromHeader(
                bad, SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER, null);
            throw new BatchListenerFailedException("Undeserializable dispatch record",
                cause != null ? cause : new IllegalStateException("null value"), firstBad);
        }
        ack.acknowledge();
    }

    private void dispatchInParallel(List<ConsumerRecord<String, WebhookIngestPayload>> records) {
        if (records.isEmpty()) {
            return;
        }
        Map<String, List<WebhookIngestPayload>> byKey = new LinkedHashMap<>();
        for (ConsumerRecord<String, WebhookIngestPayload> r : records) {
            String key = r.key() != null ? r.key() : r.value().deliveryId().toString();
            byKey.computeIfAbsent(key, k -> new ArrayList<>()).add(r.value());
        }

        List<CompletableFuture<Void>> futures = new ArrayList<>(byKey.size());
        for (List<WebhookIngestPayload> group : byKey.values()) {
            futures.add(CompletableFuture.runAsync(() -> group.forEach(dispatcherService::dispatch), executor));
        }
        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        } catch (CompletionException e) {
            // Infrastructure failure (DB/Kafka). Rethrow so the whole batch is retried with back-off;
            // already-delivered records are skipped on redelivery by the DISPATCHED status check.
            Throwable cause = e.getCause() != null ? e.getCause() : e;
            log.error("Dispatch batch of {} records failed; batch will be retried: {}", records.size(), cause.getMessage());
            throw cause instanceof RuntimeException re ? re : new IllegalStateException(cause);
        }
    }

    @PreDestroy
    void shutdown() {
        executor.close();
    }
}
