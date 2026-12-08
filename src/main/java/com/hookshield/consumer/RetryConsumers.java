package com.hookshield.consumer;

import com.hookshield.config.KafkaConfig;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.service.WebhookDispatcherService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Durable delayed retries.
 *
 * <p>Each tier topic holds records whose {@code X-Retry-Next-Epoch-Ms} header says when they are
 * due. If the head record is not due yet, the listener calls {@code ack.nack(delay)}: the container
 * seeks back to that record and pauses the partitions for the delay while still polling (so no
 * rebalance). The record stays in Kafka with its offset uncommitted, so a restart or deploy simply
 * resumes the wait. (Previously the record was acked and the wait lived in an in-memory scheduler,
 * so any restart lost every pending retry.)
 *
 * <p>Every record in one tier has the same delay, so records in a partition become due in order
 * and waiting on the head never delays a record that is already due. Each tier has its own
 * listener container so a paused 15m tier never blocks the 1m tier.
 */
@Component
public class RetryConsumers {

    private static final Logger log = LoggerFactory.getLogger(RetryConsumers.class);

    private final WebhookDispatcherService dispatcherService;
    private final Duration maxPause;

    public RetryConsumers(WebhookDispatcherService dispatcherService,
                          @Value("${hookshield.retry.max-pause:30s}") Duration maxPause) {
        this.dispatcherService = dispatcherService;
        this.maxPause = maxPause;
    }

    @KafkaListener(id = "retry-1m", topics = KafkaConfig.TOPIC_RETRY_1M,
        groupId = KafkaConfig.CONSUMER_GROUP_RETRY, containerFactory = KafkaConfig.RECORD_FACTORY)
    public void retry1m(@Payload WebhookIngestPayload payload,
                        @Header(name = "X-Retry-Next-Epoch-Ms", required = false) byte[] nextEpochBytes,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        Acknowledgment ack) {
        processRetry(payload, nextEpochBytes, topic, ack);
    }

    @KafkaListener(id = "retry-5m", topics = KafkaConfig.TOPIC_RETRY_5M,
        groupId = KafkaConfig.CONSUMER_GROUP_RETRY, containerFactory = KafkaConfig.RECORD_FACTORY)
    public void retry5m(@Payload WebhookIngestPayload payload,
                        @Header(name = "X-Retry-Next-Epoch-Ms", required = false) byte[] nextEpochBytes,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        Acknowledgment ack) {
        processRetry(payload, nextEpochBytes, topic, ack);
    }

    @KafkaListener(id = "retry-15m", topics = KafkaConfig.TOPIC_RETRY_15M,
        groupId = KafkaConfig.CONSUMER_GROUP_RETRY, containerFactory = KafkaConfig.RECORD_FACTORY)
    public void retry15m(@Payload WebhookIngestPayload payload,
                         @Header(name = "X-Retry-Next-Epoch-Ms", required = false) byte[] nextEpochBytes,
                         @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                         Acknowledgment ack) {
        processRetry(payload, nextEpochBytes, topic, ack);
    }

    void processRetry(WebhookIngestPayload payload, byte[] nextEpochBytes, String topic, Acknowledgment ack) {
        long remainingMs = remainingMs(nextEpochBytes, System.currentTimeMillis());
        if (remainingMs > 0) {
            Duration pause = Duration.ofMillis(Math.min(remainingMs, maxPause.toMillis()));
            log.debug("Delivery {} on {} not due for {} ms; pausing partition for {}",
                payload.deliveryId(), topic, remainingMs, pause);
            ack.nack(pause);
            return;
        }
        log.info("Executing retry attempt {} for delivery {} from {}", payload.retryCount(), payload.deliveryId(), topic);
        // Exceptions propagate to the container error handler (back-off, then parking lot).
        dispatcherService.dispatch(payload);
        ack.acknowledge();
    }

    static long remainingMs(byte[] nextEpochBytes, long nowMs) {
        if (nextEpochBytes == null) {
            return 0;
        }
        try {
            return Long.parseLong(new String(nextEpochBytes, StandardCharsets.UTF_8)) - nowMs;
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
