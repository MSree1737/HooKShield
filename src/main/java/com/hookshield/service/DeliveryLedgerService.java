package com.hookshield.service;

import com.hookshield.domain.entity.Tenant;
import com.hookshield.domain.entity.WebhookDelivery;
import com.hookshield.domain.enums.DeliveryStatus;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.repository.WebhookDeliveryRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Optional;

/**
 * Authoritative deduplication: one row per idempotency hash in {@code webhook_deliveries},
 * enforced by a UNIQUE constraint, so it holds across consumer threads, app instances and
 * Redis outages.
 */
@Service
public class DeliveryLedgerService {

    public enum Outcome {
        /** First time this event was seen: a new row was inserted. */
        NEW,
        /** This exact delivery (same deliveryId) already has a row: a Kafka redelivery or a replay. */
        SAME_DELIVERY,
        /** A different delivery with the same content/event ID already exists: a real duplicate. */
        DUPLICATE
    }

    public record Result(Outcome outcome, DeliveryStatus currentStatus) {}

    private final WebhookDeliveryRepository deliveryRepository;
    private final TransactionTemplate tx;

    public DeliveryLedgerService(WebhookDeliveryRepository deliveryRepository,
                                 PlatformTransactionManager transactionManager) {
        this.deliveryRepository = deliveryRepository;
        this.tx = new TransactionTemplate(transactionManager);
    }

    public Result recordReceived(WebhookIngestPayload payload, Tenant tenant, String hash) {
        Optional<WebhookDelivery> existing = deliveryRepository.findById(payload.deliveryId());
        if (existing.isPresent()) {
            return new Result(Outcome.SAME_DELIVERY, existing.get().getStatus());
        }
        try {
            tx.executeWithoutResult(status -> {
                WebhookDelivery d = new WebhookDelivery(
                    tenant,
                    payload.provider(),
                    payload.externalEventId(),
                    hash,
                    payload.rawPayload() != null && !payload.rawPayload().isBlank() ? payload.rawPayload() : "{}",
                    payload.targetEndpoint() != null ? payload.targetEndpoint() : ""
                );
                d.setId(payload.deliveryId());
                deliveryRepository.saveAndFlush(d);
            });
            return new Result(Outcome.NEW, DeliveryStatus.RECEIVED);
        } catch (DataIntegrityViolationException e) {
            // Either the hash is taken by another delivery (duplicate), or a concurrent redelivery
            // of this same deliveryId inserted first. Distinguish by re-reading.
            Optional<WebhookDelivery> byId = deliveryRepository.findById(payload.deliveryId());
            if (byId.isPresent()) {
                return new Result(Outcome.SAME_DELIVERY, byId.get().getStatus());
            }
            if (deliveryRepository.findByIdempotencyHash(hash).isPresent()) {
                return new Result(Outcome.DUPLICATE, null);
            }
            throw e;
        }
    }
}
