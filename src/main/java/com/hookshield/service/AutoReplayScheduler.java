package com.hookshield.service;

import com.hookshield.domain.record.ReplayResponse;
import com.hookshield.repository.WebhookDeliveryRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * Executes AI-approved auto-replays from the persisted schedule in webhook_deliveries.
 * Survives restarts, and FOR UPDATE SKIP LOCKED makes it safe with several app instances.
 */
@Component
@ConditionalOnProperty(name = "hookshield.ai.auto-replay-enabled", havingValue = "true", matchIfMissing = true)
public class AutoReplayScheduler {

    private static final Logger log = LoggerFactory.getLogger(AutoReplayScheduler.class);
    private static final int BATCH = 50;

    private final WebhookDeliveryRepository deliveryRepository;
    private final DlqReplayService replayService;

    public AutoReplayScheduler(WebhookDeliveryRepository deliveryRepository, DlqReplayService replayService) {
        this.deliveryRepository = deliveryRepository;
        this.replayService = replayService;
    }

    @Scheduled(fixedDelayString = "${hookshield.ai.auto-replay-poll-interval:PT30S}", initialDelayString = "PT30S")
    @Transactional
    public void replayDue() {
        List<UUID> claimed = deliveryRepository.claimDueAutoReplays(BATCH);
        if (claimed.isEmpty()) {
            return;
        }
        ReplayResponse response = replayService.replayDeliveries(null, null, claimed);
        Set<UUID> failed = new HashSet<>(claimed);
        failed.removeAll(response.replayedIds());
        // A failed republish keeps its slot: reschedule for the next poll instead of losing it.
        for (UUID id : failed) {
            deliveryRepository.findById(id).ifPresent(d -> {
                d.setNextAutoReplayAt(Instant.now().plusSeconds(60));
                d.setAutoReplayCount(Math.max(0, d.getAutoReplayCount() - 1));
                deliveryRepository.save(d);
            });
        }
        log.info("Auto-replay: claimed {}, replayed {}, rescheduled {}", claimed.size(), response.replayedCount(), failed.size());
    }
}
