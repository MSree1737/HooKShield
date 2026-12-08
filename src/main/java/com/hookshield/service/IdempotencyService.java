package com.hookshield.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.UUID;

/**
 * Deduplication fast path backed by Redis.
 *
 * <p>Redis is a cache here, not the source of truth. The unique constraint on
 * {@code webhook_deliveries.idempotency_hash} decides whether an event is a duplicate
 * (see {@link DeliveryLedgerService}). Redis only lets the inbound consumer skip a DB
 * round trip for events it has already fully processed, so a Redis outage or eviction
 * costs a few extra queries, never a duplicate dispatch.
 */
@Service
public class IdempotencyService {

    private static final Logger log = LoggerFactory.getLogger(IdempotencyService.class);
    private static final String IDEMPOTENCY_KEY_PREFIX = "idempotency:";
    private static final String PROCESSED = "PROCESSED";
    private static final Duration TTL_24_HOURS = Duration.ofDays(1);
    private static final HexFormat HEX_FORMAT = HexFormat.of();

    private final StringRedisTemplate stringRedisTemplate;

    public IdempotencyService(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
    }

    /**
     * Deterministic SHA-256 over tenantId, provider, raw payload and external event ID.
     */
    public String computeHash(UUID tenantId, String provider, String rawPayload, String externalEventId) {
        String compositeKey = tenantId.toString() + ":" +
            provider.toUpperCase() + ":" +
            (rawPayload != null ? rawPayload : "") + ":" +
            (externalEventId != null ? externalEventId : "");

        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashBytes = digest.digest(compositeKey.getBytes(StandardCharsets.UTF_8));
            return HEX_FORMAT.formatHex(hashBytes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm missing", e);
        }
    }

    /**
     * @return true only if Redis positively knows this hash was already forwarded to dispatch.
     *         Any Redis error returns false, which sends the caller to the authoritative DB check.
     */
    public boolean isKnownProcessed(String hash) {
        try {
            return PROCESSED.equals(stringRedisTemplate.opsForValue().get(IDEMPOTENCY_KEY_PREFIX + hash));
        } catch (Exception e) {
            log.warn("Redis dedupe lookup failed for {} ({}); falling back to the database check", hash, e.getMessage());
            return false;
        }
    }

    /** Records that the event has been persisted and forwarded to the dispatch queue. Best effort. */
    public void markProcessed(String hash) {
        try {
            stringRedisTemplate.opsForValue().set(IDEMPOTENCY_KEY_PREFIX + hash, PROCESSED, TTL_24_HOURS);
        } catch (Exception e) {
            log.warn("Failed to cache PROCESSED for hash {}: {}", hash, e.getMessage());
        }
    }

    /** Clears the cached marker (used by replay so the replayed event is not short-circuited). */
    public void releaseLock(String hash) {
        try {
            stringRedisTemplate.delete(IDEMPOTENCY_KEY_PREFIX + hash);
        } catch (Exception e) {
            log.warn("Failed to delete idempotency key for hash {}: {}", hash, e.getMessage());
        }
    }
}
