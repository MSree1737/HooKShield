package com.hookshield.service;

import com.hookshield.domain.entity.Tenant;
import com.hookshield.domain.entity.WebhookDelivery;
import com.hookshield.domain.enums.DeliveryStatus;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.repository.WebhookDeliveryRepository;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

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

    /** One inbound record for {@link #recordReceivedBatch}: the payload and its idempotency hash. */
    public record Entry(WebhookIngestPayload payload, String hash) {}

    private final WebhookDeliveryRepository deliveryRepository;
    private final TransactionTemplate tx;
    private final JdbcTemplate jdbc;

    public DeliveryLedgerService(WebhookDeliveryRepository deliveryRepository,
                                 PlatformTransactionManager transactionManager,
                                 JdbcTemplate jdbc) {
        this.deliveryRepository = deliveryRepository;
        this.tx = new TransactionTemplate(transactionManager);
        this.jdbc = jdbc;
    }

    /**
     * Batch form of {@link #recordReceived}, same outcomes, a fixed number of round trips per
     * batch instead of three per record: one SELECT for redeliveries, one multi-row
     * {@code INSERT ... ON CONFLICT DO NOTHING RETURNING id} (one commit), and one SELECT to
     * classify any conflicts. The UNIQUE constraint stays the authority on duplicates.
     *
     * <p>Tenants must already be known to exist. Results are in input order. A record whose
     * deliveryId already appeared earlier in the same batch is reported as {@code DUPLICATE},
     * so the caller forwards it once.
     */
    public List<Result> recordReceivedBatch(List<Entry> entries) {
        Result[] results = new Result[entries.size()];
        if (entries.isEmpty()) {
            return List.of();
        }

        // 1. Redeliveries and replays: rows that already exist under this deliveryId.
        List<UUID> ids = entries.stream().map(e -> e.payload().deliveryId()).distinct().toList();
        Map<UUID, DeliveryStatus> existing = statusesById(ids);

        // 2. Candidates for insertion, deduplicated inside the batch (first occurrence wins).
        List<Integer> candidates = new ArrayList<>();
        Set<UUID> seenIds = new HashSet<>();
        Set<String> seenHashes = new HashSet<>();
        for (int i = 0; i < entries.size(); i++) {
            Entry e = entries.get(i);
            UUID id = e.payload().deliveryId();
            if (!seenIds.add(id)) {
                results[i] = new Result(Outcome.DUPLICATE, null);
            } else if (existing.containsKey(id)) {
                results[i] = new Result(Outcome.SAME_DELIVERY, existing.get(id));
            } else if (!seenHashes.add(e.hash())) {
                results[i] = new Result(Outcome.DUPLICATE, null);
            } else {
                candidates.add(i);
            }
        }

        // 3. One INSERT for all candidates; RETURNING says exactly which rows went in.
        Set<UUID> inserted = candidates.isEmpty() ? Set.of() : insertAll(entries, candidates);

        // 4. Rows that hit a constraint: a concurrent insert of this delivery, or a real duplicate.
        List<Integer> conflicts = new ArrayList<>();
        for (int i : candidates) {
            if (inserted.contains(entries.get(i).payload().deliveryId())) {
                results[i] = new Result(Outcome.NEW, DeliveryStatus.RECEIVED);
            } else {
                conflicts.add(i);
            }
        }
        if (!conflicts.isEmpty()) {
            List<UUID> conflictIds = conflicts.stream().map(i -> entries.get(i).payload().deliveryId()).toList();
            Map<UUID, DeliveryStatus> byId = statusesById(conflictIds);
            Set<String> takenHashes = existingHashes(conflicts.stream().map(i -> entries.get(i).hash()).toList());
            for (int i : conflicts) {
                Entry e = entries.get(i);
                if (byId.containsKey(e.payload().deliveryId())) {
                    results[i] = new Result(Outcome.SAME_DELIVERY, byId.get(e.payload().deliveryId()));
                } else if (takenHashes.contains(e.hash())) {
                    results[i] = new Result(Outcome.DUPLICATE, null);
                } else {
                    throw new IllegalStateException("Insert of delivery " + e.payload().deliveryId()
                        + " conflicted, but neither its id nor its hash exists");
                }
            }
        }
        return List.of(results);
    }

    private Map<UUID, DeliveryStatus> statusesById(List<UUID> ids) {
        Map<UUID, DeliveryStatus> found = new HashMap<>();
        jdbc.query(con -> {
            PreparedStatement ps = con.prepareStatement("SELECT id, status FROM webhook_deliveries WHERE id = ANY (?)");
            ps.setArray(1, con.createArrayOf("uuid", ids.toArray()));
            return ps;
        }, rs -> {
            found.put(rs.getObject(1, UUID.class), DeliveryStatus.valueOf(rs.getString(2)));
        });
        return found;
    }

    private Set<String> existingHashes(List<String> hashes) {
        Set<String> found = new HashSet<>();
        jdbc.query(con -> {
            PreparedStatement ps = con.prepareStatement(
                "SELECT idempotency_hash FROM webhook_deliveries WHERE idempotency_hash = ANY (?)");
            ps.setArray(1, con.createArrayOf("varchar", hashes.toArray()));
            return ps;
        }, rs -> {
            found.add(rs.getString(1));
        });
        return found;
    }

    private Set<UUID> insertAll(List<Entry> entries, List<Integer> unordered) {
        // Hash order: concurrent batches take unique-index locks in the same order, so overlapping
        // batches wait for each other instead of deadlocking.
        List<Integer> candidates = new ArrayList<>(unordered);
        candidates.sort(java.util.Comparator.comparing(i -> entries.get(i).hash()));
        int n = candidates.size();
        Object[] ids = new Object[n];
        Object[] tenantIds = new Object[n];
        Object[] providers = new Object[n];
        Object[] eventIds = new Object[n];
        Object[] hashes = new Object[n];
        Object[] payloads = new Object[n];
        Object[] targets = new Object[n];
        for (int k = 0; k < n; k++) {
            WebhookIngestPayload p = entries.get(candidates.get(k)).payload();
            ids[k] = p.deliveryId();
            tenantIds[k] = p.tenantId();
            providers[k] = p.provider();
            eventIds[k] = p.externalEventId();
            hashes[k] = entries.get(candidates.get(k)).hash();
            payloads[k] = p.rawPayload() != null && !p.rawPayload().isBlank() ? p.rawPayload() : "{}";
            targets[k] = p.targetEndpoint() != null ? p.targetEndpoint() : "";
        }

        // ON CONFLICT without a target covers both the primary key and the UNIQUE hash.
        String sql = """
            INSERT INTO webhook_deliveries
                (id, tenant_id, provider, external_event_id, idempotency_hash, payload,
                 status, retry_count, target_endpoint, created_at, updated_at, version, auto_replay_count)
            SELECT t.id, t.tenant_id, t.provider, t.event_id, t.hash, t.payload::jsonb,
                   'RECEIVED', 0, t.target, now(), now(), 0, 0
            FROM unnest(?::uuid[], ?::uuid[], ?::varchar[], ?::varchar[], ?::varchar[], ?::text[], ?::varchar[])
                 AS t(id, tenant_id, provider, event_id, hash, payload, target)
            ON CONFLICT DO NOTHING
            RETURNING id
            """;
        Set<UUID> inserted = new HashSet<>();
        jdbc.query(con -> {
            PreparedStatement ps = con.prepareStatement(sql);
            ps.setArray(1, array(con, "uuid", ids));
            ps.setArray(2, array(con, "uuid", tenantIds));
            ps.setArray(3, array(con, "varchar", providers));
            ps.setArray(4, array(con, "varchar", eventIds));
            ps.setArray(5, array(con, "varchar", hashes));
            ps.setArray(6, array(con, "text", payloads));
            ps.setArray(7, array(con, "varchar", targets));
            return ps;
        }, rs -> {
            inserted.add(rs.getObject(1, UUID.class));
        });
        return inserted;
    }

    private static Array array(Connection con, String type, Object[] values) throws java.sql.SQLException {
        return con.createArrayOf(type, values);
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
