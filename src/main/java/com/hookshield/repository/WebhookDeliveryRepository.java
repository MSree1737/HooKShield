package com.hookshield.repository;

import com.hookshield.domain.entity.WebhookDelivery;
import com.hookshield.domain.enums.DeliveryStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface WebhookDeliveryRepository extends JpaRepository<WebhookDelivery, UUID> {

    Optional<WebhookDelivery> findByIdempotencyHash(String idempotencyHash);

    @Query("SELECT d FROM WebhookDelivery d JOIN FETCH d.tenant WHERE d.id = :id")
    Optional<WebhookDelivery> findByIdWithTenant(@Param("id") UUID id);

    @Query(value = "SELECT d FROM WebhookDelivery d JOIN FETCH d.tenant",
           countQuery = "SELECT count(d) FROM WebhookDelivery d")
    Page<WebhookDelivery> findAllWithTenant(Pageable pageable);

    @Query(value = "SELECT d FROM WebhookDelivery d JOIN FETCH d.tenant WHERE d.status = :status",
           countQuery = "SELECT count(d) FROM WebhookDelivery d WHERE d.status = :status")
    Page<WebhookDelivery> findByStatusWithTenant(@Param("status") DeliveryStatus status, Pageable pageable);

    @Query(value = "SELECT d FROM WebhookDelivery d JOIN FETCH d.tenant WHERE d.tenant.id = :tenantId AND d.status = :status",
           countQuery = "SELECT count(d) FROM WebhookDelivery d WHERE d.tenant.id = :tenantId AND d.status = :status")
    Page<WebhookDelivery> findByTenantIdAndStatusWithTenant(@Param("tenantId") UUID tenantId, @Param("status") DeliveryStatus status, Pageable pageable);

    long countByStatus(DeliveryStatus status);

    @Query("SELECT d.status FROM WebhookDelivery d WHERE d.id = :id")
    Optional<DeliveryStatus> findStatusById(@Param("id") UUID id);

    /**
     * Claims due auto-replays. SKIP LOCKED lets several app instances poll without
     * double-claiming; the claim commits together with the caller's replay transaction.
     */
    @Modifying
    @Query(value = """
        UPDATE webhook_deliveries
           SET next_auto_replay_at = NULL,
               auto_replay_count   = auto_replay_count + 1
         WHERE id IN (SELECT id FROM webhook_deliveries
                       WHERE next_auto_replay_at <= now()
                         AND status = 'DEAD_LETTER'
                       ORDER BY next_auto_replay_at
                       LIMIT :limit
                       FOR UPDATE SKIP LOCKED)
        RETURNING id
        """, nativeQuery = true)
    List<UUID> claimDueAutoReplays(@Param("limit") int limit);

    @Transactional
    @Modifying(clearAutomatically = true)
    @Query("UPDATE WebhookDelivery d SET d.status = :status, d.retryCount = :retryCount, d.updatedAt = CURRENT_INSTANT WHERE d.id = :id")
    int updateStatusAndRetryCount(@Param("id") UUID id, @Param("status") DeliveryStatus status, @Param("retryCount") int retryCount);

    @Transactional
    @Modifying(clearAutomatically = true)
    @Query("UPDATE WebhookDelivery d SET d.status = :status, d.updatedAt = CURRENT_INSTANT WHERE d.id = :id")
    int updateStatus(@Param("id") UUID id, @Param("status") DeliveryStatus status);

    @Query("SELECT d FROM WebhookDelivery d WHERE d.tenant.id = :tenantId AND d.status = :status AND d.createdAt BETWEEN :start AND :end")
    List<WebhookDelivery> findByTenantAndStatusAndTimeRange(
        @Param("tenantId") UUID tenantId,
        @Param("status") DeliveryStatus status,
        @Param("start") Instant start,
        @Param("end") Instant end
    );

    @Query("SELECT r.delivery FROM DlqIncidentReport r WHERE r.cluster.id = :clusterId AND r.delivery.status = 'DEAD_LETTER'")
    List<WebhookDelivery> findDeadLetterDeliveriesByClusterId(@Param("clusterId") UUID clusterId);
}
