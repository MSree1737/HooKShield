package com.hookshield.repository;

import com.hookshield.domain.entity.ErrorCluster;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface ErrorClusterRepository extends JpaRepository<ErrorCluster, UUID> {

    /**
     * Executes native pgvector cosine distance query using the <=> operator.
     * Distance <= maxDistance corresponds to cosine similarity >= (1.0 - maxDistance).
     * For example, maxDistance = 0.12 corresponds to >= 88% similarity.
     */
    @Query(value = """
        SELECT * FROM error_clusters
        WHERE (signature_embedding <=> CAST(:embedding AS vector)) <= :maxDistance
        ORDER BY signature_embedding <=> CAST(:embedding AS vector) ASC
        LIMIT 1
        """, nativeQuery = true)
    Optional<ErrorCluster> findClosestClusterWithinDistance(
        @Param("embedding") String embedding,
        @Param("maxDistance") double maxDistance
    );

    /**
     * Transaction-scoped lock serializing cluster creation, so concurrent triages of the same new
     * failure cannot each create a cluster. Released at commit/rollback. Triage is low-volume.
     */
    @Query(value = "SELECT 1 FROM (SELECT pg_advisory_xact_lock(7342019)) AS l", nativeQuery = true)
    Integer lockClusterCreation();

    /**
     * Atomic in SQL: a load-increment-save would lose counts when two consumers hit the same
     * existing cluster at once (the entity has no version column).
     */
    @Modifying(flushAutomatically = true)
    @Query(value = """
        UPDATE error_clusters
        SET total_occurrences = total_occurrences + 1, updated_at = CURRENT_TIMESTAMP
        WHERE id = :id
        """, nativeQuery = true)
    int incrementOccurrences(@Param("id") UUID id);

    @Query(value = """
        SELECT * FROM error_clusters
        ORDER BY signature_embedding <=> CAST(:embedding AS vector) ASC
        LIMIT :limit
        """, nativeQuery = true)
    List<ErrorCluster> findNearestClusters(
        @Param("embedding") String embedding,
        @Param("limit") int limit
    );
}
