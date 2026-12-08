package com.hookshield.domain.record;

import com.hookshield.service.SystemHealthService;

import java.util.Map;

/**
 * Dashboard overview. Every figure is measured or counted; none is a fixed value.
 *
 * @param deliverySuccessPct    delivered / (delivered + dead-lettered); null until a delivery settles
 * @param avgIngestionLatencyMs mean ingress time to the Kafka ack since startup; null if none measured
 * @param ingestSamples         how many accepted webhooks that mean is over
 * @param systemHealth          live checks of each dependency
 * @param diagnosisMode         whether DLQ triage uses an LLM or the rule-based fallback
 * @param embeddingMode         whether clustering uses model embeddings or the local word-hash vectors
 */
public record OverviewStatsResponse(
    long totalDeliveries,
    long dispatchedCount,
    long retryingCount,
    long deadLetterCount,
    long replayedCount,
    long totalClusters,
    Double deliverySuccessPct,
    Double avgIngestionLatencyMs,
    long ingestSamples,
    boolean allHealthy,
    Map<String, SystemHealthService.ComponentHealth> systemHealth,
    String diagnosisMode,
    String embeddingMode
) {}
