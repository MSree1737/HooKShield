package com.hookshield.domain.record;

import java.util.UUID;

/**
 * What the real ingest endpoint answered to a simulated webhook.
 *
 * @param httpStatus    status from POST /ingest (202, or 400/401/429/503 with {@code message})
 * @param roundTripMs   measured round trip of that request
 * @param ingressMs     the endpoint's own handling time (X-Ingestion-Latency-Ms), when it accepted
 * @param eventIdHeader the provider event-id header sent, if the provider uses one
 */
public record SimulationResponse(
    boolean success,
    int httpStatus,
    UUID deliveryId,
    long roundTripMs,
    Long ingressMs,
    String signature,
    String headerName,
    String eventIdHeader,
    String message
) {
    public static SimulationResponse rejected(String message) {
        return new SimulationResponse(false, 0, null, 0, null, null, null, null, message);
    }
}
