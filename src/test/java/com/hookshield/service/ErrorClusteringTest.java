package com.hookshield.service;

import com.hookshield.config.SpringAiConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Error signatures + the local embedding must put the same failure in one cluster and keep
 * different failures apart, at the configured threshold (cosine distance <= 0.12).
 */
class ErrorClusteringTest {

    private static final double THRESHOLD = 0.12;
    private static final String MOCK = "http://localhost:8080/api/v1/webhooks/mock-subscriber";

    private static double distance(String endpointA, String errorA, Integer statusA,
                                   String endpointB, String errorB, Integer statusB) {
        float[] a = SpringAiConfig.generateDeterministicVector(AiDiagnosticService.buildErrorSignature(endpointA, errorA, statusA), 1536);
        float[] b = SpringAiConfig.generateDeterministicVector(AiDiagnosticService.buildErrorSignature(endpointB, errorB, statusB), 1536);
        double dot = 0;
        for (int i = 0; i < a.length; i++) {
            dot += a[i] * b[i];
        }
        return 1.0 - dot; // both are unit vectors
    }

    private static String serverError(int code, String reason) {
        return code + " " + reason + ": \"{\"error\":\"Simulated subscriber failure\",\"statusCode\":" + code + "}\"";
    }

    @Test
    @DisplayName("The same 503 from the same subscriber clusters, whatever the query string")
    void same503Clusters() {
        assertThat(distance(MOCK + "?status=503", serverError(503, "Service Unavailable"), 503,
                            MOCK + "?status=503&attempt=2", serverError(503, "Service Unavailable"), 503))
            .isLessThanOrEqualTo(THRESHOLD);
    }

    @Test
    @DisplayName("Ids, timestamps and long numbers in the message do not split a cluster")
    void volatileTokensIgnored() {
        String a = "I/O error on POST request for \"https://hooks.acme.example/in\": Read timed out after 10000 ms "
            + "(request 9b2f4c1e-3d5a-4e6f-8a7b-0c1d2e3f4a5b at 2026-12-08T10:15:30.123Z)";
        String b = "I/O error on POST request for \"https://hooks.acme.example/in\": Read timed out after 30000 ms "
            + "(request 1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d at 2026-12-08T11:02:07.456Z)";
        assertThat(distance("https://hooks.acme.example/in", a, null, "https://hooks.acme.example/in", b, null))
            .isLessThanOrEqualTo(THRESHOLD);
    }

    @Test
    @DisplayName("A 500 and a 503 from the same subscriber are different clusters")
    void differentStatusSeparates() {
        assertThat(distance(MOCK, serverError(503, "Service Unavailable"), 503,
                            MOCK, serverError(500, "Internal Server Error"), 500))
            .isGreaterThan(THRESHOLD);
    }

    @Test
    @DisplayName("The same error from different subscribers are different clusters")
    void differentEndpointSeparates() {
        assertThat(distance("https://hooks.acme.example/stripe", serverError(503, "Service Unavailable"), 503,
                            "https://orders.globex.example/webhooks", serverError(503, "Service Unavailable"), 503))
            .isGreaterThan(THRESHOLD);
    }

    @Test
    @DisplayName("An auth failure never clusters with a server error")
    void authVsServerError() {
        assertThat(distance(MOCK, "401 Unauthorized: \"{\"error\":\"invalid token\"}\"", 401,
                            MOCK, serverError(503, "Service Unavailable"), 503))
            .isGreaterThan(THRESHOLD);
    }
}
