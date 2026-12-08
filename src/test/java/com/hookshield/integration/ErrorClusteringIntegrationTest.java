package com.hookshield.integration;

import com.hookshield.domain.entity.ErrorCluster;
import com.hookshield.domain.enums.FailureCategory;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.repository.ErrorClusterRepository;
import com.hookshield.service.AiDiagnosticService;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Clustering against real PostgreSQL + pgvector: the HNSW cosine query, the advisory lock that
 * serializes cluster creation, and the rule-based labels. H2 cannot run any of these (it has no
 * vector type), so the unit tests only cover signatures and vector distances.
 *
 * Clusters are global, so each test uses its own subscriber host and error token: different
 * hosts are well past the 0.12 distance threshold, which keeps the tests independent.
 */
@Testcontainers
@SpringBootTest
@EnabledIf("isDockerAvailable")
class ErrorClusteringIntegrationTest {

    static boolean isDockerAvailable() {
        return System.getenv("CI") != null || DockerClientFactory.instance().isDockerAvailable();
    }

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("pgvector/pgvector:pg16")
        .withDatabaseName("hookshield")
        .withUsername("hookshield")
        .withPassword("it_only_password");

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
        .withExposedPorts(6379);

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        // No LLM: local embeddings and rule-based diagnosis, the same mode the dashboard runs in.
        registry.add("hookshield.ai.mock-enabled", () -> "true");
    }

    @Autowired private AiDiagnosticService diagnosticService;
    @Autowired private ErrorClusterRepository clusterRepository;

    private static String uniqueToken() {
        // Letters only: the signature normalizer masks long digit runs and hex, which would erase it.
        StringBuilder token = new StringBuilder("zq");
        java.util.concurrent.ThreadLocalRandom random = java.util.concurrent.ThreadLocalRandom.current();
        for (int i = 0; i < 8; i++) {
            token.append((char) ('a' + random.nextInt(26)));
        }
        return token.toString();
    }

    private static WebhookIngestPayload failedEvent(String host, String path) {
        String eventId = "evt_" + UUID.randomUUID();
        String body = "{\"id\":\"" + eventId + "\",\"type\":\"invoice.paid\",\"amount\":" + (int) (Math.random() * 100000) + "}";
        return new WebhookIngestPayload(UUID.randomUUID(), UUID.randomUUID(), "stripe", eventId, body,
            "https://" + host + path + "?attempt=" + UUID.randomUUID(), Map.of(), 3, Instant.now());
    }

    private List<ErrorCluster> clustersWithToken(String token) {
        return clusterRepository.findAll().stream()
            .filter(c -> c.getClusterName().contains(token))
            .toList();
    }

    @Test
    @DisplayName("Repeats of one failure, with different payloads and event ids, share one cluster")
    void sameFailureJoinsOneCluster() {
        String token = uniqueToken();
        String host = "billing-" + token + ".example.com";
        // Request ids and timestamps change on every attempt; they must not split the cluster.
        for (int i = 0; i < 4; i++) {
            String error = "Service Unavailable " + token + ": upstream down (request " + UUID.randomUUID()
                + " at 2026-12-08T10:0" + i + ":00Z)";
            diagnosticService.triageFailure(failedEvent(host, "/hooks"), error, 503);
        }

        List<ErrorCluster> clusters = clustersWithToken(token);
        assertThat(clusters).hasSize(1);
        assertThat(clusters.get(0).getTotalOccurrences()).isEqualTo(4);
        assertThat(clusters.get(0).getFailureCategory()).isEqualTo(FailureCategory.EPHEMERAL_NETWORK);
        assertThat(clusters.get(0).isSafeToAutoReplay()).isTrue();
    }

    @Test
    @DisplayName("Different status codes on the same endpoint become separate clusters")
    void differentFailuresStaySeparate() {
        String token = uniqueToken();
        String host = "orders-" + token + ".example.com";

        diagnosticService.triageFailure(failedEvent(host, "/hooks"), "Rejected " + token, 503);
        diagnosticService.triageFailure(failedEvent(host, "/hooks"), "Rejected " + token, 401);
        diagnosticService.triageFailure(failedEvent(host, "/hooks"), "Rejected " + token, 401);

        List<ErrorCluster> clusters = clustersWithToken(token);
        assertThat(clusters).hasSize(2);
        assertThat(clusters).extracting(ErrorCluster::getFailureCategory)
            .containsExactlyInAnyOrder(FailureCategory.EPHEMERAL_NETWORK, FailureCategory.AUTH_FAILURE);
        ErrorCluster auth = clusters.stream()
            .filter(c -> c.getFailureCategory() == FailureCategory.AUTH_FAILURE).findFirst().orElseThrow();
        assertThat(auth.getTotalOccurrences()).isEqualTo(2);
    }

    @Test
    @DisplayName("Auth and schema failures are labelled correctly and never marked safe to auto-replay")
    void nonRetryableFailuresAreNotAutoReplayed() {
        String token = uniqueToken();

        diagnosticService.triageFailure(failedEvent("auth-" + token + ".example.com", "/hooks"),
            "Unauthorized " + token, 401);
        diagnosticService.triageFailure(failedEvent("schema-" + token + ".example.com", "/hooks"),
            "Unprocessable " + token, 422);

        List<ErrorCluster> clusters = clustersWithToken(token);
        assertThat(clusters).hasSize(2);
        assertThat(clusters).extracting(ErrorCluster::getFailureCategory)
            .containsExactlyInAnyOrder(FailureCategory.AUTH_FAILURE, FailureCategory.SCHEMA_MISMATCH);
        assertThat(clusters).noneMatch(ErrorCluster::isSafeToAutoReplay);
    }

    @Test
    @DisplayName("Concurrent triage of one new failure creates exactly one cluster (advisory lock)")
    void concurrentTriageCreatesOneCluster() throws Exception {
        String token = uniqueToken();
        String host = "inventory-" + token + ".example.com";
        int workers = 8;

        ExecutorService pool = Executors.newFixedThreadPool(workers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> results = new ArrayList<>();
        try {
            for (int i = 0; i < workers; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    diagnosticService.triageFailure(failedEvent(host, "/hooks"), "Gateway down " + token, 503);
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : results) {
                f.get(60, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        List<ErrorCluster> clusters = clustersWithToken(token);
        assertThat(clusters).hasSize(1);
        assertThat(clusters.get(0).getTotalOccurrences()).isEqualTo(workers);
    }
}
