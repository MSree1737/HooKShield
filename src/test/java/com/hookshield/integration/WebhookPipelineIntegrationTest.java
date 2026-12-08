package com.hookshield.integration;

import com.hookshield.domain.entity.Tenant;
import com.hookshield.domain.entity.TenantProviderConfig;
import com.hookshield.domain.entity.WebhookDelivery;
import com.hookshield.domain.enums.DeliveryStatus;
import com.hookshield.domain.record.ReplayResponse;
import com.hookshield.repository.DlqIncidentReportRepository;
import com.hookshield.repository.TenantProviderConfigRepository;
import com.hookshield.repository.TenantRepository;
import com.hookshield.repository.WebhookDeliveryRepository;
import com.hookshield.service.DlqReplayService;
import com.hookshield.service.HmacSignatureVerifier;
import com.hookshield.service.IdempotencyService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.*;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end tests over real PostgreSQL (pgvector), Redis and Kafka. Every assertion goes
 * through the actual HTTP ingress and Kafka consumers, not through service methods.
 * Retry tiers run with 1s delays so the full 1m -> 5m -> 15m -> DLQ path completes in seconds.
 */
@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EnabledIf("isDockerAvailable")
class WebhookPipelineIntegrationTest {

    /**
     * Locally, skip when Docker is absent. In CI (CI=true, set by GitHub Actions) never skip:
     * if Docker is missing the tests must fail loudly rather than silently pass as "skipped",
     * which is how this suite went unexecuted before.
     */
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
        registry.add("hookshield.retry.delays", () -> "1s,1s,1s");
        registry.add("hookshield.retry.max-pause", () -> "500ms");
        registry.add("hookshield.ai.mock-enabled", () -> "true");
        // The mock subscriber runs inside the app on localhost; allow-list it past the SSRF guard.
        registry.add("hookshield.dispatch.allowed-hosts", () -> "localhost");
    }

    @LocalServerPort
    private int port;

    @Autowired private TenantRepository tenantRepository;
    @Autowired private TenantProviderConfigRepository providerConfigRepository;
    @Autowired private WebhookDeliveryRepository deliveryRepository;
    @Autowired private DlqIncidentReportRepository incidentReportRepository;
    @Autowired private DlqReplayService dlqReplayService;
    @Autowired private IdempotencyService idempotencyService;

    private static final Duration PIPELINE_TIMEOUT = Duration.ofSeconds(60);
    private static final String PROVIDER = "github";
    private static final String SECRET = "whsec_integration_test_secret_999";
    private UUID tenantId;

    @BeforeEach
    void setUp() {
        Tenant tenant = tenantRepository.save(new Tenant(null, "IT Tenant " + UUID.randomUUID(), 1000, 2000));
        tenantId = tenant.getId();
        providerConfigRepository.save(new TenantProviderConfig(tenant, PROVIDER, SECRET, "X-Hub-Signature-256"));
    }

    private String subscriber(int status) {
        return "http://localhost:" + port + "/api/v1/webhooks/mock-subscriber?status=" + status;
    }

    private static final java.net.http.HttpClient HTTP = java.net.http.HttpClient.newHttpClient();

    /** java.net.http instead of TestRestTemplate: HttpURLConnection throws on a 401 POST response. */
    private ResponseEntity<String> ingest(String payload, String eventId, String target, String signature) {
        String url = "http://localhost:" + port + "/api/v1/webhooks/ingest/" + tenantId + "/" + PROVIDER;
        java.net.http.HttpRequest request = java.net.http.HttpRequest.newBuilder(java.net.URI.create(url))
            .header("Content-Type", "application/json")
            .header("X-Hub-Signature-256", signature)
            .header("X-Event-ID", eventId)
            .header("X-HookShield-Target-Endpoint", target)
            .POST(java.net.http.HttpRequest.BodyPublishers.ofString(payload))
            .build();
        try {
            java.net.http.HttpResponse<String> r = HTTP.send(request, java.net.http.HttpResponse.BodyHandlers.ofString());
            HttpHeaders headers = new HttpHeaders();
            r.headers().map().forEach(headers::addAll);
            return new ResponseEntity<>(r.body(), headers, HttpStatusCode.valueOf(r.statusCode()));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private ResponseEntity<String> ingestSigned(String payload, String eventId, String target) {
        return ingest(payload, eventId, target, "sha256=" + HmacSignatureVerifier.computeHmacSha256Hex(payload, SECRET));
    }

    private UUID deliveryId(ResponseEntity<String> response) {
        return UUID.fromString(response.getHeaders().getFirst("X-HookShield-Delivery-ID"));
    }

    @Test
    @DisplayName("Valid webhook is accepted, persisted once and delivered (DISPATCHED)")
    void validWebhookIsDelivered() {
        ResponseEntity<String> response = ingestSigned("{\"event\":\"push\",\"n\":1}", "evt_valid_" + UUID.randomUUID(), subscriber(200));
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        UUID id = deliveryId(response);

        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() ->
            assertThat(deliveryRepository.findStatusById(id)).contains(DeliveryStatus.DISPATCHED));
    }

    @Test
    @DisplayName("Duplicate webhooks (sequential and concurrent) produce exactly one delivery row, dispatched once")
    void duplicatesAreProcessedOnce() throws Exception {
        String payload = "{\"event\":\"order.completed\",\"order_id\":\"ord_99999\"}";
        String eventId = "evt_dup_" + UUID.randomUUID();

        // 1 + 1 sequential, then 4 concurrent copies of the same event.
        List<ResponseEntity<String>> responses = new ArrayList<>();
        responses.add(ingestSigned(payload, eventId, subscriber(200)));
        responses.add(ingestSigned(payload, eventId, subscriber(200)));
        ExecutorService pool = Executors.newFixedThreadPool(4);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            futures.add(pool.submit(() -> ingestSigned(payload, eventId, subscriber(200))));
        }
        for (Future<ResponseEntity<String>> f : futures) {
            responses.add(f.get(30, TimeUnit.SECONDS));
        }
        pool.shutdown();
        responses.forEach(r -> assertThat(r.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED));

        String hash = idempotencyService.computeHash(tenantId, PROVIDER, payload, eventId);
        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() -> {
            WebhookDelivery d = deliveryRepository.findByIdempotencyHash(hash).orElseThrow();
            assertThat(d.getStatus()).isEqualTo(DeliveryStatus.DISPATCHED);
        });
        // Give the remaining 5 copies time to be consumed, then confirm none created a second row.
        Thread.sleep(3_000);
        long rowsForEvent = deliveryRepository.findAll().stream()
            .filter(d -> eventId.equals(d.getExternalEventId())).count();
        assertThat(rowsForEvent).isEqualTo(1);
    }

    @Test
    @DisplayName("Bad signature is rejected with 401 and nothing is persisted")
    void badSignatureIsRejected() {
        String eventId = "evt_badsig_" + UUID.randomUUID();
        ResponseEntity<String> response = ingest("{\"event\":\"push\"}", eventId, subscriber(200), "sha256=" + "00".repeat(32));
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(deliveryRepository.findAll().stream().noneMatch(d -> eventId.equals(d.getExternalEventId()))).isTrue();
    }

    @Test
    @DisplayName("HTTP 500 walks retry-1m -> retry-5m -> retry-15m -> DLQ, then AI triage opens an incident")
    void serverErrorGoesThroughAllRetryTiersToDlq() {
        ResponseEntity<String> response = ingestSigned("{\"event\":\"payment.failed\"}", "evt_500_" + UUID.randomUUID(), subscriber(500));
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        UUID id = deliveryId(response);

        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() -> {
            WebhookDelivery d = deliveryRepository.findById(id).orElseThrow();
            assertThat(d.getStatus()).isEqualTo(DeliveryStatus.DEAD_LETTER);
            assertThat(d.getRetryCount()).isEqualTo(3);
        });
        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() ->
            assertThat(incidentReportRepository.findUnresolvedByDeliveryId(id)).hasSize(1));
    }

    @Test
    @DisplayName("Non-retryable 4xx (404) skips the retry tiers and goes straight to the DLQ")
    void nonRetryableClientErrorGoesStraightToDlq() {
        ResponseEntity<String> response = ingestSigned("{\"event\":\"x\"}", "evt_404_" + UUID.randomUUID(), subscriber(404));
        UUID id = deliveryId(response);

        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() -> {
            WebhookDelivery d = deliveryRepository.findById(id).orElseThrow();
            assertThat(d.getStatus()).isEqualTo(DeliveryStatus.DEAD_LETTER);
            assertThat(d.getRetryCount()).isZero();
        });
    }

    @Test
    @DisplayName("Replay re-delivers a dead letter once the subscriber is fixed")
    void replayRedeliversDeadLetter() {
        ResponseEntity<String> response = ingestSigned("{\"event\":\"invoice\"}", "evt_replay_" + UUID.randomUUID(), subscriber(410));
        UUID id = deliveryId(response);
        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() ->
            assertThat(deliveryRepository.findStatusById(id)).contains(DeliveryStatus.DEAD_LETTER));
        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() ->
            assertThat(incidentReportRepository.findUnresolvedByDeliveryId(id)).hasSize(1));

        // Operator fixes the subscriber, then replays.
        WebhookDelivery d = deliveryRepository.findById(id).orElseThrow();
        d.setTargetEndpoint(subscriber(200));
        deliveryRepository.save(d);

        ReplayResponse replay = dlqReplayService.replayDeliveries(null, null, List.of(id));
        assertThat(replay.replayedIds()).containsExactly(id);

        await().atMost(PIPELINE_TIMEOUT).untilAsserted(() ->
            assertThat(deliveryRepository.findStatusById(id)).contains(DeliveryStatus.DISPATCHED));
        assertThat(incidentReportRepository.findUnresolvedByDeliveryId(id)).isEmpty();
    }
}
