package com.hookshield.integration;

import com.hookshield.domain.entity.Tenant;
import com.hookshield.domain.enums.DeliveryStatus;
import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.repository.TenantRepository;
import com.hookshield.repository.WebhookDeliveryRepository;
import com.hookshield.service.DeliveryLedgerService;
import com.hookshield.service.DeliveryLedgerService.Entry;
import com.hookshield.service.DeliveryLedgerService.Outcome;
import com.hookshield.service.DeliveryLedgerService.Result;
import org.junit.jupiter.api.BeforeEach;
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
 * The batch ledger against real PostgreSQL: one multi-row INSERT ... ON CONFLICT DO NOTHING must
 * give exactly the outcomes the per-record path gives, including duplicates inside a batch and
 * races between consumers.
 */
@Testcontainers
@SpringBootTest
@EnabledIf("isDockerAvailable")
class DeliveryLedgerBatchIntegrationTest {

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
        registry.add("hookshield.ai.mock-enabled", () -> "true");
    }

    @Autowired private DeliveryLedgerService ledger;
    @Autowired private TenantRepository tenantRepository;
    @Autowired private WebhookDeliveryRepository deliveryRepository;

    private UUID tenantId;

    @BeforeEach
    void setUp() {
        tenantId = tenantRepository.save(new Tenant(null, "Ledger IT " + UUID.randomUUID(), 1000, 2000)).getId();
    }

    private Entry entry(UUID deliveryId, String hash) {
        String eventId = "evt_" + UUID.randomUUID();
        WebhookIngestPayload p = new WebhookIngestPayload(deliveryId, tenantId, "STRIPE", eventId,
            "{\"id\":\"" + eventId + "\"}", "https://subscriber.example.com/hooks", Map.of(), 0, Instant.now());
        return new Entry(p, hash);
    }

    private static String hash() {
        return (UUID.randomUUID().toString() + UUID.randomUUID()).replace("-", "").substring(0, 64);
    }

    @Test
    @DisplayName("One batch classifies new, in-batch duplicate, existing duplicate and redelivery correctly")
    void mixedBatchOutcomes() {
        // Already stored before this batch.
        Entry stored = entry(UUID.randomUUID(), hash());
        assertThat(ledger.recordReceivedBatch(List.of(stored)).get(0).outcome()).isEqualTo(Outcome.NEW);

        String sharedHash = hash();
        Entry fresh = entry(UUID.randomUUID(), hash());
        Entry firstOfPair = entry(UUID.randomUUID(), sharedHash);
        Entry secondOfPair = entry(UUID.randomUUID(), sharedHash);            // same content, new delivery id
        Entry duplicateOfStored = entry(UUID.randomUUID(), stored.hash());    // same content as a stored row
        Entry redelivery = new Entry(stored.payload(), stored.hash());         // Kafka redelivered the stored record
        Entry sameIdTwice = new Entry(fresh.payload(), fresh.hash());          // same record twice in one poll

        List<Result> results = ledger.recordReceivedBatch(
            List.of(fresh, firstOfPair, secondOfPair, duplicateOfStored, redelivery, sameIdTwice));

        assertThat(results).extracting(Result::outcome).containsExactly(
            Outcome.NEW, Outcome.NEW, Outcome.DUPLICATE, Outcome.DUPLICATE, Outcome.SAME_DELIVERY, Outcome.DUPLICATE);
        assertThat(results.get(4).currentStatus()).isEqualTo(DeliveryStatus.RECEIVED);

        assertThat(deliveryRepository.findById(fresh.payload().deliveryId())).isPresent();
        assertThat(deliveryRepository.findById(firstOfPair.payload().deliveryId())).isPresent();
        assertThat(deliveryRepository.findById(secondOfPair.payload().deliveryId())).isEmpty();
        assertThat(deliveryRepository.findById(duplicateOfStored.payload().deliveryId())).isEmpty();
    }

    @Test
    @DisplayName("Inserted rows match what the JPA path writes")
    void insertedRowIsComplete() {
        Entry e = entry(UUID.randomUUID(), hash());
        ledger.recordReceivedBatch(List.of(e));

        var row = deliveryRepository.findById(e.payload().deliveryId()).orElseThrow();
        assertThat(row.getStatus()).isEqualTo(DeliveryStatus.RECEIVED);
        assertThat(row.getProvider()).isEqualTo("STRIPE");
        assertThat(row.getExternalEventId()).isEqualTo(e.payload().externalEventId());
        assertThat(row.getIdempotencyHash()).isEqualTo(e.hash());
        assertThat(row.getTargetEndpoint()).isEqualTo("https://subscriber.example.com/hooks");
        assertThat(row.getRetryCount()).isZero();
        assertThat(row.getCreatedAt()).isNotNull();
    }

    @Test
    @DisplayName("Concurrent batches with overlapping content insert each event exactly once")
    void concurrentBatchesInsertOnce() throws Exception {
        int events = 50;
        int consumers = 4;
        List<String> hashes = new ArrayList<>();
        for (int i = 0; i < events; i++) {
            hashes.add(hash());
        }

        ExecutorService pool = Executors.newFixedThreadPool(consumers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<List<Result>>> futures = new ArrayList<>();
        try {
            for (int c = 0; c < consumers; c++) {
                futures.add(pool.submit(() -> {
                    List<Entry> batch = hashes.stream().map(h -> entry(UUID.randomUUID(), h)).toList();
                    start.await();
                    return ledger.recordReceivedBatch(batch);
                }));
            }
            start.countDown();
            long news = 0;
            long dups = 0;
            for (Future<List<Result>> f : futures) {
                for (Result r : f.get(60, TimeUnit.SECONDS)) {
                    if (r.outcome() == Outcome.NEW) news++;
                    if (r.outcome() == Outcome.DUPLICATE) dups++;
                }
            }
            assertThat(news).isEqualTo(events);
            assertThat(dups).isEqualTo((long) events * (consumers - 1));
        } finally {
            pool.shutdownNow();
        }
    }
}
