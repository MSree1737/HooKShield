package com.hookshield.config;

import com.hookshield.domain.record.WebhookIngestPayload;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.util.backoff.ExponentialBackOff;

import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@EnableKafka
@Configuration
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    public static final String TOPIC_INBOUND_RAW = "webhook-inbound-raw";
    public static final String TOPIC_DISPATCH_QUEUE = "webhook-dispatch-queue";
    public static final String TOPIC_RETRY_1M = "webhook-retry-1m";
    public static final String TOPIC_RETRY_5M = "webhook-retry-5m";
    public static final String TOPIC_RETRY_15M = "webhook-retry-15m";
    public static final String TOPIC_DEAD_LETTER_QUEUE = "webhook-dead-letter-queue";
    /**
     * Records that kept failing for infrastructure reasons (DB/Kafka down for longer than the
     * error-handler back-off, or undeserializable bytes). Nothing consumes it automatically:
     * it is an operator inbox so that no record is ever silently dropped.
     */
    public static final String TOPIC_PARKING_LOT = "webhook-parking-lot";

    public static final String CONSUMER_GROUP_INBOUND = "hookshield-inbound-group";
    public static final String CONSUMER_GROUP_DISPATCH = "hookshield-dispatch-group";
    public static final String CONSUMER_GROUP_RETRY = "hookshield-retry-group";
    public static final String CONSUMER_GROUP_DLQ = "hookshield-dlq-group";

    /** Factory for per-record listeners (inbound, retry tiers, DLQ). */
    public static final String RECORD_FACTORY = "kafkaListenerContainerFactory";
    /** Factory for the batch dispatch listener. */
    public static final String BATCH_FACTORY = "batchKafkaListenerContainerFactory";

    @Value("${spring.kafka.bootstrap-servers:localhost:9094}")
    private String bootstrapServers;

    /** Listener threads per container; capped in practice by the topic's partition count. */
    @Value("${hookshield.kafka.consumer-concurrency:6}")
    private int consumerConcurrency;

    /** Infrastructure-failure back-off before a record is parked. */
    @Value("${hookshield.kafka.error-backoff-max-elapsed:15m}")
    private Duration errorBackoffMaxElapsed;

    @Value("${hookshield.kafka.topic-retention.main:7d}")
    private Duration mainRetention;

    @Value("${hookshield.kafka.topic-retention.dlq:30d}")
    private Duration dlqRetention;

    @Bean
    @Profile("!test")
    public KafkaAdmin kafkaAdmin() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        KafkaAdmin admin = new KafkaAdmin(configs);
        admin.setFatalIfBrokerNotAvailable(false);
        return admin;
    }

    // --- Topic declarations (also created by the kafka-init container in prod; both are idempotent) ---

    private NewTopic topic(String name, int partitions, Duration retention) {
        return TopicBuilder.name(name)
            .partitions(partitions)
            .replicas(1)
            .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(retention.toMillis()))
            .config(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1")
            .build();
    }

    @Bean @Profile("!test")
    public KafkaAdmin.NewTopics hookshieldTopics() {
        return new KafkaAdmin.NewTopics(
            topic(TOPIC_INBOUND_RAW, 12, mainRetention),
            topic(TOPIC_DISPATCH_QUEUE, 12, mainRetention),
            topic(TOPIC_RETRY_1M, 6, mainRetention),
            topic(TOPIC_RETRY_5M, 6, mainRetention),
            topic(TOPIC_RETRY_15M, 6, mainRetention),
            topic(TOPIC_DEAD_LETTER_QUEUE, 6, dlqRetention),
            topic(TOPIC_PARKING_LOT, 3, dlqRetention)
        );
    }

    // --- Producer ---

    private Map<String, Object> producerProps() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 65536);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        // Fail a send within a bounded time instead of blocking callers for the 60s default.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        return props;
    }

    @Bean
    public ProducerFactory<String, WebhookIngestPayload> producerFactory() {
        Map<String, Object> props = producerProps();
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, WebhookIngestPayload> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    /**
     * Template used only by the parking-lot recoverer. A failed record's value is either a
     * deserialized payload (JSON) or the raw bytes of an undeserializable record.
     */
    @Bean
    public KafkaTemplate<Object, Object> parkingLotTemplate() {
        Map<Class<?>, org.apache.kafka.common.serialization.Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(Object.class, new JsonSerializer<>());
        Map<Class<?>, org.apache.kafka.common.serialization.Serializer<?>> keyDelegates = new LinkedHashMap<>();
        keyDelegates.put(String.class, new StringSerializer());
        keyDelegates.put(byte[].class, new ByteArraySerializer());
        DefaultKafkaProducerFactory<Object, Object> pf = new DefaultKafkaProducerFactory<>(
            producerProps(),
            new DelegatingByTypeSerializer(keyDelegates, true),
            new DelegatingByTypeSerializer(delegates, true));
        return new KafkaTemplate<>(pf);
    }

    // --- Consumer ---

    @Bean
    public ConsumerFactory<String, WebhookIngestPayload> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP_INBOUND);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 100);
        // A dispatch batch may wait on slow subscribers (10s read timeout); give it room.
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 600_000);

        JsonDeserializer<WebhookIngestPayload> jsonDeserializer = new JsonDeserializer<>(WebhookIngestPayload.class);
        // Only our own payload type; no type headers, so a producer cannot pick the class.
        jsonDeserializer.addTrustedPackages("com.hookshield.domain.record");
        jsonDeserializer.setUseTypeHeaders(false);

        return new DefaultKafkaConsumerFactory<>(
            props, new StringDeserializer(), new ErrorHandlingDeserializer<>(jsonDeserializer));
    }

    /**
     * Error handler: retry infrastructure failures with exponential back-off (1s .. 30s, each
     * sleep well under max.poll.interval), then park the record. Undeserializable records
     * are parked immediately. Business failures (subscriber HTTP errors) never reach this
     * handler: the dispatcher routes those through the retry tiers itself.
     */
    @Bean
    public CommonErrorHandler kafkaErrorHandler(KafkaTemplate<Object, Object> parkingLotTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
            parkingLotTemplate, (record, ex) -> new TopicPartition(TOPIC_PARKING_LOT, -1));
        recoverer.setFailIfSendResultIsError(true);

        ExponentialBackOff backOff = new ExponentialBackOff(1_000L, 2.0);
        backOff.setMaxInterval(30_000L);
        backOff.setMaxElapsedTime(errorBackoffMaxElapsed.toMillis());

        DefaultErrorHandler handler = new DefaultErrorHandler((record, ex) -> {
            log.error("Parking record from {}-{}@{} after retries were exhausted: {}",
                record.topic(), record.partition(), record.offset(), ex.getMessage());
            recoverer.accept(record, ex);
        }, backOff);
        handler.addNotRetryableExceptions(DeserializationException.class);
        // With manual acks the handler must commit the offset of a recovered (parked) record.
        handler.setCommitRecovered(true);
        return handler;
    }

    private void common(ConcurrentKafkaListenerContainerFactory<String, WebhookIngestPayload> factory,
                        CommonErrorHandler errorHandler) {
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(consumerConcurrency);
        factory.setCommonErrorHandler(errorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        // Stop consuming promptly on shutdown so graceful shutdown can finish in-flight work.
        factory.getContainerProperties().setShutdownTimeout(20_000L);
        // Consumer poll loops deliberately stay on platform threads. They block for their whole
        // life inside the Kafka client; on virtual threads they pin carrier threads (one per CPU),
        // and with more consumers than cores the remaining containers never start (startup hangs).
        // Virtual threads are used where they pay off: the outbound HTTP calls in DispatchConsumer.
    }

    @Bean(RECORD_FACTORY)
    public ConcurrentKafkaListenerContainerFactory<String, WebhookIngestPayload> kafkaListenerContainerFactory(
            CommonErrorHandler kafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, WebhookIngestPayload> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        common(factory, kafkaErrorHandler);
        return factory;
    }

    @Bean(BATCH_FACTORY)
    public ConcurrentKafkaListenerContainerFactory<String, WebhookIngestPayload> batchKafkaListenerContainerFactory(
            CommonErrorHandler kafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, WebhookIngestPayload> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
        common(factory, kafkaErrorHandler);
        factory.setBatchListener(true);
        return factory;
    }
}
