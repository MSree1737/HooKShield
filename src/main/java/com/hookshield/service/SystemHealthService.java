package com.hookshield.service;

import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Live status of the services HookShield depends on, as shown on the dashboard. Each check really
 * talks to the service (a query, a PING, a cluster describe); results are cached briefly so the
 * dashboard's polling does not turn into load.
 */
@Service
public class SystemHealthService {

    public record ComponentHealth(boolean up, String detail) {}

    private static final long CACHE_MILLIS = 10_000;
    private static final int KAFKA_TIMEOUT_MS = 2_000;

    private final JdbcTemplate jdbcTemplate;
    private final StringRedisTemplate redisTemplate;
    private final KafkaAdmin kafkaAdmin;
    private final boolean virtualThreads;

    private AdminClient kafkaClient;
    private Map<String, ComponentHealth> cached;
    private long cachedAt;

    public SystemHealthService(JdbcTemplate jdbcTemplate,
                               StringRedisTemplate redisTemplate,
                               KafkaAdmin kafkaAdmin,
                               @Value("${spring.threads.virtual.enabled:false}") boolean virtualThreads) {
        this.jdbcTemplate = jdbcTemplate;
        this.redisTemplate = redisTemplate;
        this.kafkaAdmin = kafkaAdmin;
        this.virtualThreads = virtualThreads;
    }

    public synchronized Map<String, ComponentHealth> check() {
        long now = System.currentTimeMillis();
        if (cached != null && now - cachedAt < CACHE_MILLIS) {
            return cached;
        }
        Map<String, ComponentHealth> result = new LinkedHashMap<>();
        result.put("postgres", checkPostgres());
        result.put("redis", checkRedis());
        result.put("kafka", checkKafka());
        result.put("runtime", new ComponentHealth(true,
            "Java " + Runtime.version().feature() + ", virtual threads " + (virtualThreads ? "on" : "off")));
        cached = Collections.unmodifiableMap(result);
        cachedAt = now;
        return cached;
    }

    private ComponentHealth checkPostgres() {
        try {
            Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT current_setting('server_version') AS pg, "
                    + "(SELECT extversion FROM pg_extension WHERE extname = 'vector') AS vector");
            String pg = String.valueOf(row.get("pg")).split(" ")[0];
            Object vector = row.get("vector");
            return new ComponentHealth(true, "PostgreSQL " + pg + (vector != null ? ", pgvector " + vector : ", no pgvector"));
        } catch (Exception e) {
            return down(e);
        }
    }

    private ComponentHealth checkRedis() {
        try {
            String version = redisTemplate.execute((RedisCallback<String>) (RedisConnection c) -> {
                c.ping();
                Properties info = c.serverCommands().info("server");
                return info != null ? info.getProperty("redis_version") : null;
            });
            return new ComponentHealth(true, "Redis" + (version != null ? " " + version : ""));
        } catch (Exception e) {
            return down(e);
        }
    }

    private ComponentHealth checkKafka() {
        try {
            int brokers = kafkaClient()
                .describeCluster(new DescribeClusterOptions().timeoutMs(KAFKA_TIMEOUT_MS))
                .nodes().get(KAFKA_TIMEOUT_MS, TimeUnit.MILLISECONDS).size();
            return new ComponentHealth(brokers > 0, brokers + (brokers == 1 ? " broker" : " brokers"));
        } catch (Exception e) {
            return down(e);
        }
    }

    private AdminClient kafkaClient() {
        if (kafkaClient == null) {
            Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
            config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, KAFKA_TIMEOUT_MS);
            config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, KAFKA_TIMEOUT_MS);
            config.put(AdminClientConfig.CLIENT_ID_CONFIG, "hookshield-health");
            kafkaClient = AdminClient.create(config);
        }
        return kafkaClient;
    }

    private static ComponentHealth down(Exception e) {
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        String reason = root.getClass().getSimpleName();
        return new ComponentHealth(false, "Unreachable (" + reason + ")");
    }

    @PreDestroy
    synchronized void close() {
        if (kafkaClient != null) {
            kafkaClient.close();
        }
    }
}
