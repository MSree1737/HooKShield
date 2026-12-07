package com.hookshield.config;

import org.springframework.boot.autoconfigure.task.TaskExecutionAutoConfiguration;
import org.springframework.boot.web.embedded.tomcat.TomcatProtocolHandlerCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.core.task.support.TaskExecutorAdapter;
import org.springframework.web.client.RestClient;

import java.time.Duration;
import java.util.concurrent.Executors;

/**
 * Java 21 Project Loom configuration: enables lightweight virtual threads
 * for Tomcat request processing, background async executors, and outbound RestClient dispatches.
 */
@Configuration
public class VirtualThreadConfig {

    @Bean(TaskExecutionAutoConfiguration.APPLICATION_TASK_EXECUTOR_BEAN_NAME)
    public AsyncTaskExecutor applicationTaskExecutor() {
        return new TaskExecutorAdapter(Executors.newVirtualThreadPerTaskExecutor());
    }

    @Bean
    public TomcatProtocolHandlerCustomizer<?> protocolHandlerVirtualThreadCustomizer() {
        return protocolHandler -> protocolHandler.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
    }

    /**
     * Dedicated client for subscriber deliveries. It must NOT be built from the shared
     * {@code RestClient.Builder}: Spring AI's OpenAI auto-configuration mutates that builder and
     * installs its own error handler, which turned every subscriber 4xx/5xx into a
     * NonTransientAiException (so all failures were treated as HTTP 500).
     * JDK HttpClient: connection pooling, HTTP/2, and redirects never followed (a redirect to an
     * internal address would bypass the outbound target checks).
     */
    @Bean
    public RestClient subscriberRestClient(
            @org.springframework.beans.factory.annotation.Value("${hookshield.dispatch.connect-timeout:5s}") Duration connectTimeout,
            @org.springframework.beans.factory.annotation.Value("${hookshield.dispatch.read-timeout:10s}") Duration readTimeout) {
        java.net.http.HttpClient httpClient = java.net.http.HttpClient.newBuilder()
            .connectTimeout(connectTimeout)
            .followRedirects(java.net.http.HttpClient.Redirect.NEVER)
            .executor(Executors.newVirtualThreadPerTaskExecutor())
            .build();
        org.springframework.http.client.JdkClientHttpRequestFactory factory =
            new org.springframework.http.client.JdkClientHttpRequestFactory(httpClient);
        factory.setReadTimeout(readTimeout);
        return RestClient.builder().requestFactory(factory).build();
    }
}
