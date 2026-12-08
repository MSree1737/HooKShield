package com.hookshield.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.TreeMap;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;

class ProviderEventIdsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static UnaryOperator<String> headers(String... kv) {
        Map<String, String> m = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (int i = 0; i < kv.length; i += 2) {
            m.put(kv[i], kv[i + 1]);
        }
        return m::get;
    }

    private static String resolve(String provider, UnaryOperator<String> h, String body) throws Exception {
        JsonNode node = MAPPER.readTree(body);
        return ProviderEventIds.resolve(provider, h, node, body);
    }

    @Test
    @DisplayName("Stripe: the event id lives only in the body")
    void stripeBodyId() throws Exception {
        assertThat(resolve("stripe", headers(), "{\"id\":\"evt_123\",\"object\":\"event\"}")).isEqualTo("evt_123");
    }

    @Test
    @DisplayName("GitHub: X-GitHub-Delivery, matched case-insensitively")
    void githubDelivery() throws Exception {
        assertThat(resolve("GITHUB", headers("x-github-delivery", "72d3162e"), "{\"action\":\"opened\"}"))
            .isEqualTo("72d3162e");
    }

    @Test
    @DisplayName("Shopify: X-Shopify-Webhook-Id; the body id is the order, not the event")
    void shopifyWebhookId() throws Exception {
        assertThat(resolve("shopify", headers("X-Shopify-Webhook-Id", "wh-1", "X-Shopify-Event-Id", "ev-1"),
            "{\"id\":4501}")).isEqualTo("wh-1");
    }

    @Test
    @DisplayName("Unknown provider: generic headers, and the body id is never used")
    void genericHeaders() throws Exception {
        assertThat(resolve("acme", headers("webhook-id", "msg_9"), "{\"id\":\"order_1\"}")).isEqualTo("msg_9");
        assertThat(resolve("acme", headers("X-Event-ID", "e1", "webhook-id", "msg_9"), "{}")).isEqualTo("e1");
        assertThat(resolve("acme", headers(), "{\"id\":\"order_1\"}")).startsWith(ProviderEventIds.BODY_HASH_PREFIX);
    }

    @Test
    @DisplayName("No id anywhere: derived from the body, so an identical retry gets the same id")
    void fallbackIsDeterministic() throws Exception {
        String body = "{\"ping\":true}";
        String first = resolve("acme", headers(), body);
        assertThat(resolve("acme", headers(), body)).isEqualTo(first);
        assertThat(resolve("acme", headers(), "{\"ping\":false}")).isNotEqualTo(first);
        assertThat(first.length()).isLessThanOrEqualTo(150);
    }

    @Test
    @DisplayName("Stripe body without an id falls back to generic headers")
    void stripeWithoutBodyId() throws Exception {
        assertThat(resolve("stripe", headers("X-Event-ID", "manual-1"), "{\"type\":\"x\"}")).isEqualTo("manual-1");
    }
}
