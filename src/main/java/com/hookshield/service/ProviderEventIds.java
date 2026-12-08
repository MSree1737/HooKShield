package com.hookshield.service;

import com.fasterxml.jackson.databind.JsonNode;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.function.UnaryOperator;

/**
 * Finds the provider's own event identifier, which is what deduplication keys on.
 *
 * <p>Providers retry a webhook they think was not delivered, and each retry must be recognised
 * as the same event. Every provider puts that identifier somewhere different:
 * <ul>
 *   <li><b>Stripe</b>: only in the body, as {@code "id": "evt_..."}. No header carries it.</li>
 *   <li><b>GitHub</b>: {@code X-GitHub-Delivery}, kept across redeliveries.</li>
 *   <li><b>Shopify</b>: {@code X-Shopify-Webhook-Id}, kept across retries. ({@code X-Shopify-Event-Id}
 *       is shared by every webhook one event triggers, so it would merge different topics.)</li>
 *   <li><b>Others</b>: {@code X-Event-ID}, or the Standard Webhooks / Svix {@code webhook-id} / {@code svix-id}.</li>
 * </ul>
 * The body's {@code id} is used for Stripe only: for most providers it is the id of the
 * <em>resource</em> (an order, a customer), so using it would merge different events about one resource.
 *
 * <p>When nothing identifies the event, the id is derived from the body, so a byte-identical
 * retry is still recognised. (A random id here would make every retry look new.)
 */
public final class ProviderEventIds {

    static final String BODY_HASH_PREFIX = "body-sha256:";
    private static final List<String> GENERIC_HEADERS = List.of("X-Event-ID", "webhook-id", "svix-id");

    private ProviderEventIds() {
    }

    /**
     * @param provider provider name from the ingest URL (case-insensitive)
     * @param header   header lookup by name (case-insensitive, as servlet requests are)
     * @param body     parsed JSON body, may be null
     * @param rawBody  raw body, used for the fallback id
     */
    public static String resolve(String provider, UnaryOperator<String> header, JsonNode body, String rawBody) {
        String fromProvider = switch (provider.toUpperCase(Locale.ROOT)) {
            case "STRIPE" -> stripeEventId(body);
            case "GITHUB" -> header.apply("X-GitHub-Delivery");
            case "SHOPIFY" -> header.apply("X-Shopify-Webhook-Id");
            default -> null;
        };
        if (!isBlank(fromProvider)) {
            return fromProvider.trim();
        }
        for (String name : GENERIC_HEADERS) {
            String value = header.apply(name);
            if (!isBlank(value)) {
                return value.trim();
            }
        }
        return BODY_HASH_PREFIX + sha256Hex(rawBody == null ? "" : rawBody);
    }

    private static String stripeEventId(JsonNode body) {
        if (body == null) {
            return null;
        }
        JsonNode id = body.get("id");
        return id != null && id.isTextual() ? id.asText() : null;
    }

    private static boolean isBlank(String s) {
        return s == null || s.isBlank();
    }

    private static String sha256Hex(String s) {
        try {
            return HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm missing", e);
        }
    }
}
