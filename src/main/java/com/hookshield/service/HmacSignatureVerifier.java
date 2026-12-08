package com.hookshield.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

/**
 * Constant-time HMAC-SHA256 webhook signature verification.
 *
 * <p>Supported header formats:
 * <ul>
 *   <li><b>Stripe</b> {@code t=<unix>,v1=<hex>[,v1=<hex>]}: HMAC over {@code t + "." + payload};
 *       the timestamp must be within the tolerance (default 300s) to block replayed requests.
 *       Any of several {@code v1} values may match (Stripe sends more than one during secret rotation).</li>
 *   <li><b>GitHub</b> {@code sha256=<hex>}: HMAC over the payload.</li>
 *   <li><b>Shopify</b> base64 HMAC over the payload, or a bare hex HMAC (generic providers).</li>
 * </ul>
 */
public final class HmacSignatureVerifier {

    private static final Logger log = LoggerFactory.getLogger(HmacSignatureVerifier.class);
    private static final String HMAC_SHA256_ALGORITHM = "HmacSHA256";
    private static final HexFormat HEX_FORMAT = HexFormat.of();
    public static final long DEFAULT_TOLERANCE_SECONDS = 300;

    private HmacSignatureVerifier() {
    }

    public static boolean verify(String payload, String secret, String providedSignature) {
        return verify(payload, secret, providedSignature, System.currentTimeMillis() / 1000, DEFAULT_TOLERANCE_SECONDS);
    }

    /**
     * @param nowEpochSeconds  current time, injectable for tests
     * @param toleranceSeconds maximum age/skew of a Stripe-style timestamp
     */
    public static boolean verify(String payload, String secret, String providedSignature,
                                 long nowEpochSeconds, long toleranceSeconds) {
        if (payload == null || secret == null || secret.isEmpty()
                || providedSignature == null || providedSignature.isBlank()) {
            return false;
        }
        try {
            String header = providedSignature.trim();
            if (isStripeFormat(header)) {
                return verifyStripe(payload, secret, header, nowEpochSeconds, toleranceSeconds);
            }
            String value = header.startsWith("sha256=") ? header.substring("sha256=".length()).trim() : header;
            byte[] provided = parseSignatureBytes(value);
            return provided != null && MessageDigest.isEqual(computeHmacSha256(payload, secret), provided);
        } catch (Exception e) {
            log.warn("HMAC verification failed due to exception: {}", e.getMessage());
            return false;
        }
    }

    private static boolean isStripeFormat(String header) {
        return header.startsWith("t=") && header.contains("v1=");
    }

    private static boolean verifyStripe(String payload, String secret, String header,
                                        long nowEpochSeconds, long toleranceSeconds) {
        Long timestamp = null;
        List<String> v1 = new ArrayList<>();
        for (String part : header.split(",")) {
            String p = part.trim();
            if (p.startsWith("t=")) {
                timestamp = Long.parseLong(p.substring(2).trim());
            } else if (p.startsWith("v1=")) {
                v1.add(p.substring(3).trim());
            }
        }
        if (timestamp == null || v1.isEmpty()) {
            return false;
        }
        if (Math.abs(nowEpochSeconds - timestamp) > toleranceSeconds) {
            log.warn("Rejecting Stripe-style signature: timestamp {} outside {}s tolerance", timestamp, toleranceSeconds);
            return false;
        }
        byte[] expected = computeHmacSha256(timestamp + "." + payload, secret);
        boolean match = false;
        for (String candidate : v1) {
            byte[] provided = parseHex(candidate);
            // Evaluate every candidate (no early exit) to keep timing independent of position.
            match |= provided != null && MessageDigest.isEqual(expected, provided);
        }
        return match;
    }

    public static byte[] computeHmacSha256(String payload, String secret) {
        return computeHmacSha256(payload, secret.getBytes(StandardCharsets.UTF_8));
    }

    public static byte[] computeHmacSha256(String payload, byte[] key) {
        try {
            Mac mac = Mac.getInstance(HMAC_SHA256_ALGORITHM);
            mac.init(new SecretKeySpec(key, HMAC_SHA256_ALGORITHM));
            return mac.doFinal(payload.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException | InvalidKeyException e) {
            throw new IllegalStateException("Failed to calculate HMAC-SHA256", e);
        }
    }

    public static String computeHmacSha256Hex(String payload, String secret) {
        return HEX_FORMAT.formatHex(computeHmacSha256(payload, secret));
    }

    /** Builds a Stripe-format header for the given time (used by tests and the dev simulator). */
    public static String stripeHeader(String payload, String secret, long epochSeconds) {
        return "t=" + epochSeconds + ",v1=" + computeHmacSha256Hex(epochSeconds + "." + payload, secret);
    }

    private static byte[] parseHex(String s) {
        try {
            return HEX_FORMAT.parseHex(s);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    private static byte[] parseSignatureBytes(String value) {
        byte[] hex = parseHex(value);
        if (hex != null) {
            return hex;
        }
        try {
            return Base64.getDecoder().decode(value);
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
