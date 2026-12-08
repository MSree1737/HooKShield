package com.hookshield.service;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/**
 * Signs what HookShield forwards, so a subscriber can tell a real delivery from a forged one.
 *
 * <p>Follows the Standard Webhooks spec (standardwebhooks.com), so subscribers can verify with an
 * existing library (standardwebhooks, svix) instead of custom code:
 * <pre>
 *   webhook-id:        &lt;delivery id&gt;          (same on every retry: subscribers dedupe on it)
 *   webhook-timestamp: &lt;unix seconds&gt;         (time of this attempt: subscribers reject stale ones)
 *   webhook-signature: v1,&lt;base64 HMAC-SHA256 of "id.timestamp.body"&gt;
 * </pre>
 * A secret of the form {@code whsec_<base64>} is base64-decoded to get the key bytes, as the spec
 * requires; any other secret is used as UTF-8 bytes.
 */
public final class OutboundSigner {

    public static final String HEADER_ID = "webhook-id";
    public static final String HEADER_TIMESTAMP = "webhook-timestamp";
    public static final String HEADER_SIGNATURE = "webhook-signature";
    private static final String SECRET_PREFIX = "whsec_";

    private OutboundSigner() {
    }

    /** @return the {@code webhook-signature} header value */
    public static String sign(String secret, String messageId, long timestampSeconds, String body) {
        String signedContent = messageId + "." + timestampSeconds + "." + body;
        byte[] mac = HmacSignatureVerifier.computeHmacSha256(signedContent, keyBytes(secret));
        return "v1," + Base64.getEncoder().encodeToString(mac);
    }

    static byte[] keyBytes(String secret) {
        if (secret.startsWith(SECRET_PREFIX)) {
            try {
                return Base64.getDecoder().decode(secret.substring(SECRET_PREFIX.length()));
            } catch (IllegalArgumentException notBase64) {
                // Not a Standard Webhooks secret after all; fall through to raw bytes.
            }
        }
        return secret.getBytes(StandardCharsets.UTF_8);
    }
}
