package com.hookshield.security;

import com.hookshield.service.HmacSignatureVerifier;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class HmacSignatureVerifierTest {

    private static final String SECRET = "whsec_super_secret_signing_key_12345";
    private static final String PAYLOAD = "{\"event\":\"payment_intent.succeeded\",\"amount\":2000}";

    @Test
    @DisplayName("Should verify valid standard raw HMAC-SHA256 signature")
    void testValidStandardHmacSignature() {
        String hexSignature = HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET);

        boolean isValid = HmacSignatureVerifier.verify(PAYLOAD, SECRET, hexSignature);
        assertThat(isValid).isTrue();
    }

    @Test
    @DisplayName("Should verify GitHub style header prefixed with 'sha256='")
    void testValidGitHubHeaderSignature() {
        String hexSignature = HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET);
        String githubHeader = "sha256=" + hexSignature;

        boolean isValid = HmacSignatureVerifier.verify(PAYLOAD, SECRET, githubHeader);
        assertThat(isValid).isTrue();
    }

    @Test
    @DisplayName("Stripe: HMAC over t + '.' + payload with a fresh timestamp is accepted")
    void testValidStripeHeaderSignature() {
        long now = 1_710_000_000L;
        String stripeHeader = HmacSignatureVerifier.stripeHeader(PAYLOAD, SECRET, now);
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, SECRET, stripeHeader, now + 10, 300)).isTrue();
    }

    @Test
    @DisplayName("Stripe: the old scheme (HMAC over payload only) is rejected")
    void testStripeHeaderSigningOnlyPayloadIsRejected() {
        long now = 1_710_000_000L;
        String wrong = "t=" + now + ",v1=" + HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET);
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, SECRET, wrong, now, 300)).isFalse();
    }

    @Test
    @DisplayName("Stripe: a correctly signed but stale timestamp is rejected (replay protection)")
    void testStripeReplayOutsideTolerance() {
        long signedAt = 1_710_000_000L;
        String header = HmacSignatureVerifier.stripeHeader(PAYLOAD, SECRET, signedAt);
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, SECRET, header, signedAt + 301, 300)).isFalse();
    }

    @Test
    @DisplayName("Stripe: any matching v1 among several is accepted (secret rotation)")
    void testStripeMultipleV1() {
        long now = 1_710_000_000L;
        String good = HmacSignatureVerifier.stripeHeader(PAYLOAD, SECRET, now);
        String header = "t=" + now + ",v1=" + "ab".repeat(32) + "," + good.substring(good.indexOf("v1="));
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, SECRET, header, now, 300)).isTrue();
    }

    @Test
    @DisplayName("Shopify: base64 HMAC over the payload is accepted")
    void testShopifyBase64() {
        String b64 = java.util.Base64.getEncoder().encodeToString(HmacSignatureVerifier.computeHmacSha256(PAYLOAD, SECRET));
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, SECRET, b64)).isTrue();
    }

    @Test
    @DisplayName("Should reject tampered payload with altered content")
    void testRejectTamperedPayload() {
        String hexSignature = HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET);
        String tamperedPayload = "{\"event\":\"payment_intent.succeeded\",\"amount\":999999}";

        boolean isValid = HmacSignatureVerifier.verify(tamperedPayload, SECRET, hexSignature);
        assertThat(isValid).isFalse();
    }

    @Test
    @DisplayName("Should reject invalid signature string")
    void testRejectInvalidSignature() {
        boolean isValid = HmacSignatureVerifier.verify(PAYLOAD, SECRET, "deadbeef0102030405060708");
        assertThat(isValid).isFalse();
    }

    @Test
    @DisplayName("Should reject null or empty arguments safely")
    void testRejectNullArguments() {
        assertThat(HmacSignatureVerifier.verify(null, SECRET, "sig")).isFalse();
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, null, "sig")).isFalse();
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, SECRET, null)).isFalse();
        assertThat(HmacSignatureVerifier.verify(PAYLOAD, SECRET, "   ")).isFalse();
    }
}
