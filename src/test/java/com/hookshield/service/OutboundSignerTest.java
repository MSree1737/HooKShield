package com.hookshield.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class OutboundSignerTest {

    @Test
    @DisplayName("Matches the Standard Webhooks reference test vector")
    void standardWebhooksVector() {
        // From the Standard Webhooks / Svix reference libraries' test suites.
        String sig = OutboundSigner.sign(
            "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
            "msg_p5jXN8AQM9LWM0D4loKWxJek",
            1614265330L,
            "{\"test\": 2432232314}");
        assertThat(sig).isEqualTo("v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
    }

    @Test
    @DisplayName("Signature covers id, timestamp and body")
    void coversAllParts() {
        String base = OutboundSigner.sign("whsec_c2VjcmV0", "id1", 100, "{}");
        assertThat(OutboundSigner.sign("whsec_c2VjcmV0", "id2", 100, "{}")).isNotEqualTo(base);
        assertThat(OutboundSigner.sign("whsec_c2VjcmV0", "id1", 101, "{}")).isNotEqualTo(base);
        assertThat(OutboundSigner.sign("whsec_c2VjcmV0", "id1", 100, "{ }")).isNotEqualTo(base);
    }

    @Test
    @DisplayName("whsec_ secrets are base64-decoded; others are used as raw bytes")
    void keyBytes() {
        assertThat(OutboundSigner.keyBytes("whsec_c2VjcmV0")).isEqualTo("secret".getBytes(StandardCharsets.UTF_8));
        assertThat(OutboundSigner.keyBytes("plain")).isEqualTo("plain".getBytes(StandardCharsets.UTF_8));
        assertThat(OutboundSigner.keyBytes("whsec_not*base64")).isEqualTo("whsec_not*base64".getBytes(StandardCharsets.UTF_8));
    }
}
