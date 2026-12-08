package com.hookshield.controller;

import com.hookshield.domain.record.WebhookIngestPayload;
import com.hookshield.service.*;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.mockito.ArgumentCaptor;
import org.springframework.http.MediaType;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.web.servlet.MockMvc;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@WebMvcTest(WebhookIngressController.class)
class WebhookIngressControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private TenantSecretCacheService secretCacheService;

    @MockBean
    private RateLimitingService rateLimitingService;

    @MockBean
    private WebhookProducerService producerService;

    @MockBean
    private MetricsService metricsService;

    private static final String SECRET = "whsec_test_secret_12345";
    private static final String PAYLOAD = "{\"event\":\"charge.succeeded\",\"amount\":1000}";

    @MockBean
    private com.hookshield.service.OutboundTargetValidator targetValidator;

    @org.junit.jupiter.api.BeforeEach
    void allowTargets() {
        when(targetValidator.check(any())).thenReturn(Optional.empty());
    }

    private static final String TARGET = "https://subscriber.example.com/hook";

    @Test
    @DisplayName("Should accept valid webhook, return HTTP 202 Accepted and X-HookShield-Delivery-ID header")
    void testSuccessfulIngestionFastAck() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String provider = "stripe";
        String validSignature = HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET);

        TenantSecretCacheService.CachedProviderConfig config = new TenantSecretCacheService.CachedProviderConfig(
            tenantId, "STRIPE", SECRET, "Stripe-Signature", 500, 1000, null, null
        );

        when(secretCacheService.getConfig(tenantId, provider)).thenReturn(Optional.of(config));
        when(rateLimitingService.tryAcquire(eq(tenantId), anyInt(), anyInt())).thenReturn(true);
        when(producerService.sendInboundRaw(any(WebhookIngestPayload.class), eq(false)))
            .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        mockMvc.perform(post("/api/v1/webhooks/ingest/{tenantId}/{provider}", tenantId, provider)
                .contentType(MediaType.APPLICATION_JSON)
                .header("Stripe-Signature", validSignature)
                .header("X-Event-ID", "evt_stripe_100")
                .header("X-HookShield-Target-Endpoint", TARGET)
                .content(PAYLOAD))
            .andExpect(status().isAccepted())
            .andExpect(header().exists("X-HookShield-Delivery-ID"))
            .andExpect(jsonPath("$.status").value("ACCEPTED"))
            .andExpect(jsonPath("$.deliveryId").exists());

        verify(producerService).sendInboundRaw(any(WebhookIngestPayload.class), eq(false));
        verify(metricsService).incrementIngested(tenantId.toString(), provider);
    }

    @Test
    @DisplayName("Should return HTTP 429 when tenant rate limit is breached")
    void testRateLimitBreached() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String provider = "stripe";

        TenantSecretCacheService.CachedProviderConfig config = new TenantSecretCacheService.CachedProviderConfig(
            tenantId, "STRIPE", SECRET, "Stripe-Signature", 500, 1000, null, null
        );

        when(secretCacheService.getConfig(tenantId, provider)).thenReturn(Optional.of(config));
        when(rateLimitingService.tryAcquire(eq(tenantId), anyInt(), anyInt())).thenReturn(false);

        mockMvc.perform(post("/api/v1/webhooks/ingest/{tenantId}/{provider}", tenantId, provider)
                .contentType(MediaType.APPLICATION_JSON)
                .header("Stripe-Signature", HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET))
                .content(PAYLOAD))
            .andExpect(status().isTooManyRequests())
            .andExpect(header().string("Retry-After", "1"))
            .andExpect(jsonPath("$.error").value("Rate limit quota exceeded for tenant"));

        verifyNoInteractions(producerService);
    }

    @Test
    @DisplayName("Should return HTTP 401 when signature verification fails")
    void testInvalidSignature() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String provider = "stripe";

        TenantSecretCacheService.CachedProviderConfig config = new TenantSecretCacheService.CachedProviderConfig(
            tenantId, "STRIPE", SECRET, "Stripe-Signature", 500, 1000, null, null
        );

        when(secretCacheService.getConfig(tenantId, provider)).thenReturn(Optional.of(config));
        when(rateLimitingService.tryAcquire(eq(tenantId), anyInt(), anyInt())).thenReturn(true);

        mockMvc.perform(post("/api/v1/webhooks/ingest/{tenantId}/{provider}", tenantId, provider)
                .contentType(MediaType.APPLICATION_JSON)
                .header("Stripe-Signature", "invalid_bad_sig_hex_123")
                .content(PAYLOAD))
            .andExpect(status().isUnauthorized())
            .andExpect(jsonPath("$.error").value("Invalid cryptographic signature"));

        verifyNoInteractions(producerService);
        // Unauthenticated requests must not spend the tenant's rate-limit budget.
        verifyNoInteractions(rateLimitingService);
    }

    @Test
    @DisplayName("Should return HTTP 400 when the target endpoint fails the SSRF check")
    void testBlockedTarget() throws Exception {
        UUID tenantId = UUID.randomUUID();
        when(secretCacheService.getConfig(tenantId, "github")).thenReturn(Optional.of(
            new TenantSecretCacheService.CachedProviderConfig(tenantId, "GITHUB", SECRET, "X-Hub-Signature-256", 500, 1000, null, null)));
        when(rateLimitingService.tryAcquire(eq(tenantId), anyInt(), anyInt())).thenReturn(true);
        when(targetValidator.check("http://169.254.169.254/latest/meta-data"))
            .thenReturn(Optional.of("target resolves to a non-public address"));

        mockMvc.perform(post("/api/v1/webhooks/ingest/{tenantId}/{provider}", tenantId, "github")
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Hub-Signature-256", "sha256=" + HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET))
                .header("X-HookShield-Target-Endpoint", "http://169.254.169.254/latest/meta-data")
                .content(PAYLOAD))
            .andExpect(status().isBadRequest());

        verifyNoInteractions(producerService);
    }

    @Test
    @DisplayName("Should return HTTP 400 for a signed but non-JSON body")
    void testNonJsonBody() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String body = "not json";
        when(secretCacheService.getConfig(tenantId, "github")).thenReturn(Optional.of(
            new TenantSecretCacheService.CachedProviderConfig(tenantId, "GITHUB", SECRET, "X-Hub-Signature-256", 500, 1000, null, null)));
        when(rateLimitingService.tryAcquire(eq(tenantId), anyInt(), anyInt())).thenReturn(true);

        mockMvc.perform(post("/api/v1/webhooks/ingest/{tenantId}/{provider}", tenantId, "github")
                .contentType(MediaType.TEXT_PLAIN)
                .header("X-Hub-Signature-256", "sha256=" + HmacSignatureVerifier.computeHmacSha256Hex(body, SECRET))
                .header("X-HookShield-Target-Endpoint", TARGET)
                .content(body))
            .andExpect(status().isBadRequest());

        verifyNoInteractions(producerService);
    }

    @Test
    @DisplayName("Should return HTTP 401 when tenant provider configuration is missing")
    void testMissingTenantConfig() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String provider = "unknown_provider";

        when(secretCacheService.getConfig(tenantId, provider)).thenReturn(Optional.empty());

        mockMvc.perform(post("/api/v1/webhooks/ingest/{tenantId}/{provider}", tenantId, provider)
                .contentType(MediaType.APPLICATION_JSON)
                .content(PAYLOAD))
            .andExpect(status().isUnauthorized());

        verifyNoInteractions(producerService);
    }

    private WebhookIngestPayload ingestAndCapture(UUID tenantId, String provider,
                                                  TenantSecretCacheService.CachedProviderConfig config,
                                                  String body, String signature, String... extraHeaders) throws Exception {
        when(secretCacheService.getConfig(tenantId, provider)).thenReturn(Optional.of(config));
        when(rateLimitingService.tryAcquire(eq(tenantId), anyInt(), anyInt())).thenReturn(true);
        when(producerService.sendInboundRaw(any(WebhookIngestPayload.class), eq(false)))
            .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        var req = post("/api/v1/webhooks/ingest/{tenantId}/{provider}", tenantId, provider)
            .contentType(MediaType.APPLICATION_JSON)
            .header(config.headerSignatureKey(), signature)
            .content(body);
        for (int i = 0; i < extraHeaders.length; i += 2) {
            req = req.header(extraHeaders[i], extraHeaders[i + 1]);
        }
        mockMvc.perform(req).andExpect(status().isAccepted());

        ArgumentCaptor<WebhookIngestPayload> captor = ArgumentCaptor.forClass(WebhookIngestPayload.class);
        verify(producerService).sendInboundRaw(captor.capture(), eq(false));
        return captor.getValue();
    }

    @Test
    @DisplayName("A real Stripe webhook (no event-id header) is keyed on the evt_ id in its body")
    void testStripeEventIdFromBody() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String body = "{\"id\":\"evt_1PqRsT\",\"type\":\"payment_intent.succeeded\"}";
        String sig = HmacSignatureVerifier.stripeHeader(body, SECRET, System.currentTimeMillis() / 1000);

        WebhookIngestPayload sent = ingestAndCapture(tenantId, "stripe",
            new TenantSecretCacheService.CachedProviderConfig(tenantId, "STRIPE", SECRET, "Stripe-Signature", 500, 1000, null, null),
            body, sig);

        assertThat(sent.externalEventId()).isEqualTo("evt_1PqRsT");
    }

    @Test
    @DisplayName("A Shopify webhook is keyed on X-Shopify-Webhook-Id, not the order id in its body")
    void testShopifyWebhookId() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String body = "{\"id\":820982911946154508,\"email\":\"jon@example.com\"}";
        String sig = java.util.Base64.getEncoder().encodeToString(HmacSignatureVerifier.computeHmacSha256(body, SECRET));

        WebhookIngestPayload sent = ingestAndCapture(tenantId, "shopify",
            new TenantSecretCacheService.CachedProviderConfig(tenantId, "SHOPIFY", SECRET, "X-Shopify-Hmac-Sha256", 500, 1000, null, null),
            body, sig, "X-Shopify-Webhook-Id", "b54557e4-bdd9-4b37-8a5f-bf7d70bcd043");

        assertThat(sent.externalEventId()).isEqualTo("b54557e4-bdd9-4b37-8a5f-bf7d70bcd043");
    }

    @Test
    @DisplayName("The integration's configured target wins over a target named in the request")
    void testConfiguredTargetWins() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String configured = "https://hooks.acme.example/github";
        String sig = "sha256=" + HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET);

        WebhookIngestPayload sent = ingestAndCapture(tenantId, "github",
            new TenantSecretCacheService.CachedProviderConfig(tenantId, "GITHUB", SECRET, "X-Hub-Signature-256", 500, 1000, configured, null),
            PAYLOAD, sig, "X-HookShield-Target-Endpoint", "https://attacker.example/steal");

        assertThat(sent.targetEndpoint()).isEqualTo(configured);
        verify(targetValidator, never()).check("https://attacker.example/steal");
    }

    @Test
    @DisplayName("Inbound Standard Webhooks headers are not forwarded (HookShield sets its own)")
    void testSpoofedOutboundHeadersStripped() throws Exception {
        UUID tenantId = UUID.randomUUID();
        String sig = "sha256=" + HmacSignatureVerifier.computeHmacSha256Hex(PAYLOAD, SECRET);

        WebhookIngestPayload sent = ingestAndCapture(tenantId, "github",
            new TenantSecretCacheService.CachedProviderConfig(tenantId, "GITHUB", SECRET, "X-Hub-Signature-256", 500, 1000, null, null),
            PAYLOAD, sig, "webhook-signature", "v1,forged", "X-GitHub-Delivery", "d-1");

        assertThat(sent.headers().keySet()).noneMatch(h -> h.equalsIgnoreCase("webhook-signature"));
        assertThat(sent.externalEventId()).isEqualTo("d-1");
    }
}
