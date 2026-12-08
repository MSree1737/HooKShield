package com.hookshield.config;

import com.hookshield.domain.enums.FailureCategory;
import com.hookshield.domain.record.FailureDiagnosis;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.model.Generation;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.document.Document;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.ai.embedding.EmbeddingRequest;
import org.springframework.ai.embedding.EmbeddingResponse;
import org.springframework.ai.embedding.Embedding;
import org.springframework.ai.openai.OpenAiEmbeddingModel;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * Spring AI configuration for LLM-driven triage and pgvector semantic embeddings.
 * Supports production OpenAI integrations as well as zero-downtime resilient fallbacks
 * for air-gapped or test environments.
 */
@Configuration
public class SpringAiConfig {

    private static final Logger log = LoggerFactory.getLogger(SpringAiConfig.class);
    public static final int EMBEDDING_DIMENSION = 1536;

    /** What DLQ triage is really running on, so the dashboard does not call rule-based output "AI". */
    public record AiMode(boolean llmDiagnosis, boolean modelEmbeddings) {
        public String diagnosisLabel() {
            return llmDiagnosis ? "LLM diagnosis" : "Rule-based diagnosis (no LLM configured)";
        }

        public String embeddingLabel() {
            return modelEmbeddings ? "OpenAI embeddings" : "Local word-hash embeddings";
        }
    }

    @Bean
    public AiMode aiMode(ObjectProvider<ChatModel> chatModelProvider,
                         ObjectProvider<OpenAiEmbeddingModel> embeddingModelProvider,
                         @Value("${hookshield.ai.mock-enabled:false}") boolean mockEnabled,
                         @Value("${spring.ai.openai.api-key:demo-key-for-local-dev}") String openAiApiKey) {
        boolean real = !mockEnabled && !isPlaceholderKey(openAiApiKey);
        return new AiMode(real && chatModelProvider.getIfAvailable() != null,
            real && embeddingModelProvider.getIfAvailable() != null);
    }

    static boolean isPlaceholderKey(String key) {
        return key == null || key.isBlank() || key.startsWith("demo-") || key.startsWith("test-");
    }

    @Bean
    @Primary
    public ChatClient chatClient(ObjectProvider<ChatModel> chatModelProvider,
                                 @Value("${hookshield.ai.mock-enabled:false}") boolean mockEnabled,
                                 @Value("${hookshield.ai.require-provider:false}") boolean requireProvider,
                                 @Value("${spring.ai.openai.api-key:demo-key-for-local-dev}") String openAiApiKey) {
        boolean isPlaceholderKey = openAiApiKey == null || openAiApiKey.isBlank()
            || openAiApiKey.startsWith("demo-") || openAiApiKey.startsWith("test-");

        // Prod must choose explicitly: a real key, or HOOKSHIELD_AI_MOCK_ENABLED=true for
        // rule-based triage. It must never fall back to the mock silently because a key is missing.
        if (requireProvider && !mockEnabled && isPlaceholderKey) {
            throw new IllegalStateException("OPENAI_API_KEY is not set. Set a real key, or set "
                + "HOOKSHIELD_AI_MOCK_ENABLED=true to run with rule-based (non-LLM) triage.");
        }

        if (!mockEnabled && !isPlaceholderKey) {
            ChatModel chatModel = chatModelProvider.getIfAvailable();
            if (chatModel != null) {
                log.info("Configuring production Spring AI ChatClient with model: {}", chatModel.getClass().getSimpleName());
                return ChatClient.builder(chatModel).build();
            }
        }
        log.info("Configuring resilient fallback ChatClient (mockEnabled={}, placeholderKey={})", mockEnabled, isPlaceholderKey);
        return createFallbackChatClient();
    }

    @Bean
    @Primary
    public EmbeddingModel embeddingModel(ObjectProvider<OpenAiEmbeddingModel> openAiEmbeddingModelProvider,
                                         @Value("${hookshield.ai.mock-enabled:false}") boolean mockEnabled,
                                         @Value("${spring.ai.openai.api-key:demo-key-for-local-dev}") String openAiApiKey) {
        EmbeddingModel fallbackModel = createFallbackEmbeddingModel();
        boolean isPlaceholderKey = openAiApiKey == null || openAiApiKey.isBlank()
            || openAiApiKey.startsWith("demo-") || openAiApiKey.startsWith("test-");

        if (mockEnabled || isPlaceholderKey) {
            log.info("Configuring 1536-dimensional deterministic vector embedding model (mockEnabled={}, placeholderKey={})",
                mockEnabled, isPlaceholderKey);
            return fallbackModel;
        }

        OpenAiEmbeddingModel openAiModel = openAiEmbeddingModelProvider.getIfAvailable();
        if (openAiModel != null) {
            // No fallback here on purpose: mixing hash-based vectors into a space of real
            // embeddings corrupts cosine clustering. A failed call throws; AiDiagnosticService
            // then records the incident without a cluster.
            log.info("Configuring OpenAI EmbeddingModel for semantic clustering");
            return openAiModel;
        }

        log.info("Configuring 1536-dimensional deterministic vector embedding model as missing bean fallback");
        return fallbackModel;
    }

    private static ChatClient createFallbackChatClient() {
        ChatModel mockModel = new ChatModel() {
            @Override
            public ChatResponse call(Prompt prompt) {
                String promptText = prompt.getContents().toLowerCase();
                FailureCategory category;
                boolean safeToReplay;
                int confidence;
                String analysis;
                String remediation;

                if (promptText.contains("timeout") || promptText.contains("connection refused") || promptText.contains("503")) {
                    category = FailureCategory.EPHEMERAL_NETWORK;
                    safeToReplay = true;
                    confidence = 94;
                    analysis = "Downstream target endpoint suffered transient network disconnection or gateway timeout.";
                    remediation = "Permit downstream service cooling interval, then trigger automated retry.";
                } else if (promptText.contains("401") || promptText.contains("403") || promptText.contains("unauthorized")) {
                    category = FailureCategory.AUTH_FAILURE;
                    safeToReplay = false;
                    confidence = 98;
                    analysis = "Downstream endpoint rejected webhook due to expired or invalid subscriber credentials.";
                    remediation = "Rotate tenant subscriber token before attempting manual replay.";
                } else if (promptText.contains("json") || promptText.contains("deserialize") || promptText.contains("schema") || promptText.contains("422")) {
                    category = FailureCategory.SCHEMA_MISMATCH;
                    safeToReplay = false;
                    confidence = 92;
                    analysis = "Inbound webhook payload structure was rejected by subscriber contract schema validator.";
                    remediation = "Review subscriber OpenAPI contract and patch schema transformer.";
                } else {
                    category = FailureCategory.INTERNAL_SERVER_ERROR;
                    safeToReplay = true;
                    confidence = 88;
                    analysis = "Downstream server returned HTTP 500 Internal Server Error.";
                    remediation = "Inspect downstream service application logs and re-dispatch once healthy.";
                }

                String jsonResponse = String.format("""
                    {
                      "failureCategory": "%s",
                      "confidenceScore": %d,
                      "isSafeToAutoReplay": %s,
                      "rootCauseAnalysis": "%s",
                      "recommendedRemediation": "%s"
                    }
                    """, category.name(), confidence, safeToReplay, analysis, remediation);

                return new ChatResponse(List.of(new Generation(new org.springframework.ai.chat.messages.AssistantMessage(jsonResponse))));
            }
        };

        return ChatClient.builder(mockModel).build();
    }

    private static EmbeddingModel createFallbackEmbeddingModel() {
        return new EmbeddingModel() {
            @Override
            public EmbeddingResponse call(EmbeddingRequest request) {
                List<Embedding> embeddings = new ArrayList<>();
                List<String> instructions = request.getInstructions();
                for (int i = 0; i < instructions.size(); i++) {
                    embeddings.add(new Embedding(embed(instructions.get(i)), i));
                }
                return new EmbeddingResponse(embeddings);
            }

            @Override
            public float[] embed(Document document) {
                return embed(document.getText());
            }

            @Override
            public float[] embed(String text) {
                return generateDeterministicVector(text, EMBEDDING_DIMENSION);
            }

            @Override
            public int dimensions() {
                return EMBEDDING_DIMENSION;
            }
        };
    }

    /**
     * Local stand-in for a real embedding model (no API key, or mock mode): a feature-hashing
     * vectorizer. Each lower-cased word and each pair of adjacent words is hashed to one of the
     * {@code dimensions} slots (with a hashed sign), and the vector is L2-normalised.
     *
     * <p>Texts that share most of their words get a high cosine similarity, so the same failure
     * reported with small differences lands in the same cluster; identical texts give identical
     * vectors. (Hashing the whole text instead would make any one-character change produce an
     * unrelated vector, and nothing would ever cluster.) It has no notion of meaning: synonyms
     * do not match. Real embeddings are used whenever an OpenAI key is configured.
     */
    public static float[] generateDeterministicVector(String text, int dimensions) {
        float[] vector = new float[dimensions];
        String[] tokens = (text != null ? text : "").toLowerCase(Locale.ROOT).split("[^a-z0-9<>]+");
        String previous = null;
        for (String token : tokens) {
            if (token.isEmpty()) {
                continue;
            }
            addFeature(vector, "w:" + token, 1.0f);
            if (previous != null) {
                addFeature(vector, "b:" + previous + " " + token, 1.0f);
            }
            previous = token;
        }
        double sumSquares = 0.0;
        for (float v : vector) {
            sumSquares += v * v;
        }
        if (sumSquares == 0.0) {
            vector[0] = 1.0f; // empty text: a fixed unit vector rather than an all-zero one
            return vector;
        }
        float norm = (float) Math.sqrt(sumSquares);
        for (int i = 0; i < dimensions; i++) {
            vector[i] /= norm;
        }
        return vector;
    }

    private static void addFeature(float[] vector, String feature, float weight) {
        byte[] h = sha256(feature);
        int index = Math.floorMod(((h[0] & 0xFF) << 24) | ((h[1] & 0xFF) << 16) | ((h[2] & 0xFF) << 8) | (h[3] & 0xFF),
            vector.length);
        vector[index] += (h[4] & 1) == 0 ? weight : -weight;
    }

    private static byte[] sha256(String s) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm missing", e);
        }
    }
}
