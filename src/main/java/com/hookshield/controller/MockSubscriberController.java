package com.hookshield.controller;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

/**
 * Built-in fake subscriber for demos and tests (?status=503 or X-Mock-Status: 503).
 * Disabled in the prod profile (hookshield.mock-subscriber.enabled=false).
 */
@RestController
@RequestMapping("/api/v1/webhooks")
@ConditionalOnProperty(name = "hookshield.mock-subscriber.enabled", havingValue = "true", matchIfMissing = true)
public class MockSubscriberController {

    private static final Logger log = LoggerFactory.getLogger(MockSubscriberController.class);

    @PostMapping(value = "/mock-subscriber", consumes = MediaType.ALL_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> mockSubscriber(
            @RequestBody(required = false) String payload,
            @RequestParam(name = "status", required = false) Integer statusCodeParam,
            @RequestHeader(name = "X-Mock-Status", required = false) Integer statusCodeHeader) {
        int status = statusCodeParam != null ? statusCodeParam : (statusCodeHeader != null ? statusCodeHeader : 200);
        if (status < 200 || status > 599) {
            status = 400;
        }
        log.info("Mock subscriber received dispatch: status={}, payload length={}", status, payload != null ? payload.length() : 0);
        if (status >= 400) {
            return ResponseEntity.status(status).body(Map.of("error", "Simulated subscriber failure", "statusCode", status));
        }
        return ResponseEntity.ok(Map.of("status", "success", "received", true));
    }
}
