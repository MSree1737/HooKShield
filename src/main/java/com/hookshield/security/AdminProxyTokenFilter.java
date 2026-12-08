package com.hookshield.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * Second lock on the operator APIs and dashboard UI.
 *
 * <p>The first lock is Caddy basic auth. After authenticating, Caddy sets
 * {@code X-HookShield-Admin-Token} (and strips any client-supplied copy). This filter rejects
 * admin requests without the right token, so the admin API stays closed even if the app port is
 * reached without going through Caddy (another container on the network, a misconfigured
 * publish, a future second proxy). Disabled when {@code hookshield.admin.proxy-token} is empty
 * (local dev). Ingress, the mock subscriber and /actuator/health are not admin paths.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class AdminProxyTokenFilter extends OncePerRequestFilter {

    public static final String HEADER = "X-HookShield-Admin-Token";

    private final byte[] expected;

    public AdminProxyTokenFilter(@Value("${hookshield.admin.proxy-token:}") String token) {
        this.expected = token == null || token.isBlank() ? null : token.getBytes(StandardCharsets.UTF_8);
    }

    static boolean isAdminPath(String path) {
        if (path.startsWith("/api/v1/webhooks/") || path.equals("/actuator/health")
                || path.startsWith("/actuator/health/")) {
            return false;
        }
        return true; // dashboard + DLQ APIs, static UI, any other actuator endpoint
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return expected == null || !isAdminPath(request.getRequestURI());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String provided = request.getHeader(HEADER);
        if (provided == null || !MessageDigest.isEqual(expected, provided.getBytes(StandardCharsets.UTF_8))) {
            response.sendError(HttpServletResponse.SC_FORBIDDEN);
            return;
        }
        chain.doFilter(request, response);
    }
}
