package com.hookshield.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * SSRF guard for subscriber target endpoints.
 *
 * <p>The caller chooses the target (query param or header), so without this an authenticated
 * sender could make HookShield POST to postgres:5432, redis:6379, the Docker host, or the cloud
 * metadata service at 169.254.169.254. Checks, in order:
 * <ol>
 *   <li>Scheme is https (http only if {@code hookshield.dispatch.allow-http=true}, dev default).</li>
 *   <li>No user-info in the URL; port is not in the internal-services deny list.</li>
 *   <li>If {@code hookshield.dispatch.allowed-hosts} is set, host must match an entry
 *       (exact, or suffix for entries starting with "."). Allow-listed hosts skip the IP checks,
 *       which is how dev/test reach localhost.</li>
 *   <li>Otherwise every resolved address must be public: not loopback, private, link-local,
 *       CGNAT, multicast, unique-local IPv6, or unspecified.</li>
 * </ol>
 * Called at ingress (reject with 400) and again just before each dispatch (DNS may have changed).
 * Remaining gap: DNS rebinding between this check and the HTTP client's own lookup. Closing it
 * fully needs pinning the resolved IP in the HTTP client; listed under "Not verified" in DEPLOY.md.
 */
@Component
public class OutboundTargetValidator {

    private static final Set<Integer> DENIED_PORTS = Set.of(22, 2375, 2376, 5432, 6379, 9092, 9093, 9094, 8081);

    private final boolean allowHttp;
    private final List<String> allowedHosts;

    public OutboundTargetValidator(@Value("${hookshield.dispatch.allow-http:true}") boolean allowHttp,
                                   @Value("${hookshield.dispatch.allowed-hosts:}") List<String> allowedHosts) {
        this.allowHttp = allowHttp;
        this.allowedHosts = allowedHosts.stream()
            .map(String::trim).filter(s -> !s.isEmpty()).map(s -> s.toLowerCase(Locale.ROOT))
            .collect(Collectors.toList());
    }

    /** @return empty if the target is allowed, otherwise a human-readable reason. */
    public Optional<String> check(String target) {
        if (target == null || target.isBlank()) {
            return Optional.of("target endpoint is required");
        }
        URI uri;
        try {
            uri = URI.create(target.trim());
        } catch (IllegalArgumentException e) {
            return Optional.of("target endpoint is not a valid URL");
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!scheme.equals("https") && !(allowHttp && scheme.equals("http"))) {
            return Optional.of(allowHttp ? "target must use http or https" : "target must use https");
        }
        if (uri.getRawUserInfo() != null) {
            return Optional.of("credentials in the target URL are not allowed");
        }
        String host = uri.getHost();
        if (host == null || host.isBlank()) {
            return Optional.of("target endpoint has no host");
        }
        host = host.toLowerCase(Locale.ROOT);
        if (uri.getPort() != -1 && DENIED_PORTS.contains(uri.getPort()) && !isAllowListed(host)) {
            return Optional.of("target port " + uri.getPort() + " is not allowed");
        }
        if (!allowedHosts.isEmpty()) {
            return isAllowListed(host) ? Optional.empty() : Optional.of("target host is not in the allow-list");
        }
        try {
            for (InetAddress address : InetAddress.getAllByName(host)) {
                if (!isPublic(address)) {
                    return Optional.of("target resolves to a non-public address");
                }
            }
        } catch (UnknownHostException e) {
            return Optional.of("target host does not resolve");
        }
        return Optional.empty();
    }

    private boolean isAllowListed(String host) {
        for (String entry : allowedHosts) {
            if (entry.startsWith(".") ? host.endsWith(entry) || host.equals(entry.substring(1)) : host.equals(entry)) {
                return true;
            }
        }
        return false;
    }

    static boolean isPublic(InetAddress a) {
        if (a.isAnyLocalAddress() || a.isLoopbackAddress() || a.isLinkLocalAddress()
                || a.isSiteLocalAddress() || a.isMulticastAddress()) {
            return false;
        }
        byte[] b = a.getAddress();
        if (a instanceof Inet4Address) {
            int first = b[0] & 0xFF, second = b[1] & 0xFF;
            if (first == 0) return false;                                   // 0.0.0.0/8
            if (first == 100 && second >= 64 && second <= 127) return false; // 100.64.0.0/10 CGNAT
            if (first == 192 && second == 0 && (b[2] & 0xFF) == 0) return false; // 192.0.0.0/24
            if (first == 198 && (second == 18 || second == 19)) return false;    // benchmarking
            if (first >= 240) return false;                                  // reserved + broadcast
        } else if (a instanceof Inet6Address) {
            if ((b[0] & 0xFE) == 0xFC) return false;                         // fc00::/7 unique-local
            // IPv4-mapped (::ffff:a.b.c.d): judge the embedded IPv4 address
            boolean mapped = true;
            for (int i = 0; i < 10; i++) mapped &= b[i] == 0;
            if (mapped && (b[10] & 0xFF) == 0xFF && (b[11] & 0xFF) == 0xFF) {
                try {
                    return isPublic(InetAddress.getByAddress(new byte[]{b[12], b[13], b[14], b[15]}));
                } catch (UnknownHostException e) {
                    return false;
                }
            }
        }
        return true;
    }
}
