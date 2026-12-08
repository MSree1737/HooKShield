package com.hookshield.service;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class OutboundTargetValidatorTest {

    private final OutboundTargetValidator prod = new OutboundTargetValidator(false, List.of());
    private final OutboundTargetValidator dev = new OutboundTargetValidator(true, List.of());

    @Test
    @DisplayName("Internal and metadata targets are rejected")
    void rejectsInternalTargets() {
        for (String target : List.of(
                "http://169.254.169.254/latest/meta-data/",
                "https://127.0.0.1/hook",
                "https://localhost/hook",
                "https://10.0.0.5/hook",
                "https://172.18.0.3/hook",
                "https://192.168.1.10/hook",
                "https://100.64.1.1/hook",
                "https://[::1]/hook",
                "https://[fd00::1]/hook",
                "https://[::ffff:127.0.0.1]/hook",
                "https://0.0.0.0/hook")) {
            assertThat(dev.check(target)).as(target).isPresent();
        }
    }

    @Test
    @DisplayName("Prod requires https; credentials and internal ports are rejected")
    void schemeAndUrlRules() {
        assertThat(prod.check("http://93.184.215.14/hook")).isPresent();
        assertThat(prod.check("https://user:pw@93.184.215.14/hook")).isPresent();
        assertThat(dev.check("https://93.184.215.14:6379/")).isPresent();
        assertThat(prod.check("gopher://93.184.215.14/")).isPresent();
        assertThat(prod.check("")).isPresent();
    }

    @Test
    @DisplayName("A public IP over https is allowed")
    void allowsPublic() {
        assertThat(prod.check("https://93.184.215.14/hook")).isEmpty();
    }

    @Test
    @DisplayName("Allow-list: exact and suffix entries; everything else rejected")
    void allowList() {
        OutboundTargetValidator v = new OutboundTargetValidator(false, List.of("hooks.acme.com", ".partner.io"));
        assertThat(v.check("https://hooks.acme.com/x")).isEmpty();
        assertThat(v.check("https://eu.partner.io/x")).isEmpty();
        assertThat(v.check("https://evil.com/x")).isPresent();
        assertThat(v.check("https://acme.com.evil.com/x")).isPresent();
    }
}
