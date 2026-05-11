/*
 * Copyright (c) 2026 Aryamind SARL. All rights reserved.
 *
 * This file is part of Onde commercial software.
 * Use is governed by the proprietary license at the repository root
 * (see LICENSE file). Commercial license terms apply.
 *
 * Unauthorized copying, distribution, modification, or use of this
 * file, via any medium, is strictly prohibited.
 */
package io.onde.store.license;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.JWSSigner;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.interfaces.RSAPrivateKey;
import java.security.interfaces.RSAPublicKey;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Base64;
import java.util.Date;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link LicenseVerifier} (08.01 Phase 3). The JWT roundtrip tests generate a
 * fresh RSA keypair per test class so unit-test correctness is not coupled to the bundled
 * license-public-key.pem (which rotates on operator key rotation). The bundled production PEM
 * is exercised separately by {@link #bundledPublicKeyParsesCleanly()} as a shape smoke test.
 */
class LicenseVerifierTest {

    private static KeyPair keyPair;
    private static String publicKeyPem;

    @BeforeAll
    static void generateKeyPair() throws Exception {
        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(2048);
        keyPair = gen.generateKeyPair();
        publicKeyPem = pemEncode((RSAPublicKey) keyPair.getPublic());
    }

    @Test
    void acceptsValidSignedJwtAndDecodesClaims() throws Exception {
        Instant now = Instant.parse("2026-05-09T12:00:00Z");
        Instant exp = now.plusSeconds(86_400L);
        String jwt =
                signJwt(
                        new JWTClaimsSet.Builder()
                                .subject("acme-corp")
                                .claim("customer_id", "acme-corp")
                                .claim("tier", "growth")
                                .claim("nodes", 5)
                                .claim("events_per_month", 50_000_000L)
                                .expirationTime(Date.from(exp))
                                .build());
        LicenseVerifier verifier =
                new LicenseVerifier(publicKeyPem, Clock.fixed(now, ZoneOffset.UTC));

        LicenseKey decoded = verifier.verify(jwt);

        assertThat(decoded.customerId()).isEqualTo("acme-corp");
        assertThat(decoded.tier()).isEqualTo("growth");
        assertThat(decoded.expiresAt()).isEqualTo(exp);
        assertThat(decoded.maxNodes()).isEqualTo(5L);
        assertThat(decoded.maxEventsPerMonth()).isEqualTo(50_000_000L);
        assertThat(decoded.isExpired(now)).isFalse();
    }

    @Test
    void rejectsExpiredJwt() throws Exception {
        Instant now = Instant.parse("2026-05-09T12:00:00Z");
        Instant exp = now.minusSeconds(60L);
        String jwt =
                signJwt(
                        new JWTClaimsSet.Builder()
                                .claim("customer_id", "acme-corp")
                                .claim("tier", "growth")
                                .expirationTime(Date.from(exp))
                                .build());
        LicenseVerifier verifier =
                new LicenseVerifier(publicKeyPem, Clock.fixed(now, ZoneOffset.UTC));

        assertThatThrownBy(() -> verifier.verify(jwt))
                .isInstanceOf(LicenseVerificationException.class)
                .hasMessageContaining("expired")
                .hasMessageContaining(LicenseVerifier.SUPPORT_CONTACT);
    }

    @Test
    void bundledPublicKeyParsesCleanly() {
        // Smoke test: the bundled license-public-key.pem in src/main/resources/license/ is the
        // real Aryamind license-issuance public key (RSA-4096), shared byte-for-byte with
        // onde-witness. Guards against accidental corruption (truncation, encoding drift, wrong
        // key type) during git ops or future merges. Verification correctness against a
        // real-private-key-signed JWT is out of scope here — the private key never reaches this
        // repo. The JWT roundtrip tests above cover verifier mechanics with an ephemeral keypair.
        assertThatNoException().isThrownBy(LicenseVerifier::fromBundledKey);
    }

    @Test
    void rejectsMissingLicenseKey() {
        LicenseVerifier verifier =
                new LicenseVerifier(publicKeyPem, Clock.fixed(Instant.EPOCH, ZoneOffset.UTC));

        assertThatThrownBy(() -> verifier.verify(null))
                .isInstanceOf(LicenseVerificationException.class)
                .hasMessageContaining("--license-key")
                .hasMessageContaining("STORE_LICENSE_KEY")
                .hasMessageContaining(LicenseVerifier.SUPPORT_CONTACT);

        assertThatThrownBy(() -> verifier.verify("   "))
                .isInstanceOf(LicenseVerificationException.class)
                .hasMessageContaining("--license-key");
    }

    private static String signJwt(JWTClaimsSet claims) throws Exception {
        JWSSigner signer = new RSASSASigner((RSAPrivateKey) keyPair.getPrivate());
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).build(), claims);
        jwt.sign(signer);
        return jwt.serialize();
    }

    private static String pemEncode(RSAPublicKey key) {
        String b64 = Base64.getEncoder().encodeToString(key.getEncoded());
        StringBuilder sb = new StringBuilder();
        sb.append("-----BEGIN PUBLIC KEY-----\n");
        for (int i = 0; i < b64.length(); i += 64) {
            sb.append(b64, i, Math.min(i + 64, b64.length())).append('\n');
        }
        sb.append("-----END PUBLIC KEY-----\n");
        return sb.toString();
    }
}
