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

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSVerifier;
import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.Date;
import java.util.Objects;

/**
 * Verifies the Aryamind commercial license key supplied to a Store node at startup (08.01 Phase 3).
 *
 * <p>The license key is a signed JWT (RS256). Verification flow:
 *
 * <ol>
 *   <li>Parse the compact-serialised JWT.
 *   <li>Verify the RSA signature against the bundled public key.
 *   <li>Check the {@code exp} claim against the configured clock — refuse expired tokens.
 *   <li>Read the customer / tier / volume claims into an immutable {@link LicenseKey}.
 * </ol>
 *
 * <p>Any failure raises {@link LicenseVerificationException} with a customer-actionable message
 * that names the support contact ({@value #SUPPORT_CONTACT}).
 *
 * <p>The verification public key is bundled in {@code store-server} resources at {@value
 * #DEFAULT_PUBLIC_KEY_RESOURCE}. As of Stage B §7 the bundled file is the production Aryamind
 * license-issuance public key (RSA-4096), byte-for-byte identical with the file bundled in
 * onde-witness; see {@code src/main/resources/license/README.txt} for the SHA-256 fingerprint and
 * rotation procedure.
 *
 * <p>Mirror of the equivalent witness-server class shipped by 07.02 Phase 4. The witness and Store
 * verifiers are intentionally peers (no cross-repo dependency) until v0.2.0 promotes the pair into
 * a shared {@code onde-license-core} module.
 */
public final class LicenseVerifier {

    /** Customer-facing support address surfaced in every fail-fast error. */
    public static final String SUPPORT_CONTACT = "support@onde.io";

    /** Resource path on the store-server classpath of the bundled license-verification PEM. */
    public static final String DEFAULT_PUBLIC_KEY_RESOURCE = "/license/license-public-key.pem";

    private static final String PEM_BEGIN = "-----BEGIN PUBLIC KEY-----";
    private static final String PEM_END = "-----END PUBLIC KEY-----";

    private final RSAPublicKey publicKey;
    private final Clock clock;

    /** Build a verifier from an in-memory PEM string and a wall clock. Visible for tests. */
    public LicenseVerifier(String publicKeyPem, Clock clock) {
        Objects.requireNonNull(publicKeyPem, "publicKeyPem");
        Objects.requireNonNull(clock, "clock");
        this.publicKey = parsePublicKey(publicKeyPem);
        this.clock = clock;
    }

    /**
     * Build a verifier that loads the bundled PEM from {@value #DEFAULT_PUBLIC_KEY_RESOURCE} on the
     * runtime classpath. Used by {@code OndeNodeMain.main}.
     */
    public static LicenseVerifier fromBundledKey() {
        return new LicenseVerifier(loadBundledPem(), Clock.systemUTC());
    }

    /** Build a verifier with the bundled PEM but a caller-supplied clock. */
    public static LicenseVerifier fromBundledKey(Clock clock) {
        return new LicenseVerifier(loadBundledPem(), clock);
    }

    /**
     * Verify the supplied license-key JWT and return the decoded {@link LicenseKey}.
     *
     * @throws LicenseVerificationException for any failure (missing, malformed, bad signature,
     *     expired, missing claims). The message is safe to surface in customer-visible logs.
     */
    public LicenseKey verify(String licenseJwt) {
        if (licenseJwt == null || licenseJwt.isBlank()) {
            throw new LicenseVerificationException(
                    "No license key supplied. Pass --license-key=<value> or set the"
                            + " STORE_LICENSE_KEY environment variable. Contact "
                            + SUPPORT_CONTACT
                            + " if you need a key issued.");
        }
        SignedJWT jwt;
        try {
            jwt = SignedJWT.parse(licenseJwt.trim());
        } catch (Exception e) {
            throw new LicenseVerificationException(
                    "License key is malformed (not a valid signed JWT). Contact "
                            + SUPPORT_CONTACT
                            + " for a replacement.",
                    e);
        }
        if (!JWSAlgorithm.RS256.equals(jwt.getHeader().getAlgorithm())) {
            throw new LicenseVerificationException(
                    "License key signature algorithm "
                            + jwt.getHeader().getAlgorithm()
                            + " is not supported (expected RS256). Contact "
                            + SUPPORT_CONTACT
                            + ".");
        }
        try {
            JWSVerifier verifier = new RSASSAVerifier(publicKey);
            if (!jwt.verify(verifier)) {
                throw new LicenseVerificationException(
                        "License key signature did not match the bundled Aryamind"
                                + " license-issuance public key. Contact "
                                + SUPPORT_CONTACT
                                + ".");
            }
        } catch (LicenseVerificationException e) {
            throw e;
        } catch (Exception e) {
            throw new LicenseVerificationException(
                    "License key signature verification failed. Contact " + SUPPORT_CONTACT + ".",
                    e);
        }

        JWTClaimsSet claims;
        try {
            claims = jwt.getJWTClaimsSet();
        } catch (Exception e) {
            throw new LicenseVerificationException(
                    "License key claims could not be parsed. Contact " + SUPPORT_CONTACT + ".", e);
        }

        Date exp = claims.getExpirationTime();
        if (exp == null) {
            throw new LicenseVerificationException(
                    "License key is missing the 'exp' (expiry) claim. Contact "
                            + SUPPORT_CONTACT
                            + " for a replacement.");
        }
        Instant expiresAt = exp.toInstant();
        Instant now = clock.instant();
        if (now.isAfter(expiresAt)) {
            throw new LicenseVerificationException(
                    "License key expired at "
                            + expiresAt
                            + ". Contact "
                            + SUPPORT_CONTACT
                            + " to renew.");
        }

        String customerId = stringClaim(claims, "customer_id");
        String tier = stringClaim(claims, "tier");
        long maxNodes = optionalLongClaim(claims, "nodes");
        long maxEvents = optionalLongClaim(claims, "events_per_month");

        return new LicenseKey(customerId, tier, expiresAt, maxNodes, maxEvents);
    }

    private static String stringClaim(JWTClaimsSet claims, String name) {
        try {
            String value = claims.getStringClaim(name);
            if (value == null || value.isBlank()) {
                throw new LicenseVerificationException(
                        "License key is missing required claim '"
                                + name
                                + "'. Contact "
                                + SUPPORT_CONTACT
                                + " for a replacement.");
            }
            return value;
        } catch (LicenseVerificationException e) {
            throw e;
        } catch (Exception e) {
            throw new LicenseVerificationException(
                    "License key claim '"
                            + name
                            + "' is not a string. Contact "
                            + SUPPORT_CONTACT
                            + ".",
                    e);
        }
    }

    private static long optionalLongClaim(JWTClaimsSet claims, String name) {
        try {
            Object raw = claims.getClaim(name);
            if (raw == null) {
                return 0L;
            }
            if (raw instanceof Number n) {
                long v = n.longValue();
                if (v < 0) {
                    throw new LicenseVerificationException(
                            "License key claim '" + name + "' must be >= 0; got " + v);
                }
                return v;
            }
            throw new LicenseVerificationException(
                    "License key claim '" + name + "' is not numeric.");
        } catch (LicenseVerificationException e) {
            throw e;
        } catch (Exception e) {
            throw new LicenseVerificationException(
                    "License key claim '" + name + "' could not be read.", e);
        }
    }

    private static RSAPublicKey parsePublicKey(String pem) {
        String body = pem.replace(PEM_BEGIN, "").replace(PEM_END, "").replaceAll("\\s+", "");
        if (body.isEmpty()) {
            throw new LicenseVerificationException(
                    "Bundled license-verification public key is empty. The image was built"
                            + " without a real Aryamind public key — see EXECUTION_NOTES.md.");
        }
        try {
            byte[] der = Base64.getDecoder().decode(body);
            X509EncodedKeySpec spec = new X509EncodedKeySpec(der);
            PublicKey key = KeyFactory.getInstance("RSA").generatePublic(spec);
            if (!(key instanceof RSAPublicKey rsa)) {
                throw new LicenseVerificationException(
                        "Bundled license-verification key is not an RSA public key.");
            }
            return rsa;
        } catch (LicenseVerificationException e) {
            throw e;
        } catch (Exception e) {
            throw new LicenseVerificationException(
                    "Bundled license-verification public key could not be parsed. The image was"
                            + " built without a real Aryamind public key — see"
                            + " EXECUTION_NOTES.md.",
                    e);
        }
    }

    private static String loadBundledPem() {
        try (InputStream in =
                LicenseVerifier.class.getResourceAsStream(DEFAULT_PUBLIC_KEY_RESOURCE)) {
            if (in == null) {
                throw new LicenseVerificationException(
                        "Bundled license-verification public key not found on classpath at "
                                + DEFAULT_PUBLIC_KEY_RESOURCE
                                + ". The image is mis-built; contact "
                                + SUPPORT_CONTACT
                                + ".");
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (LicenseVerificationException e) {
            throw e;
        } catch (Exception e) {
            throw new LicenseVerificationException(
                    "Failed to read bundled license-verification public key from "
                            + DEFAULT_PUBLIC_KEY_RESOURCE,
                    e);
        }
    }
}
