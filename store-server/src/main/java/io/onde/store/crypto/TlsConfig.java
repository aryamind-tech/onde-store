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
package io.onde.store.crypto;

import java.time.Duration;
import java.util.Objects;

/**
 * mTLS configuration for an Onde Store node (D46, prompt 09.10). Carries the operator-controlled
 * settings that govern cert lifecycle, cluster-join trust establishment, and policy plug-in.
 *
 * <p>This record is the PUBLIC API for TLS configuration; the corresponding internal implementation
 * classes ({@code MtlsHandshake}, {@code NodeCertManager}, {@code NodeTrustStore}, {@code
 * TrustOnFirstConnectPolicy}) live under {@code io.onde.store.internal.crypto.*} and may change in
 * any release without notice.
 *
 * <h2>Defaults</h2>
 *
 * <ul>
 *   <li>{@code clusterJoinAllowed = false} — unknown peers are refused by default. Operators flip
 *       this to {@code true} during planned cluster expansion (D46.2).
 *   <li>{@code certValidity = 365 days} — initial cert validity per D46.1.
 *   <li>{@code oldCertRetireTtl = 7 days} — how long the old cert remains valid after rotation per
 *       D46.5.
 *   <li>{@code trustPolicy = null} — when null, the framework uses the v0.1.0 default {@code
 *       TrustOnFirstConnectPolicy}.
 * </ul>
 *
 * @param clusterId logical cluster identifier (matches the OU= component of node certs)
 * @param clusterJoinAllowed when true, the default TOFC policy accepts unknown peers; when false,
 *     unknown peers are refused (D46.2). Custom policies may use this as a gating signal or ignore
 *     it.
 * @param certValidity validity period for fresh certs (D46.1; default 365 days)
 * @param oldCertRetireTtl how long the previous cert remains valid after rotation (D46.5; default 7
 *     days)
 * @param trustPolicy custom policy implementation, or null to use the framework default (TOFC)
 */
public record TlsConfig(
        String clusterId,
        boolean clusterJoinAllowed,
        Duration certValidity,
        Duration oldCertRetireTtl,
        TrustEstablishmentPolicy trustPolicy) {

    public static final Duration DEFAULT_CERT_VALIDITY = Duration.ofDays(365);
    public static final Duration DEFAULT_OLD_CERT_RETIRE_TTL = Duration.ofDays(7);

    public TlsConfig {
        Objects.requireNonNull(clusterId, "clusterId");
        if (clusterId.isEmpty()) {
            throw new IllegalArgumentException("clusterId must not be empty");
        }
        Objects.requireNonNull(certValidity, "certValidity");
        if (certValidity.isNegative() || certValidity.isZero()) {
            throw new IllegalArgumentException("certValidity must be positive: " + certValidity);
        }
        Objects.requireNonNull(oldCertRetireTtl, "oldCertRetireTtl");
        if (oldCertRetireTtl.isNegative()) {
            throw new IllegalArgumentException(
                    "oldCertRetireTtl must be non-negative: " + oldCertRetireTtl);
        }
        // trustPolicy nullable on purpose — null = framework default
    }

    public static Builder builder(String clusterId) {
        return new Builder(clusterId);
    }

    /** Mutable builder so tests and operators can override one field at a time. */
    public static final class Builder {
        private final String clusterId;
        private boolean clusterJoinAllowed;
        private Duration certValidity = DEFAULT_CERT_VALIDITY;
        private Duration oldCertRetireTtl = DEFAULT_OLD_CERT_RETIRE_TTL;
        private TrustEstablishmentPolicy trustPolicy;

        private Builder(String clusterId) {
            this.clusterId = clusterId;
        }

        public Builder clusterJoinAllowed(boolean allowed) {
            this.clusterJoinAllowed = allowed;
            return this;
        }

        public Builder certValidity(Duration validity) {
            this.certValidity = validity;
            return this;
        }

        public Builder oldCertRetireTtl(Duration ttl) {
            this.oldCertRetireTtl = ttl;
            return this;
        }

        public Builder trustPolicy(TrustEstablishmentPolicy policy) {
            this.trustPolicy = policy;
            return this;
        }

        public TlsConfig build() {
            return new TlsConfig(
                    clusterId, clusterJoinAllowed, certValidity, oldCertRetireTtl, trustPolicy);
        }
    }
}
