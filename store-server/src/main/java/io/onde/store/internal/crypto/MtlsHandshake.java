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
package io.onde.store.internal.crypto;

import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.onde.store.crypto.ClusterContext;
import io.onde.store.crypto.TlsConfig;
import io.onde.store.crypto.TrustDecision;
import io.onde.store.crypto.TrustEstablishmentPolicy;
import java.io.IOException;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.util.Objects;
import javax.net.ssl.SSLException;
import javax.net.ssl.X509TrustManager;

/**
 * Builds Netty {@link SslContext} for cluster gRPC traffic with a custom {@link X509TrustManager}
 * that consults a {@link NodeTrustStore} on every peer cert and falls back to a {@link
 * TrustEstablishmentPolicy} for unknown peers (D46.2 / D46.6 / D46.7, prompt 09.10).
 *
 * <p>One {@code MtlsHandshake} instance is built per node startup; it caches the {@link SslContext}
 * for both server and client roles. Server contexts require client auth (mTLS); client contexts
 * present the local cert to the server.
 *
 * <h2>Trust check sequence on every peer cert</h2>
 *
 * <ol>
 *   <li>Validity window: refuse if {@code now} is outside {@code notBefore..notAfter}. If past
 *       {@code notAfter}, {@link NodeTrustStore#recordRevoked} is called with reason {@code
 *       "expired"} so the auto-revoke chain entry lands per D46.6.
 *   <li>Self-signature verification (cert is self-signed; checked syntactically by Netty).
 *   <li>Trust store lookup: if {@code certHash} matches an {@link NodeTrustStore.Status#ACTIVE}
 *       entry → accept.
 *   <li>If found but {@link NodeTrustStore.Status#REVOKED} → refuse.
 *   <li>If not found → invoke {@link TrustEstablishmentPolicy#evaluateUnknownPeer}; on {@code
 *       TRUST_AND_RECORD} the framework calls {@link NodeTrustStore#recordEstablished} and accepts;
 *       on {@code REFUSE} the handshake fails.
 * </ol>
 */
public final class MtlsHandshake {

    private final NodeCertManager certManager;
    private final NodeTrustStore trustStore;
    private final TlsConfig tlsConfig;
    private final TrustEstablishmentPolicy.LocalNodeContext localContext;
    private final Clock clock;

    private MtlsHandshake(
            NodeCertManager certManager,
            NodeTrustStore trustStore,
            TlsConfig tlsConfig,
            TrustEstablishmentPolicy.LocalNodeContext localContext,
            Clock clock) {
        this.certManager = certManager;
        this.trustStore = trustStore;
        this.tlsConfig = tlsConfig;
        this.localContext = localContext;
        this.clock = clock;
    }

    /** Build the handshake helper with the framework's wall-clock. */
    public static MtlsHandshake create(
            NodeCertManager certManager,
            NodeTrustStore trustStore,
            TlsConfig tlsConfig,
            String nodeId) {
        return create(certManager, trustStore, tlsConfig, nodeId, Clock.systemUTC());
    }

    /** Test seam — variant with explicit clock for time-controlled expiry tests. */
    public static MtlsHandshake create(
            NodeCertManager certManager,
            NodeTrustStore trustStore,
            TlsConfig tlsConfig,
            String nodeId,
            Clock clock) {
        Objects.requireNonNull(certManager, "certManager");
        Objects.requireNonNull(trustStore, "trustStore");
        Objects.requireNonNull(tlsConfig, "tlsConfig");
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(clock, "clock");
        TrustEstablishmentPolicy.LocalNodeContext local =
                new TrustEstablishmentPolicy.LocalNodeContext(nodeId, certManager.certHash());
        return new MtlsHandshake(certManager, trustStore, tlsConfig, local, clock);
    }

    /** Resolved policy: configured custom or framework default (TOFC). */
    public TrustEstablishmentPolicy resolvedPolicy() {
        return tlsConfig.trustPolicy() != null
                ? tlsConfig.trustPolicy()
                : TrustOnFirstConnectPolicy.INSTANCE;
    }

    /** Trust manager used for both server and client contexts. */
    public X509TrustManager trustManager() {
        return new ChainTrustManager(
                trustStore,
                resolvedPolicy(),
                localContext,
                new ClusterContext(tlsConfig.clusterId(), tlsConfig.clusterJoinAllowed()),
                clock);
    }

    /**
     * Server-role {@link SslContext} (gRPC server). Requires client auth and is wrapped through
     * {@link GrpcSslContexts#configure} so ALPN + HTTP/2 are negotiated as gRPC requires.
     */
    public SslContext serverContext() throws SSLException {
        SslContextBuilder b =
                SslContextBuilder.forServer(certManager.privateKey(), certManager.certificate())
                        .clientAuth(ClientAuth.REQUIRE)
                        .trustManager(trustManager());
        return GrpcSslContexts.configure(b).build();
    }

    /**
     * Client-role {@link SslContext} (gRPC client). Presents the local cert to the server. Wrapped
     * through {@link GrpcSslContexts#configure} for ALPN + HTTP/2.
     */
    public SslContext clientContext() throws SSLException {
        SslContextBuilder b =
                SslContextBuilder.forClient()
                        .keyManager(certManager.privateKey(), certManager.certificate())
                        .trustManager(trustManager());
        return GrpcSslContexts.configure(b).build();
    }

    /**
     * Custom trust manager invoked by Netty on every peer cert. Extracted so it can be unit- tested
     * directly without a real TLS handshake.
     */
    static final class ChainTrustManager implements X509TrustManager {

        private final NodeTrustStore trustStore;
        private final TrustEstablishmentPolicy policy;
        private final TrustEstablishmentPolicy.LocalNodeContext localContext;
        private final ClusterContext clusterContext;
        private final Clock clock;

        ChainTrustManager(
                NodeTrustStore trustStore,
                TrustEstablishmentPolicy policy,
                TrustEstablishmentPolicy.LocalNodeContext localContext,
                ClusterContext clusterContext,
                Clock clock) {
            this.trustStore = trustStore;
            this.policy = policy;
            this.localContext = localContext;
            this.clusterContext = clusterContext;
            this.clock = clock;
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            check(chain);
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType)
                throws CertificateException {
            check(chain);
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            // Self-signed model: no static trust anchors. Peer certs are validated against the
            // chain-backed trust store on every handshake.
            return new X509Certificate[0];
        }

        private void check(X509Certificate[] chain) throws CertificateException {
            if (chain == null || chain.length == 0) {
                throw new CertificateException("Empty peer cert chain");
            }
            X509Certificate peerCert = chain[0];
            java.time.Instant now = clock.instant();

            // 1. Expiry check (D46.6) — refuse + auto-revoke before consulting the policy.
            try {
                peerCert.checkValidity(java.util.Date.from(now));
            } catch (java.security.cert.CertificateExpiredException
                    | java.security.cert.CertificateNotYetValidException e) {
                if (e instanceof java.security.cert.CertificateExpiredException) {
                    autoRevokeExpired(peerCert);
                }
                throw new CertificateException(
                        "Peer cert outside validity window: " + e.getMessage(), e);
            }

            // 2. Trust-store lookup. lookupActive transparently filters expired entries (D46.6
            // defense-in-depth) and returns empty for REVOKED entries.
            byte[] peerHash = NodeCertManager.computeCertHash(peerCert);
            java.util.Optional<NodeTrustStore.TrustEntry> active =
                    trustStore.lookupActive(peerCert, now);
            if (active.isPresent()) {
                return; // accept
            }

            // 3. Distinguish "not present" from "explicitly revoked" so revoked peers fail loud.
            java.util.Optional<NodeTrustStore.TrustEntry> any =
                    trustStore.lookupByCertHash(peerHash);
            if (any.isPresent() && any.get().status() == NodeTrustStore.Status.REVOKED) {
                throw new CertificateException(
                        "Peer cert revoked: reason=" + any.get().revokeReason());
            }

            // 4. Unknown peer → consult policy.
            TrustDecision decision =
                    policy.evaluateUnknownPeer(peerCert, localContext, clusterContext);
            if (decision == TrustDecision.REFUSE) {
                throw new CertificateException(
                        "Peer cert refused by " + policy.getClass().getSimpleName());
            }
            // TRUST_AND_RECORD: framework persists the decision so subsequent handshakes
            // short-circuit at step 2.
            try {
                trustStore.recordEstablished(
                        commonNameOrFallback(peerCert),
                        peerCert,
                        policy.getClass().getSimpleName());
            } catch (IOException e) {
                throw new CertificateException(
                        "Failed to record trust establishment for peer: " + e.getMessage(), e);
            }
        }

        private void autoRevokeExpired(X509Certificate peerCert) {
            // Only auto-revoke previously-trusted certs (D46.6). For an unknown cert that
            // happens to be expired, the connection is refused on the throw above and we don't
            // pollute the chain — there's nothing to revoke.
            byte[] hash = NodeCertManager.computeCertHash(peerCert);
            java.util.Optional<NodeTrustStore.TrustEntry> existing =
                    trustStore.lookupByCertHash(hash);
            if (existing.isEmpty()) {
                return;
            }
            try {
                trustStore.recordRevoked(
                        existing.get().nodeId(),
                        hash,
                        io.onde.protocol.lifecycle.NodeTrustCodec.REASON_EXPIRED);
            } catch (IOException ignored) {
                // log-only path; the handshake fails on the throw above regardless.
            }
        }

        /** Extract the CN from the cert's subject DN; fall back to "unknown" if missing. */
        static String commonNameOrFallback(X509Certificate cert) {
            String dn = cert.getSubjectX500Principal().getName();
            for (String part : dn.split(",")) {
                String trimmed = part.trim();
                if (trimmed.startsWith("CN=")) {
                    return trimmed.substring(3);
                }
            }
            return "unknown";
        }
    }
}
