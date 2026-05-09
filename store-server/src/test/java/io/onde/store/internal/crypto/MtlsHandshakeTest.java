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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.onde.protocol.lifecycle.NodeTrustCodec;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.crypto.KeyManager;
import io.onde.store.crypto.TlsConfig;
import io.onde.store.crypto.TrustDecision;
import io.onde.store.crypto.TrustEstablishmentPolicy;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MtlsHandshakeTest {

    @Test
    void buildsServerAndClientSslContexts(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp, "node-a");
        SslContext server = f.handshake.serverContext();
        SslContext client = f.handshake.clientContext();
        assertThat(server.isServer()).isTrue();
        assertThat(client.isClient()).isTrue();
    }

    @Test
    void resolvedPolicyDefaultsToTOFC(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp, "node-a");
        assertThat(f.handshake.resolvedPolicy()).isInstanceOf(TrustOnFirstConnectPolicy.class);
    }

    @Test
    void resolvedPolicyHonoursCustomConfig(@TempDir Path tmp) throws Exception {
        TrustEstablishmentPolicy custom = (cert, local, cluster) -> TrustDecision.REFUSE;
        TlsConfig config =
                TlsConfig.builder("cluster-east")
                        .clusterJoinAllowed(true)
                        .trustPolicy(custom)
                        .build();
        Fixtures f = Fixtures.fresh(tmp, "node-a", config);
        assertThat(f.handshake.resolvedPolicy()).isSameAs(custom);
    }

    // ---------- ChainTrustManager.check semantics ----------

    @Test
    void unknownPeerAcceptedWhenClusterJoinAllowed(@TempDir Path tmp) throws Exception {
        Fixtures f =
                Fixtures.fresh(
                        tmp,
                        "node-a",
                        TlsConfig.builder("cluster-east").clusterJoinAllowed(true).build());
        Fixtures peer = Fixtures.fresh(tmp.resolve("peer"), "node-b");

        f.tm().checkClientTrusted(new X509Certificate[] {peer.cert.certificate()}, "ECDHE_ECDSA");
        // Trust now recorded — second call short-circuits at the trust-store lookup.
        assertThat(f.store.lookupByCertHash(peer.cert.certHash())).isPresent();
    }

    @Test
    void unknownPeerRefusedWhenClusterJoinDisallowed(@TempDir Path tmp) throws Exception {
        Fixtures f =
                Fixtures.fresh(
                        tmp,
                        "node-a",
                        TlsConfig.builder("cluster-east").clusterJoinAllowed(false).build());
        Fixtures peer = Fixtures.fresh(tmp.resolve("peer"), "node-b");

        assertThatThrownBy(
                        () ->
                                f.tm().checkClientTrusted(
                                                new X509Certificate[] {peer.cert.certificate()},
                                                "ECDHE_ECDSA"))
                .isInstanceOf(CertificateException.class)
                .hasMessageContaining("refused");
        assertThat(f.store.lookupByCertHash(peer.cert.certHash())).isEmpty();
    }

    @Test
    void establishedPeerShortCircuitsOnRepeatHandshake(@TempDir Path tmp) throws Exception {
        AtomicInteger policyCalls = new AtomicInteger();
        TrustEstablishmentPolicy counting =
                (cert, local, cluster) -> {
                    policyCalls.incrementAndGet();
                    return TrustDecision.TRUST_AND_RECORD;
                };
        TlsConfig cfg =
                TlsConfig.builder("cluster-east")
                        .clusterJoinAllowed(true)
                        .trustPolicy(counting)
                        .build();
        Fixtures f = Fixtures.fresh(tmp, "node-a", cfg);
        Fixtures peer = Fixtures.fresh(tmp.resolve("peer"), "node-b");

        f.tm().checkClientTrusted(new X509Certificate[] {peer.cert.certificate()}, "ECDHE_ECDSA");
        f.tm().checkClientTrusted(new X509Certificate[] {peer.cert.certificate()}, "ECDHE_ECDSA");
        assertThat(policyCalls).hasValue(1);
    }

    @Test
    void revokedPeerRefused(@TempDir Path tmp) throws Exception {
        Fixtures f =
                Fixtures.fresh(
                        tmp,
                        "node-a",
                        TlsConfig.builder("cluster-east").clusterJoinAllowed(true).build());
        Fixtures peer = Fixtures.fresh(tmp.resolve("peer"), "node-b");

        // Establish then revoke.
        f.tm().checkClientTrusted(new X509Certificate[] {peer.cert.certificate()}, "ECDHE_ECDSA");
        f.store.recordRevoked("node-b", peer.cert.certHash(), NodeTrustCodec.REASON_COMPROMISE);

        assertThatThrownBy(
                        () ->
                                f.tm().checkClientTrusted(
                                                new X509Certificate[] {peer.cert.certificate()},
                                                "ECDHE_ECDSA"))
                .isInstanceOf(CertificateException.class)
                .hasMessageContaining("revoked");
    }

    @Test
    void previouslyTrustedExpiredPeerRefusedAndAutoRevoked(@TempDir Path tmp) throws Exception {
        // Local cert; peer cert with short validity.
        Fixtures f =
                Fixtures.fresh(
                        tmp,
                        "node-a",
                        TlsConfig.builder("cluster-east").clusterJoinAllowed(true).build());
        NodeCertManager peerCert =
                NodeCertManager.loadOrCreate(
                        tmp.resolve("peer"), "node-b", "cluster-east", Duration.ofMinutes(5));

        // First handshake at "now" — peer is still valid; trust gets established.
        f.tm().checkClientTrusted(new X509Certificate[] {peerCert.certificate()}, "ECDHE_ECDSA");
        assertThat(f.store.lookupByCertHash(peerCert.certHash()))
                .map(NodeTrustStore.TrustEntry::status)
                .contains(NodeTrustStore.Status.ACTIVE);

        // Advance the clock past peer's notAfter — D46.6 auto-revoke kicks in.
        Clock far =
                Clock.fixed(
                        peerCert.certificate()
                                .getNotAfter()
                                .toInstant()
                                .plus(Duration.ofMinutes(1)),
                        ZoneOffset.UTC);
        MtlsHandshake withFutureClock =
                MtlsHandshake.create(f.cert, f.store, f.config, "node-a", far);

        assertThatThrownBy(
                        () ->
                                withFutureClock
                                        .trustManager()
                                        .checkClientTrusted(
                                                new X509Certificate[] {peerCert.certificate()},
                                                "ECDHE_ECDSA"))
                .isInstanceOf(CertificateException.class)
                .hasMessageContaining("validity window");

        NodeTrustStore.TrustEntry entry =
                f.store.lookupByCertHash(peerCert.certHash()).orElseThrow();
        assertThat(entry.status()).isEqualTo(NodeTrustStore.Status.REVOKED);
        assertThat(entry.revokeReason()).isEqualTo("expired");
    }

    @Test
    void unknownExpiredPeerSimplyRefusedNoLogPollution(@TempDir Path tmp) throws Exception {
        // Peer was never trusted; presenting an expired cert is a hard refuse with no chain
        // event written (a revoke for a never-trusted cert has nothing to revoke).
        Fixtures f =
                Fixtures.fresh(
                        tmp,
                        "node-a",
                        TlsConfig.builder("cluster-east").clusterJoinAllowed(true).build());
        NodeCertManager peerCert =
                NodeCertManager.loadOrCreate(
                        tmp.resolve("peer"), "node-b", "cluster-east", Duration.ofMinutes(5));

        Clock far =
                Clock.fixed(
                        peerCert.certificate()
                                .getNotAfter()
                                .toInstant()
                                .plus(Duration.ofMinutes(1)),
                        ZoneOffset.UTC);
        MtlsHandshake withFutureClock =
                MtlsHandshake.create(f.cert, f.store, f.config, "node-a", far);

        assertThatThrownBy(
                        () ->
                                withFutureClock
                                        .trustManager()
                                        .checkClientTrusted(
                                                new X509Certificate[] {peerCert.certificate()},
                                                "ECDHE_ECDSA"))
                .isInstanceOf(CertificateException.class)
                .hasMessageContaining("validity window");
        // No chain entry — the cert was never in our store.
        assertThat(f.log.replay()).isEmpty();
        assertThat(f.store.lookupByCertHash(peerCert.certHash())).isEmpty();
    }

    @Test
    void emptyChainRefused(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp, "node-a");
        assertThatThrownBy(() -> f.tm().checkClientTrusted(new X509Certificate[0], "ECDHE_ECDSA"))
                .isInstanceOf(CertificateException.class)
                .hasMessageContaining("Empty");
    }

    @Test
    void customPolicyInvokedAndCanRefuse(@TempDir Path tmp) throws Exception {
        AtomicInteger calls = new AtomicInteger();
        TrustEstablishmentPolicy custom =
                (cert, local, cluster) -> {
                    calls.incrementAndGet();
                    String cn = MtlsHandshake.ChainTrustManager.commonNameOrFallback(cert);
                    return cn.equals("node-allowed")
                            ? TrustDecision.TRUST_AND_RECORD
                            : TrustDecision.REFUSE;
                };
        TlsConfig cfg =
                TlsConfig.builder("cluster-east")
                        .clusterJoinAllowed(false) // ignored by our custom policy
                        .trustPolicy(custom)
                        .build();
        Fixtures f = Fixtures.fresh(tmp, "node-a", cfg);

        Fixtures allowed = Fixtures.fresh(tmp.resolve("ok"), "node-allowed");
        Fixtures denied = Fixtures.fresh(tmp.resolve("nope"), "node-blocked");

        f.tm().checkClientTrusted(
                        new X509Certificate[] {allowed.cert.certificate()}, "ECDHE_ECDSA");
        assertThatThrownBy(
                        () ->
                                f.tm().checkClientTrusted(
                                                new X509Certificate[] {denied.cert.certificate()},
                                                "ECDHE_ECDSA"))
                .isInstanceOf(CertificateException.class);
        assertThat(calls).hasValue(2);
        assertThat(f.store.lookupByCertHash(allowed.cert.certHash())).isPresent();
        assertThat(f.store.lookupByCertHash(denied.cert.certHash())).isEmpty();
    }

    @Test
    void getAcceptedIssuersIsEmpty(@TempDir Path tmp) throws Exception {
        Fixtures f = Fixtures.fresh(tmp, "node-a");
        assertThat(f.tm().getAcceptedIssuers()).isEmpty();
    }

    // ---------- helpers ----------

    /** Bundle of a freshly-built node identity, cert manager, trust store and handshake. */
    private record Fixtures(
            NodeCertManager cert,
            NodeTrustStore store,
            NodeTrustLog log,
            TlsConfig config,
            MtlsHandshake handshake) {

        static Fixtures fresh(Path dir, String nodeId) throws IOException {
            return fresh(dir, nodeId, TlsConfig.builder("cluster-east").build());
        }

        static Fixtures fresh(Path dir, String nodeId, TlsConfig cfg) throws IOException {
            NodeCertManager cert = NodeCertManager.loadOrCreate(dir, nodeId, cfg.clusterId());
            KeyPair signingKp = new KeyManager().generateKeyPair();
            NodeIdentity identity = NodeIdentity.fromKeyPair(signingKp);
            NodeTrustLog log = NodeTrustLog.open(dir, identity, new HybridLogicalClock());
            NodeTrustStore store = NodeTrustStore.build(log);
            // Use a Clock pinned to "now" but routed through Instant — still an instant-based
            // clock, just freshly created so tests are deterministic w.r.t. their own timing.
            MtlsHandshake hs =
                    MtlsHandshake.create(
                            cert, store, cfg, nodeId, Clock.fixed(Instant.now(), ZoneOffset.UTC));
            return new Fixtures(cert, store, log, cfg, hs);
        }

        javax.net.ssl.X509TrustManager tm() {
            return handshake.trustManager();
        }
    }
}
