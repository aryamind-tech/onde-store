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

import io.onde.store.crypto.ClusterContext;
import io.onde.store.crypto.TlsConfig;
import io.onde.store.crypto.TrustDecision;
import io.onde.store.crypto.TrustEstablishmentPolicy;
import io.onde.store.crypto.TrustEstablishmentPolicy.LocalNodeContext;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TrustOnFirstConnectPolicyTest {

    private static final byte[] LOCAL_HASH = repeated((byte) 0x01);

    @Test
    void acceptsUnknownPeerWhenClusterJoinAllowed(@TempDir Path tmp) throws Exception {
        NodeCertManager peer = NodeCertManager.loadOrCreate(tmp, "peer", "cluster-east");
        ClusterContext ctx = new ClusterContext("cluster-east", true);
        LocalNodeContext local = new LocalNodeContext("self", LOCAL_HASH);

        assertThat(
                        TrustOnFirstConnectPolicy.INSTANCE.evaluateUnknownPeer(
                                peer.certificate(), local, ctx))
                .isEqualTo(TrustDecision.TRUST_AND_RECORD);
    }

    @Test
    void refusesUnknownPeerWhenClusterJoinDisallowed(@TempDir Path tmp) throws Exception {
        NodeCertManager peer = NodeCertManager.loadOrCreate(tmp, "peer", "cluster-east");
        ClusterContext ctx = new ClusterContext("cluster-east", false);
        LocalNodeContext local = new LocalNodeContext("self", LOCAL_HASH);

        assertThat(
                        TrustOnFirstConnectPolicy.INSTANCE.evaluateUnknownPeer(
                                peer.certificate(), local, ctx))
                .isEqualTo(TrustDecision.REFUSE);
    }

    @Test
    void singletonReused() {
        assertThat(TrustOnFirstConnectPolicy.INSTANCE).isSameAs(TrustOnFirstConnectPolicy.INSTANCE);
    }

    /** A custom policy can plug in via TlsConfig and the framework will use it. */
    @Test
    void customPolicyCanBePluggedInViaTlsConfig(@TempDir Path tmp) throws Exception {
        AtomicInteger invocations = new AtomicInteger();
        TrustEstablishmentPolicy custom =
                (cert, local, cluster) -> {
                    invocations.incrementAndGet();
                    // Custom rule: trust only if peer's CN starts with "approved-".
                    String cn = cert.getSubjectX500Principal().getName();
                    return cn.contains("CN=approved-")
                            ? TrustDecision.TRUST_AND_RECORD
                            : TrustDecision.REFUSE;
                };

        TlsConfig cfg =
                TlsConfig.builder("cluster-east")
                        .clusterJoinAllowed(false) // ignored by custom policy
                        .trustPolicy(custom)
                        .build();
        assertThat(cfg.trustPolicy()).isSameAs(custom);

        // Drive the custom policy directly: framework wiring is exercised in MtlsHandshake tests
        // (Phase 6); here we just confirm the plumbing carries the implementation through.
        NodeCertManager approved =
                NodeCertManager.loadOrCreate(tmp.resolve("a"), "approved-1", "cluster-east");
        NodeCertManager rejected =
                NodeCertManager.loadOrCreate(tmp.resolve("r"), "stranger-1", "cluster-east");

        ClusterContext ctx = new ClusterContext("cluster-east", false);
        LocalNodeContext local = new LocalNodeContext("self", LOCAL_HASH);

        assertThat(cfg.trustPolicy().evaluateUnknownPeer(approved.certificate(), local, ctx))
                .isEqualTo(TrustDecision.TRUST_AND_RECORD);
        assertThat(cfg.trustPolicy().evaluateUnknownPeer(rejected.certificate(), local, ctx))
                .isEqualTo(TrustDecision.REFUSE);
        assertThat(invocations).hasValue(2);
    }

    @Test
    void localNodeContextValidatesInputs() {
        assertThatThrownBy(() -> new LocalNodeContext("", LOCAL_HASH))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new LocalNodeContext("ok", new byte[16]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("32 bytes");
    }

    @Test
    void tlsConfigDefaultsAndValidation() {
        TlsConfig cfg = TlsConfig.builder("cluster-default").build();
        assertThat(cfg.clusterId()).isEqualTo("cluster-default");
        assertThat(cfg.clusterJoinAllowed()).isFalse();
        assertThat(cfg.certValidity()).isEqualTo(TlsConfig.DEFAULT_CERT_VALIDITY);
        assertThat(cfg.oldCertRetireTtl()).isEqualTo(TlsConfig.DEFAULT_OLD_CERT_RETIRE_TTL);
        assertThat(cfg.trustPolicy()).isNull();

        assertThatThrownBy(() -> TlsConfig.builder("c").certValidity(Duration.ZERO).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                TlsConfig.builder("c")
                                        .oldCertRetireTtl(Duration.ofSeconds(-1))
                                        .build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void clusterContextValidatesInputs() {
        assertThatThrownBy(() -> new ClusterContext("", true))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
