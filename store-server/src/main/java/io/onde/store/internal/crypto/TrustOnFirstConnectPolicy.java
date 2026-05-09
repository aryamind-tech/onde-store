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

import io.onde.store.crypto.ClusterContext;
import io.onde.store.crypto.TrustDecision;
import io.onde.store.crypto.TrustEstablishmentPolicy;
import java.security.cert.X509Certificate;

/**
 * v0.1.0 default {@link TrustEstablishmentPolicy} implementation: trust-on-first-connect (D46.2,
 * prompt 09.10). Gated by the operator-controlled flag {@link ClusterContext#clusterJoinAllowed}:
 *
 * <ul>
 *   <li>{@code clusterJoinAllowed = true} → accept the unknown peer (TRUST_AND_RECORD); the
 *       framework writes a {@code node.trust-established} event so the decision persists across
 *       restarts.
 *   <li>{@code clusterJoinAllowed = false} → reject the unknown peer (REFUSE); only nodes already
 *       in the local trust store can connect.
 * </ul>
 *
 * <p>Operators flip {@code clusterJoinAllowed=true} during planned cluster expansion windows and
 * flip it back when expansion completes. This is operator-driven, not framework-driven — TOFC
 * blindly trusts every cert during the open window, so the gating flag IS the security boundary.
 *
 * <p>This class is INTERNAL ({@code io.onde.store.internal.crypto.*}); customers wanting a
 * different trust model implement {@link TrustEstablishmentPolicy} themselves and configure their
 * implementation via {@code TlsConfig.Builder.trustPolicy(...)}.
 *
 * <h2>Thread-safety</h2>
 *
 * <p>Stateless; safe to share one instance across all incoming connections.
 */
public final class TrustOnFirstConnectPolicy implements TrustEstablishmentPolicy {

    /** Singleton instance — the policy is stateless. */
    public static final TrustOnFirstConnectPolicy INSTANCE = new TrustOnFirstConnectPolicy();

    private TrustOnFirstConnectPolicy() {}

    @Override
    public TrustDecision evaluateUnknownPeer(
            X509Certificate peerCert, LocalNodeContext localNode, ClusterContext cluster) {
        // The framework has already verified peerCert's syntactic correctness, signing algorithm,
        // and notBefore/notAfter window before calling here. TOFC adds nothing further: the
        // operator flag is the only gate.
        return cluster.clusterJoinAllowed() ? TrustDecision.TRUST_AND_RECORD : TrustDecision.REFUSE;
    }
}
