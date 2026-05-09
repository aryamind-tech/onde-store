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

import java.security.cert.X509Certificate;

/**
 * Strategy interface invoked by the mTLS handshake when a peer presents a certificate that is NOT
 * already in the local node-trust store (D46.2, prompt 09.10). The implementation decides whether
 * to {@link TrustDecision#TRUST_AND_RECORD trust the peer and persist the decision} or to {@link
 * TrustDecision#REFUSE refuse the connection}.
 *
 * <h2>Responsibilities split</h2>
 *
 * <p>The policy decides; the framework records. Implementations MUST NOT write to the node-trust
 * log themselves — when a policy returns {@link TrustDecision#TRUST_AND_RECORD}, the framework
 * appends a {@code node.trust-established} event referencing the peer's cert hash, the policy
 * implementation's class name, and the current HLC. This separation keeps the chain-write side-
 * effect under framework control while letting customers plug in arbitrary trust criteria.
 *
 * <h2>v0.1.0 default</h2>
 *
 * <p>The default implementation is {@code io.onde.store.internal.crypto.TrustOnFirstConnectPolicy}
 * (TOFC), gated by the operator flag {@link ClusterContext#clusterJoinAllowed()}.
 *
 * <h2>Extension points (post-v0.1.0, customer-driven)</h2>
 *
 * <p>Customers requiring different trust models implement this interface and configure their
 * implementation via {@code TlsConfig.Builder.trustPolicy(...)}. Examples (none ship in v0.1.0):
 *
 * <ul>
 *   <li>{@code InternalCAPolicy} — verify the peer cert chains up to the customer's internal CA.
 *   <li>{@code PreSharedFingerprintsPolicy} — verify the peer cert hash is in a pre-distributed
 *       allowlist.
 *   <li>Custom enterprise integrations specific to the deployment environment.
 * </ul>
 *
 * <h2>Threading</h2>
 *
 * <p>{@link #evaluateUnknownPeer} is invoked synchronously from the TLS handshake thread; it MUST
 * be thread-safe (the same instance is shared across all incoming connections) and SHOULD return
 * within a few hundred milliseconds — long-running checks (network round-trips to a corporate
 * directory, etc.) will stall the handshake.
 */
public interface TrustEstablishmentPolicy {

    /**
     * Called when a peer presents a certificate not in the local trust store.
     *
     * @param peerCert the peer's X.509 certificate (validated for syntactic correctness and signing
     *     algorithm by the framework before this call; expiry handling per D46.6 happens BEFORE the
     *     policy is consulted — expired peers are auto-revoked).
     * @param localNode read-only view of the local node's identity (cert hash + node id).
     * @param cluster cluster-level context including the operator-controlled {@link
     *     ClusterContext#clusterJoinAllowed} flag.
     * @return whether to trust and record, or refuse.
     */
    TrustDecision evaluateUnknownPeer(
            X509Certificate peerCert, LocalNodeContext localNode, ClusterContext cluster);

    /**
     * Read-only view of the local node passed to policy implementations. Field set is conservative;
     * future fields are additive.
     *
     * @param nodeId the local node's identity (matches OndeNodeServerConfig.nodeId)
     * @param localCertHash SHA-256 of the local cert's DER bytes
     */
    record LocalNodeContext(String nodeId, byte[] localCertHash) {

        public LocalNodeContext {
            java.util.Objects.requireNonNull(nodeId, "nodeId");
            if (nodeId.isEmpty()) {
                throw new IllegalArgumentException("nodeId must not be empty");
            }
            java.util.Objects.requireNonNull(localCertHash, "localCertHash");
            if (localCertHash.length != 32) {
                throw new IllegalArgumentException(
                        "localCertHash must be 32 bytes, got " + localCertHash.length);
            }
            // Defensive copy so callers can't mutate the array post-construction.
            localCertHash = localCertHash.clone();
        }

        @Override
        public byte[] localCertHash() {
            return localCertHash.clone();
        }
    }
}
