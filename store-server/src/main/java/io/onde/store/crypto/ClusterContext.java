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

import java.util.Objects;

/**
 * Read-only cluster context passed to {@link TrustEstablishmentPolicy#evaluateUnknownPeer} (D46.2,
 * prompt 09.10). Carries the cluster-level inputs a policy implementation may need to make a trust
 * decision without exposing mutable framework internals.
 *
 * <p>v0.1.0 fields:
 *
 * <ul>
 *   <li>{@code clusterId} — logical cluster identifier (matches the OU= component of node certs per
 *       D46.1).
 *   <li>{@code clusterJoinAllowed} — operator-controlled flag. When {@code false}, the framework's
 *       default policy ({@code TrustOnFirstConnectPolicy}) refuses unknown peers. Custom policies
 *       may use this as an additional gating signal or ignore it.
 * </ul>
 *
 * <p>Future fields (post-v0.1.0, additive): operator metadata, peer-discovery hints, custom
 * configuration blobs. Adding new fields will not break existing policy implementations because the
 * record carries only inputs — it does not require policies to consume every field.
 */
public record ClusterContext(String clusterId, boolean clusterJoinAllowed) {

    public ClusterContext {
        Objects.requireNonNull(clusterId, "clusterId");
        if (clusterId.isEmpty()) {
            throw new IllegalArgumentException("clusterId must not be empty");
        }
    }
}
