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

import java.time.Instant;
import java.util.Objects;

/**
 * A verified, decoded Aryamind commercial-license key for Onde Store (08.01 Phase 3).
 *
 * <p>Carries only the claims the Store node runtime needs at startup. The signed JWT itself is not
 * retained — once verification succeeds in {@link LicenseVerifier} the runtime keeps just this
 * value object so logs and diagnostics never accidentally leak the bearer-style token.
 *
 * <p>Fields:
 *
 * <ul>
 *   <li>{@code customerId} — opaque account identifier issued by Aryamind sales.
 *   <li>{@code tier} — license tier (e.g. {@code starter}, {@code growth}, {@code enterprise}).
 *       Mirrors the per-customer commercial agreement. Store tiers are independent from Witness
 *       tiers — a customer with a Witness license cannot run Store on the same key, and vice versa
 *       (08.01 §"License key infrastructure").
 *   <li>{@code expiresAt} — instant after which the Store node must refuse to start. Renewal
 *       procedure is in the customer-onboarding handbook.
 *   <li>{@code maxNodes} — licensed cluster-node-count cap (0 = unbounded). Used by the
 *       audit-clause backstop, not enforced at runtime in v0.1.0.
 *   <li>{@code maxEventsPerMonth} — licensed monthly event volume cap (0 = unbounded). Same
 *       audit-only role for v0.1.0.
 * </ul>
 */
public record LicenseKey(
        String customerId, String tier, Instant expiresAt, long maxNodes, long maxEventsPerMonth) {

    public LicenseKey {
        Objects.requireNonNull(customerId, "customerId");
        Objects.requireNonNull(tier, "tier");
        Objects.requireNonNull(expiresAt, "expiresAt");
        if (customerId.isBlank()) {
            throw new IllegalArgumentException("customerId must not be blank");
        }
        if (tier.isBlank()) {
            throw new IllegalArgumentException("tier must not be blank");
        }
        if (maxNodes < 0) {
            throw new IllegalArgumentException("maxNodes must be >= 0");
        }
        if (maxEventsPerMonth < 0) {
            throw new IllegalArgumentException("maxEventsPerMonth must be >= 0");
        }
    }

    /** {@code true} iff the license has expired relative to the supplied clock instant. */
    public boolean isExpired(Instant now) {
        return now.isAfter(expiresAt);
    }
}
