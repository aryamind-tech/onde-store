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
package io.onde.store.anchor;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Store-side mirror of {@code io.onde.witness.core.anchor.TimeAnchoringConfig} (D50.2, prompt
 * 09.14). Kept as a separate type because {@code onde-store} does not depend on {@code
 * onde-witness}; the field set and validation rules are deliberately identical so YAML written for
 * either deployment loads without translation.
 *
 * <p>Disabled by default. When enabled the {@link StoreTimeAnchorScheduler} ticks at {@code
 * cadence} and requests an RFC 3161 token from the first {@code redundancy} configured TSAs per
 * tick.
 */
public record StoreTimeAnchoringConfig(
        boolean enabled, List<TsaEndpoint> tsaEndpoints, Duration cadence, int redundancy) {

    /** Default cadence per D50.3 — 1 hour. */
    public static final Duration DEFAULT_CADENCE = Duration.ofHours(1);

    /** Default redundancy — anchor against one TSA per cycle. */
    public static final int DEFAULT_REDUNDANCY = 1;

    public StoreTimeAnchoringConfig {
        Objects.requireNonNull(tsaEndpoints, "tsaEndpoints");
        if (enabled && tsaEndpoints.isEmpty()) {
            throw new IllegalArgumentException(
                    "time_anchoring.tsa_endpoints must contain at least one entry when enabled");
        }
        if (cadence == null) {
            cadence = DEFAULT_CADENCE;
        }
        if (cadence.isNegative() || cadence.isZero()) {
            throw new IllegalArgumentException(
                    "time_anchoring.cadence must be positive, got " + cadence);
        }
        if (redundancy < 1) {
            redundancy = DEFAULT_REDUNDANCY;
        }
        if (redundancy > tsaEndpoints.size()) {
            redundancy = tsaEndpoints.size();
        }
        tsaEndpoints = List.copyOf(tsaEndpoints);
    }

    public static StoreTimeAnchoringConfig disabled() {
        return new StoreTimeAnchoringConfig(false, List.of(), DEFAULT_CADENCE, DEFAULT_REDUNDANCY);
    }

    /** A single TSA endpoint. {@code identity} is operator-readable diagnostics only. */
    public record TsaEndpoint(String url, String identity) {
        public TsaEndpoint {
            Objects.requireNonNull(url, "url");
            Objects.requireNonNull(identity, "identity");
            if (url.isBlank()) {
                throw new IllegalArgumentException("tsa endpoint url must not be blank");
            }
        }
    }
}
