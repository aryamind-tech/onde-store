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
package io.onde.store.telemetry;

/**
 * Opt-in telemetry configuration for an Onde Store node (08.01 Phase 6).
 *
 * <p>Mirrors the {@code witness-server} {@code TelemetrySection} record shipped by 07.02 Phase 5
 * but stays self-contained — Store is CLI-flag driven and does not yet load a {@code store.yaml}
 * stanza for runtime config (deferred until the deploy artifacts in 08.02 grow a real config
 * loader).
 *
 * <p>Default state: {@link #disabled()}. The {@link TelemetryReporter} refuses to emit any outbound
 * HTTP call until an operator explicitly opts in by constructing this record with {@code enabled =
 * true}.
 */
public record StoreTelemetryConfig(boolean enabled, String endpoint) {

    /** Aryamind-managed Store telemetry sink. Placeholder until the endpoint is provisioned. */
    public static final String DEFAULT_ENDPOINT = "https://telemetry.aryamind.ma/v1/store";

    public StoreTelemetryConfig {
        if (endpoint == null || endpoint.isBlank()) {
            throw new IllegalArgumentException("endpoint must not be blank");
        }
    }

    /** Disabled-by-default reporter wired when the operator has not opted in. */
    public static StoreTelemetryConfig disabled() {
        return new StoreTelemetryConfig(false, DEFAULT_ENDPOINT);
    }

    /** Opt-in reporter pointing at the bundled default endpoint. */
    public static StoreTelemetryConfig enabledDefault() {
        return new StoreTelemetryConfig(true, DEFAULT_ENDPOINT);
    }
}
