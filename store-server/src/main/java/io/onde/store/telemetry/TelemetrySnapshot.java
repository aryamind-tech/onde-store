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

import java.util.Objects;
import java.util.UUID;

/**
 * Anonymous Store-node telemetry payload shape (08.01 Phase 6). Strictly metadata — no event
 * payload data, no producer identifiers, no shard contents are ever included. The audit-clause
 * backstop: gives Aryamind visibility into deployment scale for license compliance without
 * requiring customer self-reporting accuracy.
 *
 * <p>Mirror of the witness-server {@code TelemetrySnapshot} record (07.02 Phase 5) with Store-
 * specific fields:
 *
 * <ul>
 *   <li>{@code clusterId} — UUIDv4 generated when the Store cluster is bootstrapped. Persists
 *       across node restarts when the operator preserves the data directory; otherwise a new id is
 *       minted (and looks like a fresh cluster to the Aryamind backend).
 *   <li>{@code version} — Store build version (e.g. {@code 0.1.0}).
 *   <li>{@code nodeCount} — count of nodes participating in the cluster (count only, never node
 *       identities).
 *   <li>{@code eventVolumeBucket} — logarithmic bucket of monthly event volume (see {@link
 *       #bucketFor(long)}).
 *   <li>{@code replicationHealthy} — {@code true} iff every active-set primary saw at least one
 *       backup ack inside the configured grace window over the last reporting interval.
 *   <li>{@code errorCount} — runtime errors observed since process start (no payload data).
 * </ul>
 */
public record TelemetrySnapshot(
        UUID clusterId,
        String version,
        int nodeCount,
        String eventVolumeBucket,
        boolean replicationHealthy,
        long errorCount) {

    public TelemetrySnapshot {
        Objects.requireNonNull(clusterId, "clusterId");
        Objects.requireNonNull(version, "version");
        Objects.requireNonNull(eventVolumeBucket, "eventVolumeBucket");
        if (nodeCount < 0) {
            throw new IllegalArgumentException("nodeCount must be >= 0");
        }
        if (errorCount < 0) {
            throw new IllegalArgumentException("errorCount must be >= 0");
        }
    }

    /**
     * Logarithmic bucket label used for {@code eventVolumeBucket}. Boundaries: {@code 0}, {@code
     * 1e3}, {@code 1e4}, {@code 1e5}, {@code 1e6}, {@code 1e7}, {@code 1e8}, {@code 1e9+}.
     */
    public static String bucketFor(long monthlyEvents) {
        if (monthlyEvents < 0) {
            throw new IllegalArgumentException("monthlyEvents must be >= 0");
        }
        if (monthlyEvents == 0) {
            return "0";
        }
        if (monthlyEvents < 1_000L) {
            return "0-1e3";
        }
        if (monthlyEvents < 10_000L) {
            return "1e3-1e4";
        }
        if (monthlyEvents < 100_000L) {
            return "1e4-1e5";
        }
        if (monthlyEvents < 1_000_000L) {
            return "1e5-1e6";
        }
        if (monthlyEvents < 10_000_000L) {
            return "1e6-1e7";
        }
        if (monthlyEvents < 100_000_000L) {
            return "1e7-1e8";
        }
        if (monthlyEvents < 1_000_000_000L) {
            return "1e8-1e9";
        }
        return "1e9+";
    }

    /** Render to a minimal JSON object suitable for the telemetry endpoint POST body. */
    public String toJson() {
        StringBuilder sb = new StringBuilder(192);
        sb.append('{');
        sb.append("\"cluster_id\":\"").append(clusterId).append("\",");
        sb.append("\"version\":").append(quote(version)).append(',');
        sb.append("\"node_count\":").append(nodeCount).append(',');
        sb.append("\"event_volume_bucket\":").append(quote(eventVolumeBucket)).append(',');
        sb.append("\"replication_healthy\":").append(replicationHealthy).append(',');
        sb.append("\"error_count\":").append(errorCount);
        sb.append('}');
        return sb.toString();
    }

    private static String quote(String raw) {
        StringBuilder sb = new StringBuilder(raw.length() + 2);
        sb.append('"');
        for (int i = 0; i < raw.length(); i++) {
            char c = raw.charAt(i);
            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                default:
                    sb.append(c);
                    break;
            }
        }
        sb.append('"');
        return sb.toString();
    }
}
