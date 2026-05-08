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
package io.onde.store.coordination;

import io.onde.proto.coordination.PrimaryRecord;
import io.onde.store.internal.coordination.EtcdUnavailableException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Fencing-token guard run on the primary before each ack (T6 §10.2 — "Primary self-check").
 *
 * <p>Purpose: prevent a dead-then-recovered primary from acking writes after a backup has already
 * promoted itself in etcd. Without this guard, a network-partitioned primary that returns thinks it
 * is still authoritative — that is exactly the split-brain (invariant I4) scenario.
 *
 * <h2>Behaviour</h2>
 *
 * <ul>
 *   <li><strong>etcd available, generation matches</strong>: pass.
 *   <li><strong>etcd available, generation has moved forward</strong>: fail. Caller must refuse the
 *       write and self-demote.
 *   <li><strong>etcd unavailable</strong>: pass. Per T29 ("If etcd is down, existing producers
 *       write and replicate normally"). Operators must treat etcd outages as a monitoring signal —
 *       silent freezing of the data plane is worse than continuing on the existing generation.
 * </ul>
 *
 * <h2>Caching</h2>
 *
 * <p>Reads are cached for {@code cacheTtl} (default 200 ms) to keep per-write overhead
 * sub-millisecond on the steady-state happy path. The cache is invalidated automatically when its
 * result is stale or when {@link #invalidate()} is called.
 */
public final class PrimarySelfCheck {

    /** Default TTL for the per-ack cache. */
    public static final Duration DEFAULT_CACHE_TTL = Duration.ofMillis(200);

    private final CoordinationStore coordinator;
    private final String producerId;
    private final String thisNodeId;
    private final long expectedGeneration;
    private final Duration cacheTtl;
    private final TimeSource clock;
    private final AtomicReference<CachedResult> cache = new AtomicReference<>(null);

    /**
     * Operator-actionable detail describing the most recent {@link Outcome#FENCED} result. Empty
     * string when the last outcome was OK or ETCD_UNAVAILABLE. Updated atomically with the cache so
     * {@code verify()} → {@code lastFencingDetail()} reads are always consistent.
     */
    private final AtomicReference<String> lastFencingDetail = new AtomicReference<>("");

    public static PrimarySelfCheck create(
            CoordinationStore coordinator,
            String producerId,
            String thisNodeId,
            long expectedGeneration) {
        return new PrimarySelfCheck(
                coordinator,
                producerId,
                thisNodeId,
                expectedGeneration,
                DEFAULT_CACHE_TTL,
                Instant::now);
    }

    /** Test seam — accept a deterministic clock. */
    public PrimarySelfCheck(
            CoordinationStore coordinator,
            String producerId,
            String thisNodeId,
            long expectedGeneration,
            Duration cacheTtl,
            TimeSource clock) {
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.producerId = Objects.requireNonNull(producerId, "producerId");
        this.thisNodeId = Objects.requireNonNull(thisNodeId, "thisNodeId");
        if (expectedGeneration < 0) {
            throw new IllegalArgumentException(
                    "expectedGeneration must be non-negative, got " + expectedGeneration);
        }
        this.expectedGeneration = expectedGeneration;
        this.cacheTtl = Objects.requireNonNull(cacheTtl, "cacheTtl");
        this.clock = clock;
    }

    /**
     * Verify that this node is still the rightful primary. Three outcomes:
     *
     * <ul>
     *   <li>{@link Outcome#OK} — etcd confirms our generation; proceed with the ack
     *   <li>{@link Outcome#FENCED} — etcd shows a newer generation; refuse the write
     *   <li>{@link Outcome#ETCD_UNAVAILABLE} — etcd is unreachable; per T29 the caller should still
     *       ack (continue on existing generation)
     * </ul>
     */
    public Outcome verify() {
        Instant now = clock.now();
        CachedResult cached = cache.get();
        if (cached != null && now.isBefore(cached.expiresAt)) {
            return cached.outcome;
        }
        Outcome outcome;
        String detail = "";
        try {
            Optional<PrimaryRecord> current = coordinator.getCurrentPrimary(producerId);
            if (current.isEmpty()) {
                // No record yet — caller should have claimed primary on startup; if we got
                // here without a record, treat as fenced rather than silently proceeding.
                outcome = Outcome.FENCED;
                detail = formatFencingDetail("no PrimaryRecord in etcd", null);
            } else {
                PrimaryRecord rec = current.get();
                if (rec.getGeneration() == expectedGeneration
                        && thisNodeId.equals(rec.getNodeId())) {
                    outcome = Outcome.OK;
                } else {
                    outcome = Outcome.FENCED;
                    detail = formatFencingDetail("primary generation superseded", rec);
                }
            }
        } catch (EtcdUnavailableException e) {
            // T29: continue on existing generation — never block the data plane on etcd.
            outcome = Outcome.ETCD_UNAVAILABLE;
        }
        lastFencingDetail.set(outcome == Outcome.FENCED ? detail : "");
        cache.set(new CachedResult(outcome, now.plus(cacheTtl)));
        return outcome;
    }

    /**
     * Operator-actionable description of the most recent {@link Outcome#FENCED} result. Format:
     * {@code "FENCED: <reason>. Observed: <state>. Expected: <state>. Action: <cmd>."} Returns the
     * empty string if the most recent {@link #verify()} did not return FENCED.
     */
    public String lastFencingDetail() {
        return lastFencingDetail.get();
    }

    private String formatFencingDetail(String reason, PrimaryRecord observed) {
        StringBuilder observedDescription = new StringBuilder();
        if (observed == null) {
            observedDescription.append("no record");
        } else {
            observedDescription
                    .append("generation=")
                    .append(observed.getGeneration())
                    .append(", node=")
                    .append(observed.getNodeId());
        }
        return "FENCED: "
                + reason
                + ". Observed: "
                + observedDescription
                + " in etcd. Expected: generation="
                + expectedGeneration
                + ", node="
                + thisNodeId
                + " (this node). Action: this node must be restarted or re-admitted via"
                + " 'onde cluster add-backup --node="
                + thisNodeId
                + "'.";
    }

    /** Drop any cached result so the next {@link #verify()} hits etcd directly. */
    public void invalidate() {
        cache.set(null);
    }

    public long expectedGeneration() {
        return expectedGeneration;
    }

    public String producerId() {
        return producerId;
    }

    public String thisNodeId() {
        return thisNodeId;
    }

    /** Outcome of a {@link #verify()} call. */
    public enum Outcome {
        OK,
        FENCED,
        ETCD_UNAVAILABLE
    }

    private record CachedResult(Outcome outcome, Instant expiresAt) {}

    @FunctionalInterface
    public interface TimeSource {
        Instant now();
    }
}
