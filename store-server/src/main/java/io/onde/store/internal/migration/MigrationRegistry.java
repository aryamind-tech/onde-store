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
package io.onde.store.internal.migration;

import io.onde.store.migration.MigrationFreeze;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Per-node migration coordination state (T15, prompt 04.05). The Onde server runs a single producer
 * per node, so the registry holds at most one source-side and one target-side migration session at
 * a time — concurrency rejection is therefore a CAS on those two slots layered on top of the etcd
 * migration-lock at {@code /onde/migrations/{producerId}}.
 *
 * <h2>Why two slots, not one</h2>
 *
 * <p>A single node may legitimately participate as the target of an inbound migration AND, on a
 * different producer, as the source of an outbound migration — the two never collide in practice
 * (single-producer-per-node today) but the data structure is split anyway so each side can be
 * reasoned about independently.
 *
 * <h2>Threading</h2>
 *
 * <p>Backed by {@link AtomicReference}; all transitions are CAS so concurrent {@code Migrate} or
 * {@code Transfer} calls cannot both observe a free slot and both proceed.
 */
public final class MigrationRegistry {

    private final MigrationFreeze freeze = new MigrationFreeze();
    private final AtomicReference<SourceSession> source = new AtomicReference<>();
    private final AtomicReference<TargetSession> target = new AtomicReference<>();

    /** The single per-node freeze flag. Read on every append. */
    public MigrationFreeze freeze() {
        return freeze;
    }

    /**
     * Reserve the source-side slot for {@code producerId}. Returns {@code true} on win — caller now
     * owns the slot and must call {@link #endSource()} when done. Returns {@code false} when a
     * source migration is already in flight (the prompt's "concurrent migration prevention" path).
     */
    public boolean tryStartSource(SourceSession session) {
        Objects.requireNonNull(session, "session");
        return source.compareAndSet(null, session);
    }

    public Optional<SourceSession> currentSource() {
        return Optional.ofNullable(source.get());
    }

    public void endSource() {
        source.set(null);
    }

    /**
     * Reserve the target-side slot. Same semantics as {@link #tryStartSource(SourceSession)} —
     * concurrent inbound transfers for the same producer are rejected.
     */
    public boolean tryStartTarget(TargetSession session) {
        Objects.requireNonNull(session, "session");
        return target.compareAndSet(null, session);
    }

    public Optional<TargetSession> currentTarget() {
        return Optional.ofNullable(target.get());
    }

    public void endTarget() {
        target.set(null);
    }

    /**
     * Source-side session record — the orchestrator instantiates this when it wins the slot and
     * stashes the holder identity + lock token so {@link #endSource()} can release the etcd lock
     * cleanly even from rollback paths.
     */
    public record SourceSession(String producerId, String holderNodeId, String lockToken) {

        public SourceSession {
            Objects.requireNonNull(producerId, "producerId");
            Objects.requireNonNull(holderNodeId, "holderNodeId");
            Objects.requireNonNull(lockToken, "lockToken");
        }
    }
}
