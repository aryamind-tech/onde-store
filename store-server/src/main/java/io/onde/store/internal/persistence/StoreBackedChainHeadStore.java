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
package io.onde.store.internal.persistence;

import io.onde.protocol.event.EventHash;
import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.persistence.ChainHeadStore;
import io.onde.store.cas.CasStore;
import java.util.Objects;
import java.util.Optional;

/**
 * Store-backed implementation of {@link ChainHeadStore} (D47.3, prompt 09.11). Adapts the existing
 * {@link CasStore#getHead} / {@link CasStore#compareAndSwap} API on the {@code cf_heads} column
 * family — does NOT introduce a parallel CF.
 *
 * <h2>v0.1.0 simplification — seq + HLC are best-effort</h2>
 *
 * <p>The underlying {@code cf_heads} column family stores only the {@link EventHash}; the {@link
 * ChainHead#producerSeq()} and {@link ChainHead#hlc()} fields are not tracked by Onde Store on a
 * per-head basis (the values are derivable from the segment store, but at significant read cost).
 * For Store-backed deployments the runtime tracks seq + HLC separately — typically via the
 * producer's own state or directly from the segment store. The {@code ChainHead} returned from
 * {@link #getHead} therefore carries the authoritative {@code hash} and zero for {@code
 * producerSeq} / {@code hlc}; callers SHOULD treat those fields as informational only.
 *
 * <p>This is a deliberate trade-off: D47.3 forbids a parallel column family, and tracking the
 * triple in a sidecar CF would duplicate state already implicit in the segment store. Embedded
 * deployments via {@code EmbeddedChainHeadStore} keep the full triple because they have no segment
 * store to derive from.
 *
 * <h2>CAS contract</h2>
 *
 * <p>{@link #compareAndSwap} reduces to a hash-based CAS on the existing {@code cf_heads} CF — the
 * {@code expected} and {@code next} {@link ChainHead#hash()} fields are the only inputs that affect
 * the swap outcome. The seq/hlc fields are written through to the new on-disk head value
 * conceptually but in practice are not persisted (see above). Concurrent writers see the same
 * {@code false} return as they would from the underlying {@link CasStore#compareAndSwap}.
 */
public final class StoreBackedChainHeadStore implements ChainHeadStore {

    private final CasStore cas;

    public StoreBackedChainHeadStore(CasStore cas) {
        this.cas = Objects.requireNonNull(cas, "cas");
    }

    @Override
    public Optional<ChainHead> getHead(String producerId, int shardId) {
        EventHash hash = cas.getHead(producerId, shardId);
        if (hash.equals(EventHash.GENESIS)) {
            return Optional.empty();
        }
        // Per the v0.1.0 simplification documented above: seq + hlc are zero. Callers requiring
        // accurate values consult the segment store directly.
        return Optional.of(new ChainHead(hash, 0L, 0L));
    }

    @Override
    public boolean compareAndSwap(
            String producerId, int shardId, ChainHead expected, ChainHead next) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(next, "next");
        String key = CasStore.headKey(producerId, shardId);
        return cas.compareAndSwap(key, expected.hash(), next.hash());
    }
}
