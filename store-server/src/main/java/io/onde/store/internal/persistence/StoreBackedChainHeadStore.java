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

import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.persistence.ChainHeadStore;
import io.onde.store.cas.CasStore;
import java.util.Objects;
import java.util.Optional;

/**
 * Store-backed implementation of {@link ChainHeadStore} (D47.3, prompt 09.11; corrected by
 * 09.11.1). Adapts the {@code cf_heads} column family on {@link CasStore} via the
 * triple-aware {@link CasStore#compareAndSwapTriple} / {@link CasStore#getHeadTriple} methods so
 * the full {@link ChainHead} triple — hash + {@code producerSeq} + {@code hlc} — round-trips
 * across writes.
 *
 * <h2>09.11.1 correction (was: best-effort zero)</h2>
 *
 * <p>The original 09.11 implementation returned {@code producerSeq = 0} and {@code hlc = 0} from
 * {@link #getHead}, on the rationale that the values were derivable from the segment store. That
 * was a deviation: {@code ProducerInvoker} reads {@code prev.producerSeq()} and computes
 * {@code prev.producerSeq() + 1} for the next head. With the zero placeholder, every Store-backed
 * write produced a {@code ChainHead} with {@code producerSeq = 1}, breaking the per-producer
 * monotonic-sequence invariant ChainHead documents. 09.11.1 wires the triple through to
 * {@code cf_heads} via the new {@link CasStore#compareAndSwapTriple} method.
 *
 * <h2>cf_heads layout</h2>
 *
 * <p>{@code cf_heads} now stores variable-length values: 48 bytes for entries written through
 * this class (full triple), 32 bytes for entries written through the legacy hash-only
 * {@link CasStore#compareAndSwap(String, io.onde.protocol.event.EventHash,
 * io.onde.protocol.event.EventHash)} path (used by {@code ProducerContext}, the server-side
 * native producer that does not need the triple). Both readers are tolerant of either width: the
 * legacy reader returns just the hash; the triple reader returns hash + zero seq/hlc on legacy
 * entries.
 *
 * <h2>CAS contract</h2>
 *
 * <p>{@link #compareAndSwap} delegates to {@link CasStore#compareAndSwapTriple}. The CAS check is
 * hash-based — only {@code expected.hash()} is compared against the on-disk hash — because the
 * SDK is the only writer that supplies seq + hlc, and a mixed-mode deployment where the legacy
 * path wrote the prior entry would otherwise spuriously fail every CAS attempt. Concurrent
 * writers see the same {@code false} return as they would from the underlying CAS.
 */
public final class StoreBackedChainHeadStore implements ChainHeadStore {

    private final CasStore cas;

    public StoreBackedChainHeadStore(CasStore cas) {
        this.cas = Objects.requireNonNull(cas, "cas");
    }

    @Override
    public Optional<ChainHead> getHead(String producerId, int shardId) {
        return cas.getHeadTriple(producerId, shardId);
    }

    @Override
    public boolean compareAndSwap(
            String producerId, int shardId, ChainHead expected, ChainHead next) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(next, "next");
        String key = CasStore.headKey(producerId, shardId);
        return cas.compareAndSwapTriple(key, expected, next);
    }
}
