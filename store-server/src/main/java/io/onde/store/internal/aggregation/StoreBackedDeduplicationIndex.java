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
package io.onde.store.internal.aggregation;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.sdk.aggregation.DeduplicationIndex;
import io.onde.store.cas.CasStore;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Onde-Store-backed {@link DeduplicationIndex} (D44.4). Wraps the existing {@link CasStore} {@code
 * cf_dedup} column family — same RocksDB primitives that already underpin the producer idempotency
 * surface. Used when the aggregation runtime runs against an Onde Store deployment (the alternative
 * is {@code EmbeddedDeduplicationIndex} in {@code onde-sdk-java-pro} for SDK-only deployments).
 *
 * <p>Atomic check-and-insert delegates to {@link CasStore#putDedupEntry} (which uses {@code
 * OptimisticTransactionDB}). The CasStore primitive returns a boolean ("inserted yes/no"); this
 * wrapper translates to the {@link DeduplicationIndex#lookupOrInsert} contract by reading back the
 * existing hash on the "no" branch via {@link CasStore#getDedupEntry}.
 *
 * <p>Construction is borrow-only: the {@link CasStore} is owned by the producer; closing this class
 * does NOT close the underlying store.
 */
public final class StoreBackedDeduplicationIndex implements DeduplicationIndex {

    private static final int HASH_LENGTH = 32;

    private final CasStore cas;

    public StoreBackedDeduplicationIndex(CasStore cas) {
        this.cas = Objects.requireNonNull(cas, "cas");
    }

    @Override
    public byte[] lookupOrInsert(byte[] idempotencyToken, byte[] outputHash) {
        Objects.requireNonNull(idempotencyToken, "idempotencyToken");
        Objects.requireNonNull(outputHash, "outputHash");
        if (idempotencyToken.length == 0) {
            throw new IllegalArgumentException("idempotencyToken must not be empty");
        }
        if (outputHash.length != HASH_LENGTH) {
            throw new IllegalArgumentException(
                    "outputHash must be " + HASH_LENGTH + " bytes, got " + outputHash.length);
        }
        EventHash hash = new EventHash(outputHash.clone());
        boolean inserted = cas.putDedupEntry(idempotencyToken, hash);
        if (inserted) {
            return outputHash;
        }
        // The token already mapped to some hash. Read it back so the caller can compare.
        Optional<EventHash> existing = cas.getDedupEntry(idempotencyToken);
        return existing.map(EventHash::toByteArray)
                .orElseThrow(
                        () ->
                                new IllegalStateException(
                                        "putDedupEntry reported existing entry but getDedupEntry"
                                                + " returned empty — RocksDB consistency violation"));
    }

    @Override
    public void rebuildFromChain(Iterable<OndeEvent> aggregationOutputs) {
        Objects.requireNonNull(aggregationOutputs, "aggregationOutputs");
        for (OndeEvent ev : aggregationOutputs) {
            if (ev == null || ev.intendedAfter().isEmpty()) {
                // Non-aggregation events have empty intended_after; skip to keep the index clean.
                continue;
            }
            byte[] token = deriveTokenFromIntendedAfter(ev);
            byte[] outputHash = ev.hash().toByteArray();
            // Idempotent — re-insertion with the same hash is a no-op; with a different hash the
            // first-write wins (we keep the on-disk entry).
            lookupOrInsert(token, outputHash);
        }
    }

    /**
     * Derive the idempotency token for an aggregation output event from its {@code intended_after}
     * hashes, matching {@code IdempotencyTokenDeriver} in {@code onde-sdk-java-pro}. The deriver
     * algorithm is duplicated here intentionally so {@code StoreBackedDeduplicationIndex} doesn't
     * pull a dependency on the proprietary SDK module — the algorithm is documented in D44.3 and is
     * mechanical to re-derive.
     */
    private static byte[] deriveTokenFromIntendedAfter(OndeEvent ev) {
        List<byte[]> sorted = new ArrayList<>(ev.intendedAfter().size());
        for (var hash : ev.intendedAfter()) {
            sorted.add(hash.toByteArray());
        }
        sorted.sort(BYTEWISE_COMPARATOR);
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            for (byte[] h : sorted) {
                sha256.update(h);
            }
            return sha256.digest();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    private static final Comparator<byte[]> BYTEWISE_COMPARATOR = Arrays::compareUnsigned;
}
