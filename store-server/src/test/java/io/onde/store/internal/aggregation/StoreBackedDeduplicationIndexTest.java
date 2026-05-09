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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.cas.CasStore;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Mirrors EmbeddedDeduplicationIndexTest but against the Store-backed implementation. Both impls
 * MUST satisfy the same DeduplicationIndex contract (D44.4): atomic check-and-insert, durability,
 * chain-replay rebuild, non-aggregation event skipping.
 */
class StoreBackedDeduplicationIndexTest {

    private static final byte[] TOKEN_A = repeated((byte) 0xAA);
    private static final byte[] TOKEN_B = repeated((byte) 0xBB);
    private static final byte[] HASH_1 = repeated((byte) 0x11);
    private static final byte[] HASH_2 = repeated((byte) 0x22);

    @Test
    void firstInsertionReturnsOutputHashUnchanged(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            assertThat(idx.lookupOrInsert(TOKEN_A, HASH_1)).containsExactly(HASH_1);
        }
    }

    @Test
    void secondInsertionWithDifferentHashReturnsExisting(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            idx.lookupOrInsert(TOKEN_A, HASH_1);
            assertThat(idx.lookupOrInsert(TOKEN_A, HASH_2)).containsExactly(HASH_1);
        }
    }

    @Test
    void differentTokensAreIndependent(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            assertThat(idx.lookupOrInsert(TOKEN_A, HASH_1)).containsExactly(HASH_1);
            assertThat(idx.lookupOrInsert(TOKEN_B, HASH_2)).containsExactly(HASH_2);
        }
    }

    @Test
    void durabilityAcrossReopen(@TempDir Path tmp) {
        Path casDir = tmp.resolve("cas");
        try (CasStore cas = new CasStore(casDir)) {
            new StoreBackedDeduplicationIndex(cas).lookupOrInsert(TOKEN_A, HASH_1);
        }
        try (CasStore cas = new CasStore(casDir)) {
            byte[] result = new StoreBackedDeduplicationIndex(cas).lookupOrInsert(TOKEN_A, HASH_2);
            assertThat(result).containsExactly(HASH_1);
        }
    }

    @Test
    void concurrentRacingInsertsResolveToOneWinner(@TempDir Path tmp) throws Exception {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            int threads = 16;
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            AtomicReference<byte[]> winner = new AtomicReference<>();
            AtomicInteger writers = new AtomicInteger();
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            try {
                for (int i = 0; i < threads; i++) {
                    byte[] thisHash = new byte[32];
                    Arrays.fill(thisHash, (byte) (i + 1));
                    pool.submit(
                            () -> {
                                try {
                                    start.await();
                                    byte[] result = idx.lookupOrInsert(TOKEN_A, thisHash);
                                    if (Arrays.equals(result, thisHash)) {
                                        writers.incrementAndGet();
                                        winner.compareAndSet(null, thisHash);
                                    }
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                } finally {
                                    done.countDown();
                                }
                            });
                }
                start.countDown();
                assertThat(done.await(15, TimeUnit.SECONDS)).isTrue();
            } finally {
                pool.shutdownNow();
            }
            assertThat(writers.get()).isEqualTo(1);
            assertThat(winner.get()).isNotNull();
            byte[] post = idx.lookupOrInsert(TOKEN_A, HASH_2);
            assertThat(post).containsExactly(winner.get());
        }
    }

    @Test
    void rebuildFromChainPopulatesIndex(@TempDir Path tmp) throws Exception {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            byte[] inputHashA = repeated((byte) 0x01);
            byte[] inputHashB = repeated((byte) 0x02);
            byte[] outputHash = repeated((byte) 0x99);
            OndeEvent aggOutput =
                    new OndeEvent(
                            new EventHash(outputHash),
                            EventHash.GENESIS,
                            1L,
                            new byte[32],
                            new byte[32],
                            "payload".getBytes(),
                            new byte[64],
                            List.of(new EventHash(inputHashA), new EventHash(inputHashB)));

            idx.rebuildFromChain(List.of(aggOutput));

            byte[] expectedToken = sortAndSha256(List.of(inputHashA, inputHashB));
            byte[] result = idx.lookupOrInsert(expectedToken, repeated((byte) 0xFF));
            assertThat(result).containsExactly(outputHash);
        }
    }

    @Test
    void rebuildSkipsNonAggregationEvents(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            OndeEvent regular =
                    new OndeEvent(
                            new EventHash(repeated((byte) 0x55)),
                            EventHash.GENESIS,
                            1L,
                            new byte[32],
                            new byte[32],
                            "payload".getBytes(),
                            new byte[64],
                            List.of());
            idx.rebuildFromChain(List.of(regular));

            byte[] freshToken = repeated((byte) 0xCD);
            byte[] result = idx.lookupOrInsert(freshToken, HASH_1);
            assertThat(result).containsExactly(HASH_1);
        }
    }

    @Test
    void rejectsEmptyToken(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            assertThatThrownBy(() -> idx.lookupOrInsert(new byte[0], HASH_1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("idempotencyToken");
        }
    }

    @Test
    void rejectsWrongLengthOutputHash(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp.resolve("cas"))) {
            StoreBackedDeduplicationIndex idx = new StoreBackedDeduplicationIndex(cas);
            assertThatThrownBy(() -> idx.lookupOrInsert(TOKEN_A, new byte[16]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("outputHash");
        }
    }

    /** Mirrors {@code IdempotencyTokenDeriver.derive} for cross-impl token consistency. */
    private static byte[] sortAndSha256(List<byte[]> hashes) throws Exception {
        List<byte[]> sorted = new ArrayList<>(hashes);
        sorted.sort(Comparator.comparing(b -> b, Arrays::compareUnsigned));
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        for (byte[] h : sorted) {
            sha256.update(h);
        }
        return sha256.digest();
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
