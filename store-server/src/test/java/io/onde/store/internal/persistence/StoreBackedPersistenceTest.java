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

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.EventHash;
import io.onde.sdk.persistence.ChainHead;
import io.onde.store.cas.CasStore;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StoreBackedPersistenceTest {

    // ---------- StoreBackedChainHeadStore ----------

    @Test
    void chainHeadEmptyOnFreshStore(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedChainHeadStore store = new StoreBackedChainHeadStore(cas);
            assertThat(store.getHead("p", 0)).isEmpty();
        }
    }

    @Test
    void chainHeadReadAfterWrite(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedChainHeadStore store = new StoreBackedChainHeadStore(cas);
            EventHash h = new EventHash(repeated((byte) 0x42));
            ChainHead next = new ChainHead(h, 5L, 100L);
            assertThat(store.compareAndSwap("p", 0, ChainHead.GENESIS, next)).isTrue();

            // 09.11.1: seq + hlc now round-trip alongside hash via cf_heads triple-mode entries.
            ChainHead read = store.getHead("p", 0).orElseThrow();
            assertThat(read.hash()).isEqualTo(h);
            assertThat(read.producerSeq()).isEqualTo(5L);
            assertThat(read.hlc()).isEqualTo(100L);
        }
    }

    @Test
    void chainHeadProducerInvokerStyleSequenceAdvances(@TempDir Path tmp) {
        // Parity test (09.11.1): mimic ProducerInvoker's read-modify-write loop and assert that
        // producerSeq advances monotonically across writes — the original 09.11 deviation 5 was
        // that getHead returned producerSeq=0 unconditionally, so every write computed
        // prev.producerSeq()+1 = 1.
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedChainHeadStore store = new StoreBackedChainHeadStore(cas);
            int writes = 5;
            for (int i = 0; i < writes; i++) {
                ChainHead prev = store.getHead("producer-x", 0).orElse(ChainHead.GENESIS);
                EventHash newHash = new EventHash(hashOf(i));
                long hlc = 1000L + i;
                ChainHead next = new ChainHead(newHash, prev.producerSeq() + 1, hlc);
                assertThat(store.compareAndSwap("producer-x", 0, prev, next)).isTrue();
            }
            ChainHead head = store.getHead("producer-x", 0).orElseThrow();
            assertThat(head.producerSeq()).isEqualTo((long) writes);
            assertThat(head.hlc()).isEqualTo(1000L + (writes - 1));
        }
    }

    @Test
    void chainHeadLegacyHashOnlyEntryReadsAsZeroTriple(@TempDir Path tmp) {
        // Backward compat: an entry written via the legacy hash-only CasStore.compareAndSwap
        // (used by ProducerContext) is read as a best-effort triple with seq=0, hlc=0.
        try (CasStore cas = new CasStore(tmp)) {
            EventHash h = new EventHash(repeated((byte) 0x77));
            // Write via the legacy path directly on CasStore.
            assertThat(cas.compareAndSwap(CasStore.headKey("legacy", 0), EventHash.GENESIS, h))
                    .isTrue();

            StoreBackedChainHeadStore store = new StoreBackedChainHeadStore(cas);
            ChainHead read = store.getHead("legacy", 0).orElseThrow();
            assertThat(read.hash()).isEqualTo(h);
            assertThat(read.producerSeq()).isZero();
            assertThat(read.hlc()).isZero();

            // And the SDK CAS path can still take over from a legacy entry: the CAS check is
            // hash-based, so a triple write with the legacy hash as expected succeeds.
            EventHash h2 = new EventHash(repeated((byte) 0x88));
            ChainHead next = new ChainHead(h2, 7L, 999L);
            assertThat(store.compareAndSwap("legacy", 0, read, next)).isTrue();
            ChainHead afterTakeover = store.getHead("legacy", 0).orElseThrow();
            assertThat(afterTakeover.hash()).isEqualTo(h2);
            assertThat(afterTakeover.producerSeq()).isEqualTo(7L);
            assertThat(afterTakeover.hlc()).isEqualTo(999L);
        }
    }

    @Test
    void chainHeadCasFailsOnMismatchedExpected(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedChainHeadStore store = new StoreBackedChainHeadStore(cas);
            EventHash h1 = new EventHash(repeated((byte) 0x01));
            EventHash h2 = new EventHash(repeated((byte) 0x02));
            store.compareAndSwap("p", 0, ChainHead.GENESIS, new ChainHead(h1, 0, 0));

            // Try to swap with the wrong expected — must fail.
            ChainHead wrong = new ChainHead(new EventHash(repeated((byte) 0xFF)), 0, 0);
            assertThat(store.compareAndSwap("p", 0, wrong, new ChainHead(h2, 0, 0))).isFalse();

            // Stored head still matches the original swap.
            assertThat(store.getHead("p", 0).orElseThrow().hash()).isEqualTo(h1);
        }
    }

    @Test
    void chainHeadConcurrentSwapsSerialise(@TempDir Path tmp) throws Exception {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedChainHeadStore store = new StoreBackedChainHeadStore(cas);
            int threads = 8;
            int swapsPerThread = 50;
            Thread[] workers = new Thread[threads];
            int[] successes = new int[threads];
            for (int i = 0; i < threads; i++) {
                final int id = i;
                workers[i] =
                        new Thread(
                                () -> {
                                    for (int j = 0; j < swapsPerThread; j++) {
                                        ChainHead prev =
                                                store.getHead("shared", 0)
                                                        .orElse(ChainHead.GENESIS);
                                        ChainHead next =
                                                new ChainHead(
                                                        new EventHash(
                                                                hashOf(id * swapsPerThread + j)),
                                                        0L,
                                                        0L);
                                        if (store.compareAndSwap("shared", 0, prev, next)) {
                                            successes[id]++;
                                        }
                                    }
                                });
            }
            for (Thread t : workers) {
                t.start();
            }
            for (Thread t : workers) {
                t.join();
            }
            // Every successful CAS produced exactly one chain advance. Total successes ≤ total
            // attempts, but the store ends in some valid state.
            int total = 0;
            for (int s : successes) {
                total += s;
            }
            assertThat(total).isPositive();
            assertThat(store.getHead("shared", 0)).isPresent();
        }
    }

    // ---------- StoreBackedConsumerCheckpointer ----------

    @Test
    void checkpointEmptyOnFreshStore(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedConsumerCheckpointer cp = new StoreBackedConsumerCheckpointer(cas);
            assertThat(cp.getCheckpoint("c", "p")).isEmpty();
        }
    }

    @Test
    void checkpointRoundTrip(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedConsumerCheckpointer cp = new StoreBackedConsumerCheckpointer(cas);
            EventHash h = new EventHash(repeated((byte) 0xAB));
            ChainHead pos = new ChainHead(h, 99L, 12345L);
            cp.recordCheckpoint("consumer-1", "producer-a", pos);

            ChainHead read = cp.getCheckpoint("consumer-1", "producer-a").orElseThrow();
            assertThat(read.hash()).isEqualTo(h);
            assertThat(read.producerSeq()).isEqualTo(99L);
            assertThat(read.hlc()).isEqualTo(12345L);
        }
    }

    @Test
    void checkpointPerConsumerProducerIsolation(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedConsumerCheckpointer cp = new StoreBackedConsumerCheckpointer(cas);
            EventHash h1 = new EventHash(repeated((byte) 0x01));
            EventHash h2 = new EventHash(repeated((byte) 0x02));

            cp.recordCheckpoint("c1", "p1", new ChainHead(h1, 1L, 1L));
            cp.recordCheckpoint("c2", "p1", new ChainHead(h2, 2L, 2L));
            cp.recordCheckpoint("c1", "p2", new ChainHead(h2, 3L, 3L));

            assertThat(cp.getCheckpoint("c1", "p1").orElseThrow().hash()).isEqualTo(h1);
            assertThat(cp.getCheckpoint("c2", "p1").orElseThrow().hash()).isEqualTo(h2);
            assertThat(cp.getCheckpoint("c1", "p2").orElseThrow().hash()).isEqualTo(h2);
            assertThat(cp.getCheckpoint("c2", "p2")).isEmpty();
        }
    }

    @Test
    void checkpointIdempotentOverwrite(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedConsumerCheckpointer cp = new StoreBackedConsumerCheckpointer(cas);
            EventHash h = new EventHash(repeated((byte) 0xEE));
            ChainHead pos = new ChainHead(h, 5L, 5L);
            cp.recordCheckpoint("c", "p", pos);
            cp.recordCheckpoint("c", "p", pos);
            cp.recordCheckpoint("c", "p", pos);
            assertThat(cp.getCheckpoint("c", "p").orElseThrow()).isEqualTo(pos);
        }
    }

    @Test
    void checkpointAdvancesAreLastWriteWins(@TempDir Path tmp) {
        try (CasStore cas = new CasStore(tmp)) {
            StoreBackedConsumerCheckpointer cp = new StoreBackedConsumerCheckpointer(cas);
            EventHash h1 = new EventHash(repeated((byte) 0x10));
            EventHash h2 = new EventHash(repeated((byte) 0x20));
            cp.recordCheckpoint("c", "p", new ChainHead(h1, 1L, 1L));
            cp.recordCheckpoint("c", "p", new ChainHead(h2, 2L, 2L));
            assertThat(cp.getCheckpoint("c", "p").orElseThrow().hash()).isEqualTo(h2);
        }
    }

    // ---------- helpers ----------

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }

    private static byte[] hashOf(int seed) {
        byte[] out = new byte[32];
        for (int i = 0; i < 32; i++) {
            out[i] = (byte) ((seed * 31 + i) & 0xFF);
        }
        return out;
    }
}
