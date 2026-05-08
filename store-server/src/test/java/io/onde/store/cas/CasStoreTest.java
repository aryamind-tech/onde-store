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
package io.onde.store.cas;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.onde.protocol.event.EventHash;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CasStoreTest {

    private static EventHash hash(int seed) {
        byte[] b = new byte[EventHash.LENGTH];
        for (int i = 0; i < b.length; i++) {
            b[i] = (byte) ((seed * 31 + i) & 0xFF);
        }
        return new EventHash(b);
    }

    @Test
    void casSucceedsWhenExpectedMatches(@TempDir Path tmp) {
        try (CasStore store = new CasStore(tmp.resolve("db1"))) {
            EventHash first = hash(1);
            EventHash second = hash(2);
            String key = CasStore.headKey("payments", 0);
            assertTrue(store.compareAndSwap(key, EventHash.GENESIS, first));
            assertEquals(first, store.getHead("payments", 0));
            assertTrue(store.compareAndSwap(key, first, second));
            assertEquals(second, store.getHead("payments", 0));
        }
    }

    @Test
    void casFailsWhenExpectedDoesNotMatchAndDoesNotWrite(@TempDir Path tmp) {
        try (CasStore store = new CasStore(tmp.resolve("db2"))) {
            EventHash a = hash(1);
            EventHash b = hash(2);
            EventHash c = hash(3);
            String key = CasStore.headKey("payments", 0);
            assertTrue(store.compareAndSwap(key, EventHash.GENESIS, a));
            // Wrong expected — should fail and leave head at a.
            assertFalse(store.compareAndSwap(key, b, c));
            assertEquals(a, store.getHead("payments", 0));
        }
    }

    @Test
    void concurrentCasOnlyOneSucceeds(@TempDir Path tmp) throws Exception {
        int threads = 10;
        AtomicInteger successes = new AtomicInteger();
        try (CasStore store = new CasStore(tmp.resolve("db3"))) {
            String key = CasStore.headKey("payments", 0);
            ExecutorService pool = Executors.newFixedThreadPool(threads);
            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(threads);
            for (int i = 0; i < threads; i++) {
                final int idx = i;
                pool.submit(
                        () -> {
                            try {
                                start.await();
                                if (store.compareAndSwap(key, EventHash.GENESIS, hash(idx + 1))) {
                                    successes.incrementAndGet();
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            } finally {
                                done.countDown();
                            }
                        });
            }
            start.countDown();
            assertTrue(done.await(30, TimeUnit.SECONDS));
            pool.shutdown();
            assertEquals(
                    1, successes.get(), "expected exactly one CAS to win starting from GENESIS");
            // Whoever won must be reflected as the new head.
            EventHash head = store.getHead("payments", 0);
            assertFalse(EventHash.GENESIS.equals(head));
        }
    }

    @Test
    void dedupPutIfAbsentInsertsThenReturnsExisting(@TempDir Path tmp) {
        try (CasStore store = new CasStore(tmp.resolve("db4"))) {
            byte[] token = "tx-12345-abcdef".getBytes();
            EventHash first = hash(7);
            EventHash second = hash(8);
            assertTrue(store.putDedupEntry(token, first));
            assertFalse(store.putDedupEntry(token, second));
            Optional<EventHash> stored = store.getDedupEntry(token);
            assertTrue(stored.isPresent());
            assertEquals(first, stored.get());
            // Different token still goes through.
            assertTrue(store.putDedupEntry("tx-other".getBytes(), second));
        }
    }

    @Test
    void closeAndReopenPersistsState(@TempDir Path tmp) {
        Path dbPath = tmp.resolve("db5");
        EventHash head = hash(42);
        EventHash dedupHash = hash(43);
        byte[] token = "persist-token".getBytes();
        String key = CasStore.headKey("payments", 0);
        try (CasStore store = new CasStore(dbPath)) {
            assertTrue(store.compareAndSwap(key, EventHash.GENESIS, head));
            assertTrue(store.putDedupEntry(token, dedupHash));
            store.flush();
        }
        try (CasStore reopened = new CasStore(dbPath)) {
            assertEquals(head, reopened.getHead("payments", 0));
            assertEquals(Optional.of(dedupHash), reopened.getDedupEntry(token));
        }
    }

    @Test
    void recoversAfterCrashViaWalReplay(@TempDir Path tmp) throws Exception {
        Path dbPath = tmp.resolve("db6");
        EventHash head = hash(101);
        EventHash dedupHash = hash(102);
        byte[] token = new byte[32];
        for (int i = 0; i < token.length; i++) {
            token[i] = (byte) (0xAA ^ i);
        }
        String key = CasStore.headKey("payments", 7);

        String javaBin = System.getProperty("java.home") + "/bin/java";
        String classpath = System.getProperty("java.class.path");
        ProcessBuilder pb =
                new ProcessBuilder(
                                javaBin,
                                "-cp",
                                classpath,
                                "io.onde.store.cas.CasStoreCrashHelper",
                                dbPath.toString(),
                                key,
                                head.toHex(),
                                HexFormat.of().formatHex(token),
                                dedupHash.toHex())
                        .inheritIO();
        Process child = pb.start();
        boolean exited = child.waitFor(60, TimeUnit.SECONDS);
        assertTrue(exited, "crash helper child did not exit in time");
        assertEquals(
                0, child.exitValue(), "crash helper exited non-zero (see stderr above for cause)");

        // The child halt()ed without closing — RocksDB has not run shutdown
        // logic, but flush() was called so the WAL is on disk. Reopen and
        // confirm both writes replayed.
        try (CasStore store = new CasStore(dbPath)) {
            assertEquals(head, store.getHead("payments", 7));
            assertEquals(Optional.of(dedupHash), store.getDedupEntry(token));
        }
    }

    @Test
    void getHeadReturnsGenesisWhenAbsent(@TempDir Path tmp) {
        try (CasStore store = new CasStore(tmp.resolve("db7"))) {
            assertEquals(EventHash.GENESIS, store.getHead("never-written", 3));
        }
    }

    @Test
    void getDedupEntryReturnsEmptyWhenAbsent(@TempDir Path tmp) {
        try (CasStore store = new CasStore(tmp.resolve("db8"))) {
            assertArrayEquals(
                    new byte[0],
                    store.getDedupEntry("missing".getBytes())
                            .map(EventHash::toByteArray)
                            .orElse(new byte[0]));
        }
    }

    @Test
    void closeIsIdempotent(@TempDir Path tmp) {
        CasStore store = new CasStore(tmp.resolve("db9"));
        store.close();
        store.close();
    }

    @Test
    void degradationEntryRoundTripAndRestoreMark(@TempDir Path tmp) {
        try (CasStore store = new CasStore(tmp.resolve("db-deg"))) {
            EventHash a = hash(1);
            EventHash b = hash(2);
            io.onde.store.cas.proto.DegradationMetadata mdA =
                    io.onde.store.cas.proto.DegradationMetadata.newBuilder()
                            .setDegradationWindowId("win-1")
                            .setDegradedAt(1_700_000_000_000L)
                            .build();
            io.onde.store.cas.proto.DegradationMetadata mdB =
                    io.onde.store.cas.proto.DegradationMetadata.newBuilder()
                            .setDegradationWindowId("win-1")
                            .setDegradedAt(1_700_000_000_001L)
                            .build();
            store.putDegradationEntry(a, mdA);
            store.putDegradationEntry(b, mdB);

            assertEquals(java.util.Optional.of(mdA), store.getDegradationEntry(a));
            assertEquals(java.util.Optional.of(mdB), store.getDegradationEntry(b));
            assertEquals(java.util.Optional.empty(), store.getDegradationEntry(hash(99)));

            // Both pending until restored.
            assertTrue(store.listPendingDegradedEvents().contains(a));
            assertTrue(store.listPendingDegradedEvents().contains(b));
            assertEquals(2, store.listPendingDegradedEvents().size());

            // Mark one restored — only the other remains pending.
            store.markEventRestored(a, 1_700_000_002_000L);
            assertEquals(
                    1_700_000_002_000L, store.getDegradationEntry(a).orElseThrow().getRestoredAt());
            assertFalse(store.listPendingDegradedEvents().contains(a));
            assertTrue(store.listPendingDegradedEvents().contains(b));

            // markEventRestored on an unknown event is a no-op (no error).
            store.markEventRestored(hash(99), 1_700_000_003_000L);
            assertEquals(java.util.Optional.empty(), store.getDegradationEntry(hash(99)));
        }
    }
}
