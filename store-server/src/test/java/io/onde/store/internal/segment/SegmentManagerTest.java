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
package io.onde.store.internal.segment;

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.SegmentMetadata;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.onde.store.internal.segment.SegmentHeader;
import io.onde.store.internal.segment.SegmentManager;
class SegmentManagerTest {

    private static final String PRODUCER = "payments";
    private static final int SHARD = 0;

    /** Tiny segment so a couple of writes force rotation. */
    private static final long TINY_SEGMENT = SegmentHeader.SIZE + 4096L;

    private static byte[] payload(int i) {
        byte[] b = new byte[200];
        for (int j = 0; j < b.length; j++) {
            b[j] = (byte) ((i * 31 + j) & 0xFF);
        }
        return b;
    }

    @Test
    void rotatesOnSegmentFullAndRecordsListsAllEvents(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(segDir, PRODUCER, SHARD, TINY_SEGMENT, cas)) {
            // Each record is ~208 bytes (200 payload + 8 framing); a 4 KiB segment fits ~19.
            // Write 60 events to force at least 2 rotations.
            int n = 60;
            for (int i = 0; i < n; i++) {
                mgr.append(payload(i));
            }
            assertThat(mgr.closedSegmentCount())
                    .as("should have rotated at least twice (60 events / ~19 per segment)")
                    .isGreaterThanOrEqualTo(2);

            // records() walks every event across every segment in chain order.
            Iterator<byte[]> it = mgr.records();
            int seen = 0;
            while (it.hasNext()) {
                byte[] data = it.next();
                assertThat(data).containsExactly(payload(seen));
                seen++;
            }
            assertThat(seen).isEqualTo(n);
        }
    }

    @Test
    void persistsSegmentListAcrossRestart(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        Path casDir = tmp.resolve("cas");
        int n = 40;
        List<Long> idsBefore;
        try (CasStore cas = new CasStore(casDir);
                SegmentManager mgr =
                        SegmentManager.open(segDir, PRODUCER, SHARD, TINY_SEGMENT, cas)) {
            for (int i = 0; i < n; i++) {
                mgr.append(payload(i));
            }
            idsBefore = mgr.segmentIds();
            assertThat(idsBefore).isNotEmpty();
        }

        // Reopen — segment list should round-trip via cf_segments.
        try (CasStore cas = new CasStore(casDir);
                SegmentManager mgr =
                        SegmentManager.open(segDir, PRODUCER, SHARD, TINY_SEGMENT, cas)) {
            assertThat(mgr.segmentIds()).isEqualTo(idsBefore);
            assertThat(mgr.activeSegmentId()).isEqualTo(idsBefore.get(idsBefore.size() - 1));

            List<byte[]> read = new ArrayList<>();
            Iterator<byte[]> it = mgr.records();
            while (it.hasNext()) {
                read.add(it.next());
            }
            assertThat(read).hasSize(n);
            for (int i = 0; i < n; i++) {
                assertThat(read.get(i)).containsExactly(payload(i));
            }
        }
    }

    @Test
    void casStoreExposesSegmentMetadata(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(segDir, PRODUCER, SHARD, TINY_SEGMENT, cas)) {
            for (int i = 0; i < 30; i++) {
                mgr.append(payload(i));
            }

            List<SegmentMetadata> metadata = cas.listSegments(PRODUCER, SHARD);
            assertThat(metadata).hasSizeGreaterThanOrEqualTo(2);

            // Closed segments have a non-zero closed_at; the active one has 0.
            for (int i = 0; i < metadata.size() - 1; i++) {
                SegmentMetadata md = metadata.get(i);
                assertThat(md.getClosedAt()).as("closed segment %d", i).isGreaterThan(0L);
                assertThat(md.getEventCount()).isGreaterThan(0L);
                assertThat(md.getCreatedAt()).isGreaterThan(0L);
            }
            SegmentMetadata activeMd = metadata.get(metadata.size() - 1);
            assertThat(activeMd.getClosedAt()).as("active segment").isEqualTo(0L);

            // getSegmentMetadata returns the same record.
            SegmentMetadata first = metadata.get(0);
            SegmentMetadata fromGet =
                    cas.getSegmentMetadata(PRODUCER, SHARD, first.getSegmentId()).orElseThrow();
            assertThat(fromGet).isEqualTo(first);

            // Missing segment id returns empty.
            assertThat(cas.getSegmentMetadata(PRODUCER, SHARD, 9_999L)).isEmpty();
        }
    }

    @Test
    void emptyManagerCreatesSegmentZero(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr = SegmentManager.open(segDir, PRODUCER, SHARD, 1L << 20, cas)) {
            assertThat(mgr.activeSegmentId()).isZero();
            assertThat(mgr.closedSegmentCount()).isZero();
            assertThat(mgr.segmentIds()).containsExactly(0L);

            List<SegmentMetadata> registered = cas.listSegments(PRODUCER, SHARD);
            assertThat(registered).hasSize(1);
            assertThat(registered.get(0).getSegmentId()).isZero();
            assertThat(registered.get(0).getClosedAt()).isZero();
        }
    }

    @Test
    void rotationProducesDistinctFiles(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(segDir, PRODUCER, SHARD, TINY_SEGMENT, cas)) {
            for (int i = 0; i < 25; i++) {
                mgr.append(payload(i));
            }
            // Files for segment 0 and 1 must both exist on disk.
            assertThat(SegmentManager.fileFor(segDir, PRODUCER, SHARD, 0L).toFile()).exists();
            assertThat(SegmentManager.fileFor(segDir, PRODUCER, SHARD, 1L).toFile()).exists();
        }
    }

    /**
     * Stress test for the single-writer/multi-reader contract documented on {@link SegmentManager}
     * (week-2 audit fix). Drives one writer thread that forces hundreds of rotations alongside ten
     * reader threads that continually iterate {@link SegmentManager#records()} and {@link
     * SegmentManager#closedSegmentIds()}. Asserts:
     *
     * <ul>
     *   <li>No thread observes a {@code ConcurrentModificationException}, NPE, or other race-
     *       induced exception (the original {@link java.util.TreeMap} backing made this possible
     *       during rotation).
     *   <li>Every snapshot of {@code closedSegmentIds()} is strictly ascending and unique — a torn
     *       structural read of the underlying map would surface here.
     * </ul>
     *
     * Runs for {@code STRESS_DURATION}; expects ≥ 5 rotations and ≥ 100 reader iterations as a
     * sanity floor so the test fails loudly if either side stalls.
     */
    @Test
    void singleWriterMultiReaderIsThreadSafe(@TempDir Path tmp) throws Exception {
        Duration stressDuration = Duration.ofSeconds(30);
        int readerCount = 10;
        Path segDir = tmp.resolve("segs");
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(segDir, PRODUCER, SHARD, TINY_SEGMENT, cas)) {
            AtomicLong eventCounter = new AtomicLong();
            AtomicLong readerIterations = new AtomicLong();
            AtomicReference<Throwable> firstFailure = new AtomicReference<>();
            AtomicBoolean stop = new AtomicBoolean();

            ExecutorService writerPool = Executors.newSingleThreadExecutor();
            ExecutorService readerPool = Executors.newFixedThreadPool(readerCount);
            CountDownLatch done = new CountDownLatch(1 + readerCount);

            writerPool.submit(
                    () -> {
                        try {
                            while (!stop.get()) {
                                int i = (int) eventCounter.getAndIncrement();
                                mgr.append(payload(i));
                            }
                        } catch (Throwable t) {
                            firstFailure.compareAndSet(null, t);
                        } finally {
                            done.countDown();
                        }
                    });

            for (int r = 0; r < readerCount; r++) {
                readerPool.submit(
                        () -> {
                            try {
                                while (!stop.get()) {
                                    // (a) Walk every record across every segment. The OndeSegment
                                    //     iterator snapshots writePosition at construction so a
                                    //     concurrent append never produces a torn record; the
                                    //     ConcurrentSkipListMap iterator never throws CME.
                                    Iterator<byte[]> it = mgr.records();
                                    while (it.hasNext()) {
                                        it.next();
                                    }
                                    // (b) Snapshot closed segment ids — must be strictly
                                    //     ascending and unique. A torn structural read of the
                                    //     underlying NavigableMap would corrupt this.
                                    List<Long> ids = mgr.closedSegmentIds();
                                    for (int i = 1; i < ids.size(); i++) {
                                        long prev = ids.get(i - 1);
                                        long curr = ids.get(i);
                                        if (curr <= prev) {
                                            throw new AssertionError(
                                                    "non-monotonic closed segment ids: " + ids);
                                        }
                                    }
                                    readerIterations.incrementAndGet();
                                }
                            } catch (Throwable t) {
                                firstFailure.compareAndSet(null, t);
                            } finally {
                                done.countDown();
                            }
                        });
            }

            Thread.sleep(stressDuration.toMillis());
            stop.set(true);
            assertThat(done.await(15, TimeUnit.SECONDS))
                    .as("writer + readers must finish within 15s of stop signal")
                    .isTrue();
            writerPool.shutdownNow();
            readerPool.shutdownNow();

            assertThat(firstFailure.get())
                    .as("no thread should surface a CME / NPE / race-induced failure")
                    .isNull();
            assertThat(mgr.closedSegmentCount())
                    .as("writer must rotate many times in %s", stressDuration)
                    .isGreaterThanOrEqualTo(5);
            assertThat(readerIterations.get())
                    .as("readers must iterate at least 100 times across %s", stressDuration)
                    .isGreaterThanOrEqualTo(100L);
        }
    }
}
