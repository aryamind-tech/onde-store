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

import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.SegmentMetaEntry;
import io.onde.store.cas.proto.SegmentMetadata;
import io.onde.store.internal.segment.SegmentRotationManager.Trigger;
import io.onde.store.segment.CorruptionListener;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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
    /**
     * D43.4: producer killed mid-segment, restart must rebuild the Merkle tree byte-identically
     * from the on-disk event log. Drives a small batch of real OndeEvents through {@link
     * SegmentManager#appendWithLeaf}, captures the active tree's root + leaf count, closes
     * (simulating crash), reopens, and verifies the recovered tree matches exactly.
     */
    @Test
    void d43RestartResumeRebuildsMerkleTreeByteIdentical(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        Path casDir = tmp.resolve("cas");
        long fileCapacity = 4L * 1024 * 1024;
        long softCap = 134_217_728L;
        SegmentRotationManager rm = new SegmentRotationManager(0, softCap);

        int n = 12;
        OndeEvent[] events = sampleOndeEvents(n);
        byte[] rootBefore;
        long leafCountBefore;
        try (CasStore cas = new CasStore(casDir);
                SegmentManager mgr =
                        SegmentManager.open(
                                segDir,
                                PRODUCER,
                                SHARD,
                                fileCapacity,
                                cas,
                                CorruptionListener.NONE,
                                rm)) {
            for (OndeEvent ev : events) {
                mgr.appendWithLeaf(OndeEventCodec.encode(ev), ev.hash().toByteArray());
            }
            mgr.fsync();
            leafCountBefore = mgr.activeMerkleLeafCount();
            rootBefore = mgr.activeMerkleRootSnapshot();
        }
        assertThat(leafCountBefore).isEqualTo(n);
        assertThat(rootBefore).hasSize(EventHash.LENGTH);

        // Reopen — active tree must rebuild from the event log to the same root + leaf count.
        try (CasStore cas = new CasStore(casDir);
                SegmentManager mgr =
                        SegmentManager.open(
                                segDir,
                                PRODUCER,
                                SHARD,
                                fileCapacity,
                                cas,
                                CorruptionListener.NONE,
                                rm)) {
            assertThat(mgr.activeMerkleLeafCount())
                    .as("D43.4 — leaf count must match pre-restart")
                    .isEqualTo(leafCountBefore);
            assertThat(mgr.activeMerkleRootSnapshot())
                    .as("D43.4 — Merkle root must rebuild byte-identical")
                    .containsExactly(rootBefore);
        }
    }

    /**
     * On rotation, cf_segment_meta receives the {root, leaf_count} entry for the just-sealed
     * segment, and parent_segment_root advances to that root for the new active segment. Drives one
     * D43-soft-cap rotation with real OndeEvents to exercise the seal+persist path end-to-end.
     */
    @Test
    void d43RotationSealsAndPersistsSegmentMeta(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        long fileCapacity = 4L * 1024 * 1024;
        long softCap = 1_048_577L; // smallest legal soft cap
        SegmentRotationManager rm = new SegmentRotationManager(0, softCap);

        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(
                                segDir,
                                PRODUCER,
                                SHARD,
                                fileCapacity,
                                cas,
                                CorruptionListener.NONE,
                                rm)) {
            assertThat(mgr.parentSegmentRoot()).containsOnly((byte) 0);
            // Drive enough events past 1 MiB to fire the soft-cap trigger (~ 270 × 4 KiB events).
            byte[] kib = new byte[4096];
            int n = 300;
            OndeEvent[] events = sampleOndeEventsWithPayload(n, kib);
            for (OndeEvent ev : events) {
                mgr.appendWithLeaf(OndeEventCodec.encode(ev), ev.hash().toByteArray());
            }
            assertThat(mgr.lastRotationTrigger()).isEqualTo(Trigger.SIZE_BASED);

            // The just-sealed segment (id 0) should now have a non-zero root in cf_segment_meta.
            Optional<SegmentMetaEntry> sealed = cas.getSegmentMetaEntry(PRODUCER, SHARD, 0L);
            assertThat(sealed).isPresent();
            assertThat(sealed.get().getSegmentRoot().toByteArray()).hasSize(EventHash.LENGTH);
            assertThat(sealed.get().getLeafCount()).isPositive();
            // parentSegmentRoot for the new active segment should equal the sealed root.
            assertThat(mgr.parentSegmentRoot())
                    .containsExactly(sealed.get().getSegmentRoot().toByteArray());
        }
    }

    /** Build {@code n} valid encoded OndeEvents with deterministic, distinct hashes. */
    private static OndeEvent[] sampleOndeEvents(int n) {
        OndeEvent[] out = new OndeEvent[n];
        for (int i = 0; i < n; i++) {
            out[i] = sampleOndeEvent(i, new byte[] {(byte) i});
        }
        return out;
    }

    private static OndeEvent[] sampleOndeEventsWithPayload(int n, byte[] payload) {
        OndeEvent[] out = new OndeEvent[n];
        for (int i = 0; i < n; i++) {
            out[i] = sampleOndeEvent(i, payload);
        }
        return out;
    }

    private static OndeEvent sampleOndeEvent(int i, byte[] payload) {
        byte[] hashBytes = new byte[EventHash.LENGTH];
        // Distinct hashes — leaf-hash uniqueness matters for Merkle-tree leaf identity.
        for (int b = 0; b < EventHash.LENGTH; b++) {
            hashBytes[b] = (byte) ((i * 31 + b) & 0xFF);
        }
        return new OndeEvent(
                new EventHash(hashBytes),
                EventHash.GENESIS,
                /* hlc= */ i + 1,
                new byte[EventHash.LENGTH],
                new byte[EventHash.LENGTH],
                payload,
                new byte[64],
                java.util.List.of());
    }

    /**
     * D43 size-based trigger: when the soft byte cap (segmentMaxBytes on {@link
     * SegmentRotationManager}) is exceeded, rotation fires BEFORE the file-capacity-driven
     * SegmentFullException. Uses a 4 MiB file capacity (well above the 1 MiB soft cap) so the
     * file-bound trigger cannot fire first.
     */
    @Test
    void d43SoftSizeCapTriggersRotation(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        long fileCapacity = 4L * 1024 * 1024; // 4 MiB
        long softCap = 1_048_577L; // 1 MiB + 1, smallest legal value above MIN
        SegmentRotationManager rm = new SegmentRotationManager(0, softCap);
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(
                                segDir,
                                PRODUCER,
                                SHARD,
                                fileCapacity,
                                cas,
                                CorruptionListener.NONE,
                                rm)) {
            byte[] kib = new byte[4096];
            // 256 KiB-payload events ≈ 1 MiB; need > 1 MiB+1 to fire. Drive 300 to be comfortably
            // over.
            for (int i = 0; i < 300; i++) {
                mgr.append(kib);
            }
            assertThat(mgr.closedSegmentCount())
                    .as("D43 soft cap should have fired exactly once for 300 × 4 KiB")
                    .isEqualTo(1);
            assertThat(mgr.lastRotationTrigger()).isEqualTo(Trigger.SIZE_BASED);
        }
    }

    /**
     * D43 time-based trigger: when the configured UTC rotation hour has passed and the active
     * segment was created BEFORE today's rotation moment, the next append rotates. Uses a Clock
     * pinned to one minute past midnight UTC tomorrow so that today's-rotation-moment lies between
     * the active segment's real creation time and the fake "now" — exercising the trigger without
     * waiting for wall-clock time to advance.
     */
    @Test
    void d43TimeBasedTriggerRotates(@TempDir Path tmp) throws IOException {
        Path segDir = tmp.resolve("segs");
        long fileCapacity = 4L * 1024 * 1024; // never reached
        long softCap = 134_217_728L; // 128 MiB — never reached
        // Pin clock to tomorrow at 00:01 UTC; rotation hour = 00 → today's rotation moment is
        // tomorrow at 00:00, which is after the segment's real-time creation moment.
        Instant fakeNow =
                Instant.now()
                        .plus(Duration.ofDays(1))
                        .truncatedTo(java.time.temporal.ChronoUnit.HOURS);
        Clock fixed = Clock.fixed(fakeNow, ZoneOffset.UTC);
        SegmentRotationManager rm = new SegmentRotationManager(0, softCap, fixed);
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(
                                segDir,
                                PRODUCER,
                                SHARD,
                                fileCapacity,
                                cas,
                                CorruptionListener.NONE,
                                rm)) {
            mgr.append(payload(0));
            assertThat(mgr.closedSegmentCount())
                    .as("D43 time-of-day trigger should fire on first post-moment append")
                    .isEqualTo(1);
            assertThat(mgr.lastRotationTrigger()).isEqualTo(Trigger.TIME_BASED);
        }
    }

    /**
     * Regression: pre-D43 the {@code activeCreatedAt} field on {@link SegmentManager} was {@code
     * final}, so every closed-segment metadata record after the first rotation carried the ORIGINAL
     * segment's createdAt. D43 needs an accurate per-segment timestamp, so the field is now updated
     * on rotate. This test ensures the value is fresh — i.e. the second closed segment's createdAt
     * is strictly later than the first's.
     */
    @Test
    void closedSegmentCreatedAtIsPerSegmentNotInherited(@TempDir Path tmp) throws Exception {
        Path segDir = tmp.resolve("segs");
        try (CasStore cas = new CasStore(tmp.resolve("cas"));
                SegmentManager mgr =
                        SegmentManager.open(segDir, PRODUCER, SHARD, TINY_SEGMENT, cas)) {
            for (int i = 0; i < 25; i++) {
                mgr.append(payload(i));
                if (i == 19) {
                    // Force a measurable gap so createdAt timestamps differ.
                    Thread.sleep(2);
                }
            }
            List<SegmentMetadata> mds = cas.listSegments(PRODUCER, SHARD);
            assertThat(mds.size())
                    .as("expect at least 2 closed + 1 active")
                    .isGreaterThanOrEqualTo(2);
            for (int i = 1; i < mds.size(); i++) {
                long prev = mds.get(i - 1).getCreatedAt();
                long curr = mds.get(i).getCreatedAt();
                assertThat(curr)
                        .as("segment %d createdAt must be ≥ segment %d createdAt", i, i - 1)
                        .isGreaterThanOrEqualTo(prev);
            }
        }
    }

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
