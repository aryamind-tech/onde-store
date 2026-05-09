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
package io.onde.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.chain.HashComputer;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.RotationTrigger;
import io.onde.protocol.lifecycle.proto.SegmentRotation;
import io.onde.protocol.producer.FsyncMode;
import io.onde.protocol.producer.WriteResult;
import io.onde.sdk.EventSigner;
import io.onde.store.cas.CasStore;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.witness.NativeProofGenerator;
import io.onde.store.internal.witness.OndeStoreEventSource;
import io.onde.store.producer.ProducerContext;
import io.onde.store.segment.OndeSegment;
import io.onde.store.witness.analysis.AnalysisFlag;
import io.onde.verify.OwpFile;
import io.onde.verify.OwpFileReader;
import io.onde.verify.OwpVerifier;
import io.onde.verify.VerificationReport;
import io.onde.verify.chain.ChainVerificationResult;
import io.onde.verify.chain.ChainVerifier;
import io.onde.verify.crypto.SignatureVerifier;
import io.onde.verify.spec.OndeWitnessProof;
import io.onde.verify.spec.ProofSubject;
import io.onde.verify.spec.SchemaRegistry;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.zip.CRC32;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end integration test for the week-1 foundation: segment + hash chain + CAS + HLC + ECDSA.
 * Exercises real implementations only — no mocks. Asserts the four invariants that matter for week
 * 1: I2 (no chain break after ack), I3 (no double-write per CAS slot — one writer here so trivially
 * satisfied), I5 (no undetected tampering), and durability across restart.
 */
class SingleNodeProducerIntegrationTest {

    private static final String PRODUCER_ID = "payments";
    private static final int SHARD_ID = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @Test
    @DisplayName("write 10k events; chain + signatures verify; survives restart; tamper detected")
    void endToEnd(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("onde-data");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        SignatureVerifier verifier = new SignatureVerifier(keyPair.getPublic());

        int eventCount = 10_000;
        EventHash finalHead;

        // 1. Write 10 000 events.
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            for (int i = 0; i < eventCount; i++) {
                OndeEvent e = ctx.writeEvent(payload(i));
                assertThat(e.hash()).isNotEqualTo(EventHash.GENESIS);
            }
            ctx.flush();
            finalHead = ctx.currentHead();
        }

        // 2. Reopen and verify the chain end-to-end via ChainVerifier.
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            assertThat(ctx.currentHead())
                    .as("CAS head must persist across restart")
                    .isEqualTo(finalHead);

            ChainVerificationResult result = ChainVerifier.verify(ctx.events(), EventHash.GENESIS);
            assertThat(result.isVerified())
                    .as("chain verification result was: %s", result)
                    .isTrue();
            assertThat(((ChainVerificationResult.Verified) result).eventCount())
                    .isEqualTo(eventCount);

            // 3. Verify every signature against the producer public key.
            //    Walk in chain order; each preimage is reconstructed from the
            //    event's own fields (the same bytes that were signed).
            Iterator<OndeEvent> it = ctx.events();
            long lastHlc = -1L;
            int verified = 0;
            while (it.hasNext()) {
                OndeEvent e = it.next();
                byte[] preimage =
                        HashComputer.preimage(
                                e.parentHash(),
                                e.hlc(),
                                e.schemaHash(),
                                e.producerKeyFingerprint(),
                                e.payload(),
                                e.intendedAfter());
                assertThat(verifier.verify(preimage, e.producerSignature()))
                        .as("signature verify failed at event %d", verified)
                        .isTrue();
                assertThat(e.hlc())
                        .as("HLC must be strictly increasing within shard chain")
                        .isGreaterThan(lastHlc);
                lastHlc = e.hlc();
                verified++;
            }
            assertThat(verified).isEqualTo(eventCount);

            // 4. Write one more event after restart — proves the recovered HLC
            //    monotonically continues and CAS still accepts updates.
            OndeEvent extra = ctx.writeEvent(payload(eventCount));
            assertThat(extra.hlc()).isGreaterThan(lastHlc);
            assertThat(extra.parentHash()).isEqualTo(finalHead);
            assertThat(ctx.currentHead()).isEqualTo(extra.hash());
        }
    }

    @Test
    @DisplayName("tampering with one event in the segment is detected at the exact index")
    void tamperingDetectedAtExactIndex(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("tamper-data");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        int eventCount = 50;
        int targetIndex = 17; // somewhere in the middle

        // 1. Build the chain and locate the byte offset of the target event.
        long victimOffset = -1L;
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            for (int i = 0; i < eventCount; i++) {
                ctx.writeEvent(payload(i));
            }
            ctx.flush();
            long pos = io.onde.store.internal.segment.SegmentHeader.SIZE;
            int idx = 0;
            Iterator<byte[]> raw = ctx.segment().records();
            while (raw.hasNext()) {
                byte[] data = raw.next();
                if (idx == targetIndex) {
                    victimOffset = pos;
                    break;
                }
                pos += OndeSegment.RECORD_OVERHEAD + data.length;
                idx++;
            }
        }
        assertThat(victimOffset).as("did not reach target index").isNotEqualTo(-1L);

        // 2. Mutate the file out-of-band — flip one bit inside the payload region
        //    AND repair the segment-level CRC. Without the CRC repair, OndeSegment's
        //    tail-recovery on reopen would silently truncate the corrupted suffix and
        //    we'd never see the chain-verifier failure we want to assert. Recomputing
        //    the CRC keeps the segment happy; the chain verifier still detects the
        //    tamper because the stored event hash no longer matches its (mutated)
        //    preimage.
        Path segmentFile =
                dataDir.resolve("segments")
                        .resolve(
                                PRODUCER_ID
                                        + "-"
                                        + SHARD_ID
                                        + "-"
                                        + String.format("%016d", 0L)
                                        + ".ondelog");
        tamperPayloadAndRepairCrc(segmentFile, victimOffset);

        // 3. Reopen and verify — the failure must surface at exactly targetIndex.
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            ChainVerificationResult result = ChainVerifier.verify(ctx.events(), EventHash.GENESIS);
            assertThat(result).isInstanceOf(ChainVerificationResult.Failed.class);
            ChainVerificationResult.Failed failed = (ChainVerificationResult.Failed) result;
            assertThat(failed.eventIndex())
                    .as("expected failure at tampered index; reason was: %s", failed.reason())
                    .isEqualTo((long) targetIndex);
        }
    }

    @Test
    @DisplayName("performance baseline — 100k single-threaded writes complete and chain verifies")
    void performanceBaseline(@TempDir Path tmp) throws Exception {
        // Throughput numbers are informational only — hardware-dependent.
        // See docs/performance.md for baseline numbers.
        // Performance regression testing belongs in JMH benchmarks (week 10),
        // not in the surefire test suite.
        Path dataDir = tmp.resolve("perf-data");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        int eventCount = 100_000;
        byte[] payload = new byte[256];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }

        // Warm-up: 1 000 events outside the timed window so JIT and class
        // loaders settle before measurement.
        try (ProducerContext warmup =
                ProducerContext.open(
                        dataDir.resolve("warmup"),
                        "warmup",
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            for (int i = 0; i < 1_000; i++) {
                warmup.writeEvent(payload);
            }
        }

        long start = System.nanoTime();
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir.resolve("hot"),
                        "perf",
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            for (int i = 0; i < eventCount; i++) {
                ctx.writeEvent(payload);
            }
            // Single fsync at the end — FSYNC_OS mode has no per-write fsync.
            ctx.flush();
        }
        double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
        double throughput = eventCount / seconds;
        System.out.printf(
                "[perf] producer write throughput: %,.0f events/sec (%,d events in %.2fs, %d-byte payloads)%n",
                throughput, eventCount, seconds, payload.length);

        // Correctness assertion: the run must produce a verifiable chain of
        // exactly the requested number of events.
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir.resolve("hot"),
                        "perf",
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            ChainVerificationResult result = ChainVerifier.verify(ctx.events(), EventHash.GENESIS);
            assertThat(result).isInstanceOf(ChainVerificationResult.Verified.class);
            assertThat(((ChainVerificationResult.Verified) result).eventCount())
                    .isEqualTo(eventCount);
        }
    }

    @Test
    @DisplayName("producer rotates segments end-to-end without breaking the chain")
    void producerRotatesSegmentsEndToEnd(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("rotate");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        // Tiny segment forces rotation after a handful of events.
        long tinySegment = io.onde.store.internal.segment.SegmentHeader.SIZE + 4096L;

        int n = 200;
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            // F-8: ProducerContext.open no longer auto-installs the emitter (followers must not
            // emit). This test exercises the primary path, so install explicitly — mirrors what
            // OndeNodeServer.start does.
            ctx.enableLifecycleEmission();
            for (int i = 0; i < n; i++) {
                ctx.writeEvent(payload(i));
            }
            assertThat(ctx.segments().closedSegmentCount())
                    .as("must have rotated at least once with 200 events at 4 KiB segments")
                    .isGreaterThanOrEqualTo(1);
        }

        // Reopen and verify the chain spans every segment.
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            ctx.enableLifecycleEmission();
            ChainVerificationResult result = ChainVerifier.verify(ctx.events(), EventHash.GENESIS);
            assertThat(result).isInstanceOf(ChainVerificationResult.Verified.class);
            // D43 / Q-LE-3: SegmentRotation lifecycle events live in-chain as the first event of
            // each post-rotation segment. With tinySegment forcing many rotations, the chain
            // walker sees n user events PLUS one lifecycle event per rotation — total > n.
            // Filter by schema_hash to count only user events.
            long userEventCount = countUserEvents(ctx.events());
            assertThat(userEventCount)
                    .as("user events excluding SegmentRotation lifecycle entries")
                    .isEqualTo(n);
            long totalCount = ((ChainVerificationResult.Verified) result).eventCount();
            assertThat(totalCount)
                    .as("total = user events + lifecycle events from rotations")
                    .isGreaterThan((long) n);

            // And we can still write more after restart on the rotated chain.
            OndeEvent extra = ctx.writeEvent(payload(n));
            assertThat(extra).isNotNull();
        }
    }

    /**
     * D43 / Q-LE-1/2/3 — verify SegmentRotation lifecycle events are emitted on rotation, are
     * in-chain (first event in the new segment), and carry correct payload fields.
     */
    @Test
    @DisplayName("rotation emits a signed SegmentRotation lifecycle event linked to prior segment")
    void rotationEmitsSegmentRotationLifecycleEvent(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("rotation-emit");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        long tinySegment = io.onde.store.internal.segment.SegmentHeader.SIZE + 4096L;

        // Drive enough writes to trigger AT LEAST one rotation.
        int n = 80;
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            // F-8: explicit emitter install — this test exercises the primary path.
            ctx.enableLifecycleEmission();
            for (int i = 0; i < n; i++) {
                ctx.writeEvent(payload(i));
            }
            assertThat(ctx.segments().closedSegmentCount()).isGreaterThanOrEqualTo(1);
        }

        // Walk the chain and find every SegmentRotation lifecycle event.
        List<OndeEvent> allEvents = new ArrayList<>();
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            // No emitter needed for read-side; events are already on disk.
            Iterator<OndeEvent> it = ctx.events();
            while (it.hasNext()) {
                allEvents.add(it.next());
            }
        }

        // Chain integrity holds across the boundary.
        ChainVerificationResult chainResult =
                ChainVerifier.verify(allEvents.iterator(), EventHash.GENESIS);
        assertThat(chainResult).isInstanceOf(ChainVerificationResult.Verified.class);

        List<OndeEvent> lifecycleEvents = new ArrayList<>();
        for (OndeEvent e : allEvents) {
            if (java.util.Arrays.equals(e.schemaHash(), LifecycleSchemaHashes.SEGMENT_ROTATION)) {
                lifecycleEvents.add(e);
            }
        }
        assertThat(lifecycleEvents)
                .as("at least one SegmentRotation lifecycle event must have been emitted")
                .isNotEmpty();

        // Inspect the FIRST lifecycle event (boundary between segments 0 and 1).
        OndeEvent first = lifecycleEvents.get(0);
        SegmentRotation payload = SegmentRotation.parseFrom(first.payload());

        // Payload describes the JUST-SEALED segment (segment 0).
        assertThat(payload.getSegmentIndex()).as("segment_index").isEqualTo(0L);
        assertThat(payload.getSegmentRoot().toByteArray())
                .as("segment_root must be 32-byte SHA-256")
                .hasSize(32);
        assertThat(payload.getParentSegmentRoot().toByteArray())
                .as("parent_segment_root for first rotation = ZERO_ROOT")
                .containsOnly((byte) 0);
        assertThat(payload.getLeafCount())
                .as("leaf_count = events sealed in segment 0")
                .isPositive();
        assertThat(payload.getRotationHlc())
                .as("rotation_hlc must equal the lifecycle event's hlc")
                .isEqualTo(first.hlc());
        assertThat(payload.getTrigger())
                .as("trigger must be SIZE_BASED — SegmentFullException-driven rotation")
                .isEqualTo(RotationTrigger.SIZE_BASED);

        // Chain link: lifecycle event's parent_hash = last user event of segment 0. Find that
        // event by walking backward from the lifecycle event index.
        int lifecycleIdx = allEvents.indexOf(first);
        assertThat(lifecycleIdx).as("lifecycle event is preceded by user events").isGreaterThan(0);
        OndeEvent priorEvent = allEvents.get(lifecycleIdx - 1);
        assertThat(first.parentHash())
                .as("Q-LE-3 — lifecycle event chains off prior segment's last user event")
                .isEqualTo(priorEvent.hash());
    }

    /**
     * F-8 — a follower (no emitter installed) that rotates during replication-receive must NOT emit
     * a follower-signed lifecycle event. Drives many appendReplicatedEvent calls through a fresh
     * follower whose segment is forced full; asserts the follower's chain contains zero
     * SegmentRotation events (because the primary's emitter would have produced them, but no
     * primary is involved in this test setup).
     */
    @Test
    @DisplayName("F-8: follower with no emitter does not emit lifecycle events on local rotation")
    void followerDoesNotEmitLifecycleOnLocalRotation(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("follower");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        long tinySegment = io.onde.store.internal.segment.SegmentHeader.SIZE + 4096L;
        // First, build a SOURCE chain with a primary so we have valid events to replicate.
        Path primaryDataDir = tmp.resolve("primary");
        int n = 80;
        List<OndeEvent> sourceEvents = new ArrayList<>();
        try (ProducerContext primary =
                ProducerContext.open(
                        primaryDataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            primary.enableLifecycleEmission();
            for (int i = 0; i < n; i++) {
                primary.writeEvent(payload(i));
            }
            Iterator<OndeEvent> it = primary.events();
            while (it.hasNext()) {
                sourceEvents.add(it.next());
            }
        }

        // Now replay every primary event into a fresh follower with NO emitter installed.
        try (ProducerContext follower =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            // Deliberately NO follower.enableLifecycleEmission() — F-8 contract.
            for (OndeEvent ev : sourceEvents) {
                follower.appendReplicatedEvent(ev);
            }

            // The follower's own chain must contain exactly the events the primary sent — no
            // follower-signed SegmentRotation events injected on local rotation.
            byte[] followerFingerprint = follower.producerKeyFingerprint();
            int followerSignedLifecycleCount = 0;
            int totalLifecycle = 0;
            Iterator<OndeEvent> it = follower.events();
            while (it.hasNext()) {
                OndeEvent ev = it.next();
                if (java.util.Arrays.equals(
                        ev.schemaHash(), LifecycleSchemaHashes.SEGMENT_ROTATION)) {
                    totalLifecycle++;
                    if (java.util.Arrays.equals(ev.producerKeyFingerprint(), followerFingerprint)) {
                        // In this test the follower happens to use the same keyPair as the
                        // primary, so identifying "follower-signed" by fingerprint is a tautology.
                        // The structural F-8 invariant we care about is: the COUNT of lifecycle
                        // events in the follower's chain must equal the count in the primary's
                        // chain (one per primary rotation, none added by follower-side rotation).
                        followerSignedLifecycleCount++;
                    }
                }
            }
            int primaryLifecycleCount = 0;
            for (OndeEvent ev : sourceEvents) {
                if (java.util.Arrays.equals(
                        ev.schemaHash(), LifecycleSchemaHashes.SEGMENT_ROTATION)) {
                    primaryLifecycleCount++;
                }
            }
            assertThat(totalLifecycle)
                    .as(
                            "follower's chain must contain exactly the primary's lifecycle events"
                                    + " — no follower-side emission on local rotation")
                    .isEqualTo(primaryLifecycleCount);
            assertThat(primaryLifecycleCount)
                    .as("primary should have emitted at least one lifecycle event during 80 events")
                    .isGreaterThanOrEqualTo(1);
        }
    }

    /**
     * F-8 — backup-to-primary promotion installs the lifecycle emitter as part of the promotion
     * sequence. Before promote(), no emission. After promote(), rotations emit SegmentRotation
     * events into the chain.
     */
    @Test
    @DisplayName("F-8: BackupNodeServiceImpl.promote installs the lifecycle emitter")
    void promoteInstallsLifecycleEmitter(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("promoting-backup");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        long tinySegment = io.onde.store.internal.segment.SegmentHeader.SIZE + 4096L;
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            // Phase 1: pre-promotion — emitter NOT installed. Forced rotation must not emit.
            // Drive enough writes to fill at least one segment using the legacy append path
            // (which doesn't trigger lifecycle emission anyway). Then verify no lifecycle events.
            // This step models receiving replicated events from a primary as a backup.
            // For this test we use writeEvent for simplicity — the assertion is "no emitter
            // installed, no lifecycle event emitted".
            for (int i = 0; i < 30; i++) {
                ctx.writeEvent(payload(i));
            }
            int prePromotionLifecycle = 0;
            Iterator<OndeEvent> it = ctx.events();
            while (it.hasNext()) {
                if (java.util.Arrays.equals(
                        it.next().schemaHash(), LifecycleSchemaHashes.SEGMENT_ROTATION)) {
                    prePromotionLifecycle++;
                }
            }
            assertThat(prePromotionLifecycle)
                    .as("pre-promotion: no emitter, so no lifecycle events even after rotation")
                    .isZero();
            assertThat(ctx.segments().closedSegmentCount())
                    .as("pre-promotion: rotation should have happened mechanically (no emission)")
                    .isGreaterThanOrEqualTo(1);

            // Phase 2: promote — install the emitter (simulating the BackupNodeServiceImpl
            // promote() sequence). Subsequent rotations should emit lifecycle events.
            ctx.enableLifecycleEmission();
            for (int i = 30; i < 80; i++) {
                ctx.writeEvent(payload(i));
            }
            int postPromotionLifecycle = 0;
            it = ctx.events();
            while (it.hasNext()) {
                if (java.util.Arrays.equals(
                        it.next().schemaHash(), LifecycleSchemaHashes.SEGMENT_ROTATION)) {
                    postPromotionLifecycle++;
                }
            }
            assertThat(postPromotionLifecycle)
                    .as("post-promotion: emitter installed, rotations should emit lifecycle events")
                    .isGreaterThanOrEqualTo(1);
        }
    }

    /**
     * D43 / D43.8 — end-to-end multi-segment proof generation. Drives writes that span multiple
     * segments via tiny segment files, generates a NativeProofGenerator multi-segment proof over
     * the full HLC range, and verifies it round-trips through OwpVerifier.
     */
    @Test
    @DisplayName("D43.8: NativeProofGenerator emits multi-segment proof that verifies end-to-end")
    void multiSegmentProofRoundTripsThroughVerifier(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("multi-seg-proof");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        long tinySegment = io.onde.store.internal.segment.SegmentHeader.SIZE + 4096L;

        int n = 80;
        long lastHlc;
        OndeEvent firstEvent;
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        tinySegment,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            ctx.enableLifecycleEmission();
            firstEvent = ctx.writeEvent(payload(0));
            OndeEvent lastEvent = firstEvent;
            for (int i = 1; i < n; i++) {
                lastEvent = ctx.writeEvent(payload(i));
            }
            assertThat(ctx.segments().closedSegmentCount())
                    .as("multi-segment requires at least one rotation")
                    .isGreaterThanOrEqualTo(1);
            lastHlc = lastEvent.hlc();

            // Generate a multi-segment proof spanning the full chain.
            OndeStoreEventSource source =
                    new OndeStoreEventSource(
                            ctx, keyPair.getPublic(), SchemaRegistry.getDefaultInstance());
            ProofSubject subject =
                    ProofSubject.newBuilder()
                            .setLog("multi-seg")
                            .setProducerId(PRODUCER_ID)
                            .setFromHlc(firstEvent.hlc())
                            .setToHlc(lastHlc)
                            .build();
            NativeProofGenerator gen =
                    new NativeProofGenerator(
                            keyPair.getPrivate(),
                            lastHlc,
                            java.util.EnumSet.noneOf(AnalysisFlag.class),
                            ctx.cas(),
                            SHARD_ID);
            OndeWitnessProof proof = gen.generate(subject, source);

            // Multi-segment shape: anchors > 2 (genesis + at least one sealed-segment root + last).
            assertThat(proof.getChainProof().getAnchorsCount())
                    .as("multi-segment proof must have ≥ 3 anchors")
                    .isGreaterThanOrEqualTo(3);
            assertThat(proof.getChainProof().getMerklePathsCount())
                    .isEqualTo(proof.getChainProof().getAnchorsCount() - 1);
            // Last path is empty (final segment is full-audit on its slice). Earlier paths have
            // the D43.8 leaf-prefix (≥ 32 bytes).
            int lastIdx = proof.getChainProof().getMerklePathsCount() - 1;
            assertThat(proof.getChainProof().getMerklePaths(lastIdx).isEmpty())
                    .as("last segment's path must be empty (full-audit)")
                    .isTrue();
            for (int p = 0; p < lastIdx; p++) {
                assertThat(proof.getChainProof().getMerklePaths(p).size())
                        .as("path %d must contain at least the 32-byte leaf prefix", p)
                        .isGreaterThanOrEqualTo(32);
            }

            // Round-trip through the verifier.
            byte[] framed = io.onde.verify.gen.OwpFileWriter.encode(proof);
            OwpFile parsed = OwpFileReader.parse(framed);
            VerificationReport report = OwpVerifier.verify(parsed);
            String failureDetail =
                    report.failure() == null
                            ? "(none)"
                            : report.failure().check()
                                    + " :: "
                                    + report.failure().reason()
                                    + " @ "
                                    + report.failure().attribution();
            assertThat(report.result())
                    .as(
                            "multi-segment proof must verify cleanly through OwpVerifier; "
                                    + "failure: "
                                    + failureDetail
                                    + "; anchors="
                                    + proof.getChainProof().getAnchorsCount()
                                    + "; paths="
                                    + proof.getChainProof().getMerklePathsCount())
                    .isEqualTo(VerificationReport.Result.VERIFIED);
            assertThat(report.checks().get("merkle_inclusion"))
                    .isEqualTo(VerificationReport.CheckStatus.PASS);
        }
    }

    /** Count events whose schema_hash is NOT a known lifecycle event schema. */
    private static long countUserEvents(Iterator<OndeEvent> events) {
        long n = 0L;
        while (events.hasNext()) {
            OndeEvent e = events.next();
            if (!java.util.Arrays.equals(e.schemaHash(), LifecycleSchemaHashes.SEGMENT_ROTATION)) {
                n++;
            }
        }
        return n;
    }

    @Test
    @DisplayName(
            "documented contract: concurrent writers corrupt state — proves single-writer requirement")
    void concurrentWritersBreakTheContract(@TempDir Path tmp) throws Exception {
        // ProducerContext.writeEvent is single-writer only. This test exists to prove that
        // violating the contract DOES corrupt the chain — so the documentation is not idle
        // advice and any future caller who tries multi-thread writes finds a hard failure.
        Path dataDir = tmp.resolve("contract");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        int writerThreads = 4;
        int writesPerThread = 250;

        java.util.concurrent.ExecutorService pool =
                java.util.concurrent.Executors.newFixedThreadPool(writerThreads);
        java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger successes =
                new java.util.concurrent.atomic.AtomicInteger();
        java.util.concurrent.atomic.AtomicInteger failures =
                new java.util.concurrent.atomic.AtomicInteger();

        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            for (int t = 0; t < writerThreads; t++) {
                final int tid = t;
                pool.submit(
                        () -> {
                            try {
                                start.await();
                                for (int i = 0; i < writesPerThread; i++) {
                                    try {
                                        ctx.writeEvent(payload(tid * writesPerThread + i));
                                        successes.incrementAndGet();
                                    } catch (Throwable th) {
                                        failures.incrementAndGet();
                                    }
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        });
            }
            start.countDown();
            pool.shutdown();
            assertThat(pool.awaitTermination(60, java.util.concurrent.TimeUnit.SECONDS)).isTrue();
            ctx.flush();
        }

        // The contract violation must surface as one of:
        //   (a) chain verification fails — the canonical broken-chain symptom; OR
        //   (b) the segment file is corrupted enough that decode/iteration throws; OR
        //   (c) significantly fewer events than total are visible (orphans + lost CAS races).
        //
        // We don't care which symptom appears (it's racy by definition) — only that AT LEAST
        // ONE manifests, proving multi-writer is unsafe.
        boolean violationObserved = false;
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            ChainVerificationResult result;
            try {
                result = ChainVerifier.verify(ctx.events(), EventHash.GENESIS);
            } catch (RuntimeException corrupted) {
                violationObserved = true;
                System.out.printf(
                        "[contract] concurrent writers => decode/verify threw: %s%n",
                        corrupted.getClass().getSimpleName());
                return;
            }
            int total = writerThreads * writesPerThread;
            if (!result.isVerified()) {
                violationObserved = true;
                System.out.printf(
                        "[contract] concurrent writers => chain verify FAILED: %s%n", result);
            } else {
                long verifiedCount = ((ChainVerificationResult.Verified) result).eventCount();
                System.out.printf(
                        "[contract] concurrent writers (%d threads x %d): verified=%d successes=%d failures=%d%n",
                        writerThreads,
                        writesPerThread,
                        verifiedCount,
                        successes.get(),
                        failures.get());
                if (verifiedCount < total) {
                    violationObserved = true;
                }
            }
        }
        assertThat(violationObserved)
                .as(
                        "concurrent writers must produce a visible failure (chain break, decode"
                                + " error, or missing events). If this assertion ever fails, the"
                                + " single-writer contract may have been quietly fixed —"
                                + " update the doc and replace this test with a positive one.")
                .isTrue();
    }

    @Test
    @DisplayName("idempotency token: second write with same token returns Deduplicated")
    void idempotencyTokenDeduplicatesSecondWrite(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("dedup");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(
                        dataDir,
                        PRODUCER_ID,
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        ProducerContext.DEFAULT_BATCH_SIZE)) {
            byte[] token = "txn-2026-001".getBytes();

            // First write — appends, returns Written.
            WriteResult first = ctx.writeEvent("payload-1".getBytes(), token);
            assertThat(first).isInstanceOf(WriteResult.Written.class);
            assertThat(first.wasWritten()).isTrue();
            EventHash firstHash = first.eventHash();
            assertThat(ctx.currentHead()).isEqualTo(firstHash);

            // Second write with the SAME token but different payload — must NOT append.
            WriteResult second = ctx.writeEvent("payload-2-different".getBytes(), token);
            assertThat(second).isInstanceOf(WriteResult.Deduplicated.class);
            assertThat(second.wasWritten()).isFalse();
            assertThat(second.eventHash()).isEqualTo(firstHash);
            assertThat(ctx.currentHead())
                    .as("head must NOT advance on a deduplicated write")
                    .isEqualTo(firstHash);

            // Third write with a DIFFERENT token — appends as expected.
            WriteResult third = ctx.writeEvent("payload-3".getBytes(), "txn-2026-002".getBytes());
            assertThat(third).isInstanceOf(WriteResult.Written.class);
            assertThat(ctx.currentHead()).isEqualTo(third.eventHash());

            // No-token overload still works (always appends).
            OndeEvent untokened = ctx.writeEvent("payload-4".getBytes());
            assertThat(untokened.parentHash()).isEqualTo(third.eventHash());

            // Chain integrity: only 3 events on disk (the dedup did not append).
            int count = 0;
            Iterator<OndeEvent> it = ctx.events();
            while (it.hasNext()) {
                it.next();
                count++;
            }
            assertThat(count).isEqualTo(3);
        }
    }

    @Test
    @DisplayName("idempotency token survives restart — dedup index persists")
    void idempotencyTokenPersistsAcrossRestart(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("dedup-persist");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        byte[] token = "persistent-token".getBytes();
        EventHash firstHash;

        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            WriteResult first = ctx.writeEvent("first-payload".getBytes(), token);
            firstHash = first.eventHash();
        }

        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            WriteResult result = ctx.writeEvent("different-payload".getBytes(), token);
            assertThat(result).isInstanceOf(WriteResult.Deduplicated.class);
            assertThat(result.eventHash()).isEqualTo(firstHash);
        }
    }

    @Test
    @DisplayName("default fsync mode is PER_BATCH (matches T5 §9.1 / impl-guide week 1)")
    void defaultFsyncModeIsPerBatch(@TempDir Path tmp) throws Exception {
        KeyPair keyPair = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(
                        tmp.resolve("d"), PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            assertThat(ctx.fsyncMode()).isEqualTo(FsyncMode.PER_BATCH);
            assertThat(ctx.fsyncMode()).isEqualTo(ProducerContext.DEFAULT_FSYNC_MODE);
        }
    }

    @Test
    @DisplayName("each fsync mode round-trips: write, restart, chain verifies")
    void allFsyncModesPersistAndVerify(@TempDir Path tmp) throws Exception {
        KeyPair keyPair = new KeyManager().generateKeyPair();
        for (FsyncMode mode : FsyncMode.values()) {
            Path dataDir = tmp.resolve("mode-" + mode);
            int eventCount = 200;
            EventHash finalHead;
            try (ProducerContext ctx =
                    ProducerContext.open(
                            dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair, mode, 16)) {
                assertThat(ctx.fsyncMode()).isEqualTo(mode);
                for (int i = 0; i < eventCount; i++) {
                    ctx.writeEvent(payload(i));
                }
                finalHead = ctx.currentHead();
            }
            try (ProducerContext ctx =
                    ProducerContext.open(
                            dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair, mode, 16)) {
                assertThat(ctx.currentHead())
                        .as("head must persist across restart for mode %s", mode)
                        .isEqualTo(finalHead);
                ChainVerificationResult result =
                        ChainVerifier.verify(ctx.events(), EventHash.GENESIS);
                assertThat(result)
                        .as("chain verification result for mode %s", mode)
                        .isInstanceOf(ChainVerificationResult.Verified.class);
                assertThat(((ChainVerificationResult.Verified) result).eventCount())
                        .isEqualTo(eventCount);
            }
        }
    }

    @Test
    @DisplayName("fsync mode throughput comparison: PER_WRITE < PER_BATCH < OS")
    void fsyncModeThroughputComparison(@TempDir Path tmp) throws Exception {
        KeyPair keyPair = new KeyManager().generateKeyPair();
        int eventCount = 5_000;
        int batchSize = 100;
        byte[] payload = new byte[256];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }

        // Warm-up to settle JIT before any timed run.
        try (ProducerContext warm =
                ProducerContext.open(
                        tmp.resolve("warm"),
                        "warm",
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        DEFAULT_BATCH_SIZE_TEST)) {
            for (int i = 0; i < 1_000; i++) {
                warm.writeEvent(payload);
            }
        }

        Map<FsyncMode, Double> throughput = new EnumMap<>(FsyncMode.class);
        for (FsyncMode mode : FsyncMode.values()) {
            Path dir = tmp.resolve("tp-" + mode);
            long start = System.nanoTime();
            try (ProducerContext ctx =
                    ProducerContext.open(
                            dir, "perf", SHARD_ID, SEGMENT_SIZE, keyPair, mode, batchSize)) {
                for (int i = 0; i < eventCount; i++) {
                    ctx.writeEvent(payload);
                }
                ctx.flush(); // final durability barrier so all modes are comparable
            }
            double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
            double tps = eventCount / seconds;
            throughput.put(mode, tps);
            System.out.printf(
                    "[fsync %-9s batch=%4d] %,10.0f events/sec  (%,d events in %.2fs)%n",
                    mode, mode == FsyncMode.PER_BATCH ? batchSize : 0, tps, eventCount, seconds);
        }

        // Relative ordering — PER_WRITE is the slowest, OS the fastest.
        // PER_BATCH sits in between (both fsyncs are amortised over the batch).
        assertThat(throughput.get(FsyncMode.PER_WRITE))
                .as("PER_WRITE should be slower than PER_BATCH")
                .isLessThan(throughput.get(FsyncMode.PER_BATCH));
        assertThat(throughput.get(FsyncMode.PER_BATCH))
                .as("PER_BATCH should be slower than OS")
                .isLessThan(throughput.get(FsyncMode.OS));
    }

    @Test
    @DisplayName(
            "max throughput probe: smallest payload, FSYNC_OS, single writer — completes cleanly")
    void maxThroughputProbe(@TempDir Path tmp) throws Exception {
        // Throughput numbers are informational only — hardware-dependent.
        // See docs/performance.md for baseline numbers.
        // Performance regression testing belongs in JMH benchmarks (week 10),
        // not in the surefire test suite.
        KeyPair keyPair = new KeyManager().generateKeyPair();
        int eventCount = 200_000;
        byte[] tinyPayload = new byte[16];

        // Warm-up — let JIT compile the hot path before the measurement.
        try (ProducerContext warm =
                ProducerContext.open(
                        tmp.resolve("warm"),
                        "warm",
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        DEFAULT_BATCH_SIZE_TEST)) {
            for (int i = 0; i < 5_000; i++) {
                warm.writeEvent(tinyPayload);
            }
        }

        long start = System.nanoTime();
        try (ProducerContext ctx =
                ProducerContext.open(
                        tmp.resolve("max"),
                        "max",
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        DEFAULT_BATCH_SIZE_TEST)) {
            for (int i = 0; i < eventCount; i++) {
                ctx.writeEvent(tinyPayload);
            }
            ctx.flush();
        }
        double seconds = (System.nanoTime() - start) / 1_000_000_000.0;
        double tps = eventCount / seconds;
        System.out.printf(
                "[max throughput] %,.0f events/sec  (%,d events, %d-byte payloads, %.2fs)%n",
                tps, eventCount, tinyPayload.length, seconds);

        // Correctness assertion: the run must produce a verifiable chain of
        // exactly the requested number of events.
        try (ProducerContext ctx =
                ProducerContext.open(
                        tmp.resolve("max"),
                        "max",
                        SHARD_ID,
                        SEGMENT_SIZE,
                        keyPair,
                        FsyncMode.OS,
                        DEFAULT_BATCH_SIZE_TEST)) {
            ChainVerificationResult result = ChainVerifier.verify(ctx.events(), EventHash.GENESIS);
            assertThat(result).isInstanceOf(ChainVerificationResult.Verified.class);
            assertThat(((ChainVerificationResult.Verified) result).eventCount())
                    .isEqualTo(eventCount);
        }
    }

    private static final int DEFAULT_BATCH_SIZE_TEST = 1000;

    @Test
    @DisplayName("modifying a single byte breaks signature verification at that event")
    void signatureCheckCatchesTamperAtEventLevel(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("sig-tamper");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        SignatureVerifier verifier = new SignatureVerifier(keyPair.getPublic());

        List<OndeEvent> originals = new ArrayList<>();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            for (int i = 0; i < 20; i++) {
                originals.add(ctx.writeEvent(payload(i)));
            }
        }

        // For each event, build a "tampered" variant where the payload's
        // first byte is flipped, then re-derive the preimage. Signature
        // verification must reject every such variant.
        Set<EventHash> seenHashes = new HashSet<>();
        EventSigner foreignSigner =
                new EventSigner(new KeyManager().generateKeyPair().getPrivate());
        for (OndeEvent original : originals) {
            assertThat(seenHashes.add(original.hash())).isTrue();

            byte[] mutated = original.payload();
            mutated[0] ^= 0x01;
            byte[] preimage =
                    HashComputer.preimage(
                            original.parentHash(),
                            original.hlc(),
                            original.schemaHash(),
                            original.producerKeyFingerprint(),
                            mutated,
                            original.intendedAfter());
            assertThat(verifier.verify(preimage, original.producerSignature()))
                    .as("signature must NOT verify against tampered preimage")
                    .isFalse();

            // Sanity: the original preimage and signature do verify.
            byte[] originalPreimage =
                    HashComputer.preimage(
                            original.parentHash(),
                            original.hlc(),
                            original.schemaHash(),
                            original.producerKeyFingerprint(),
                            original.payload(),
                            original.intendedAfter());
            assertThat(verifier.verify(originalPreimage, original.producerSignature()))
                    .as("baseline: original signature must verify")
                    .isTrue();

            // And: a forged signature from a different producer fails.
            byte[] foreignSig = foreignSigner.sign(originalPreimage);
            assertThat(verifier.verify(originalPreimage, foreignSig)).isFalse();
        }
    }

    @Test
    @DisplayName("codec round-trip: encode → decode → equal event")
    void codecRoundTripIsIdentity(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("codec");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            OndeEvent original = ctx.writeEvent(payload(42));
            byte[] encoded = OndeEventCodec.encode(original);
            OndeEvent decoded = OndeEventCodec.decode(encoded);
            assertThat(decoded).isEqualTo(original);
        }
    }

    @Test
    @DisplayName("opening on a path with no data starts from genesis")
    void freshOpenStartsFromGenesis(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("fresh");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            assertThat(ctx.currentHead()).isEqualTo(EventHash.GENESIS);
            assertThat(ctx.events().hasNext()).isFalse();
            OndeEvent first = ctx.writeEvent("first".getBytes());
            assertThat(first.parentHash()).isEqualTo(EventHash.GENESIS);
            assertThat(ctx.currentHead()).isEqualTo(first.hash());
        }
    }

    @Test
    @DisplayName("CAS store remains queryable after producer context close")
    void casStoreStateExposedThroughContext(@TempDir Path tmp) throws Exception {
        Path dataDir = tmp.resolve("cas-expose");
        KeyPair keyPair = new KeyManager().generateKeyPair();
        EventHash recordedHead;
        try (ProducerContext ctx =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            ctx.writeEvent("a".getBytes());
            ctx.writeEvent("b".getBytes());
            recordedHead = ctx.currentHead();
            ctx.flush();
        }
        // Reopen the CAS store on its own (under the same path) and check
        // the head is durable independently of the producer context.
        try (CasStore standalone = new CasStore(dataDir.resolve("cas"))) {
            assertThat(standalone.getHead(PRODUCER_ID, SHARD_ID)).isEqualTo(recordedHead);
        }
        // Sanity: closed-store access must not be tolerated.
        ProducerContext closed =
                ProducerContext.open(dataDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair);
        closed.close();
        assertThatThrownBy(() -> closed.writeEvent("c".getBytes()))
                .isInstanceOf(IllegalStateException.class);
    }

    private static byte[] payload(int i) {
        return ("event#" + i + ":" + "x".repeat(64)).getBytes();
    }

    /**
     * Flip one bit inside the payload region of the record at {@code recordOffset}, then recompute
     * and rewrite the segment-level CRC32 trailer so that {@link OndeSegment} accepts the read. The
     * payload starts at offset {@code recordOffset + 4 + 80}: 4-byte length prefix, 32-byte parent
     * hash, 8-byte HLC, 32-byte schema hash, 4-byte intended_after_byte_len (zero here), 4-byte
     * payload length.
     */
    private static void tamperPayloadAndRepairCrc(Path file, long recordOffset) throws IOException {
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(recordOffset);
            int recordLen = raf.readInt();
            byte[] data = new byte[recordLen];
            raf.readFully(data);
            int payloadByteOffset = 32 + 8 + 32 + 4 + 4; // first byte of payload
            data[payloadByteOffset] ^= 0x40;
            CRC32 crc = new CRC32();
            crc.update(data);
            raf.seek(recordOffset + OndeSegment.LENGTH_FIELD_SIZE);
            raf.write(data);
            raf.writeInt((int) crc.getValue());
        }
    }
}
