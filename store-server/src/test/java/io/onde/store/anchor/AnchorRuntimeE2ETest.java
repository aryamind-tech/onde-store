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
package io.onde.store.anchor;

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.ExternalTimeAnchorCodec;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.ExternalTimeAnchor;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.crypto.KeyManager;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * LAUNCH.05.02 scenario 02 — Store-side external time anchoring end-to-end.
 *
 * <p>The original LAUNCH.05 scenario 02 was wrong-shaped: it asked for Witness-side time anchors,
 * which F-19 (09.07.6) deliberately removed because the Witness {@code .owp} format has no per-leaf
 * {@code schema_hash} to make anchor leaves discoverable. Per D50.7-D50.12 (09.07.1.2), time
 * anchors are emitted Store-side via {@link DefaultStoreAnchorEmitter} on each producer's chain.
 * This test exercises that path end-to-end:
 *
 * <ol>
 *   <li>Boot {@link OndeNodeServer} with {@link MockTsaServer} as a 127.0.0.1 BC-TSP HTTP endpoint
 *       (no real network call) and a short {@link StoreTimeAnchoringConfig#cadence()} of 3s so
 *       multiple ticks fire inside the test's wall-clock window.
 *   <li>Drive ~30 producer writes interleaved with the scheduler's wall-clock cadence so anchors
 *       land on the chain alongside live data events.
 *   <li>After ~11s wall-clock, close the server and walk the producer chain end-to-end via {@link
 *       OndeNodeServer#producer()}{@code .events()}. Assert:
 *       <ul>
 *         <li>chain integrity across the full mixed stream of data + anchor events (every {@code
 *             parentHash} linkage holds);
 *         <li>at least 3 anchor leaves observed (cadence × wall-clock arithmetic);
 *         <li>each anchor decodes cleanly via {@link ExternalTimeAnchorCodec} with {@code
 *             tsaIdentity == "MockTSA"} and a non-empty RFC 3161 token;
 *         <li>the scheduler's {@code anchorsEmitted()} counter matches the chain-side count;
 *         <li>{@link MockTsaServer#requestCount()} matches the anchor count (every emission was
 *             driven by a real HTTP TSP request, not a cached token).
 *       </ul>
 * </ol>
 *
 * <p>Differs from the existing {@link ServerAnchorIntegrationTest} (which drives a single {@code
 * scheduler.tick()} synchronously) in that the scheduler's wall-clock periodic firing IS the path
 * being validated. That is the LAUNCH.05.02 acceptance bar — anchor cadence in pipeline shape, not
 * anchor-emit in unit shape.
 *
 * <p>Wall-clock duration ~13s. Acceptable for a Stage C gate; do not move to the per-commit CI
 * surface without further consideration.
 */
class AnchorRuntimeE2ETest {

    /** Short cadence so 3+ ticks fire inside the test's wait window. */
    private static final Duration TEST_CADENCE = Duration.ofSeconds(3);

    /**
     * Wait window. {@code scheduleAtFixedRate(task, cadence, cadence, ...)} fires first at
     * t=cadence. At 3s cadence, t=3s/6s/9s/12s … An 11s wait sees 3 ticks (t=3, 6, 9) reliably; a
     * scheduler that's slightly fast may also fit a 4th tick. Both are acceptable.
     */
    private static final Duration WAIT_DURATION = Duration.ofSeconds(11);

    /** Number of data events written interleaved with the scheduler's wall-clock cadence. */
    private static final int DATA_EVENTS_DURING_WAIT = 20;

    private static final int INITIAL_DATA_EVENTS = 10;
    private static final int MIN_EXPECTED_ANCHORS = 3;

    /**
     * Upper bound — if the scheduler is faster than fixed-rate jitter expects we could see 4. The
     * cap protects against runaway cadence (a bug we'd want surfaced, not silenced).
     */
    private static final int MAX_EXPECTED_ANCHORS = 5;

    @Test
    @DisplayName(
            "anchor-scheduler-at-wall-clock-cadence — 3s cadence + 11s wait yields 3+ anchors on chain with full integrity")
    void anchorSchedulerAtWallClockCadence(@TempDir Path tmp) throws Exception {
        try (MockTsaServer mock = MockTsaServer.start()) {
            KeyPair kp = new KeyManager().generateKeyPair();
            OndeNodeServerConfig config =
                    OndeNodeServerConfig.builder()
                            .port(0)
                            .dataDir(tmp.resolve("node"))
                            .nodeId("e2e-02-anchor")
                            .producerId("e2e-02-anchor-producer")
                            .shardId(0)
                            .keyPair(kp)
                            .tlsEnabled(false)
                            .timeAnchoring(
                                    new StoreTimeAnchoringConfig(
                                            true,
                                            List.of(
                                                    new StoreTimeAnchoringConfig.TsaEndpoint(
                                                            mock.url(), "MockTSA")),
                                            TEST_CADENCE,
                                            1))
                            .build();

            try (OndeNodeServer server =
                    OndeNodeServer.startWithTsaClient(config, new HttpStoreTsaClient())) {

                // ----------------------------------------------------------------
                // 1) Seed the chain so its head is non-null before the first tick.
                // ----------------------------------------------------------------
                for (int i = 0; i < INITIAL_DATA_EVENTS; i++) {
                    server.producer().writeEvent(("seed-" + i).getBytes());
                }

                // ----------------------------------------------------------------
                // 2) Let the scheduler tick at wall-clock cadence while live data
                //    keeps landing on the chain. Sleep in slices so anchors and
                //    data events interleave realistically.
                // ----------------------------------------------------------------
                long start = System.nanoTime();
                long deadline = start + WAIT_DURATION.toNanos();
                int written = 0;
                long sliceMs = WAIT_DURATION.toMillis() / DATA_EVENTS_DURING_WAIT;
                while (System.nanoTime() < deadline) {
                    Thread.sleep(sliceMs);
                    server.producer().writeEvent(("during-" + written).getBytes());
                    written++;
                }

                // ----------------------------------------------------------------
                // 3) Scheduler-side bookkeeping snapshot before walking the chain.
                // ----------------------------------------------------------------
                StoreTimeAnchorScheduler scheduler = server.timeAnchorScheduler();
                assertThat(scheduler).as("scheduler must be wired when enabled").isNotNull();

                int ticksObserved = scheduler.ticksFired();
                int anchorsEmittedCounter = scheduler.anchorsEmitted();
                int mockTspRequests = mock.requestCount();

                assertThat(ticksObserved)
                        .as(
                                "scheduler must have fired at least %d ticks in %s",
                                MIN_EXPECTED_ANCHORS, WAIT_DURATION)
                        .isBetween(MIN_EXPECTED_ANCHORS, MAX_EXPECTED_ANCHORS);
                assertThat(anchorsEmittedCounter)
                        .as(
                                "anchorsEmitted should match ticksObserved (every tick should produce one anchor)")
                        .isEqualTo(ticksObserved);
                assertThat(mockTspRequests)
                        .as("MockTsaServer should have served one TSP request per anchor emit")
                        .isEqualTo(anchorsEmittedCounter);

                // ----------------------------------------------------------------
                // 4) Walk the chain end-to-end. Validate integrity (parentHash
                //    linkage), count data + anchor leaves, decode each anchor
                //    payload to confirm it parses through ExternalTimeAnchorCodec
                //    with the MockTSA identity.
                // ----------------------------------------------------------------
                int dataCount = 0;
                int anchorCount = 0;
                EventHash expectedParent = EventHash.GENESIS;

                Iterator<OndeEvent> events = server.producer().events();
                while (events.hasNext()) {
                    OndeEvent event = events.next();

                    assertThat(event.parentHash())
                            .as("chain integrity: parentHash linkage at hash %s", event.hash())
                            .isEqualTo(expectedParent);
                    expectedParent = event.hash();

                    if (Arrays.equals(
                            event.schemaHash(), LifecycleSchemaHashes.EXTERNAL_TIME_ANCHOR)) {
                        anchorCount++;
                        ExternalTimeAnchor decoded =
                                ExternalTimeAnchorCodec.tryDecode(event.payload())
                                        .orElseThrow(
                                                () ->
                                                        new AssertionError(
                                                                "anchor payload at hash "
                                                                        + event.hash()
                                                                        + " failed to decode via"
                                                                        + " ExternalTimeAnchorCodec"));
                        assertThat(decoded.getTsaIdentity()).isEqualTo("MockTSA");
                        assertThat(decoded.getRfc3161Token().toByteArray())
                                .as("anchor at %s carried an empty RFC 3161 token", event.hash())
                                .isNotEmpty();
                        assertThat(decoded.getAnchoredChainHash().toByteArray()).hasSize(32);
                        assertThat(decoded.getAnchoredHlc()).isPositive();
                    } else {
                        dataCount++;
                    }
                }

                assertThat(anchorCount)
                        .as("chain-side anchor count must equal scheduler-side counter")
                        .isEqualTo(anchorsEmittedCounter);
                assertThat(dataCount)
                        .as(
                                "expected ≥ %d data events (initial seed + writes during wait)",
                                INITIAL_DATA_EVENTS + DATA_EVENTS_DURING_WAIT)
                        .isGreaterThanOrEqualTo(INITIAL_DATA_EVENTS + DATA_EVENTS_DURING_WAIT);
            }
        }
    }
}
