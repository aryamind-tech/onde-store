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

import io.onde.store.anchor.StoreTimeAnchoringConfig.TsaEndpoint;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link StoreTimeAnchorScheduler}. Per the prompt 09.14 pragmatic guidance, tests
 * call {@code tick()} directly rather than spinning up the {@code ScheduledExecutorService}.
 *
 * <p>The Store scheduler differs from the Witness scheduler in that it walks a list of producer ids
 * per tick (Witness has exactly one producer per process); the test matrix covers multi-producer
 * fanout, restart-resume (anchors after restart land on the new chain head), and TSA failure
 * resilience.
 */
class StoreTimeAnchorSchedulerTest {

    @Test
    void multiProducerTickEmitsOnePerProducer() {
        FixedHeads heads =
                new FixedHeads(
                        Map.of(
                                "payments", repeated((byte) 0x11),
                                "orders", repeated((byte) 0x22)),
                        Map.of("payments", 100L, "orders", 200L));
        StubTsaClient tsa =
                new StubTsaClient(new byte[] {0x30, 0x05, 0x01, 0x02, 0x03, 0x04, 0x05});
        StubEmitter emitter = new StubEmitter();
        StoreTimeAnchoringConfig cfg =
                new StoreTimeAnchoringConfig(
                        true, List.of(new TsaEndpoint("http://x", "X")), Duration.ofHours(1), 1);
        StoreTimeAnchorScheduler s = new StoreTimeAnchorScheduler(cfg, heads, tsa, emitter);
        s.tick();
        assertThat(emitter.events).hasSize(2);
        assertThat(emitter.events.stream().map(e -> e.producerId).toList())
                .containsExactlyInAnyOrder("payments", "orders");
    }

    @Test
    void producerWithoutHeadIsSkipped() {
        Map<String, byte[]> headMap = new HashMap<>();
        headMap.put("payments", repeated((byte) 0x11));
        headMap.put("emptyProducer", null);
        FixedHeads heads = new FixedHeads(headMap, Map.of("payments", 100L, "emptyProducer", 0L));
        StoreTimeAnchoringConfig cfg =
                new StoreTimeAnchoringConfig(
                        true, List.of(new TsaEndpoint("http://x", "X")), Duration.ofHours(1), 1);
        StubEmitter emitter = new StubEmitter();
        StoreTimeAnchorScheduler s =
                new StoreTimeAnchorScheduler(cfg, heads, new StubTsaClient(), emitter);
        s.tick();
        assertThat(emitter.events).hasSize(1);
        assertThat(emitter.events.get(0).producerId).isEqualTo("payments");
    }

    @Test
    void restartResumeAnchorsLandOnPostRestartHead() {
        // Tick with head A, then "restart" by replacing head with B and ticking again. The
        // scheduler has no per-producer durable schedule state — each tick uses whatever head
        // is current.
        Map<String, byte[]> headMap = new HashMap<>();
        headMap.put("p", repeated((byte) 0xAA));
        FixedHeads heads = new FixedHeads(headMap, new HashMap<>(Map.of("p", 1L)));
        StoreTimeAnchoringConfig cfg =
                new StoreTimeAnchoringConfig(
                        true, List.of(new TsaEndpoint("http://x", "X")), Duration.ofHours(1), 1);
        StubEmitter emitter = new StubEmitter();
        StoreTimeAnchorScheduler s =
                new StoreTimeAnchorScheduler(cfg, heads, new StubTsaClient(), emitter);
        s.tick();
        // Simulate restart — change head + HLC.
        heads.headMap.put("p", repeated((byte) 0xBB));
        ((HashMap<String, Long>) heads.hlcMap).put("p", 999L);
        s.tick();
        assertThat(emitter.events).hasSize(2);
        assertThat(emitter.events.get(0).chainHead).containsExactly(repeated((byte) 0xAA));
        assertThat(emitter.events.get(1).chainHead).containsExactly(repeated((byte) 0xBB));
        assertThat(emitter.events.get(1).hlc).isEqualTo(999L);
    }

    @Test
    void allTsasFailingDoesNotThrow() {
        FixedHeads heads = new FixedHeads(Map.of("p", repeated((byte) 0xCC)), Map.of("p", 1L));
        StoreTimeAnchoringConfig cfg =
                new StoreTimeAnchoringConfig(
                        true,
                        List.of(new TsaEndpoint("http://broken", "Broken")),
                        Duration.ofHours(1),
                        1);
        StubEmitter emitter = new StubEmitter();
        StoreTimeAnchorScheduler s =
                new StoreTimeAnchorScheduler(cfg, heads, new AlwaysFailTsa(), emitter);
        s.tick();
        s.tick();
        assertThat(emitter.events).isEmpty();
        assertThat(s.anchorsEmitted()).isZero();
        assertThat(s.ticksFired()).isEqualTo(2);
    }

    @Test
    void disabledConfigSkipsTick() {
        FixedHeads heads = new FixedHeads(Map.of(), Map.of());
        StoreTimeAnchorScheduler s =
                new StoreTimeAnchorScheduler(
                        StoreTimeAnchoringConfig.disabled(),
                        heads,
                        new StubTsaClient(),
                        new StubEmitter());
        s.tick();
        assertThat(s.ticksFired()).isEqualTo(1);
        assertThat(s.anchorsEmitted()).isZero();
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        java.util.Arrays.fill(out, b);
        return out;
    }

    // ---------- stubs ----------

    private static final class FixedHeads implements StoreChainHeadProvider {
        final Map<String, byte[]> headMap;
        final Map<String, Long> hlcMap;

        FixedHeads(Map<String, byte[]> headMap, Map<String, Long> hlcMap) {
            this.headMap = new HashMap<>(headMap);
            this.hlcMap = new HashMap<>(hlcMap);
        }

        @Override
        public List<String> producerIds() {
            return new ArrayList<>(headMap.keySet());
        }

        @Override
        public byte[] currentHeadHash(String producerId) {
            return headMap.get(producerId);
        }

        @Override
        public long currentHlc(String producerId) {
            Long v = hlcMap.get(producerId);
            return v == null ? 0L : v;
        }
    }

    private static final class StubTsaClient implements StoreTsaClient {
        private final byte[] token;

        StubTsaClient() {
            this(new byte[] {0x30, 0x00});
        }

        StubTsaClient(byte[] token) {
            this.token = token;
        }

        @Override
        public byte[] requestToken(TsaEndpoint endpoint, byte[] sha256ChainHead) {
            return token.clone();
        }
    }

    private static final class AlwaysFailTsa implements StoreTsaClient {
        @Override
        public byte[] requestToken(TsaEndpoint endpoint, byte[] sha256ChainHead)
                throws TsaClientException {
            throw new TsaClientException("simulated outage");
        }
    }

    private static final class EmittedAnchor {
        final String producerId;
        final byte[] chainHead;
        final byte[] token;
        final String tsaIdentity;
        final long hlc;

        EmittedAnchor(
                String producerId, byte[] chainHead, byte[] token, String tsaIdentity, long hlc) {
            this.producerId = producerId;
            this.chainHead = chainHead.clone();
            this.token = token.clone();
            this.tsaIdentity = tsaIdentity;
            this.hlc = hlc;
        }
    }

    private static final class StubEmitter implements StoreAnchorEmitter {
        final List<EmittedAnchor> events = new ArrayList<>();

        @Override
        public void emitAnchor(
                String producerId, byte[] chainHead, byte[] token, String tsaIdentity, long hlc) {
            events.add(new EmittedAnchor(producerId, chainHead, token, tsaIdentity, hlc));
        }
    }
}
