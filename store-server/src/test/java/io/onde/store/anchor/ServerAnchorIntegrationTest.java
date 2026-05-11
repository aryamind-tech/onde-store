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

import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.ExternalTimeAnchorCodec;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.ExternalTimeAnchor;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.crypto.KeyManager;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end integration test for the F-17 production wiring (D50.7-D50.12 / 09.07.1.2).
 *
 * <p>Spins up an {@link OndeNodeServer} with a {@link MockTsaServer} stand-in for the real TSA, so
 * the full path executes — JDK HTTP client → in-process BC TSP token generation → DER token
 * extraction → {@link DefaultStoreAnchorEmitter} → {@link io.onde.store.producer.ProducerContext} →
 * chain leaf — exactly as a production node would, but with NO real network calls.
 *
 * <p>Per the prompt's hard rule: tests never reach DigiCert / FreeTSA. {@link MockTsaServer} runs
 * on 127.0.0.1.
 */
class ServerAnchorIntegrationTest {

    @Test
    @DisplayName("scheduler tick against MockTsa emits a chain leaf byte-equal to codec.encode")
    void schedulerTickEmitsValidExternalTimeAnchorEvent(@TempDir Path tmp) throws Exception {
        try (MockTsaServer mock = MockTsaServer.start()) {
            KeyPair kp = new KeyManager().generateKeyPair();
            OndeNodeServerConfig config =
                    OndeNodeServerConfig.builder()
                            .port(0)
                            .dataDir(tmp.resolve("node"))
                            .nodeId("node-anchor")
                            .producerId("payments")
                            .shardId(0)
                            .keyPair(kp)
                            .tlsEnabled(false)
                            .timeAnchoring(
                                    new StoreTimeAnchoringConfig(
                                            true,
                                            List.of(
                                                    new StoreTimeAnchoringConfig.TsaEndpoint(
                                                            mock.url(), "MockTSA")),
                                            Duration.ofHours(1),
                                            1))
                            .build();
            try (OndeNodeServer server =
                    OndeNodeServer.startWithTsaClient(config, new HttpStoreTsaClient())) {
                // Seed one ordinary event so the chain has a non-genesis head — the scheduler
                // skips producers with no events.
                server.producer().writeEvent("hello".getBytes());

                // Drive the tick synchronously rather than waiting on the 1-hour cadence.
                StoreTimeAnchorScheduler scheduler = server.timeAnchorScheduler();
                assertThat(scheduler).isNotNull();
                scheduler.tick();

                assertThat(scheduler.anchorsEmitted()).isEqualTo(1);
                assertThat(mock.requestCount()).isEqualTo(1);

                // Walk the chain — the last event must be the anchor.
                OndeEvent last = lastEvent(server);
                assertThat(last.schemaHash())
                        .containsExactly(LifecycleSchemaHashes.EXTERNAL_TIME_ANCHOR);

                // Decode the proto and confirm fields match what the emitter saw.
                ExternalTimeAnchor decoded =
                        ExternalTimeAnchorCodec.tryDecode(last.payload()).orElseThrow();
                assertThat(decoded.getAnchoredChainHash().toByteArray()).hasSize(32);
                assertThat(decoded.getRfc3161Token().toByteArray()).isNotEmpty();
                assertThat(decoded.getTsaIdentity()).isEqualTo("MockTSA");
                assertThat(decoded.getAnchoredHlc()).isPositive();

                // Byte-identity to ExternalTimeAnchorCodec.encode for the same inputs (the
                // cross-impl conformance contract).
                byte[] reencoded =
                        ExternalTimeAnchorCodec.encode(
                                decoded.getAnchoredChainHash().toByteArray(),
                                decoded.getRfc3161Token().toByteArray(),
                                decoded.getTsaIdentity(),
                                decoded.getAnchoredHlc());
                assertThat(last.payload()).containsExactly(reencoded);
            }
        }
    }

    @Test
    @DisplayName("bundled defaults wiring fires the operator-facing startup notice")
    void bundledDefaultsEmitOperatorNotice(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        OndeNodeServerConfig config =
                OndeNodeServerConfig.builder()
                        .port(0)
                        .dataDir(tmp.resolve("node"))
                        .nodeId("node-bundled")
                        .producerId("payments")
                        .shardId(0)
                        .keyPair(kp)
                        .tlsEnabled(false)
                        // Builder default = bundled defaults; do NOT call .timeAnchoring(...).
                        .build();
        // Capture stderr — the notice goes there, alongside the [mtls] notice.
        PrintStream originalErr = System.err;
        ByteArrayOutputStream capturedErr = new ByteArrayOutputStream();
        System.setErr(new PrintStream(capturedErr));
        try {
            // Use a never-reached MockTsa to avoid waiting on real DigiCert/FreeTSA. The notice is
            // fired in start(), independent of whether any tick has actually run.
            try (MockTsaServer mock = MockTsaServer.start();
                    OndeNodeServer server =
                            OndeNodeServer.startWithTsaClient(
                                    config, new MockClientFromMock(mock))) {
                // No tick driven — we are only asserting the startup notice.
                assertThat(capturedErr.toString())
                        .contains("[time-anchoring]")
                        .contains("FreeTSA + DigiCert")
                        .contains("payments");
            }
        } finally {
            System.setErr(originalErr);
        }
    }

    @Test
    @DisplayName("customer-configured TSA suppresses the operator-facing startup notice")
    void customerConfiguredTsaSuppressesNotice(@TempDir Path tmp) throws Exception {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (MockTsaServer mock = MockTsaServer.start()) {
            OndeNodeServerConfig config =
                    OndeNodeServerConfig.builder()
                            .port(0)
                            .dataDir(tmp.resolve("node"))
                            .nodeId("node-customer")
                            .producerId("payments")
                            .shardId(0)
                            .keyPair(kp)
                            .tlsEnabled(false)
                            .timeAnchoring(
                                    new StoreTimeAnchoringConfig(
                                            true,
                                            List.of(
                                                    new StoreTimeAnchoringConfig.TsaEndpoint(
                                                            mock.url(), "Customer-TSA")),
                                            Duration.ofHours(6),
                                            1))
                            .build();
            PrintStream originalErr = System.err;
            ByteArrayOutputStream capturedErr = new ByteArrayOutputStream();
            System.setErr(new PrintStream(capturedErr));
            try {
                try (OndeNodeServer server =
                        OndeNodeServer.startWithTsaClient(config, new HttpStoreTsaClient())) {
                    assertThat(capturedErr.toString()).doesNotContain("[time-anchoring]");
                }
            } finally {
                System.setErr(originalErr);
            }
        }
    }

    @Test
    @DisplayName("disabled time-anchoring does not start the scheduler at all")
    void disabledAnchoringDoesNotStartScheduler(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        OndeNodeServerConfig config =
                OndeNodeServerConfig.builder()
                        .port(0)
                        .dataDir(tmp.resolve("node"))
                        .nodeId("node-off")
                        .producerId("payments")
                        .shardId(0)
                        .keyPair(kp)
                        .tlsEnabled(false)
                        .timeAnchoring(StoreTimeAnchoringConfig.disabled())
                        .build();
        try (OndeNodeServer server = OndeNodeServer.start(config)) {
            assertThat(server.timeAnchorScheduler()).isNull();
        }
    }

    private static OndeEvent lastEvent(OndeNodeServer server) {
        OndeEvent last = null;
        for (Iterator<OndeEvent> it = server.producer().events(); it.hasNext(); ) {
            last = it.next();
        }
        if (last == null) {
            throw new IllegalStateException("no events on chain");
        }
        return last;
    }

    /** Adapter so the bundled-defaults test can avoid real-network HTTP without exposing seams. */
    private static final class MockClientFromMock implements StoreTsaClient {
        private final MockTsaServer mock;

        MockClientFromMock(MockTsaServer mock) {
            this.mock = mock;
        }

        @Override
        public byte[] requestToken(
                StoreTimeAnchoringConfig.TsaEndpoint endpoint, byte[] sha256ChainHead) {
            // Pretend to succeed without actually reaching out — the bundled-defaults test does
            // not drive any tick, so this should never be called.
            return new byte[] {0x30, 0x00};
        }
    }
}
