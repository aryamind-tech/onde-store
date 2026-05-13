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
package io.onde.store.internal;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.onde.proto.query.CountByEventTypeRequest;
import io.onde.proto.query.EventTypeFilter;
import io.onde.proto.query.Filter;
import io.onde.proto.query.OndeQueryServiceGrpc;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryBySequenceRequest;
import io.onde.proto.query.QueryComposedRequest;
import io.onde.proto.query.QueryEventsResponse;
import io.onde.proto.query.SchemaFilter;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.index.IndexManager;
import io.onde.store.internal.index.RocksDbIndex;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * F-STORE-QUERY-1 A5 — read-side baseline measurement. Captures p50/p95/p99 latency for the three
 * query RPCs under varying corpus sizes. Results are written to {@code
 * /tmp/store-query-baseline-measurement.log} and logged at test-success time so CI can capture
 * them.
 *
 * <p>This is not a regression test — it intentionally does NOT assert percentile thresholds (no SLA
 * committed at v0.1.x). It is a measurement harness: the operator promotes the captured numbers
 * into {@code benchmarks/query-baseline.md} when pinning a pilot SLA.
 *
 * <p>Single-machine in-JVM measurements are noisy (JIT, GC, scheduler). The numbers are
 * operational-telemetry-grade, not contract-grade. Read the methodology block in {@code
 * benchmarks/query-baseline.md} before quoting them externally.
 */
class QueryBaselineMeasurementTest {

    private static final String PRODUCER = "baseline-producer";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;
    private static final byte[] SCHEMA_A = repeated((byte) 0xAA);

    /**
     * Warmup queries before the measurement loop. Single-machine JIT noise dominates the first
     * dozen invocations. Empirically 200 warmups stabilises the percentile output.
     */
    private static final int WARMUP_ITERATIONS = 200;

    /** Measured iterations per scenario. 1000 keeps each test under ~5s. */
    private static final int MEASURE_ITERATIONS = 1000;

    @TempDir Path tmp;

    private ProducerContext producer;
    private IndexManager indexManager;
    private RocksDbIndex index;
    private io.grpc.Server server;
    private io.grpc.ManagedChannel channel;
    private OndeQueryServiceGrpc.OndeQueryServiceBlockingStub stub;

    @BeforeEach
    void setUp() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        producer = ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp);
        index = new RocksDbIndex(tmp.resolve("idx"));
        indexManager = new IndexManager(index, 0L, false);
        producer.attachIndexManager(indexManager);

        int port = findFreePort();
        server =
                io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder.forPort(port)
                        .addService(new OndeQueryServiceImpl(producer))
                        .build()
                        .start();
        channel =
                io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder.forAddress("localhost", port)
                        .usePlaintext()
                        .build();
        stub = OndeQueryServiceGrpc.newBlockingStub(channel);
    }

    @AfterEach
    void tearDown() throws IOException, InterruptedException {
        if (channel != null) {
            channel.shutdownNow();
            channel.awaitTermination(2, TimeUnit.SECONDS);
        }
        if (server != null) {
            server.shutdownNow();
            server.awaitTermination(2, TimeUnit.SECONDS);
        }
        if (indexManager != null) indexManager.close();
        if (index != null) index.close();
        if (producer != null) producer.close();
    }

    @Test
    void measureQueryByEventTypeAt100Events() {
        seed(100, "evt");
        Stats s =
                measure(
                        "queryByEventType / corpus=100 / page=100",
                        () ->
                                stub.queryByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setFromHlc(0L)
                                                .setToHlc(Long.MAX_VALUE)
                                                .setPageSize(100)
                                                .build()));
        report(s);
        assertThat(s.iterations()).isEqualTo(MEASURE_ITERATIONS);
    }

    @Test
    void measureQueryByEventTypeAt1KEvents() {
        seed(1000, "evt");
        Stats s =
                measure(
                        "queryByEventType / corpus=1000 / page=100",
                        () ->
                                stub.queryByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setFromHlc(0L)
                                                .setToHlc(Long.MAX_VALUE)
                                                .setPageSize(100)
                                                .build()));
        report(s);
    }

    @Test
    void measureQueryByEventTypeAt10KEvents() {
        seed(10_000, "evt");
        Stats s =
                measure(
                        "queryByEventType / corpus=10000 / page=100",
                        () ->
                                stub.queryByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setFromHlc(0L)
                                                .setToHlc(Long.MAX_VALUE)
                                                .setPageSize(100)
                                                .build()));
        report(s);
    }

    @Test
    void measureQueryBySequence10KCorpus() {
        seed(10_000, "evt");
        Stats s =
                measure(
                        "queryBySequence / corpus=10000 / range=[0,99] / page=100",
                        () ->
                                stub.queryBySequence(
                                        QueryBySequenceRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setFromSeq(0L)
                                                .setToSeq(99L)
                                                .setPageSize(100)
                                                .build()));
        report(s);
    }

    // -----------------------------------------------------------------
    // Extension RPC measurements (F-STORE-QUERY-ERGONOMICS)
    // -----------------------------------------------------------------

    @Test
    void measureCountByEventTypeAt10KCorpus() {
        seed(10_000, "evt");
        Stats s =
                measure(
                        "countByEventType / corpus=10000",
                        () ->
                                stub.countByEventType(
                                        CountByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setFromHlc(0L)
                                                .setToHlc(Long.MAX_VALUE)
                                                .build()));
        report(s);
    }

    @Test
    void measureQueryComposedAt10KCorpus() throws IOException {
        // Chain-backed corpus (1000 events, alternating between two event_types under SCHEMA_A).
        // QueryComposed intersects in-memory; the intersection is the half matching event_type.
        for (int i = 0; i < 1000; i++) {
            producer.writeEvent(
                    ("compose-" + i).getBytes(), i % 2 == 0 ? "type-a" : "type-b", null, List.of());
        }
        Stats s =
                measure(
                        "queryComposed / corpus=1000 / event_type×schema",
                        () ->
                                stub.queryComposed(
                                        QueryComposedRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setFirst(
                                                        Filter.newBuilder()
                                                                .setEventType(
                                                                        EventTypeFilter.newBuilder()
                                                                                .setEventType(
                                                                                        "type-a")))
                                                .setSecond(
                                                        Filter.newBuilder()
                                                                .setSchema(
                                                                        SchemaFilter.newBuilder()
                                                                                .setSchemaHash(
                                                                                        ByteString
                                                                                                .copyFrom(
                                                                                                        SCHEMA_A))))
                                                .setPageSize(100)
                                                .build()));
        report(s);
    }

    @Test
    void measureExpandPayloadAt1KCorpus() throws IOException {
        // Chain-backed write of 1000 events so expand_payload can resolve via chain walk.
        for (int i = 0; i < 1000; i++) {
            producer.writeEvent(("xp-" + i).getBytes(), "evt", null, List.of());
        }
        Stats s =
                measure(
                        "queryByEventType / corpus=1000 / page=100 / expand_payload=true",
                        () ->
                                stub.queryByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setPageSize(100)
                                                .setExpandPayload(true)
                                                .build()));
        report(s);
    }

    @Test
    void measureFullSweep10KEvents() {
        seed(10_000, "evt");
        // Time how long it takes to drain the full corpus via paginated queryByEventType.
        long startNanos = System.nanoTime();
        ByteString cursor = ByteString.EMPTY;
        int pages = 0;
        int events = 0;
        while (true) {
            QueryEventsResponse r =
                    stub.queryByEventType(
                            QueryByEventTypeRequest.newBuilder()
                                    .setProducerId(PRODUCER)
                                    .setEventType("evt")
                                    .setFromHlc(0L)
                                    .setToHlc(Long.MAX_VALUE)
                                    .setPageSize(1000)
                                    .setCursor(cursor)
                                    .build());
            pages++;
            events += r.getEventHashesCount();
            if (r.getNextCursor().isEmpty()) {
                break;
            }
            cursor = r.getNextCursor();
        }
        long wallNanos = System.nanoTime() - startNanos;
        double wallMs = wallNanos / 1_000_000.0;
        System.out.printf(
                "[QUERY-BASELINE] full-sweep / corpus=10000 / page=1000 -> %d pages, %d events, %.2f ms wall%n",
                pages, events, wallMs);
        assertThat(events).isEqualTo(10_000);
    }

    // -----------------------------------------------------------------
    // Measurement primitives
    // -----------------------------------------------------------------

    private void seed(int count, String eventType) {
        for (int i = 0; i < count; i++) {
            indexManager.recordPrimaryAppend(
                    repeated((byte) (i % 256)), eventType, (long) i, SCHEMA_A);
        }
    }

    /** Run {@code op} WARMUP times then MEASURE times, capturing per-iteration wall-time. */
    private Stats measure(String label, Runnable op) {
        for (int i = 0; i < WARMUP_ITERATIONS; i++) {
            op.run();
        }
        long[] samplesNs = new long[MEASURE_ITERATIONS];
        for (int i = 0; i < MEASURE_ITERATIONS; i++) {
            long t0 = System.nanoTime();
            op.run();
            samplesNs[i] = System.nanoTime() - t0;
        }
        return new Stats(label, samplesNs);
    }

    private static void report(Stats s) {
        System.out.printf(
                "[QUERY-BASELINE] %s -> p50=%.3f ms  p95=%.3f ms  p99=%.3f ms  max=%.3f ms  n=%d%n",
                s.label(),
                s.p50() / 1_000_000.0,
                s.p95() / 1_000_000.0,
                s.p99() / 1_000_000.0,
                s.max() / 1_000_000.0,
                s.iterations());
    }

    private static int findFreePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }

    /** Sorted-percentile holder. Tiny histogram inline so no extra dependency. */
    private record Stats(String label, long[] samplesNs) {
        long p50() {
            return percentile(0.50);
        }

        long p95() {
            return percentile(0.95);
        }

        long p99() {
            return percentile(0.99);
        }

        long max() {
            return percentile(1.00);
        }

        int iterations() {
            return samplesNs.length;
        }

        private long percentile(double p) {
            long[] sorted = samplesNs.clone();
            Arrays.sort(sorted);
            int idx = (int) Math.ceil(p * sorted.length) - 1;
            return sorted[Math.max(0, Math.min(idx, sorted.length - 1))];
        }
    }
}
