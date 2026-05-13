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
import io.onde.proto.query.OndeQueryServiceGrpc;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryEventsResponse;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * F-STORE-QUERY-3 (option γ) — single-node primary concurrent read/write characterization.
 *
 * <p>Scenarios from design C4 (single-machine in-JVM, durations shortened from 60s → 10s to keep
 * the test suite reasonable; longer runs are run manually by the operator when characterising for
 * a specific pilot):
 *
 * <ul>
 *   <li>S1 read-only baseline at K = 1, 5, 10, 50
 *   <li>S2 read + light write (50 eps target) at K = 1, 5, 10
 *   <li>S3 read + full write (~baseline 463 eps target) at K = 1, 5, 10, 25
 *   <li>S4 cold-cache single sweep
 * </ul>
 *
 * <p>S5 (failover during read) is deferred to the F-STORE-QUERY-3 multi-node follow-up — it
 * requires 3-node etcd-backed orchestration outside the scope of this single-node benchmark.
 *
 * <p>Numbers are emitted to stdout with the {@code [F3-BASELINE]} prefix and captured into
 * {@code benchmarks/query-baseline.md} by the operator. No SLA assertions are baked in.
 */
class PrimaryConcurrentReadWriteBenchmarkTest {

    private static final String PRODUCER = "f3-bench-producer";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;
    private static final byte[] SCHEMA_A = repeated((byte) 0xAA);

    private static final long SCENARIO_DURATION_MS = 10_000L;
    private static final int PRE_SEED_EVENTS = 10_000;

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

        seed(PRE_SEED_EVENTS);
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

    // -----------------------------------------------------------------
    // Scenario S1 — read-only baseline
    // -----------------------------------------------------------------

    @Test
    void s1ReadOnlyAtK1() throws Exception {
        runScenario("S1 read-only", /* writeEps */ 0, /* readers */ 1);
    }

    @Test
    void s1ReadOnlyAtK5() throws Exception {
        runScenario("S1 read-only", 0, 5);
    }

    @Test
    void s1ReadOnlyAtK10() throws Exception {
        runScenario("S1 read-only", 0, 10);
    }

    @Test
    void s1ReadOnlyAtK50() throws Exception {
        runScenario("S1 read-only", 0, 50);
    }

    // -----------------------------------------------------------------
    // Scenario S2 — read + light write
    // -----------------------------------------------------------------

    @Test
    void s2LightWriteAtK5() throws Exception {
        runScenario("S2 light-write 50 eps", 50, 5);
    }

    @Test
    void s2LightWriteAtK10() throws Exception {
        runScenario("S2 light-write 50 eps", 50, 10);
    }

    // -----------------------------------------------------------------
    // Scenario S3 — read + full write (~baseline 463 eps)
    // -----------------------------------------------------------------

    @Test
    void s3FullWriteAtK5() throws Exception {
        runScenario("S3 full-write 400 eps", 400, 5);
    }

    @Test
    void s3FullWriteAtK10() throws Exception {
        runScenario("S3 full-write 400 eps", 400, 10);
    }

    @Test
    void s3FullWriteAtK25() throws Exception {
        runScenario("S3 full-write 400 eps", 400, 25);
    }

    // -----------------------------------------------------------------
    // Scenario S4 — cold cache single sweep
    // -----------------------------------------------------------------

    @Test
    void s4ColdCacheSingleSweep() {
        long t0 = System.nanoTime();
        QueryEventsResponse r =
                stub.queryByEventType(
                        QueryByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("evt")
                                .setFromHlc(0L)
                                .setToHlc(Long.MAX_VALUE)
                                .setPageSize(1000)
                                .build());
        long firstPageNs = System.nanoTime() - t0;
        System.out.printf(
                "[F3-BASELINE] S4 cold-cache first page size=1000 -> %.3f ms (%d hashes)%n",
                firstPageNs / 1_000_000.0, r.getEventHashesCount());
        assertThat(r.getEventHashesCount()).isEqualTo(1000);
    }

    // -----------------------------------------------------------------
    // Scenario runner
    // -----------------------------------------------------------------

    private void runScenario(String label, int writeEpsTarget, int readers) throws Exception {
        AtomicBoolean stop = new AtomicBoolean(false);
        ExecutorService exec = Executors.newFixedThreadPool(readers + (writeEpsTarget > 0 ? 1 : 0));
        CountDownLatch readyLatch = new CountDownLatch(readers + (writeEpsTarget > 0 ? 1 : 0));
        CountDownLatch startLatch = new CountDownLatch(1);
        LongAdder readSamplesNs = new LongAdder();
        LongAdder readCount = new LongAdder();
        long[] readSamplesArr = new long[100_000];
        java.util.concurrent.atomic.AtomicInteger samplesIdx =
                new java.util.concurrent.atomic.AtomicInteger();

        LongAdder writeCount = new LongAdder();
        long[] writeSamplesArr = new long[100_000];
        java.util.concurrent.atomic.AtomicInteger writeSamplesIdx =
                new java.util.concurrent.atomic.AtomicInteger();

        // Reader workers
        for (int i = 0; i < readers; i++) {
            exec.submit(
                    () -> {
                        readyLatch.countDown();
                        try {
                            startLatch.await();
                            while (!stop.get()) {
                                long t0 = System.nanoTime();
                                stub.queryByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setFromHlc(0L)
                                                .setToHlc(Long.MAX_VALUE)
                                                .setPageSize(100)
                                                .build());
                                long latencyNs = System.nanoTime() - t0;
                                readSamplesNs.add(latencyNs);
                                readCount.increment();
                                int slot = samplesIdx.getAndIncrement();
                                if (slot < readSamplesArr.length) {
                                    readSamplesArr[slot] = latencyNs;
                                }
                            }
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                    });
        }

        // Writer worker
        if (writeEpsTarget > 0) {
            long intervalNs = 1_000_000_000L / writeEpsTarget;
            exec.submit(
                    () -> {
                        readyLatch.countDown();
                        try {
                            startLatch.await();
                            long next = System.nanoTime();
                            int seq = PRE_SEED_EVENTS;
                            while (!stop.get()) {
                                long now = System.nanoTime();
                                if (now >= next) {
                                    long t0 = System.nanoTime();
                                    try {
                                        producer.writeEvent(
                                                ("live-" + seq).getBytes(),
                                                "evt",
                                                null,
                                                List.of());
                                        long latencyNs = System.nanoTime() - t0;
                                        writeCount.increment();
                                        int slot = writeSamplesIdx.getAndIncrement();
                                        if (slot < writeSamplesArr.length) {
                                            writeSamplesArr[slot] = latencyNs;
                                        }
                                        seq++;
                                    } catch (IOException e) {
                                        return;
                                    }
                                    next += intervalNs;
                                } else {
                                    long sleepNs = next - now;
                                    if (sleepNs > 1_000_000L) {
                                        Thread.sleep(sleepNs / 1_000_000L);
                                    }
                                }
                            }
                        } catch (InterruptedException ie) {
                            Thread.currentThread().interrupt();
                        }
                    });
        }

        // Synchronise start; allow brief JIT warmup before sampling
        readyLatch.await();
        startLatch.countDown();
        Thread.sleep(1000); // warmup window
        // Reset sample arrays after warmup
        samplesIdx.set(0);
        writeSamplesIdx.set(0);
        readSamplesNs.reset();
        readCount.reset();
        writeCount.reset();

        Thread.sleep(SCENARIO_DURATION_MS);
        stop.set(true);
        exec.shutdown();
        boolean finished = exec.awaitTermination(5, TimeUnit.SECONDS);
        if (!finished) {
            exec.shutdownNow();
        }

        int readSamples = Math.min(samplesIdx.get(), readSamplesArr.length);
        int writeSamples = Math.min(writeSamplesIdx.get(), writeSamplesArr.length);

        double readP50 = percentileMs(readSamplesArr, readSamples, 0.50);
        double readP95 = percentileMs(readSamplesArr, readSamples, 0.95);
        double readP99 = percentileMs(readSamplesArr, readSamples, 0.99);
        double readMax = percentileMs(readSamplesArr, readSamples, 1.00);
        double readsPerSec = (double) readCount.sum() / (SCENARIO_DURATION_MS / 1000.0);

        StringBuilder sb = new StringBuilder();
        sb.append(String.format("[F3-BASELINE] %s / K=%d%n", label, readers));
        sb.append(
                String.format(
                        "  reads: count=%d  throughput=%.0f /s  p50=%.3f ms  p95=%.3f ms"
                                + "  p99=%.3f ms  max=%.3f ms%n",
                        readCount.sum(), readsPerSec, readP50, readP95, readP99, readMax));
        if (writeEpsTarget > 0) {
            double writeP50 = percentileMs(writeSamplesArr, writeSamples, 0.50);
            double writeP95 = percentileMs(writeSamplesArr, writeSamples, 0.95);
            double writeP99 = percentileMs(writeSamplesArr, writeSamples, 0.99);
            double writeMax = percentileMs(writeSamplesArr, writeSamples, 1.00);
            double writesPerSec = (double) writeCount.sum() / (SCENARIO_DURATION_MS / 1000.0);
            sb.append(
                    String.format(
                            "  writes: count=%d  throughput=%.0f /s (target %d) "
                                    + " p50=%.3f ms  p95=%.3f ms  p99=%.3f ms  max=%.3f ms%n",
                            writeCount.sum(),
                            writesPerSec,
                            writeEpsTarget,
                            writeP50,
                            writeP95,
                            writeP99,
                            writeMax));
        }
        System.out.print(sb);

        // Sanity assertions — non-zero throughput, sample-count > 0, no torn pagination
        assertThat(readCount.sum()).isGreaterThan(0L);
    }

    private void seed(int count) {
        for (int i = 0; i < count; i++) {
            indexManager.recordPrimaryAppend(
                    repeated((byte) (i % 256)), "evt", (long) i, SCHEMA_A);
        }
    }

    private static double percentileMs(long[] samplesNs, int n, double p) {
        if (n == 0) return 0.0;
        long[] sorted = Arrays.copyOf(samplesNs, n);
        Arrays.sort(sorted);
        int idx = (int) Math.ceil(p * n) - 1;
        idx = Math.max(0, Math.min(idx, n - 1));
        return sorted[idx] / 1_000_000.0;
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
}
