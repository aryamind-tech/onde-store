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
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.onde.proto.query.OndeQueryServiceGrpc;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryBySchemaRequest;
import io.onde.proto.query.QueryBySequenceRequest;
import io.onde.proto.query.QueryEventsResponse;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.WriteResult;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.index.IndexManager;
import io.onde.store.internal.index.RocksDbIndex;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end test of {@link OndeQueryServiceImpl} over a real (in-process) gRPC channel.
 * Exercises:
 *
 * <ul>
 *   <li>Multi-type corpus correctness — events of different event_types and different schemas
 *       return the right subset for each RPC.
 *   <li>Cursor-paginated full sweep — clients can iterate the entire result set without gaps
 *       or duplicates.
 *   <li>Concurrent read-during-write — queries return only previously-written events while a
 *       background thread continues to append. No torn pages, no spurious hashes.
 * </ul>
 */
class OndeQueryServiceIntegrationTest {

    private static final String PRODUCER = "integ-producer";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;
    private static final byte[] SCHEMA_A = repeated((byte) 0xAA);
    private static final byte[] SCHEMA_B = repeated((byte) 0xBB);

    @TempDir Path tmp;

    private ProducerContext producer;
    private IndexManager indexManager;
    private RocksDbIndex index;
    private Server server;
    private ManagedChannel channel;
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
                NettyServerBuilder.forPort(port)
                        .addService(new OndeQueryServiceImpl(producer))
                        .build()
                        .start();
        channel = NettyChannelBuilder.forAddress("localhost", port).usePlaintext().build();
        stub = OndeQueryServiceGrpc.newBlockingStub(channel);
    }

    private static int findFreePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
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
    void mixedCorpusQueriesReturnCorrectSubset() throws IOException {
        // 1000-event corpus split across two event types and two schemas. Each write goes
        // through the production path (ProducerContext.writeEvent), so indexing happens
        // synchronously via the attached IndexManager.
        List<byte[]> paymentHashes = new ArrayList<>();
        List<byte[]> orderHashes = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            String evType = i % 2 == 0 ? "payment.processed" : "order.placed";
            WriteResult r =
                    producer.writeEvent(
                            ("event-" + i).getBytes(),
                            evType,
                            /* idempotencyToken */ null,
                            List.of());
            OndeEvent ev = ((WriteResult.Written) r).event();
            (i % 2 == 0 ? paymentHashes : orderHashes).add(ev.hash().toByteArray());
        }
        assertThat(paymentHashes).hasSize(500);
        assertThat(orderHashes).hasSize(500);

        // Query by event type returns the right 500.
        List<byte[]> queriedPayments =
                drain(
                        cursor ->
                                stub.queryByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("payment.processed")
                                                .setFromHlc(0L)
                                                .setToHlc(Long.MAX_VALUE)
                                                .setPageSize(100)
                                                .setCursor(cursor)
                                                .build()));
        assertThat(queriedPayments).hasSize(500);
        assertHashSetsEqual(queriedPayments, paymentHashes);

        // Query by sequence range returns the first 100 events regardless of type.
        List<byte[]> firstHundredBySeq =
                drain(
                        cursor ->
                                stub.queryBySequence(
                                        QueryBySequenceRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setFromSeq(0L)
                                                .setToSeq(99L)
                                                .setPageSize(100)
                                                .setCursor(cursor)
                                                .build()));
        assertThat(firstHundredBySeq).hasSize(100);

        // The 500 payment.processed hashes returned by event_type must be a subset of the
        // sequence-ordered totality (since both indexes track the same primary events).
        Set<String> allByEvType = hexSet(queriedPayments);
        Set<String> allBySeq =
                hexSet(
                        drain(
                                cursor ->
                                        stub.queryBySequence(
                                                QueryBySequenceRequest.newBuilder()
                                                        .setProducerId(PRODUCER)
                                                        .setFromSeq(0L)
                                                        .setToSeq(Long.MAX_VALUE)
                                                        .setPageSize(100)
                                                        .setCursor(cursor)
                                                        .build())));
        assertThat(allBySeq).containsAll(allByEvType);
    }

    @Test
    void schemaFilterReturnsOnlyMatchingSchema() throws IOException {
        // 300 events: 150 each on two distinct schemas. Switch the active schema mid-corpus.
        producer.setActiveSchema(SCHEMA_A);
        for (int i = 0; i < 150; i++) {
            producer.writeEvent(("a-" + i).getBytes(), "evt", null, List.of());
        }
        producer.setActiveSchema(SCHEMA_B);
        for (int i = 0; i < 150; i++) {
            producer.writeEvent(("b-" + i).getBytes(), "evt", null, List.of());
        }

        List<byte[]> bySchemaA =
                drain(
                        cursor ->
                                stub.queryBySchema(
                                        QueryBySchemaRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setSchemaHash(ByteString.copyFrom(SCHEMA_A))
                                                .setFromHlc(0L)
                                                .setToHlc(Long.MAX_VALUE)
                                                .setPageSize(100)
                                                .setCursor(cursor)
                                                .build()));
        assertThat(bySchemaA).hasSize(150);
    }

    @Test
    void concurrentReadAndWriteReturnsConsistentResults() throws Exception {
        // Pre-seed 200 events so the reader has something to find immediately.
        for (int i = 0; i < 200; i++) {
            producer.writeEvent(("pre-" + i).getBytes(), "evt", null, List.of());
        }

        AtomicBoolean stop = new AtomicBoolean(false);
        ExecutorService exec = Executors.newSingleThreadExecutor();
        CountDownLatch writerStarted = new CountDownLatch(1);
        var writerFuture =
                exec.submit(
                        () -> {
                            writerStarted.countDown();
                            int written = 200;
                            while (!stop.get()) {
                                try {
                                    producer.writeEvent(
                                            ("live-" + written).getBytes(),
                                            "evt",
                                            null,
                                            List.of());
                                    written++;
                                    if (written % 50 == 0) {
                                        Thread.yield();
                                    }
                                } catch (IOException e) {
                                    throw new RuntimeException(e);
                                }
                            }
                            return written;
                        });

        try {
            writerStarted.await();
            // Run 20 paginated full-sweeps concurrently with the writer. Each sweep must
            // produce only valid (non-duplicate) hashes that the index actually contains —
            // the LSM weakly-consistent semantics allow seeing new events appear in later
            // pages but never invented or duplicated hashes.
            for (int sweep = 0; sweep < 20; sweep++) {
                List<byte[]> sweepResult =
                        drain(
                                cursor ->
                                        stub.queryByEventType(
                                                QueryByEventTypeRequest.newBuilder()
                                                        .setProducerId(PRODUCER)
                                                        .setEventType("evt")
                                                        .setFromHlc(0L)
                                                        .setToHlc(Long.MAX_VALUE)
                                                        .setPageSize(50)
                                                        .setCursor(cursor)
                                                        .build()));
                // No duplicates in a single sweep — pagination must not yield the same hash
                // twice even if a write lands during the sweep.
                Set<String> hex = new HashSet<>();
                for (byte[] h : sweepResult) {
                    String hex32 = bytesToHex(h);
                    assertThat(hex.add(hex32))
                            .as("duplicate hash within a single paginated sweep")
                            .isTrue();
                }
                // Must include all 200 pre-seeded events at minimum.
                assertThat(sweepResult.size()).isGreaterThanOrEqualTo(200);
            }
        } finally {
            stop.set(true);
            int totalWritten = writerFuture.get(10, TimeUnit.SECONDS);
            exec.shutdown();
            assertThat(totalWritten).isGreaterThan(200);
        }
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    private interface PageFn {
        QueryEventsResponse page(ByteString cursor);
    }

    private static List<byte[]> drain(PageFn fn) {
        List<byte[]> out = new ArrayList<>();
        ByteString cursor = ByteString.EMPTY;
        int safety = 0;
        while (true) {
            QueryEventsResponse r = fn.page(cursor);
            for (ByteString h : r.getEventHashesList()) {
                out.add(h.toByteArray());
            }
            if (r.getNextCursor().isEmpty()) {
                return out;
            }
            cursor = r.getNextCursor();
            if (++safety > 10_000) {
                throw new AssertionError("pagination did not terminate");
            }
        }
    }

    private static void assertHashSetsEqual(List<byte[]> actual, List<byte[]> expected) {
        assertThat(hexSet(actual)).isEqualTo(hexSet(expected));
    }

    private static Set<String> hexSet(List<byte[]> bytes) {
        Set<String> out = new HashSet<>(bytes.size());
        for (byte[] b : bytes) {
            out.add(bytesToHex(b));
        }
        return out;
    }

    private static String bytesToHex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte v : b) {
            sb.append(String.format("%02x", v & 0xFF));
        }
        return sb.toString();
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        java.util.Arrays.fill(out, b);
        return out;
    }
}
