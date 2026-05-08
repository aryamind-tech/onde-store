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
package io.onde.store.read;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.onde.proto.AppendRequest;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.PullRequest;
import io.onde.proto.PullResponse;
import io.onde.store.OndeNodeServer;
import io.onde.store.OndeNodeServerConfig;
import io.onde.store.crypto.KeyManager;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Performance/cache-hit-rate test for prompt 02.06: 50 concurrent pullers reading the same
 * historical range must converge on a cache hit rate above 95% — the spec's contract for the read
 * cache as a primary-shielding layer (T19).
 */
class ConcurrentPullCacheHitRateTest {

    private static final long SEGMENT_SIZE = 512 * 1024L;
    private static final int TOTAL_EVENTS = 10_000;
    private static final int CONCURRENT_PULLERS = 50;

    private static OndeNodeServerConfig configFor(Path tmp, KeyPair kp) {
        return OndeNodeServerConfig.builder()
                .port(0)
                .dataDir(tmp.resolve("node"))
                .nodeId("node-test")
                .producerId("payments")
                .shardId(0)
                .segmentSize(SEGMENT_SIZE)
                .keyPair(kp)
                .tlsEnabled(false)
                .build();
    }

    private static ManagedChannel channelTo(int port) {
        return NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    }

    @Test
    @DisplayName("50 concurrent pullers on the same range — cache hit rate > 95%")
    void cacheHitRateAboveNinetyFivePercent(@TempDir Path tmp)
            throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            ManagedChannel writerChannel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub writer =
                        OndeNodeServiceGrpc.newBlockingStub(writerChannel);
                for (int i = 0; i < TOTAL_EVENTS; i++) {
                    writer.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("e-" + i))
                                    .build());
                }
            } finally {
                writerChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
            // Ensure the test exercises the cache: chain must span multiple closed segments.
            assertThat(server.producer().segments().closedSegmentIds().size())
                    .as("test relies on multiple closed segments to validate cache reuse")
                    .isGreaterThan(2);

            // Warm-up pull from a single client so the cache is populated before measuring.
            // Otherwise the very first puller sees only misses and the headline hit rate
            // under-represents steady-state behaviour. (T19: "read cache reduces primary
            // load" assumes a warm cache.)
            ManagedChannel warm = channelTo(server.port());
            try {
                drainPulls(OndeNodeServiceGrpc.newBlockingStub(warm));
            } finally {
                warm.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
            // Reset stats: Caffeine doesn't have a reset, so we measure (post-warm-up minus
            // pre) by snapshotting hit/miss counts at the start of the concurrent run.
            long preHits = server.readCache().hitCount();
            long preMisses = server.readCache().missCount();

            CountDownLatch start = new CountDownLatch(1);
            CountDownLatch done = new CountDownLatch(CONCURRENT_PULLERS);
            AtomicInteger failures = new AtomicInteger();
            AtomicInteger eventsRead = new AtomicInteger();

            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                for (int t = 0; t < CONCURRENT_PULLERS; t++) {
                    pool.submit(
                            () -> {
                                ManagedChannel c = channelTo(server.port());
                                try {
                                    OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                                            OndeNodeServiceGrpc.newBlockingStub(c);
                                    start.await();
                                    int seen = drainPulls(stub);
                                    eventsRead.addAndGet(seen);
                                } catch (Throwable err) {
                                    failures.incrementAndGet();
                                } finally {
                                    try {
                                        c.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
                                    } catch (InterruptedException ignore) {
                                        Thread.currentThread().interrupt();
                                    }
                                    done.countDown();
                                }
                            });
                }
                start.countDown();
                assertThat(done.await(120, TimeUnit.SECONDS))
                        .as("all 50 pullers must complete within 120s")
                        .isTrue();
            }
            assertThat(failures.get()).as("no client errors").isZero();
            // D43 / Q-LE-3: SegmentRotation lifecycle events live in-chain, so each puller drains
            // n user events PLUS one event per rotation crossing. Assert >= the user-event total.
            assertThat(eventsRead.get())
                    .as(
                            "each puller drains at least the full user chain (lifecycle events may inflate)")
                    .isGreaterThanOrEqualTo(CONCURRENT_PULLERS * TOTAL_EVENTS);

            long hits = server.readCache().hitCount() - preHits;
            long misses = server.readCache().missCount() - preMisses;
            double hitRate = hits + misses == 0 ? 0.0 : (double) hits / (hits + misses);
            assertThat(hitRate)
                    .as("post-warm-up hit rate across 50 concurrent pullers")
                    .isGreaterThan(0.95);
            System.out.printf(
                    "[read-cache] hits=%d misses=%d hit_rate=%.4f%n", hits, misses, hitRate);
        }
    }

    /** Pull from genesis until exhausted; return total events seen. */
    private static int drainPulls(OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub) {
        int seen = 0;
        ByteString cursor = ByteString.EMPTY;
        while (true) {
            PullResponse resp =
                    stub.pull(
                            PullRequest.newBuilder()
                                    .setFromHash(cursor)
                                    .setMaxEvents(1024)
                                    .setMaxBytes(1 << 20)
                                    .build());
            if (resp.getEventsCount() == 0) {
                return seen;
            }
            seen += resp.getEventsCount();
            ByteString newCursor = resp.getNextHash();
            if (newCursor.equals(cursor)) {
                return seen; // no progress → drained
            }
            cursor = newCursor;
            if (seen >= TOTAL_EVENTS) {
                return seen;
            }
        }
    }
}
