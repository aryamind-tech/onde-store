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

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.HeartbeatRequest;
import io.onde.proto.HeartbeatResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.PullRequest;
import io.onde.proto.PullResponse;
import io.onde.store.crypto.KeyManager;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class OndeNodeServerIntegrationTest {

    private static OndeNodeServerConfig configFor(Path tmp, KeyPair keyPair) {
        return OndeNodeServerConfig.builder()
                .port(0) // auto-assign
                .dataDir(tmp.resolve("node"))
                .nodeId("node-test")
                .producerId("payments")
                .shardId(0)
                .segmentSize(64L * 1024 * 1024)
                .keyPair(keyPair)
                .tlsEnabled(false)
                .build();
    }

    private static ManagedChannel channelTo(int port) {
        return NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
    }

    @Test
    @DisplayName("server starts, accepts an append, returns a non-empty event hash")
    void appendRoundTrip(@TempDir Path tmp) throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            assertThat(server.port()).isPositive();
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);
                AppendResponse response =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setProducerId("payments")
                                        .setShardId(0)
                                        .setPayload(ByteString.copyFromUtf8("hello"))
                                        .build());
                assertThat(response.getEventHash().size()).isEqualTo(32);
                assertThat(response.getDurability()).isEqualTo(AppendResponse.Durability.LOCAL);
                // The server-side producer must have advanced to the returned hash.
                byte[] returned = response.getEventHash().toByteArray();
                assertThat(server.producer().currentHead().toByteArray()).containsExactly(returned);
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("idempotency token: re-submitting the same token returns the prior hash")
    void appendIdempotencyTokenDeduplicates(@TempDir Path tmp)
            throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);
                ByteString token = ByteString.copyFromUtf8("txn-001");
                AppendResponse first =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("first"))
                                        .setIdempotencyToken(token)
                                        .build());
                AppendResponse second =
                        stub.append(
                                AppendRequest.newBuilder()
                                        .setPayload(ByteString.copyFromUtf8("would-be-second"))
                                        .setIdempotencyToken(token)
                                        .build());
                assertThat(second.getEventHash()).isEqualTo(first.getEventHash());
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("pull from genesis returns appended events in chain order")
    void pullReturnsAppendedEvents(@TempDir Path tmp) throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);

                int n = 25;
                ByteString[] writtenHashes = new ByteString[n];
                for (int i = 0; i < n; i++) {
                    writtenHashes[i] =
                            stub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(
                                                            ByteString.copyFromUtf8("event-" + i))
                                                    .build())
                                    .getEventHash();
                }

                PullResponse response =
                        stub.pull(
                                PullRequest.newBuilder()
                                        .setFromHash(ByteString.EMPTY) // genesis
                                        .setMaxEvents(100)
                                        .setMaxBytes(1 << 20)
                                        .build());
                assertThat(response.getEventsCount()).isEqualTo(n);
                for (int i = 0; i < n; i++) {
                    assertThat(response.getEvents(i).getHash()).isEqualTo(writtenHashes[i]);
                    assertThat(response.getEvents(i).getPayload().toStringUtf8())
                            .isEqualTo("event-" + i);
                }
                assertThat(response.getNextHash()).isEqualTo(writtenHashes[n - 1]);

                // Pull starting from event 10 returns events 11..24.
                PullResponse tail =
                        stub.pull(
                                PullRequest.newBuilder()
                                        .setFromHash(writtenHashes[10])
                                        .setMaxEvents(100)
                                        .setMaxBytes(1 << 20)
                                        .build());
                assertThat(tail.getEventsCount()).isEqualTo(n - 11);
                assertThat(tail.getEvents(0).getHash()).isEqualTo(writtenHashes[11]);
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("heartbeat advances HLC: server response > caller's hlc")
    void heartbeatAdvancesHlc(@TempDir Path tmp) throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);
                long callerHlc = System.currentTimeMillis() << 16; // physical-millis encoding
                HeartbeatResponse resp =
                        stub.heartbeat(
                                HeartbeatRequest.newBuilder()
                                        .setNodeId("client-1")
                                        .setHlc(callerHlc)
                                        .build());
                assertThat(resp.getServerHlc()).isGreaterThan(callerHlc);
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("1000 concurrent virtual-thread clients all succeed; chain has 1000 events")
    void oneThousandConcurrentVirtualThreadAppends(@TempDir Path tmp)
            throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            int n = 1000;
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);

                AtomicInteger successes = new AtomicInteger();
                AtomicInteger failures = new AtomicInteger();
                Set<String> uniqueHashes = java.util.Collections.synchronizedSet(new HashSet<>());
                CountDownLatch start = new CountDownLatch(1);
                CountDownLatch done = new CountDownLatch(n);

                try (ExecutorService clientPool = Executors.newVirtualThreadPerTaskExecutor()) {
                    for (int i = 0; i < n; i++) {
                        final int idx = i;
                        clientPool.submit(
                                () -> {
                                    try {
                                        start.await();
                                        AppendResponse r =
                                                stub.append(
                                                        AppendRequest.newBuilder()
                                                                .setPayload(
                                                                        ByteString.copyFromUtf8(
                                                                                "vt-" + idx))
                                                                .build());
                                        if (r.getEventHash().size() == 32) {
                                            successes.incrementAndGet();
                                            uniqueHashes.add(
                                                    bytesToHex(r.getEventHash().toByteArray()));
                                        } else {
                                            failures.incrementAndGet();
                                        }
                                    } catch (Throwable t) {
                                        failures.incrementAndGet();
                                    } finally {
                                        done.countDown();
                                    }
                                });
                    }
                    start.countDown();
                    assertThat(done.await(60, TimeUnit.SECONDS))
                            .as("all 1000 client tasks must finish within 60s")
                            .isTrue();
                }

                assertThat(failures.get()).as("no client failures").isZero();
                assertThat(successes.get()).isEqualTo(n);
                assertThat(uniqueHashes).hasSize(n);

                // Verify the producer's chain has exactly 1000 events.
                long count = 0;
                for (var it = server.producer().events(); it.hasNext(); ) {
                    it.next();
                    count++;
                }
                assertThat(count).isEqualTo(n);
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("graceful shutdown completes within the timeout and refuses subsequent calls")
    void gracefulShutdownDrainsAndRefusesNewCalls(@TempDir Path tmp)
            throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp));
        int port = server.port();

        ManagedChannel channel = channelTo(port);
        OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                OndeNodeServiceGrpc.newBlockingStub(channel);
        // Warm-up: prove the server is alive.
        stub.append(
                AppendRequest.newBuilder()
                        .setPayload(ByteString.copyFromUtf8("before-shutdown"))
                        .build());

        long startMs = System.currentTimeMillis();
        server.shutdownGracefully(Duration.ofSeconds(5));
        long elapsedMs = System.currentTimeMillis() - startMs;
        assertThat(elapsedMs)
                .as("graceful shutdown must complete within the 5s SLO")
                .isLessThan(5_000);

        // Subsequent gRPC calls on the same channel must fail (server is gone).
        ManagedChannel postChannel = channelTo(port);
        try {
            OndeNodeServiceGrpc.OndeNodeServiceBlockingStub postStub =
                    OndeNodeServiceGrpc.newBlockingStub(postChannel);
            assertThatThrownBy(
                            () ->
                                    postStub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(ByteString.copyFromUtf8("after"))
                                                    .build()))
                    .isInstanceOf(io.grpc.StatusRuntimeException.class);
        } finally {
            postChannel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
        }

        // Idempotent close — calling again is a no-op.
        server.shutdownGracefully(Duration.ofSeconds(1));
    }

    @Test
    @DisplayName("read-only mode refuses writes but allows reads (Gap 4)")
    void readOnlyRefusesWritesAllowsReads(@TempDir Path tmp)
            throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);
                int n = 50;
                for (int i = 0; i < n; i++) {
                    stub.append(
                            AppendRequest.newBuilder()
                                    .setPayload(ByteString.copyFromUtf8("e-" + i))
                                    .build());
                }

                // Trigger READ_ONLY externally (e.g. simulated corruption discovery).
                server.nodeHealth().enterReadOnly("simulated corruption", null);

                // Append must now fail with FAILED_PRECONDITION.
                assertThatThrownBy(
                                () ->
                                        stub.append(
                                                AppendRequest.newBuilder()
                                                        .setPayload(
                                                                ByteString.copyFromUtf8("blocked"))
                                                        .build()))
                        .isInstanceOf(io.grpc.StatusRuntimeException.class)
                        .hasMessageContaining("READ_ONLY");

                // Pull must still succeed and return the original n events.
                io.onde.proto.PullResponse pulled =
                        stub.pull(
                                io.onde.proto.PullRequest.newBuilder()
                                        .setMaxEvents(1000)
                                        .setMaxBytes(1 << 20)
                                        .build());
                assertThat(pulled.getEventsCount()).isEqualTo(n);
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    private static String bytesToHex(byte[] b) {
        StringBuilder sb = new StringBuilder(b.length * 2);
        for (byte x : b) {
            sb.append(String.format("%02x", x));
        }
        return sb.toString();
    }
}
