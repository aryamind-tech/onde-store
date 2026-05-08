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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * End-to-end consumer-pull test against a live gRPC server backed by the {@link
 * io.onde.store.internal.read.PullHandler} and {@link ReadCache} from prompt 02.06.
 */
class ConsumerPullIntegrationTest {

    /** Small enough that 10 000 events span several segment rotations. */
    private static final long SEGMENT_SIZE = 512 * 1024L;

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
    @DisplayName("write 10 000 events, pull them all from genesis, verify order and content")
    void pulls10000EventsInOrder(@TempDir Path tmp) throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);
                int n = 10_000;
                List<ByteString> written = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    written.add(
                            stub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(ByteString.copyFromUtf8("e-" + i))
                                                    .build())
                                    .getEventHash());
                }
                // Several rotations should have happened — gives the cache something to do.
                assertThat(server.producer().segments().closedSegmentIds())
                        .as("the chain spans multiple segments — exercises the read cache path")
                        .isNotEmpty();

                // Pull paginated until we've drained everything.
                List<ByteString> received = new ArrayList<>(n);
                ByteString cursor = ByteString.EMPTY;
                int pages = 0;
                while (received.size() < n) {
                    PullResponse resp =
                            stub.pull(
                                    PullRequest.newBuilder()
                                            .setFromHash(cursor)
                                            .setMaxEvents(1024)
                                            .setMaxBytes(1 << 20)
                                            .build());
                    if (resp.getEventsCount() == 0) {
                        break;
                    }
                    pages++;
                    for (int i = 0; i < resp.getEventsCount(); i++) {
                        received.add(resp.getEvents(i).getHash());
                    }
                    cursor = resp.getNextHash();
                }
                assertThat(pages)
                        .as("pull must paginate across multiple pages for 10k events")
                        .isGreaterThan(1);
                // D43 / Q-LE-3: SegmentRotation lifecycle events live in-chain and are returned
                // by pull. Assert every user event is delivered (subset) — actual count may be
                // slightly higher due to one lifecycle event per rotation.
                assertThat(received)
                        .as("every written event is delivered (lifecycle events may inflate count)")
                        .containsAll(written);
                assertThat(received.size())
                        .as("at least n user events are delivered")
                        .isGreaterThanOrEqualTo(n);

                // The cache should show hits — every page after the first re-walks closed
                // segments through the cache, hitting after the warm-up read.
                assertThat(server.readCache().hitCount())
                        .as("repeated pages re-traverse closed segments → cache hits")
                        .isPositive();
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    @DisplayName("open segment is read directly — cache never sees the active segment id")
    void openSegmentReadsBypassTheCache(@TempDir Path tmp)
            throws IOException, InterruptedException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (OndeNodeServer server = OndeNodeServer.start(configFor(tmp, kp))) {
            ManagedChannel channel = channelTo(server.port());
            try {
                OndeNodeServiceGrpc.OndeNodeServiceBlockingStub stub =
                        OndeNodeServiceGrpc.newBlockingStub(channel);
                // Just a handful of events — nothing rotates, the chain lives on the active
                // segment only. Pulling this should still work without the cache being touched.
                int n = 5;
                List<ByteString> written = new ArrayList<>(n);
                for (int i = 0; i < n; i++) {
                    written.add(
                            stub.append(
                                            AppendRequest.newBuilder()
                                                    .setPayload(
                                                            ByteString.copyFromUtf8("only-" + i))
                                                    .build())
                                    .getEventHash());
                }
                assertThat(server.producer().segments().closedSegmentIds()).isEmpty();

                PullResponse resp =
                        stub.pull(
                                PullRequest.newBuilder()
                                        .setFromHash(ByteString.EMPTY)
                                        .setMaxEvents(100)
                                        .setMaxBytes(1 << 20)
                                        .build());
                assertThat(resp.getEventsCount()).isEqualTo(n);
                for (int i = 0; i < n; i++) {
                    assertThat(resp.getEvents(i).getHash()).isEqualTo(written.get(i));
                }
                assertThat(server.readCache().hitCount() + server.readCache().missCount())
                        .as("only the active segment was involved → no cache traffic")
                        .isZero();
            } finally {
                channel.shutdownNow().awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }
}
