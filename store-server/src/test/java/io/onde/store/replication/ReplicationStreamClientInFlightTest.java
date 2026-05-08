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
package io.onde.store.replication;

import static org.assertj.core.api.Assertions.assertThat;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.ReplicateAck;
import io.onde.proto.ReplicateRequest;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit-level coverage for {@code onde.replication.in_flight_count} (prompt 02.10, Gap E). Uses a
 * real Netty gRPC server that NEVER acks so the primary's pending map can be observed mid-flight.
 */
class ReplicationStreamClientInFlightTest {

    @Test
    void inFlightCounterTracksReplications(@TempDir Path tmp) throws Exception {
        StallingReplicateService stall = new StallingReplicateService(2);
        Server server = NettyServerBuilder.forPort(0).addService(stall).build().start();

        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext primary =
                ProducerContext.open(tmp.resolve("primary"), "p1", 0, 1L << 20, kp)) {
            ManagedChannel channel =
                    NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
                            .usePlaintext()
                            .build();
            try (ReplicationStreamClient client =
                    ReplicationStreamClient.connect(channel, "p1", 0)) {
                assertThat(client.inFlightCount()).isZero();

                OndeEvent e1 = primary.writeEvent("a".getBytes());
                OndeEvent e2 = primary.writeEvent("b".getBytes());
                CompletableFuture<Void> ack1 = client.replicateAndWaitAck(e1);
                CompletableFuture<Void> ack2 = client.replicateAndWaitAck(e2);

                assertThat(stall.received.await(2, TimeUnit.SECONDS)).isTrue();
                assertThat(client.inFlightCount()).isEqualTo(2);
                assertThat(ack1.isDone()).isFalse();
                assertThat(ack2.isDone()).isFalse();
            }
        } finally {
            server.shutdownNow();
            server.awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void inFlightCounterDecrementsOnFailure(@TempDir Path tmp) throws Exception {
        StallingReplicateService stall = new StallingReplicateService(1);
        Server server = NettyServerBuilder.forPort(0).addService(stall).build().start();

        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext primary =
                ProducerContext.open(tmp.resolve("primary"), "p1", 0, 1L << 20, kp)) {
            ManagedChannel channel =
                    NettyChannelBuilder.forAddress("127.0.0.1", server.getPort())
                            .usePlaintext()
                            .build();
            ReplicationStreamClient client = ReplicationStreamClient.connect(channel, "p1", 0);
            try {
                OndeEvent e = primary.writeEvent("a".getBytes());
                CompletableFuture<Void> ack = client.replicateAndWaitAck(e);
                assertThat(stall.received.await(2, TimeUnit.SECONDS)).isTrue();
                assertThat(client.inFlightCount()).isEqualTo(1);
                // Closing the client fails all pending — counter drops to zero.
                client.close();
                assertThat(ack).isCompletedExceptionally();
                assertThat(client.inFlightCount()).isZero();
            } finally {
                server.shutdownNow();
                server.awaitTermination(2, TimeUnit.SECONDS);
            }
        }
    }

    /**
     * Netty backup that swallows incoming {@link ReplicateRequest}s and never sends an ack. The
     * stream stays open; the primary's pending map fills up.
     */
    private static final class StallingReplicateService
            extends OndeNodeServiceGrpc.OndeNodeServiceImplBase {
        final CountDownLatch received;

        StallingReplicateService(int expected) {
            this.received = new CountDownLatch(expected);
        }

        @Override
        public StreamObserver<ReplicateRequest> replicate(StreamObserver<ReplicateAck> response) {
            return new StreamObserver<>() {
                @Override
                public void onNext(ReplicateRequest value) {
                    received.countDown();
                    // Deliberately no ack.
                }

                @Override
                public void onError(Throwable t) {}

                @Override
                public void onCompleted() {
                    response.onCompleted();
                }
            };
        }
    }
}
