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

import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.ReplicateAck;
import io.onde.proto.ReplicateRequest;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.codec.OndeEventProtoCodec;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Primary-side outbound replication client (T6 §11.1). Holds one bidirectional gRPC stream to a
 * backup's {@code OndeNodeService.replicate}; sends each committed event and resolves a per-hash
 * {@link CompletableFuture} when the matching {@link ReplicateAck} arrives.
 *
 * <h2>Lifecycle</h2>
 *
 * <ol>
 *   <li>{@link #connect(ManagedChannel, String, int)} — opens the stream, returns immediately
 *   <li>{@link #replicateAndWaitAck(OndeEvent)} — non-blocking; returns a future the caller must
 *       {@code .get(...)} on to block for the SYNC ack
 *   <li>{@link #close()} — flushes the stream's outbound half-close, fails any unacked futures,
 *       releases the underlying channel
 * </ol>
 *
 * <h2>Concurrency</h2>
 *
 * <p>{@link #replicateAndWaitAck} is safe to call from any thread. Outbound writes to the gRPC
 * observer are serialised on an internal lock because gRPC stream observers are not thread-safe.
 * Inbound acks land on gRPC's internal executor (one at a time per stream); the {@link
 * ConcurrentHashMap} of pending futures handles cross-thread match-and-complete.
 *
 * <h2>Failure</h2>
 *
 * <p>If the backup closes the stream or returns {@code onError}, the client records the cause and
 * fails every subsequent {@code replicateAndWaitAck} immediately. Callers can then drop into
 * DEGRADED mode (next prompt) or surface a {@code WriteUnavailableException}.
 */
public final class ReplicationStreamClient implements AutoCloseable {

    private final ManagedChannel channel;
    private final String producerId;
    private final int shardId;
    private final ConcurrentHashMap<EventHash, CompletableFuture<Void>> pending =
            new ConcurrentHashMap<>();
    private final AtomicReference<Throwable> streamFailure = new AtomicReference<>();
    private final Object sendLock = new Object();
    private final StreamObserver<ReplicateRequest> requestStream;
    private volatile boolean closed;

    private ReplicationStreamClient(
            ManagedChannel channel,
            String producerId,
            int shardId,
            StreamObserver<ReplicateRequest> requestStream) {
        this.channel = channel;
        this.producerId = producerId;
        this.shardId = shardId;
        this.requestStream = requestStream;
    }

    /**
     * Open a replication stream to the backup reachable through {@code channel}. The channel is
     * owned by the returned client and closed on {@link #close()}.
     */
    public static ReplicationStreamClient connect(
            ManagedChannel channel, String producerId, int shardId) {
        Objects.requireNonNull(channel, "channel");
        Objects.requireNonNull(producerId, "producerId");
        OndeNodeServiceGrpc.OndeNodeServiceStub stub = OndeNodeServiceGrpc.newStub(channel);
        // Forward declaration so the inner observer can reference the enclosing client when
        // it needs to complete or fail pending futures.
        AtomicReference<ReplicationStreamClient> selfRef = new AtomicReference<>();
        StreamObserver<ReplicateRequest> requestStream =
                stub.replicate(
                        new StreamObserver<ReplicateAck>() {
                            @Override
                            public void onNext(ReplicateAck ack) {
                                ReplicationStreamClient self = selfRef.get();
                                if (self == null) {
                                    return;
                                }
                                EventHash h = new EventHash(ack.getEventHash().toByteArray());
                                CompletableFuture<Void> f = self.pending.remove(h);
                                if (f != null) {
                                    f.complete(null);
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                                ReplicationStreamClient self = selfRef.get();
                                if (self == null) {
                                    return;
                                }
                                self.streamFailure.compareAndSet(null, t);
                                self.failAllPending(t);
                            }

                            @Override
                            public void onCompleted() {
                                ReplicationStreamClient self = selfRef.get();
                                if (self == null) {
                                    return;
                                }
                                if (!self.pending.isEmpty()) {
                                    Throwable t =
                                            new IOException(
                                                    "backup half-closed the replication stream"
                                                            + " with "
                                                            + self.pending.size()
                                                            + " unacked events");
                                    self.streamFailure.compareAndSet(null, t);
                                    self.failAllPending(t);
                                }
                            }
                        });
        ReplicationStreamClient client =
                new ReplicationStreamClient(channel, producerId, shardId, requestStream);
        selfRef.set(client);
        return client;
    }

    /**
     * Send {@code event} to the backup and return a future that completes when the matching ack
     * arrives. Completes exceptionally if the stream has already failed or fails after this call.
     */
    public CompletableFuture<Void> replicateAndWaitAck(OndeEvent event) {
        Objects.requireNonNull(event, "event");
        if (closed) {
            return CompletableFuture.failedFuture(new IOException("replication stream is closed"));
        }
        Throwable existing = streamFailure.get();
        if (existing != null) {
            return CompletableFuture.failedFuture(existing);
        }
        CompletableFuture<Void> ack = new CompletableFuture<>();
        // Register before send so an immediate ack (faster than this thread continues) finds
        // the entry and completes it.
        pending.put(event.hash(), ack);
        ReplicateRequest req =
                ReplicateRequest.newBuilder()
                        .setProducerId(producerId)
                        .setShardId(shardId)
                        .setEvent(OndeEventProtoCodec.toProto(event))
                        .build();
        try {
            synchronized (sendLock) {
                requestStream.onNext(req);
            }
        } catch (RuntimeException t) {
            // Send failed locally — remove our entry and fail the future.
            pending.remove(event.hash());
            streamFailure.compareAndSet(null, t);
            ack.completeExceptionally(t);
        }
        return ack;
    }

    /** True once {@link #close()} has been invoked or the backend stream has failed. */
    public boolean isFailed() {
        return closed || streamFailure.get() != null;
    }

    /**
     * Number of replication events sent but not yet acked (or failed). Sourced from the live
     * pending map so the counter cannot drift relative to actual in-flight state (prompt 02.10, Gap
     * E). Drives the {@code onde.replication.in_flight_count} gauge.
     */
    public int inFlightCount() {
        return pending.size();
    }

    /**
     * Bind {@code onde.replication.in_flight_count} on {@code registry}, tagged with the producer
     * id and the supplied {@code backupNodeId} so each primary→backup pair gets its own series. A
     * persistent non-zero value during steady-state writes means a backup is unable to ack —
     * usually a stuck stream (T6 §11.1).
     */
    public void registerMetrics(MeterRegistry registry, String backupNodeId) {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(backupNodeId, "backupNodeId");
        Tags tags =
                Tags.of(
                        "producer_id",
                        producerId,
                        "shard_id",
                        Integer.toString(shardId),
                        "backup_node_id",
                        backupNodeId);
        Gauge.builder("onde.replication.in_flight_count", this, c -> (double) c.inFlightCount())
                .description(
                        "Replication events sent to this backup but not yet acked. A non-zero"
                                + " steady-state value indicates the backup has stalled — the"
                                + " primary's grace period will eventually trip into DEGRADED.")
                .tags(tags)
                .register(registry);
    }

    private void failAllPending(Throwable t) {
        // Drain the map so concurrent put → remove doesn't leave orphans behind. Each future
        // is completed at most once thanks to CompletableFuture's own semantics.
        for (Map.Entry<EventHash, CompletableFuture<Void>> e : pending.entrySet()) {
            e.getValue().completeExceptionally(t);
        }
        pending.clear();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        // Half-close our send side so the backup observes an orderly stream termination.
        try {
            synchronized (sendLock) {
                requestStream.onCompleted();
            }
        } catch (RuntimeException ignored) {
            // best-effort
        }
        // Fail any still-pending acks — the channel is going away.
        failAllPending(new IOException("replication client closed"));
        channel.shutdown();
        try {
            if (!channel.awaitTermination(2, TimeUnit.SECONDS)) {
                channel.shutdownNow();
            }
        } catch (InterruptedException e) {
            channel.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
