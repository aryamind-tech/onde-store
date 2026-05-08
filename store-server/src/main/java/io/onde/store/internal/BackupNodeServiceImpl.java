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

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.HeartbeatRequest;
import io.onde.proto.HeartbeatResponse;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.PullRequest;
import io.onde.proto.PullResponse;
import io.onde.proto.ReplicateAck;
import io.onde.proto.ReplicateRequest;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.ReplicationException;
import io.onde.protocol.producer.WriteResult;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.BackupNodeServer;
import io.onde.store.health.DiskFullException;
import io.onde.store.health.DiskSpaceGuard;
import io.onde.store.health.NodeHealthState;
import io.onde.store.health.NodeNotWritableException;
import io.onde.store.internal.read.PullHandler;
import io.onde.store.internal.replication.MultiBackupReplicationManager;
import io.onde.store.producer.ProducerContext;
import io.onde.store.replication.WriteUnavailableException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Backup-side gRPC service. Implements only {@code replicate} and {@code heartbeat}; rejects
 * client-facing {@code append} and {@code pull} with {@link Status#UNAVAILABLE} as required by T6
 * §11.1 ("All reads go to primary always. Backup promotes and becomes primary on failure") and the
 * prompt's anti-pattern: "Don't let backup accept writes from clients directly — only from primary
 * replication".
 *
 * <p>For each incoming {@link ReplicateRequest} the handler:
 *
 * <ol>
 *   <li>Decodes the wire {@code OndeEventProto} back into an in-memory {@link OndeEvent}
 *   <li>Calls {@link ProducerContext#appendReplicatedEvent(OndeEvent)}, which validates chain
 *       continuity (parent_hash must equal the local head) and atomically swaps the head
 *   <li>Emits a {@link ReplicateAck} carrying the event hash and the configured node id, so the
 *       primary can match the ack to its outstanding {@link
 *       io.onde.store.replication.ReplicationStreamClient} future
 * </ol>
 *
 * <p>If validation fails the handler closes the stream with {@link Status#FAILED_PRECONDITION} — a
 * chain break is unrecoverable for this stream and forces the primary to investigate.
 */
public final class BackupNodeServiceImpl extends OndeNodeServiceGrpc.OndeNodeServiceImplBase {

    private final ProducerContext follower;
    private final HybridLogicalClock clock;
    private final String nodeId;
    private final PullHandler pullHandler;

    /**
     * Optional operational guards (prompt 02.10, Gap A — backup parity with primary). When wired,
     * every {@code replicate.onNext} runs disk + node-health checks before touching storage. Null
     * in legacy two-arg/three-arg constructor wirings.
     */
    private final DiskSpaceGuard diskSpaceGuard;

    private final NodeHealthState nodeHealth;

    /**
     * Counts wire-stamped events whose recomputed hash differs from the stored hash (prompt 02.10,
     * Gap D). Exposed via {@link #replicationHashMismatchCount} so {@link BackupNodeServer} can
     * register the {@code onde.replication.hash_mismatch.count} gauge without coupling this class
     * to Micrometer.
     */
    private final AtomicLong replicationHashMismatchCount = new AtomicLong();

    private final AtomicBoolean promoted = new AtomicBoolean(false);

    /**
     * Multi-backup replication manager attached post-promotion (prompt 02.07). When non-null and
     * the node has been {@link #promote() promoted}, every successful local write is fanned out to
     * the remaining backups before the ack is returned.
     */
    private final AtomicReference<MultiBackupReplicationManager> postPromotionMultiBackup =
            new AtomicReference<>();

    private final Object writeLock = new Object();

    public BackupNodeServiceImpl(
            ProducerContext follower, HybridLogicalClock clock, String nodeId) {
        this(follower, clock, nodeId, null);
    }

    public BackupNodeServiceImpl(
            ProducerContext follower,
            HybridLogicalClock clock,
            String nodeId,
            PullHandler pullHandler) {
        this(follower, clock, nodeId, pullHandler, null, null);
    }

    /**
     * Full constructor — accepts the prompt 02.10 operational guards ({@link DiskSpaceGuard},
     * {@link NodeHealthState}) which gate the {@code replicate} handler before any segment write.
     * Either guard may be {@code null} for legacy wirings; a null guard is silently skipped.
     */
    public BackupNodeServiceImpl(
            ProducerContext follower,
            HybridLogicalClock clock,
            String nodeId,
            PullHandler pullHandler,
            DiskSpaceGuard diskSpaceGuard,
            NodeHealthState nodeHealth) {
        this.follower = Objects.requireNonNull(follower, "follower");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        this.pullHandler = pullHandler;
        this.diskSpaceGuard = diskSpaceGuard;
        this.nodeHealth = nodeHealth;
    }

    /** Hash-mismatch detections since process start. Used by metrics + tests. */
    public long replicationHashMismatchCount() {
        return replicationHashMismatchCount.get();
    }

    /**
     * Flip this service from backup to primary. After this call, {@link #append} accepts client
     * writes via the underlying producer, and {@link #replicate} continues to accept any in-flight
     * messages from the (now demoted) prior primary as normal — those will fail the
     * chain-continuity check on the producer side and surface as {@code FAILED_PRECONDITION}, which
     * is the correct behaviour: we must not accept replicated events after assuming primary role.
     */
    public void promote() {
        // D43 / F-8: install the SegmentRotation lifecycle-event emitter on the underlying
        // ProducerContext as part of the promotion sequence. Sequencing rationale:
        //   1. By the time promote() is called, the prior primary has been declared dead by the
        //      cluster coordinator and replication-receive on this backup is quiescent. Installing
        //      the emitter cannot cause a follower-style emission because no replication event is
        //      in-flight.
        //   2. Install BEFORE flipping the promoted flag. Once promoted=true, client appends start
        //      flowing through follower.writeEvent → ProducerContext.doWrite, which can trigger
        //      rotation. The emitter must be in place by then.
        // Idempotent — calling promote() multiple times re-installs the same emitter reference.
        follower.enableLifecycleEmission();
        promoted.set(true);
    }

    /** Whether this backup has been promoted to primary. */
    public boolean isPromoted() {
        return promoted.get();
    }

    /**
     * Attach a multi-backup replication manager that takes effect once this node has been {@link
     * #promote() promoted}. Wired by the cluster-aware promotion callback so that the just-promoted
     * primary can fan-out subsequent writes to the remaining backups (T6 §11.1, prompt 02.07).
     * Returns the previously-attached manager (or {@code null}) so the caller can close it on
     * replacement.
     */
    public MultiBackupReplicationManager attachMultiBackup(MultiBackupReplicationManager mbrm) {
        return postPromotionMultiBackup.getAndSet(mbrm);
    }

    /** The multi-backup replication manager currently attached, or {@code null}. */
    public MultiBackupReplicationManager multiBackup() {
        return postPromotionMultiBackup.get();
    }

    @Override
    public void append(AppendRequest request, StreamObserver<AppendResponse> response) {
        if (!promoted.get()) {
            response.onError(
                    Status.UNAVAILABLE
                            .withDescription(
                                    "this node is a backup — connect to the primary to write")
                            .asRuntimeException());
            return;
        }
        // After promotion, write through the (formerly follower) producer. If a multi-backup
        // manager has been attached (prompt 02.07), fan the event out to the remaining
        // backups; otherwise the write is LOCAL.
        try {
            byte[] token =
                    request.getIdempotencyToken().isEmpty()
                            ? null
                            : request.getIdempotencyToken().toByteArray();
            byte[] payload = request.getPayload().toByteArray();
            WriteResult result;
            synchronized (writeLock) {
                result = follower.writeEvent(payload, token);
            }
            AppendResponse.Durability durability = AppendResponse.Durability.LOCAL;
            MultiBackupReplicationManager mbrm = postPromotionMultiBackup.get();
            if (mbrm != null && result instanceof WriteResult.Written written) {
                try {
                    durability = mbrm.replicateToAll(written.event());
                } catch (WriteUnavailableException e) {
                    response.onError(
                            Status.UNAVAILABLE
                                    .withDescription(e.getMessage())
                                    .withCause(e)
                                    .asRuntimeException());
                    return;
                }
            }
            response.onNext(
                    AppendResponse.newBuilder()
                            .setEventHash(ByteString.copyFrom(result.eventHash().toByteArray()))
                            .setDurability(durability)
                            .setThrottleHint(AppendResponse.WriteThrottleHint.NONE)
                            .build());
            response.onCompleted();
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription(
                                    "append (post-promotion) failed: "
                                            + t.getMessage()
                                            + " ("
                                            + t.getClass().getSimpleName()
                                            + ")")
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    @Override
    public void pull(PullRequest request, StreamObserver<PullResponse> response) {
        if (!promoted.get()) {
            response.onError(
                    Status.UNAVAILABLE
                            .withDescription(
                                    "this node is a backup — read from the primary (T6 §11.1)")
                            .asRuntimeException());
            return;
        }
        // After promotion, route reads through the same PullHandler the primary uses — same
        // walk semantics, same closed-segment read cache (T19).
        try {
            PullResponse out =
                    pullHandler != null ? pullHandler.handle(request) : fallbackPull(request);
            response.onNext(out);
            response.onCompleted();
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription(
                                    "pull (post-promotion) failed: "
                                            + t.getMessage()
                                            + " ("
                                            + t.getClass().getSimpleName()
                                            + ")")
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    private PullResponse fallbackPull(PullRequest request) {
        com.google.protobuf.ByteString fromHashBs = request.getFromHash();
        io.onde.protocol.event.EventHash fromHash =
                fromHashBs.isEmpty()
                        ? io.onde.protocol.event.EventHash.GENESIS
                        : new io.onde.protocol.event.EventHash(fromHashBs.toByteArray());
        int maxEvents = request.getMaxEvents() <= 0 ? 1000 : request.getMaxEvents();
        int maxBytes = request.getMaxBytes() <= 0 ? 1 << 20 : request.getMaxBytes();
        PullResponse.Builder builder = PullResponse.newBuilder();
        int collected = 0;
        int byteBudget = 0;
        io.onde.protocol.event.EventHash lastHash = fromHash;
        boolean inRange = fromHash.equals(io.onde.protocol.event.EventHash.GENESIS);
        for (java.util.Iterator<OndeEvent> it = follower.events(); it.hasNext(); ) {
            OndeEvent e = it.next();
            if (!inRange) {
                if (e.parentHash().equals(fromHash)) {
                    inRange = true;
                } else {
                    continue;
                }
            }
            io.onde.proto.OndeEventProto proto = OndeNodeServiceImpl.toProto(e);
            int size = proto.getSerializedSize();
            if (collected > 0 && byteBudget + size > maxBytes) {
                break;
            }
            builder.addEvents(proto);
            byteBudget += size;
            collected++;
            lastHash = e.hash();
            if (collected >= maxEvents) {
                break;
            }
        }
        builder.setNextHash(ByteString.copyFrom(lastHash.toByteArray()));
        return builder.build();
    }

    @Override
    public void heartbeat(HeartbeatRequest request, StreamObserver<HeartbeatResponse> response) {
        try {
            clock.update(request.getHlc());
            long serverHlc = clock.now();
            response.onNext(HeartbeatResponse.newBuilder().setServerHlc(serverHlc).build());
            response.onCompleted();
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription(
                                    "heartbeat failed: "
                                            + t.getMessage()
                                            + " ("
                                            + t.getClass().getSimpleName()
                                            + ")")
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    @Override
    public StreamObserver<ReplicateRequest> replicate(StreamObserver<ReplicateAck> response) {
        return new StreamObserver<>() {
            @Override
            public void onNext(ReplicateRequest req) {
                try {
                    // Operational guards (prompt 02.10, Gap A) — must run BEFORE any storage
                    // touch so a disk-full or corrupted backup fails loudly via the stream
                    // instead of silently mis-acking.
                    if (diskSpaceGuard != null) {
                        try {
                            diskSpaceGuard.enforceWritable();
                        } catch (DiskFullException e) {
                            response.onError(
                                    Status.RESOURCE_EXHAUSTED
                                            .withDescription(e.getMessage())
                                            .withCause(e)
                                            .asRuntimeException());
                            return;
                        }
                    }
                    if (nodeHealth != null) {
                        try {
                            nodeHealth.enforceWritable();
                        } catch (NodeNotWritableException e) {
                            response.onError(
                                    Status.FAILED_PRECONDITION
                                            .withDescription(e.getMessage())
                                            .withCause(e)
                                            .asRuntimeException());
                            return;
                        }
                    }
                    OndeEvent event = OndeNodeServiceImpl.fromProto(req.getEvent());
                    follower.appendReplicatedEvent(event);
                    // Per T6 spec: ack carries (eventHash, fsynced). We propagate fsynced=true
                    // when the follower's fsync mode is PER_WRITE, otherwise false. For now the
                    // follower's fsync runs through ProducerContext.applyFsyncPolicy, so we
                    // conservatively report fsynced based on the configured mode.
                    boolean fsynced =
                            follower.fsyncMode() == io.onde.protocol.producer.FsyncMode.PER_WRITE;
                    response.onNext(
                            ReplicateAck.newBuilder()
                                    .setEventHash(ByteString.copyFrom(event.hash().toByteArray()))
                                    .setFsynced(fsynced)
                                    .setReplicaNodeId(nodeId)
                                    .build());
                } catch (ReplicationException.HashMismatch e) {
                    // Wire-stamped hash differed from the recomputed preimage hash (prompt
                    // 02.10, Gap D). Count it for the operator-visible counter and close the
                    // stream — the primary will surface DEGRADED.
                    replicationHashMismatchCount.incrementAndGet();
                    response.onError(
                            Status.FAILED_PRECONDITION
                                    .withDescription(
                                            "backup hash mismatch on receive: " + e.getMessage())
                                    .withCause(e)
                                    .asRuntimeException());
                } catch (ReplicationException e) {
                    // Chain break — the primary and backup have diverged. Surface clearly so
                    // the primary can fail loudly rather than continuing to send into a
                    // broken stream.
                    response.onError(
                            Status.FAILED_PRECONDITION
                                    .withDescription("backup chain break: " + e.getMessage())
                                    .withCause(e)
                                    .asRuntimeException());
                } catch (Throwable t) {
                    response.onError(
                            Status.INTERNAL
                                    .withDescription(
                                            "replicate failed: "
                                                    + t.getMessage()
                                                    + " ("
                                                    + t.getClass().getSimpleName()
                                                    + ")")
                                    .withCause(t)
                                    .asRuntimeException());
                }
            }

            @Override
            public void onError(Throwable t) {
                // Primary dropped — nothing to do; the bidi stream is already done.
            }

            @Override
            public void onCompleted() {
                response.onCompleted();
            }
        };
    }
}
