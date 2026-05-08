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

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.onde.proto.AppendRequest;
import io.onde.proto.AppendResponse;
import io.onde.proto.HeartbeatRequest;
import io.onde.proto.HeartbeatResponse;
import io.onde.proto.NodeHealthMode;
import io.onde.proto.OndeEventProto;
import io.onde.proto.OndeNodeServiceGrpc;
import io.onde.proto.PullRequest;
import io.onde.proto.PullResponse;
import io.onde.proto.ReplicateAck;
import io.onde.proto.ReplicateRequest;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.WriteResult;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.cas.CasStoreException;
import io.onde.store.coordination.ActiveSetMembershipCheck;
import io.onde.store.coordination.PrimarySelfCheck;
import io.onde.store.health.DiskFullException;
import io.onde.store.health.DiskSpaceGuard;
import io.onde.store.health.NodeHealthState;
import io.onde.store.health.NodeNotWritableException;
import io.onde.store.migration.MigrationFreeze;
import io.onde.store.migration.MigrationFreezeException;
import io.onde.store.producer.ProducerContext;
import io.onde.store.read.PullHandler;
import io.onde.store.replication.GracePeriodManager;
import io.onde.store.replication.MultiBackupReplicationManager;
import io.onde.store.replication.ReplicationStreamClient;
import io.onde.store.replication.WriteUnavailableException;
import java.time.Duration;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Server-side implementation of {@link OndeNodeServiceGrpc.OndeNodeServiceImplBase}. Wires gRPC
 * requests onto the in-process {@link ProducerContext} and {@link HybridLogicalClock}.
 *
 * <h2>Append</h2>
 *
 * <p>Trusts the server-resident producer to compute parent_hash, hlc, signature, and
 * producer_key_fingerprint. Of the {@link AppendRequest} fields, only {@code payload} and {@code
 * idempotency_token} are honoured today — the others are advisory wire space reserved for the
 * future cross-org write path where clients sign their own events. Calls into {@link
 * ProducerContext#writeEvent(byte[], byte[])} are serialised on a per-instance lock because the
 * producer is single-writer (see its javadoc).
 *
 * <h2>Pull</h2>
 *
 * <p>Delegates to {@link PullHandler}, which walks closed segments through the {@link
 * io.onde.store.read.ReadCache} (T19) and reads the active segment directly from its mmap. If no
 * {@code PullHandler} is supplied (legacy two-arg constructor), falls back to a linear scan over
 * {@link ProducerContext#events()}.
 *
 * <h2>Heartbeat</h2>
 *
 * <p>Plain HLC merge — receive caller's HLC into the local clock, return a fresh tick. Used by Phi
 * Accrual on backups (T6 §10.1).
 */
public final class OndeNodeServiceImpl extends OndeNodeServiceGrpc.OndeNodeServiceImplBase {

    /** Default time the primary waits for a backup ack before declaring the stream failed. */
    public static final Duration DEFAULT_REPLICATION_TIMEOUT = Duration.ofSeconds(5);

    private final ProducerContext producer;
    private final HybridLogicalClock clock;
    private final ReplicationStreamClient replication;
    private final GracePeriodManager gracePeriod;
    private final MultiBackupReplicationManager multiBackup;
    private final PrimarySelfCheck selfCheck;
    private final ActiveSetMembershipCheck membershipCheck;
    private final DiskSpaceGuard diskSpaceGuard;
    private final NodeHealthState nodeHealth;
    private final MigrationFreeze migrationFreeze;
    private final Duration replicationTimeout;
    private final PullHandler pullHandler;

    /** Single-writer lock for {@code producer.writeEvent}. */
    private final Object writeLock = new Object();

    public OndeNodeServiceImpl(ProducerContext producer, HybridLogicalClock clock) {
        this(producer, clock, null, null, null, DEFAULT_REPLICATION_TIMEOUT, null);
    }

    /**
     * Migration-aware constructor (T15, prompt 04.05). Wires the per-node {@link MigrationFreeze}
     * so the append path bounces writes once the source has entered the FREEZING phase.
     */
    public OndeNodeServiceImpl(
            ProducerContext producer,
            HybridLogicalClock clock,
            ReplicationStreamClient replication,
            GracePeriodManager gracePeriod,
            MultiBackupReplicationManager multiBackup,
            PrimarySelfCheck selfCheck,
            ActiveSetMembershipCheck membershipCheck,
            DiskSpaceGuard diskSpaceGuard,
            NodeHealthState nodeHealth,
            MigrationFreeze migrationFreeze,
            Duration replicationTimeout,
            PullHandler pullHandler) {
        this.producer = Objects.requireNonNull(producer, "producer");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.replication = replication;
        this.gracePeriod = gracePeriod;
        this.multiBackup = multiBackup;
        this.selfCheck = selfCheck;
        this.membershipCheck = membershipCheck;
        this.diskSpaceGuard = diskSpaceGuard;
        this.nodeHealth = nodeHealth;
        this.migrationFreeze = migrationFreeze;
        this.replicationTimeout = Objects.requireNonNull(replicationTimeout, "replicationTimeout");
        this.pullHandler = pullHandler;
    }

    /**
     * @param replication if non-null AND {@code gracePeriod} is null, every successful local write
     *     is forwarded synchronously and durability becomes {@link
     *     AppendResponse.Durability#REGIONAL} on ack; on failure surfaces as {@code
     *     Status.UNAVAILABLE}
     * @param gracePeriod if non-null, replication is delegated to the manager which implements the
     *     full HEALTHY/DEGRADED/WRITE_BLOCKED state machine of T6 §11.1 — durability follows the
     *     manager's decision and {@link WriteUnavailableException} is surfaced as {@code
     *     Status.UNAVAILABLE} once the grace period expires
     * @param selfCheck if non-null, runs before each ack — if etcd shows a newer generation than
     *     this node's, the write is refused with {@code Status.FAILED_PRECONDITION} (invariant I4
     *     fencing, T6 §10.2)
     * @param replicationTimeout per-event timeout for the simple (no grace-period) path
     */
    public OndeNodeServiceImpl(
            ProducerContext producer,
            HybridLogicalClock clock,
            ReplicationStreamClient replication,
            GracePeriodManager gracePeriod,
            PrimarySelfCheck selfCheck,
            Duration replicationTimeout,
            PullHandler pullHandler) {
        this(
                producer,
                clock,
                replication,
                gracePeriod,
                null,
                selfCheck,
                replicationTimeout,
                pullHandler);
    }

    /**
     * Three-node cluster constructor — accepts a {@link MultiBackupReplicationManager} for the
     * fan-out path (prompt 02.07). When {@code multiBackup} is non-null it takes precedence over
     * {@code gracePeriod} and {@code replication}; pass {@code null} for the older single-backup
     * wirings.
     */
    public OndeNodeServiceImpl(
            ProducerContext producer,
            HybridLogicalClock clock,
            ReplicationStreamClient replication,
            GracePeriodManager gracePeriod,
            MultiBackupReplicationManager multiBackup,
            PrimarySelfCheck selfCheck,
            Duration replicationTimeout,
            PullHandler pullHandler) {
        this(
                producer,
                clock,
                replication,
                gracePeriod,
                multiBackup,
                selfCheck,
                /* membershipCheck */ null,
                /* diskSpaceGuard */ null,
                /* nodeHealth */ null,
                replicationTimeout,
                pullHandler);
    }

    /**
     * Operational-guards constructor — adds the prompt 02.08 guards (active-set membership check,
     * disk-space guard, node-health state). Each guard is optional; when wired they run in front of
     * every write in the fixed order: disk → node-health → primary self-check → active-set
     * membership → producer.writeEvent.
     */
    public OndeNodeServiceImpl(
            ProducerContext producer,
            HybridLogicalClock clock,
            ReplicationStreamClient replication,
            GracePeriodManager gracePeriod,
            MultiBackupReplicationManager multiBackup,
            PrimarySelfCheck selfCheck,
            ActiveSetMembershipCheck membershipCheck,
            DiskSpaceGuard diskSpaceGuard,
            NodeHealthState nodeHealth,
            Duration replicationTimeout,
            PullHandler pullHandler) {
        this(
                producer,
                clock,
                replication,
                gracePeriod,
                multiBackup,
                selfCheck,
                membershipCheck,
                diskSpaceGuard,
                nodeHealth,
                /* migrationFreeze */ null,
                replicationTimeout,
                pullHandler);
    }

    @Override
    public void append(AppendRequest request, StreamObserver<AppendResponse> response) {
        try {
            // Operational guards run BEFORE any spec-level checks because they reflect
            // hardware/process health (T3 fault model) — there's no point asking etcd whether
            // we're still primary if our disk is full or our segments are corrupt.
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
            // Fencing token check before doing any work — refuse the write loudly if a newer
            // primary has been elected. Per T29, an etcd outage is treated as "continue on
            // existing generation" rather than freezing the data plane.
            if (selfCheck != null) {
                PrimarySelfCheck.Outcome outcome = selfCheck.verify();
                if (outcome == PrimarySelfCheck.Outcome.FENCED) {
                    String detail = selfCheck.lastFencingDetail();
                    response.onError(
                            Status.FAILED_PRECONDITION
                                    .withDescription(
                                            detail.isEmpty()
                                                    ? "FENCED: primary generation superseded"
                                                            + " (T6 §10.2)."
                                                    : detail)
                                    .asRuntimeException());
                    return;
                }
            }
            // Active-set membership — runtime guard against a reconfiguration that excluded
            // this node (prompt 02.07b, invariant I-AS-3). Reads from the in-memory cache
            // kept fresh by ActiveSetManager's etcd watch; no etcd round-trip on the hot path.
            if (membershipCheck != null) {
                ActiveSetMembershipCheck.Outcome outcome = membershipCheck.verify();
                if (outcome == ActiveSetMembershipCheck.Outcome.FENCED) {
                    response.onError(
                            Status.FAILED_PRECONDITION
                                    .withDescription(membershipCheck.lastFencingDetail())
                                    .asRuntimeException());
                    return;
                }
            }
            byte[] token =
                    request.getIdempotencyToken().isEmpty()
                            ? null
                            : request.getIdempotencyToken().toByteArray();
            byte[] payload = request.getPayload().toByteArray();

            WriteResult result;
            synchronized (writeLock) {
                // Migration freeze (T15, prompt 04.05) — checked INSIDE the writer lock so the
                // freeze→drain handshake (see freezeAndDrain) is race-free: once the orchestrator
                // takes the lock and flips the flag, every future acquirer sees frozen=true here
                // and bounces before any writeEvent runs.
                if (migrationFreeze != null) {
                    try {
                        migrationFreeze.enforceWritable();
                    } catch (MigrationFreezeException e) {
                        response.onError(
                                Status.FAILED_PRECONDITION
                                        .withDescription(MigrationFreezeException.FREEZE_DETAIL)
                                        .withCause(e)
                                        .asRuntimeException());
                        return;
                    }
                }
                result = producer.writeEvent(payload, token);
            }

            AppendResponse.Durability durability;
            if (multiBackup != null && result instanceof WriteResult.Written written) {
                // Three-node fan-out path (prompt 02.07). REGIONAL only when ALL backups
                // ack — invariant I-3N-1, never one-of-N quorum.
                try {
                    durability = multiBackup.replicateToAll(written.event());
                } catch (WriteUnavailableException e) {
                    response.onError(
                            Status.UNAVAILABLE
                                    .withDescription(e.getMessage())
                                    .withCause(e)
                                    .asRuntimeException());
                    return;
                }
            } else if (gracePeriod != null && result instanceof WriteResult.Written written) {
                // Full T6 §11.1 path: HEALTHY → REGIONAL, DEGRADED → DEGRADED + queue,
                // WRITE_BLOCKED → throw WriteUnavailableException.
                try {
                    durability = gracePeriod.handleLocalCommit(written.event());
                } catch (WriteUnavailableException e) {
                    response.onError(
                            Status.UNAVAILABLE
                                    .withDescription(e.getMessage())
                                    .withCause(e)
                                    .asRuntimeException());
                    return;
                }
            } else if (replication != null && result instanceof WriteResult.Written written) {
                // Simple SYNC replication path (no grace-period state machine). Used by tests
                // and by the simpler two-node deployment where DEGRADED tracking isn't needed.
                try {
                    replication
                            .replicateAndWaitAck(written.event())
                            .get(replicationTimeout.toMillis(), TimeUnit.MILLISECONDS);
                    durability = AppendResponse.Durability.REGIONAL;
                } catch (TimeoutException e) {
                    response.onError(
                            Status.UNAVAILABLE
                                    .withDescription(
                                            "backup did not ack within "
                                                    + replicationTimeout.toMillis()
                                                    + "ms — write is local-only")
                                    .withCause(e)
                                    .asRuntimeException());
                    return;
                } catch (ExecutionException e) {
                    response.onError(
                            Status.UNAVAILABLE
                                    .withDescription(
                                            "replication failed: " + e.getCause().getMessage())
                                    .withCause(e.getCause())
                                    .asRuntimeException());
                    return;
                }
            } else {
                // No backup configured (single-node) or this was a deduplicated write
                // (already replicated on its first commit) → LOCAL durability.
                durability = AppendResponse.Durability.LOCAL;
            }
            response.onNext(
                    AppendResponse.newBuilder()
                            .setEventHash(ByteString.copyFrom(result.eventHash().toByteArray()))
                            .setDurability(durability)
                            .setThrottleHint(AppendResponse.WriteThrottleHint.NONE)
                            .build());
            response.onCompleted();
        } catch (CasStoreException e) {
            // Storage-layer failure (RocksDB I/O, exhausted FDs, corrupt DB) is unrecoverable
            // for this node — escalate to FAILED so future appends short-circuit on the
            // node-health guard and operators see the mode in metrics / heartbeats. Surface
            // INTERNAL with a descriptive message so the client knows the write didn't land
            // (prompt 02.10, Gap B).
            if (nodeHealth != null) {
                nodeHealth.enterFailed("CasStore failure: " + e.getMessage(), e);
            }
            response.onError(
                    Status.INTERNAL
                            .withDescription(
                                    "node entered FAILED mode: storage error: "
                                            + e.getMessage()
                                            + " ("
                                            + e.getClass().getSimpleName()
                                            + ")")
                            .withCause(e)
                            .asRuntimeException());
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription(
                                    "append failed: "
                                            + t.getMessage()
                                            + " ("
                                            + t.getClass().getSimpleName()
                                            + ")")
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    /**
     * Atomically flip the migration freeze flag while holding the writer lock (T15, prompt 04.05).
     * Combined with the in-lock {@link MigrationFreeze#enforceWritable()} check on the append path,
     * this guarantees the freeze→drain handshake: any in-flight {@code writeEvent} runs to
     * completion (it already holds the lock); subsequent acquirers observe {@code frozen=true} and
     * bounce. Called by {@link io.onde.store.migration.MigrationOrchestrator} on the {@code IDLE →
     * FREEZING} transition.
     */
    public void freezeAndDrain(MigrationFreeze freeze) {
        Objects.requireNonNull(freeze, "freeze");
        synchronized (writeLock) {
            freeze.freeze();
        }
    }

    @Override
    public void pull(PullRequest request, StreamObserver<PullResponse> response) {
        try {
            PullResponse out =
                    pullHandler != null ? pullHandler.handle(request) : fallbackPull(request);
            response.onNext(out);
            response.onCompleted();
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription(
                                    "pull failed: "
                                            + t.getMessage()
                                            + " ("
                                            + t.getClass().getSimpleName()
                                            + ")")
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    /**
     * Linear scan over the full chain. Used when no {@link PullHandler} (and therefore no read
     * cache) has been wired — typically the simpler {@link #OndeNodeServiceImpl(ProducerContext,
     * HybridLogicalClock)} two-arg constructor that tests still rely on.
     */
    private PullResponse fallbackPull(PullRequest request) {
        ByteString fromHashBs = request.getFromHash();
        EventHash fromHash =
                fromHashBs.isEmpty() ? EventHash.GENESIS : new EventHash(fromHashBs.toByteArray());
        int maxEvents = request.getMaxEvents() <= 0 ? 1000 : request.getMaxEvents();
        int maxBytes = request.getMaxBytes() <= 0 ? 1 << 20 : request.getMaxBytes();
        PullResponse.Builder builder = PullResponse.newBuilder();
        int collected = 0;
        int byteBudget = 0;
        EventHash lastHash = fromHash;
        boolean inRange = fromHash.equals(EventHash.GENESIS);
        for (Iterator<OndeEvent> it = producer.events(); it.hasNext(); ) {
            OndeEvent e = it.next();
            if (!inRange) {
                if (e.parentHash().equals(fromHash)) {
                    inRange = true;
                } else {
                    continue;
                }
            }
            OndeEventProto proto = toProto(e);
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
            // Echo our local node-health mode back to the peer (prompt 02.08, Gap 4) so the
            // peer can surface it via metrics. Backwards compatible — older receivers ignore
            // unknown fields.
            NodeHealthMode mode = healthModeProto();
            response.onNext(
                    HeartbeatResponse.newBuilder()
                            .setServerHlc(serverHlc)
                            .setServerHealthMode(mode)
                            .build());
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

    private NodeHealthMode healthModeProto() {
        if (nodeHealth == null) {
            return NodeHealthMode.NODE_HEALTH_OPERATIONAL;
        }
        return switch (nodeHealth.current()) {
            case OPERATIONAL -> NodeHealthMode.NODE_HEALTH_OPERATIONAL;
            case READ_ONLY -> NodeHealthMode.NODE_HEALTH_READ_ONLY;
            case FAILED -> NodeHealthMode.NODE_HEALTH_FAILED;
        };
    }

    @Override
    public StreamObserver<ReplicateRequest> replicate(StreamObserver<ReplicateAck> response) {
        // Stub — wired in the next prompt (primary/backup SYNC replication, T6 §11.1).
        // For now we accept the stream, emit no acks, and complete cleanly when the client
        // closes its half of the bidi stream.
        return new StreamObserver<>() {
            @Override
            public void onNext(ReplicateRequest value) {
                // discard
            }

            @Override
            public void onError(Throwable t) {
                // peer dropped — nothing to do
            }

            @Override
            public void onCompleted() {
                response.onCompleted();
            }
        };
    }

    /** Convert an in-memory {@link OndeEvent} to its wire form. */
    public static OndeEventProto toProto(OndeEvent e) {
        OndeEventProto.Builder b =
                OndeEventProto.newBuilder()
                        .setHash(ByteString.copyFrom(e.hash().toByteArray()))
                        .setParentHash(ByteString.copyFrom(e.parentHash().toByteArray()))
                        .setHlc(e.hlc())
                        .setSchemaHash(ByteString.copyFrom(e.schemaHash()))
                        .setProducerKeyFingerprint(ByteString.copyFrom(e.producerKeyFingerprint()))
                        .setPayload(ByteString.copyFrom(e.payload()))
                        .setSignature(ByteString.copyFrom(e.producerSignature()));
        for (EventHash ia : e.intendedAfter()) {
            b.addIntendedAfter(ByteString.copyFrom(ia.toByteArray()));
        }
        return b.build();
    }

    /** Inverse of {@link #toProto(OndeEvent)} — used by the backup's replicate handler. */
    public static OndeEvent fromProto(OndeEventProto p) {
        java.util.List<EventHash> intendedAfter =
                new java.util.ArrayList<>(p.getIntendedAfterCount());
        for (int i = 0; i < p.getIntendedAfterCount(); i++) {
            intendedAfter.add(new EventHash(p.getIntendedAfter(i).toByteArray()));
        }
        return new OndeEvent(
                new EventHash(p.getHash().toByteArray()),
                new EventHash(p.getParentHash().toByteArray()),
                p.getHlc(),
                p.getSchemaHash().toByteArray(),
                p.getProducerKeyFingerprint().toByteArray(),
                p.getPayload().toByteArray(),
                p.getSignature().toByteArray(),
                intendedAfter);
    }
}
