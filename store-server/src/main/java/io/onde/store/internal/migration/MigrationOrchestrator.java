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
package io.onde.store.internal.migration;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.stub.StreamObserver;
import io.onde.proto.coordination.PrimaryRecord;
import io.onde.proto.migration.MigrationProgress;
import io.onde.proto.migration.MigrationRequest;
import io.onde.proto.migration.OndeMigrationServiceGrpc;
import io.onde.proto.migration.SegmentChunk;
import io.onde.proto.migration.TransferEnd;
import io.onde.proto.migration.TransferHeader;
import io.onde.proto.migration.TransferRequest;
import io.onde.proto.migration.TransferResult;
import io.onde.protocol.event.EventHash;
import io.onde.store.coordination.CoordinationStore;
import io.onde.store.internal.OndeNodeServiceImpl;
import io.onde.store.internal.segment.SegmentManager;
import io.onde.store.migration.MigrationFreeze;
import io.onde.store.migration.MigrationState;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Source-side driver for the producer-migration protocol (T15, prompt 04.05). One instance per
 * in-flight migration; the gRPC {@code Migrate} handler creates it, calls {@link #run}, and
 * forwards the emitted progress events back to the operator.
 *
 * <h2>Flow</h2>
 *
 * <ol>
 *   <li>Acquire the etcd migration lock at {@code /onde/migrations/{producerId}}. On loss → emit
 *       FAILED with "concurrent migration" detail (the prompt's concurrency guard).
 *   <li>Read the current PrimaryRecord from etcd to learn {@code sourceGeneration}.
 *   <li>{@code IDLE → FREEZING}: call {@link OndeNodeServiceImpl#freezeAndDrain(MigrationFreeze)} —
 *       writes are now blocked AND any in-flight write has completed (it held the writer lock which
 *       freezeAndDrain takes before flipping the flag).
 *   <li>{@code FREEZING → TRANSFERRING}: open a gRPC channel to the target's {@code Transfer}
 *       endpoint, send {@link TransferHeader}, stream every segment as {@link SegmentChunk}s, send
 *       {@link TransferEnd}.
 *   <li>{@code TRANSFERRING → VERIFYING}: wait for the target's {@link TransferResult}.
 *   <li>{@code VERIFYING → COMMITTING}: a SUCCESS outcome means the target has CAS-promoted itself
 *       to gen N+1 in etcd. Source captures {@code result.new_generation}.
 *   <li>{@code COMMITTING → COMPLETE}: leave freeze on (source becomes read-only — see {@link
 *       MigrationFreeze} javadoc), release the migration lock, emit COMPLETE.
 * </ol>
 *
 * <p>Any error or timeout at any state → {@link MigrationStateMachine#fail()}, {@link
 * MigrationFreeze#unfreeze()}, lock release, FAILED emission. The target's verify-or-CAS failure is
 * communicated via TransferResult and surfaces as FAILED on the source — without ever mutating
 * etcd, so I4 ("no double primary per shard") is preserved.
 */
public final class MigrationOrchestrator {

    /** Bounded chunk size — keeps gRPC frame size predictable. */
    static final int CHUNK_BYTES = 256 * 1024;

    /** Default per-migration deadline if the request specifies 0. */
    static final Duration DEFAULT_TIMEOUT = Duration.ofMinutes(5);

    /** Slack added to the etcd lock TTL so the lock survives a graceful protocol shutdown. */
    static final Duration LOCK_TTL_GRACE = Duration.ofSeconds(30);

    private final CoordinationStore etcd;
    private final OndeNodeServiceImpl nodeService;
    private final ProducerContext producer;
    private final MigrationRegistry registry;
    private final String thisNodeId;
    private final int shardId;

    /**
     * mTLS-enabled client-side credentials applied to the per-migration gRPC channel opened to the
     * target node. When non-null, {@link #openChannel(String)} attaches this {@link SslContext}
     * (built via {@code MtlsHandshake.clientContext()}). When null, the orchestrator falls back to
     * {@code usePlaintext()} and emits a once-per-process stderr notice — appropriate for
     * development clusters; risky in production where migration carries full segment payloads
     * across the cluster network. LAUNCH.07 Gap 1.1 mirrors LAUNCH.06 Item 1's MBRM idiom.
     */
    private final SslContext migrationSslContext;

    /**
     * Plaintext-fallback constructor preserved for tests that don't exercise the mTLS path. New
     * production wiring should use the {@link #MigrationOrchestrator(CoordinationStore,
     * OndeNodeServiceImpl, ProducerContext, MigrationRegistry, String, int, SslContext)} variant
     * with the cluster's client-side mTLS context.
     */
    public MigrationOrchestrator(
            CoordinationStore etcd,
            OndeNodeServiceImpl nodeService,
            ProducerContext producer,
            MigrationRegistry registry,
            String thisNodeId,
            int shardId) {
        this(etcd, nodeService, producer, registry, thisNodeId, shardId, null);
    }

    public MigrationOrchestrator(
            CoordinationStore etcd,
            OndeNodeServiceImpl nodeService,
            ProducerContext producer,
            MigrationRegistry registry,
            String thisNodeId,
            int shardId,
            SslContext migrationSslContext) {
        this.etcd = Objects.requireNonNull(etcd, "etcd");
        this.nodeService = Objects.requireNonNull(nodeService, "nodeService");
        this.producer = Objects.requireNonNull(producer, "producer");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.thisNodeId = Objects.requireNonNull(thisNodeId, "thisNodeId");
        this.shardId = shardId;
        this.migrationSslContext = migrationSslContext;
    }

    /**
     * Drive the migration to a terminal state, streaming progress to {@code observer}. Synchronous:
     * returns when the state machine is COMPLETE or FAILED. Exceptions are caught and surfaced via
     * a FAILED progress message — the observer is always {@code onCompleted}-d, never errored.
     */
    public void run(MigrationRequest req, StreamObserver<MigrationProgress> observer) {
        Objects.requireNonNull(req, "req");
        Objects.requireNonNull(observer, "observer");

        if (!req.getProducerId().equals(producer.producerId())) {
            emit(
                    observer,
                    MigrationProgress.State.STATE_FAILED,
                    "producer mismatch: this node serves " + producer.producerId(),
                    0L,
                    0L);
            observer.onCompleted();
            return;
        }
        if (!req.getSourceNodeId().equals(thisNodeId)) {
            emit(
                    observer,
                    MigrationProgress.State.STATE_FAILED,
                    "source node mismatch: this node is " + thisNodeId,
                    0L,
                    0L);
            observer.onCompleted();
            return;
        }

        MigrationStateMachine sm = new MigrationStateMachine();
        Duration timeout =
                req.getTimeoutSeconds() <= 0
                        ? DEFAULT_TIMEOUT
                        : Duration.ofSeconds(req.getTimeoutSeconds());

        // ---- IDLE: try to claim the etcd lock + the in-process source slot ----------------------
        Optional<String> lockToken =
                etcd.tryAcquireMigrationLock(
                        req.getProducerId(), thisNodeId, timeout.plus(LOCK_TTL_GRACE));
        if (lockToken.isEmpty()) {
            String holder =
                    etcd.currentMigrationLockHolder(req.getProducerId()).orElse("(unknown)");
            emit(
                    observer,
                    MigrationProgress.State.STATE_FAILED,
                    "migration already in flight; held by " + holder,
                    0L,
                    0L);
            observer.onCompleted();
            return;
        }
        MigrationRegistry.SourceSession session =
                new MigrationRegistry.SourceSession(
                        req.getProducerId(), thisNodeId, lockToken.get());
        if (!registry.tryStartSource(session)) {
            // Lost the in-process race even though we won the etcd lock — release etcd immediately.
            etcd.releaseMigrationLock(req.getProducerId(), lockToken.get());
            emit(
                    observer,
                    MigrationProgress.State.STATE_FAILED,
                    "another migration is already running on this node",
                    0L,
                    0L);
            observer.onCompleted();
            return;
        }

        long eventsTransferred = 0L;
        long generationAfter = 0L;
        try {
            // ---- IDLE → FREEZING -------------------------------------------------------------
            sm.transition(MigrationState.IDLE, MigrationState.FREEZING);
            emit(
                    observer,
                    MigrationProgress.State.STATE_FREEZING,
                    "draining in-flight writes",
                    0L,
                    0L);
            nodeService.freezeAndDrain(registry.freeze());
            // Make sure every byte that any acked write produced is on disk before we ship.
            try {
                producer.flush();
            } catch (IOException e) {
                throw new MigrationFailure("flush before transfer failed: " + e.getMessage(), e);
            }

            // ---- FREEZING → TRANSFERRING -----------------------------------------------------
            sm.transition(MigrationState.FREEZING, MigrationState.TRANSFERRING);
            EventHash head = producer.currentHead();
            long sourceGen =
                    etcd.getCurrentPrimary(req.getProducerId())
                            .map(PrimaryRecord::getGeneration)
                            .orElseThrow(
                                    () ->
                                            new MigrationFailure(
                                                    "no PrimaryRecord in etcd for "
                                                            + req.getProducerId()));
            emit(
                    observer,
                    MigrationProgress.State.STATE_TRANSFERRING,
                    "streaming segments to " + req.getTargetNodeId(),
                    0L,
                    0L);
            TransferOutcome outcome =
                    streamToTarget(
                            req.getTargetEndpoint(), req.getProducerId(), sourceGen, head, timeout);
            eventsTransferred = outcome.eventsTransferred;

            // ---- TRANSFERRING → VERIFYING ---------------------------------------------------
            sm.transition(MigrationState.TRANSFERRING, MigrationState.VERIFYING);
            emit(
                    observer,
                    MigrationProgress.State.STATE_VERIFYING,
                    "awaiting target verification",
                    eventsTransferred,
                    0L);

            TransferResult result = outcome.result;
            if (result == null) {
                throw new MigrationFailure("target returned no TransferResult");
            }
            if (result.getOutcome() != TransferResult.Outcome.OUTCOME_SUCCESS) {
                throw new MigrationFailure(
                        "target rejected migration: "
                                + result.getOutcome()
                                + " — "
                                + result.getDetail());
            }

            // ---- VERIFYING → COMMITTING -----------------------------------------------------
            sm.transition(MigrationState.VERIFYING, MigrationState.COMMITTING);
            generationAfter = result.getNewGeneration();
            emit(
                    observer,
                    MigrationProgress.State.STATE_COMMITTING,
                    "target promoted at generation " + generationAfter,
                    eventsTransferred,
                    generationAfter);

            // ---- COMMITTING → COMPLETE ------------------------------------------------------
            // Source stays frozen indefinitely — it's a read-only replica until operator restart.
            // See MigrationFreeze javadoc: "On COMPLETE the source remains frozen indefinitely;
            // the node has become a read-only replica."
            sm.transition(MigrationState.COMMITTING, MigrationState.COMPLETE);
            emit(
                    observer,
                    MigrationProgress.State.STATE_COMPLETE,
                    "migration complete",
                    eventsTransferred,
                    generationAfter);
            observer.onCompleted();
        } catch (RuntimeException e) {
            // Rollback path. State machine flips to FAILED; freeze is released so writes resume on
            // the source. The etcd PrimaryRecord is unchanged because the target only mutates it on
            // a successful CAS — so I4 holds throughout.
            sm.fail();
            registry.freeze().unfreeze();
            emit(
                    observer,
                    MigrationProgress.State.STATE_FAILED,
                    e.getMessage() == null ? e.toString() : e.getMessage(),
                    eventsTransferred,
                    0L);
            observer.onCompleted();
        } finally {
            // Always release the in-process slot and the etcd lock. Lock release uses the token we
            // got at acquire time — even if etcd is briefly unavailable, the lease TTL backs it up.
            registry.endSource();
            try {
                etcd.releaseMigrationLock(req.getProducerId(), lockToken.get());
            } catch (RuntimeException ignored) {
                // Already-failed paths must not throw past finally — TTL will reap the lock.
            }
        }
    }

    /** Open a gRPC channel to the target, stream the producer's segments, return the result. */
    private TransferOutcome streamToTarget(
            String targetEndpoint,
            String producerId,
            long sourceGeneration,
            EventHash head,
            Duration timeout) {
        ManagedChannel channel = openChannel(targetEndpoint);
        try {
            OndeMigrationServiceGrpc.OndeMigrationServiceStub stub =
                    OndeMigrationServiceGrpc.newStub(channel)
                            .withDeadlineAfter(timeout.toSeconds(), TimeUnit.SECONDS);

            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<TransferResult> resultRef = new AtomicReference<>();
            AtomicReference<Throwable> errorRef = new AtomicReference<>();
            StreamObserver<TransferRequest> sender =
                    stub.transfer(
                            new StreamObserver<TransferResult>() {
                                @Override
                                public void onNext(TransferResult value) {
                                    resultRef.set(value);
                                }

                                @Override
                                public void onError(Throwable t) {
                                    errorRef.set(t);
                                    done.countDown();
                                }

                                @Override
                                public void onCompleted() {
                                    done.countDown();
                                }
                            });
            try {
                long eventsTransferred = sendStream(sender, producerId, sourceGeneration, head);
                if (!done.await(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    sender.onError(new RuntimeException("transfer deadline exceeded"));
                    throw new MigrationFailure(
                            "transfer deadline exceeded after " + timeout.toMillis() + "ms");
                }
                Throwable err = errorRef.get();
                if (err != null) {
                    throw new MigrationFailure("transfer RPC failed: " + err.getMessage(), err);
                }
                return new TransferOutcome(resultRef.get(), eventsTransferred);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new MigrationFailure("interrupted during transfer", ie);
            }
        } finally {
            channel.shutdownNow();
        }
    }

    /**
     * Send TransferHeader + every segment chunk + TransferEnd. Returns the number of events
     * transferred (counted by walking the producer's records, since segments contain
     * length-prefixed records, not events themselves; the count gives the target an integrity
     * cross-check).
     */
    private long sendStream(
            StreamObserver<TransferRequest> sender,
            String producerId,
            long sourceGeneration,
            EventHash head)
            throws InterruptedException {
        sender.onNext(
                TransferRequest.newBuilder()
                        .setHeader(
                                TransferHeader.newBuilder()
                                        .setProducerId(producerId)
                                        .setShardId(shardId)
                                        .setSourceNodeId(thisNodeId)
                                        .setSourceGeneration(sourceGeneration)
                                        .setExpectedHead(ByteString.copyFrom(head.toByteArray()))
                                        .build())
                        .build());

        long eventCount = 0L;
        SegmentManager segments = (SegmentManager) producer.segments();
        List<Long> ids = segments.segmentIds();
        for (Long id : ids) {
            Path file = segments.segmentFile(id);
            String fileName = file.getFileName().toString();
            byte[] all;
            try {
                all = Files.readAllBytes(file);
            } catch (IOException e) {
                throw new MigrationFailure(
                        "read segment " + fileName + " failed: " + e.getMessage(), e);
            }
            int chunkIndex = 0;
            int offset = 0;
            while (offset < all.length) {
                int len = Math.min(CHUNK_BYTES, all.length - offset);
                boolean last = (offset + len) >= all.length;
                sender.onNext(
                        TransferRequest.newBuilder()
                                .setChunk(
                                        SegmentChunk.newBuilder()
                                                .setSegmentFilename(fileName)
                                                .setChunkIndex(chunkIndex)
                                                .setData(ByteString.copyFrom(all, offset, len))
                                                .setLastChunk(last)
                                                .build())
                                .build());
                offset += len;
                chunkIndex++;
            }
        }
        // Cheap event count: walk records once; cost is bounded by segment size and is incurred
        // only at migration time (rare).
        var iter = segments.records();
        while (iter.hasNext()) {
            iter.next();
            eventCount++;
        }

        sender.onNext(
                TransferRequest.newBuilder()
                        .setEnd(TransferEnd.newBuilder().setEventsTransferred(eventCount).build())
                        .build());
        sender.onCompleted();
        return eventCount;
    }

    // Package-private for testability — MigrationOrchestratorSslContextTest asserts that an
    // mTLS-configured orchestrator produces a TLS-equipped channel while a null-sslContext
    // orchestrator produces a plaintext channel + emits the stderr notice exactly once per
    // process. LAUNCH.07 Gap 1.1.
    ManagedChannel openChannel(String endpoint) {
        // endpoint is "host:port" — split and use NettyChannelBuilder.forAddress for parity with
        // the rest of the server's gRPC clients.
        int colon = endpoint.lastIndexOf(':');
        if (colon < 0) {
            throw new MigrationFailure("invalid target endpoint: " + endpoint);
        }
        String host = endpoint.substring(0, colon);
        int port;
        try {
            port = Integer.parseInt(endpoint.substring(colon + 1));
        } catch (NumberFormatException e) {
            throw new MigrationFailure("invalid target endpoint port: " + endpoint, e);
        }
        NettyChannelBuilder builder = NettyChannelBuilder.forAddress(host, port);
        if (migrationSslContext != null) {
            // mTLS-enabled cluster: present the local node cert and verify the peer's cert
            // through the NodeTrustStore-backed trust manager (same SslContext primitives the
            // server side uses via MtlsHandshake.clientContext()). Migration carries full segment
            // payloads → MUST be encrypted end-to-end in production. LAUNCH.07 Gap 1.1.
            return builder.sslContext(migrationSslContext).build();
        }
        // tlsEnabled=false → plaintext fallback. Mirrors the MultiBackupReplicationManager
        // server-side `[mtls]` notice idiom so a production deployment doesn't accidentally
        // launch unencrypted migration. The notice fires once per process via the static
        // once-only latch.
        warnPlaintextMigrationOnce();
        return builder.usePlaintext().build();
    }

    /**
     * Process-wide once-only stderr notice when a migration channel is opened in plaintext. Matches
     * the {@code MultiBackupReplicationManager} server-side {@code [mtls]} notice idiom so
     * operators see a single coordinated warning rather than per-migration spam.
     */
    private static final java.util.concurrent.atomic.AtomicBoolean PLAINTEXT_NOTICE_FIRED =
            new java.util.concurrent.atomic.AtomicBoolean(false);

    private static void warnPlaintextMigrationOnce() {
        if (PLAINTEXT_NOTICE_FIRED.compareAndSet(false, true)) {
            System.err.println(
                    "[mtls] migration channel opened in PLAINTEXT — migrationSslContext was not"
                            + " provided to MigrationOrchestrator. Production deployments should"
                            + " pass MtlsHandshake.clientContext() so inter-node migration traffic"
                            + " (segment payloads + transfer headers) is encrypted end-to-end.");
        }
    }

    private static void emit(
            StreamObserver<MigrationProgress> observer,
            MigrationProgress.State state,
            String detail,
            long eventsTransferred,
            long generationAfter) {
        observer.onNext(
                MigrationProgress.newBuilder()
                        .setState(state)
                        .setDetail(detail)
                        .setEventsTransferred(eventsTransferred)
                        .setGenerationAfter(generationAfter)
                        .build());
    }

    /** Internal control-flow exception — surfaces failure detail without log noise. */
    static final class MigrationFailure extends RuntimeException {
        MigrationFailure(String message) {
            super(message);
        }

        MigrationFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    private record TransferOutcome(TransferResult result, long eventsTransferred) {}
}
