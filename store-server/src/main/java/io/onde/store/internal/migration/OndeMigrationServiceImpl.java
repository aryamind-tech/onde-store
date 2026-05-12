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

import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.stub.StreamObserver;
import io.onde.proto.migration.MigrationProgress;
import io.onde.proto.migration.MigrationRequest;
import io.onde.proto.migration.OndeMigrationServiceGrpc;
import io.onde.proto.migration.SegmentChunk;
import io.onde.proto.migration.TransferEnd;
import io.onde.proto.migration.TransferHeader;
import io.onde.proto.migration.TransferRequest;
import io.onde.proto.migration.TransferResult;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.coordination.CoordinationStore;
import io.onde.store.internal.OndeNodeServiceImpl;
import io.onde.store.producer.ProducerContext;
import io.onde.store.segment.OndeSegment;
import io.onde.verify.chain.ChainVerificationResult;
import io.onde.verify.chain.ChainVerifier;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/**
 * gRPC service for the producer-migration protocol (T15, prompt 04.05). Handles both halves of the
 * protocol on the same service stub:
 *
 * <ul>
 *   <li>{@code Migrate} — operator (CLI) → SOURCE node. Delegates to a {@link
 *       MigrationOrchestrator}.
 *   <li>{@code Transfer} — SOURCE node → TARGET node, client-streaming. Stages received segments,
 *       verifies the chain, and CAS-promotes the target on success.
 * </ul>
 */
public final class OndeMigrationServiceImpl
        extends OndeMigrationServiceGrpc.OndeMigrationServiceImplBase {

    private final CoordinationStore etcd;
    private final OndeNodeServiceImpl nodeService;
    private final ProducerContext producer;
    private final MigrationRegistry registry;
    private final String thisNodeId;
    private final int shardId;
    private final Path stagingRoot;

    /**
     * Client-side mTLS context propagated to each per-migration {@link MigrationOrchestrator} so
     * that the source-side outbound gRPC channel to the target node is encrypted. Built via {@code
     * MtlsHandshake.clientContext()} on the same handshake the server-side serverContext was built
     * from. Null on tlsEnabled=false clusters; orchestrator emits a once-per-process stderr notice
     * in that case. LAUNCH.07 Gap 1.1 mirrors LAUNCH.06 Item 1 (MBRM).
     */
    private final SslContext migrationSslContext;

    /** Plaintext-fallback constructor preserved for tests. */
    public OndeMigrationServiceImpl(
            CoordinationStore etcd,
            OndeNodeServiceImpl nodeService,
            ProducerContext producer,
            MigrationRegistry registry,
            String thisNodeId,
            int shardId,
            Path stagingRoot) {
        this(etcd, nodeService, producer, registry, thisNodeId, shardId, stagingRoot, null);
    }

    public OndeMigrationServiceImpl(
            CoordinationStore etcd,
            OndeNodeServiceImpl nodeService,
            ProducerContext producer,
            MigrationRegistry registry,
            String thisNodeId,
            int shardId,
            Path stagingRoot,
            SslContext migrationSslContext) {
        this.etcd = Objects.requireNonNull(etcd, "etcd");
        this.nodeService = Objects.requireNonNull(nodeService, "nodeService");
        this.producer = Objects.requireNonNull(producer, "producer");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.thisNodeId = Objects.requireNonNull(thisNodeId, "thisNodeId");
        this.shardId = shardId;
        this.stagingRoot = Objects.requireNonNull(stagingRoot, "stagingRoot");
        this.migrationSslContext = migrationSslContext;
    }

    // -------------------------------------------------------------------------
    // Source side
    // -------------------------------------------------------------------------

    @Override
    public void migrate(MigrationRequest request, StreamObserver<MigrationProgress> response) {
        MigrationOrchestrator orch =
                new MigrationOrchestrator(
                        etcd,
                        nodeService,
                        producer,
                        registry,
                        thisNodeId,
                        shardId,
                        migrationSslContext);
        orch.run(request, response);
    }

    // -------------------------------------------------------------------------
    // Target side
    // -------------------------------------------------------------------------

    @Override
    public StreamObserver<TransferRequest> transfer(StreamObserver<TransferResult> response) {
        return new TransferReceiver(response);
    }

    /**
     * Per-stream receiver. State machine: WAITING_HEADER → STREAMING_CHUNKS → END_RECEIVED. On
     * {@code end} runs verify + CAS and emits a single TransferResult.
     */
    private final class TransferReceiver implements StreamObserver<TransferRequest> {

        private final StreamObserver<TransferResult> response;
        private TargetSession session;
        private final Map<String, Path> openFiles = new HashMap<>();
        private boolean responded;

        TransferReceiver(StreamObserver<TransferResult> response) {
            this.response = response;
        }

        @Override
        public void onNext(TransferRequest req) {
            try {
                switch (req.getPayloadCase()) {
                    case HEADER -> handleHeader(req.getHeader());
                    case CHUNK -> handleChunk(req.getChunk());
                    case END -> handleEnd(req.getEnd());
                    default ->
                            respond(
                                    TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                                    "unknown TransferRequest payload",
                                    0L);
                }
            } catch (RuntimeException e) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        e.getClass().getSimpleName() + ": " + e.getMessage(),
                        0L);
                cleanup();
            }
        }

        @Override
        public void onError(Throwable t) {
            // Source disconnected mid-stream — drop everything we staged. The source's orchestrator
            // is already on the rollback path; it does not expect a TransferResult after an error.
            cleanup();
        }

        @Override
        public void onCompleted() {
            // The end-of-stream is normally driven by handleEnd; if the source closed without
            // sending TransferEnd we treat it as a protocol violation but only respond if we
            // haven't already.
            if (!responded) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "source closed stream without TransferEnd",
                        0L);
                cleanup();
            }
        }

        private void handleHeader(TransferHeader header) {
            if (session != null) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "duplicate TransferHeader on the same stream",
                        0L);
                return;
            }
            if (!header.getProducerId().equals(producer.producerId())) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "producer mismatch: target serves " + producer.producerId(),
                        0L);
                return;
            }
            Path stagingDir;
            try {
                stagingDir =
                        Files.createTempDirectory(
                                stagingRoot, "migrate-" + header.getProducerId() + "-");
            } catch (IOException e) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "failed to create staging dir: " + e.getMessage(),
                        0L);
                return;
            }
            TargetSession ts =
                    new TargetSession(
                            header.getProducerId(),
                            header.getShardId(),
                            header.getSourceNodeId(),
                            header.getSourceGeneration(),
                            header.getExpectedHead().toByteArray(),
                            stagingDir);
            if (!registry.tryStartTarget(ts)) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "another inbound migration is already running for this producer",
                        0L);
                deleteRecursive(stagingDir);
                return;
            }
            this.session = ts;
        }

        private void handleChunk(SegmentChunk chunk) {
            if (session == null) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "received chunk before header",
                        0L);
                return;
            }
            Path stagingDir = session.stagingDir();
            Path file = stagingDir.resolve(chunk.getSegmentFilename());
            byte[] data = chunk.getData().toByteArray();
            try {
                Files.write(
                        file,
                        data,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.APPEND);
            } catch (IOException e) {
                throw new UncheckedIOException(
                        "failed to write chunk " + chunk.getSegmentFilename(), e);
            }
            openFiles.put(chunk.getSegmentFilename(), file);
        }

        private void handleEnd(TransferEnd end) {
            if (session == null) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "received end before header",
                        0L);
                return;
            }
            // Walk the staged segments through ChainVerifier. We open each segment with the 2-arg
            // OndeSegment constructor — no CasStore is needed since we're only iterating records,
            // not appending to or reopening a producer.
            VerificationOutcome outcome = verify(session, end.getEventsTransferred());
            if (outcome.failure != null) {
                respond(outcome.failure.outcome, outcome.failure.detail, 0L);
                cleanup();
                return;
            }

            // Verification passed — attempt the etcd CAS to install us as the new primary.
            long newGen = session.sourceGeneration() + 1;
            boolean won;
            try {
                won =
                        etcd.tryBecomePrimary(
                                session.producerId(),
                                session.sourceGeneration(),
                                newGen,
                                thisNodeId);
            } catch (RuntimeException e) {
                respond(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "etcd CAS failed: " + e.getMessage(),
                        0L);
                cleanup();
                return;
            }
            if (!won) {
                respond(
                        TransferResult.Outcome.OUTCOME_CAS_FAILED,
                        "etcd CAS lost — primary already advanced past gen "
                                + session.sourceGeneration(),
                        0L);
                cleanup();
                return;
            }
            respond(TransferResult.Outcome.OUTCOME_SUCCESS, "migration committed", newGen);
            // Note: staging dir is intentionally NOT cleaned up on success. A follow-up step can
            // adopt the staged segments into the live producer; for the current prompt the staged
            // files are the verification artefact and stay on disk for inspection by tests.
            registry.endTarget();
        }

        private VerificationOutcome verify(TargetSession s, long expectedEventCount) {
            List<Path> segmentFiles;
            try (Stream<Path> stream = Files.list(s.stagingDir())) {
                segmentFiles =
                        new ArrayList<>(
                                stream.filter(p -> p.getFileName().toString().endsWith(".ondelog"))
                                        .toList());
            } catch (IOException e) {
                return VerificationOutcome.fail(
                        TransferResult.Outcome.OUTCOME_INTERNAL_ERROR,
                        "failed to list staging dir: " + e.getMessage());
            }
            if (segmentFiles.isEmpty() && expectedEventCount > 0) {
                return VerificationOutcome.fail(
                        TransferResult.Outcome.OUTCOME_CHAIN_BROKEN,
                        "no segments received but source claimed "
                                + expectedEventCount
                                + " events");
            }
            // Sort by segment id (the 16-digit numeric portion of the filename) so the verifier
            // walks events in chain order.
            segmentFiles.sort(Comparator.comparing(p -> p.getFileName().toString()));

            List<OndeEvent> all = new ArrayList<>();
            for (Path seg : segmentFiles) {
                try (OndeSegment ondeSeg = new OndeSegment(seg, OndeSegment.DEFAULT_MAX_SIZE)) {
                    Iterator<OndeEvent> iter = OndeEventCodec.events(ondeSeg.records());
                    while (iter.hasNext()) {
                        all.add(iter.next());
                    }
                } catch (IOException | RuntimeException e) {
                    return VerificationOutcome.fail(
                            TransferResult.Outcome.OUTCOME_CHAIN_BROKEN,
                            "could not read segment " + seg.getFileName() + ": " + e.getMessage());
                }
            }
            if (all.size() != expectedEventCount) {
                return VerificationOutcome.fail(
                        TransferResult.Outcome.OUTCOME_CHAIN_BROKEN,
                        "event count mismatch: source claimed "
                                + expectedEventCount
                                + " but staged segments contain "
                                + all.size());
            }
            ChainVerificationResult result =
                    ChainVerifier.verify(all.iterator(), EventHash.GENESIS);
            if (result instanceof ChainVerificationResult.Failed f) {
                return VerificationOutcome.fail(
                        TransferResult.Outcome.OUTCOME_CHAIN_BROKEN,
                        "ChainVerifier rejected at index " + f.eventIndex() + ": " + f.reason());
            }
            EventHash actualHead =
                    all.isEmpty() ? EventHash.GENESIS : all.get(all.size() - 1).hash();
            if (!Arrays.equals(actualHead.toByteArray(), s.expectedHead())) {
                return VerificationOutcome.fail(
                        TransferResult.Outcome.OUTCOME_HASH_MISMATCH,
                        "received chain head "
                                + actualHead.toHex()
                                + " does not match source's expected_head "
                                + new EventHash(s.expectedHead()).toHex());
            }
            return VerificationOutcome.ok();
        }

        private void respond(TransferResult.Outcome outcome, String detail, long newGen) {
            if (responded) {
                return;
            }
            responded = true;
            response.onNext(
                    TransferResult.newBuilder()
                            .setOutcome(outcome)
                            .setDetail(detail)
                            .setNewGeneration(newGen)
                            .build());
            response.onCompleted();
        }

        private void cleanup() {
            if (session != null) {
                deleteRecursive(session.stagingDir());
                registry.endTarget();
                session = null;
            }
        }
    }

    private static void deleteRecursive(Path dir) {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder())
                    .forEach(
                            p -> {
                                try {
                                    Files.deleteIfExists(p);
                                } catch (IOException ignored) {
                                    // best-effort cleanup
                                }
                            });
        } catch (IOException ignored) {
            // best-effort cleanup
        }
    }

    private static final class VerificationOutcome {
        final Failure failure;

        private VerificationOutcome(Failure failure) {
            this.failure = failure;
        }

        static VerificationOutcome ok() {
            return new VerificationOutcome(null);
        }

        static VerificationOutcome fail(TransferResult.Outcome outcome, String detail) {
            return new VerificationOutcome(new Failure(outcome, detail));
        }

        record Failure(TransferResult.Outcome outcome, String detail) {}
    }
}
