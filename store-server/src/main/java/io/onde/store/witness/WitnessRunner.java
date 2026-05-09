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
package io.onde.store.witness;

import com.google.protobuf.ByteString;
import io.onde.store.internal.witness.NativeProofGenerator;
import io.onde.store.internal.witness.OndeStoreEventSource;
import io.onde.store.witness.analysis.AnalysisFlag;
import io.onde.verify.gen.OwpFileWriter;
import io.onde.verify.gen.ProofGenerationException;
import io.onde.verify.spec.OndeWitnessProof;
import io.onde.verify.spec.ProofSubject;
import io.onde.verify.spec.SchemaRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;

/**
 * High-level entry point that the {@code onde witness} CLI subcommand calls. Wraps the Native Mode
 * generation pipeline (key loading, event-source construction, signing, framing) so the CLI's
 * {@code WitnessCommand} stays a thin orchestrator and does not import {@link NativeProofGenerator}
 * directly.
 *
 * <p>Per SPEC_DECISIONS.md D27, this facade lives inside {@code store-server} (already a CLI
 * dependency via the D20 carry-over). When D20 is resolved (interface extraction of {@code
 * ProducerContext} into onde-protocol), this facade can move alongside the interface and the CLI's
 * Apache 2.0 boundary becomes fully clean.
 */
public final class WitnessRunner {

    private WitnessRunner() {}

    /**
     * Run a full witness-proof generation against an already-open {@code ProducerContext} and write
     * the result to {@code outputFile}.
     *
     * @param ctx the open producer context (caller owns lifecycle)
     * @param signingKey ECDSA P-256 private key matching {@code publicKey}
     * @param publicKey the producer's public key (for the proof's {@code ProducerIdentity})
     * @param schemas a snapshot of the schema registry projected to the proof's range
     * @param log the proof's {@code subject.log} value
     * @param producerId the proof's {@code subject.producer_id} value
     * @param fromHlc inclusive lower HLC bound
     * @param toHlc inclusive upper HLC bound
     * @param reason free-form audit reason, stored neither in {@code ProofSubject} (no field for it
     *     in the canonical schema) nor in the file header — recorded only in the verifier's
     *     human-facing transcript via the standard summary string.
     * @param outputFile destination file
     * @return the generated, signed proof for inspection / logging
     */
    public static OndeWitnessProof run(
            io.onde.store.producer.ProducerContext ctx,
            PrivateKey signingKey,
            PublicKey publicKey,
            SchemaRegistry schemas,
            String log,
            String producerId,
            long fromHlc,
            long toHlc,
            String reason,
            Path outputFile)
            throws ProofGenerationException, IOException {
        return run(
                ctx,
                signingKey,
                publicKey,
                schemas,
                log,
                producerId,
                fromHlc,
                toHlc,
                reason,
                outputFile,
                EnumSet.noneOf(AnalysisFlag.class));
    }

    /**
     * Same as {@link #run(io.onde.store.producer.ProducerContext, PrivateKey, PublicKey,
     * SchemaRegistry, String, String, long, long, String, Path)} but additionally requests the
     * supplied T31 analysis extensions. Per spec §T31 these are advisory; verifiers surface them
     * but never use them for the cryptographic verdict.
     */
    public static OndeWitnessProof run(
            io.onde.store.producer.ProducerContext ctx,
            PrivateKey signingKey,
            PublicKey publicKey,
            SchemaRegistry schemas,
            String log,
            String producerId,
            long fromHlc,
            long toHlc,
            String reason,
            Path outputFile,
            Set<AnalysisFlag> analysisFlags)
            throws ProofGenerationException, IOException {
        Objects.requireNonNull(ctx, "ctx");
        Objects.requireNonNull(signingKey, "signingKey");
        Objects.requireNonNull(publicKey, "publicKey");
        Objects.requireNonNull(schemas, "schemas");
        Objects.requireNonNull(log, "log");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(reason, "reason");
        Objects.requireNonNull(outputFile, "outputFile");
        Objects.requireNonNull(analysisFlags, "analysisFlags");

        OndeStoreEventSource source = new OndeStoreEventSource(ctx, publicKey, schemas);
        ProofSubject subject =
                ProofSubject.newBuilder()
                        .setLog(log)
                        .setProducerId(producerId)
                        .setFromHlc(fromHlc)
                        .setToHlc(toHlc)
                        // event_count, from_hash, to_hash are populated by NativeProofGenerator
                        // after it drains the event source.
                        .setFromHash(ByteString.copyFromUtf8("")) // overwritten
                        .build();
        // D43 / D43.8: pass the CasStore + shardId so the generator can emit multi-segment proofs
        // (per-segment anchors + leaf-prefixed inclusion paths) when the proof range crosses
        // rotation boundaries. Single-segment proofs continue to use the legacy encoding (D43.5).
        NativeProofGenerator generator =
                new NativeProofGenerator(
                        signingKey, toHlc, analysisFlags, ctx.cas(), ctx.shardId());
        OndeWitnessProof proof = generator.generate(subject, source);
        OwpFileWriter.write(proof, outputFile);
        return proof;
    }
}
