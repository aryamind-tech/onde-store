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
package io.onde.store.internal.witness;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.SegmentRotation;
import io.onde.store.cas.CasStore;
import io.onde.store.internal.merkle.SegmentMerkleTree;
import io.onde.store.internal.witness.analysis.CausalLinkAssessor;
import io.onde.store.internal.witness.analysis.CorroborationComputer;
import io.onde.store.witness.analysis.AnalysisFlag;
import io.onde.verify.MerkleTree;
import io.onde.verify.gen.EventSource;
import io.onde.verify.gen.ProofGenerationException;
import io.onde.verify.gen.ProofGenerator;
import io.onde.verify.spec.CausalLink;
import io.onde.verify.spec.ChainProof;
import io.onde.verify.spec.CorroborationAnalysis;
import io.onde.verify.spec.OndeWitnessProof;
import io.onde.verify.spec.ProducerIdentity;
import io.onde.verify.spec.ProofSubject;
import io.onde.verify.spec.SchemaRegistry;
import io.onde.verify.spec.VerificationResult;
import io.onde.verify.spec.VerificationStatus;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Native Mode {@link ProofGenerator}: builds a conforming {@link OndeWitnessProof} from any {@link
 * EventSource}, signs the canonical fields 1–8 with an ECDSA P-256 private key, and returns the
 * fully-populated message. Callers serialise it to disk via {@code
 * io.onde.verify.gen.OwpFileWriter}.
 *
 * <h2>Algorithm (OWP_SPECIFICATION §5.1–§5.3)</h2>
 *
 * <ol>
 *   <li>Drain the {@link EventSource} for the requested HLC range. Events MUST arrive in
 *       non-decreasing HLC order; the source is responsible for that contract.
 *   <li>Build a Merkle tree over the events' chain hashes via {@link MerkleTree#computeRoot}. The
 *       root becomes both {@code subject.to_hash} and the trailing entry of {@code
 *       chain_proof.anchors}.
 *   <li>Populate {@code chain_proof} with anchors {@code [genesis_zeros, root]}, a single empty
 *       merkle path, {@code algorithm = "SHA256"}, and {@code full_audit = true}. Per
 *       SPEC_DECISIONS.md D26 the empty path is the v1 convention for the full-audit base case;
 *       per-event inclusion proofs are obtained out-of-band by composing {@code
 *       MerkleTree.verifyInclusion} against the segment's persisted nodes.
 *   <li>Encode the producer's public key as PEM (SubjectPublicKeyInfo, RFC 5280) and derive {@code
 *       key_fingerprint} as the lowercase hex SHA-256 of the SPKI DER bytes.
 *   <li>Self-attest {@code verification.* = VERIFIED} — the producer claims a clean proof; the
 *       verifier MUST recompute every status independently per OWP §4.5.
 *   <li>Embed the {@link SchemaRegistry} from the {@link EventSource} verbatim. The source is
 *       responsible for projecting it down to the schemas referenced in the range, if desired.
 *   <li>Serialise the unsigned proof (fields 1–8 only) and ECDSA-P256-DER-sign it with the supplied
 *       private key. The signature MUST be DER-encoded per RFC 3279 §2.2.3 — Java's built-in {@code
 *       "SHA256withECDSA"} provider emits exactly that.
 * </ol>
 *
 * <p>Threading: a single instance is safe to share across threads as long as the supplied {@code
 * privateKey} is. Each {@link #generate} call creates its own {@link Signature} and {@link
 * MessageDigest}, so no shared mutable state is involved.
 */
public final class NativeProofGenerator implements ProofGenerator {

    private static final String SIGNATURE_ALGORITHM = "SHA256withECDSA";
    private static final String SHA256 = "SHA-256";
    private static final byte[] GENESIS_ZEROS = new byte[32];

    private final PrivateKey signingKey;
    private final long generatedAtHlc;
    private final Set<AnalysisFlag> analysisFlags;

    /**
     * Optional CAS store + shard for D43 multi-segment proof generation. When both are non-null,
     * the generator detects {@code SegmentRotation} lifecycle events in the proof's event range and
     * emits per-segment anchors with leaf-prefixed inclusion paths per D43.8. When either is null,
     * the generator emits single-segment proofs (legacy behaviour, D43.5 compatibility).
     */
    private final CasStore cas;

    private final int shardId;

    /**
     * Build a generator that signs with {@code signingKey} and stamps every emitted proof with
     * {@code generatedAtHlc}. The HLC is supplied externally so callers control determinism (tests
     * pin a known value; production wires the HLC from the producer's {@code
     * io.onde.protocol.time.HybridLogicalClock}).
     *
     * <p>By default no T31 analysis extensions are computed. Use {@link #NativeProofGenerator(
     * PrivateKey, long, Set)} to opt in.
     *
     * <p>Single-segment-only mode: this overload does not provide a {@link CasStore}, so D43
     * multi-segment proof generation is disabled. Use the (CasStore, shardId) overloads to enable
     * multi-segment per D43.8.
     */
    public NativeProofGenerator(PrivateKey signingKey, long generatedAtHlc) {
        this(signingKey, generatedAtHlc, EnumSet.noneOf(AnalysisFlag.class), null, -1);
    }

    /**
     * Build a generator that additionally computes the T31 analyses selected by {@code
     * analysisFlags}. The analyses are advisory per spec §T31; verifiers surface them but do not
     * use them for the cryptographic VERIFIED/FAILED outcome.
     *
     * <p>Single-segment-only mode (no CasStore).
     */
    public NativeProofGenerator(
            PrivateKey signingKey, long generatedAtHlc, Set<AnalysisFlag> analysisFlags) {
        this(signingKey, generatedAtHlc, analysisFlags, null, -1);
    }

    /**
     * Build a multi-segment-capable generator (D43 / D43.8). When the proof's event range contains
     * one or more {@code SegmentRotation} lifecycle events, the generator emits per-segment anchors
     * and leaf-prefixed inclusion paths per D43.8. When the range is single-segment (no lifecycle
     * events visible), it falls back to the legacy single-segment encoding for D43.5 byte-identity
     * with existing fixtures.
     */
    public NativeProofGenerator(
            PrivateKey signingKey,
            long generatedAtHlc,
            Set<AnalysisFlag> analysisFlags,
            CasStore cas,
            int shardId) {
        this.signingKey = Objects.requireNonNull(signingKey, "signingKey");
        this.generatedAtHlc = generatedAtHlc;
        Set<AnalysisFlag> source =
                Objects.requireNonNullElse(analysisFlags, EnumSet.noneOf(AnalysisFlag.class));
        this.analysisFlags =
                source.isEmpty() ? EnumSet.noneOf(AnalysisFlag.class) : EnumSet.copyOf(source);
        this.cas = cas;
        this.shardId = shardId;
        if (cas != null && shardId < 0) {
            throw new IllegalArgumentException(
                    "shardId must be non-negative when cas is provided, got " + shardId);
        }
    }

    @Override
    public OndeWitnessProof generate(ProofSubject subject, EventSource source)
            throws ProofGenerationException {
        Objects.requireNonNull(subject, "subject");
        Objects.requireNonNull(source, "source");
        if (subject.getProducerId().isEmpty()) {
            throw new ProofGenerationException("subject.producer_id must be set");
        }
        if (subject.getFromHlc() > subject.getToHlc()) {
            throw new ProofGenerationException(
                    "subject.from_hlc > subject.to_hlc: "
                            + subject.getFromHlc()
                            + " > "
                            + subject.getToHlc());
        }

        List<OndeEvent> events = drainEvents(subject, source);
        if (events.isEmpty()) {
            throw new ProofGenerationException(
                    "no events in HLC range ["
                            + subject.getFromHlc()
                            + ", "
                            + subject.getToHlc()
                            + "] for producer "
                            + subject.getProducerId());
        }

        // D43 / D43.8: detect proof-range-spans-multiple-segments by scanning for
        // SegmentRotation lifecycle events. Each lifecycle event in the range marks a sealed
        // segment boundary and carries that segment's root + leaf count in its payload, plus the
        // boundary event hash via parent_hash.
        List<Integer> lifecycleIndices = findLifecycleIndices(events);

        ChainProof.Builder chainBuilder =
                ChainProof.newBuilder().setAlgorithm(OwpProtocol.HASH_ALGORITHM).setFullAudit(true);
        byte[] merkleRoot;
        if (lifecycleIndices.isEmpty() || cas == null) {
            // Single-segment full-audit (D43.5 compatibility). Inline-compute root over all
            // leaves; emit single empty merkle_path. Fixtures byte-identical to pre-D43.
            List<byte[]> leafHashes = new ArrayList<>(events.size());
            for (OndeEvent event : events) {
                leafHashes.add(event.hash().toByteArray());
            }
            merkleRoot = MerkleTree.computeRoot(leafHashes);
            chainBuilder
                    .addAnchors(ByteString.copyFrom(GENESIS_ZEROS))
                    .addAnchors(ByteString.copyFrom(merkleRoot))
                    .addMerklePaths(ByteString.EMPTY);
        } else {
            // Multi-segment per D43.8. Anchors = [genesis, sealed_root_0, ..., sealed_root_{N-2},
            // last_segment_inline_root]. merkle_paths[k] for k < N-1 = [boundary_hash][steps];
            // merkle_paths[N-1] = empty (last segment is full-audit on its proof slice).
            chainBuilder.addAnchors(ByteString.copyFrom(GENESIS_ZEROS));
            for (int k = 0; k < lifecycleIndices.size(); k++) {
                int idx = lifecycleIndices.get(k);
                OndeEvent lifecycle = events.get(idx);
                SegmentRotation payload;
                try {
                    payload = SegmentRotation.parseFrom(lifecycle.payload());
                } catch (InvalidProtocolBufferException e) {
                    throw new ProofGenerationException(
                            "lifecycle event at index "
                                    + idx
                                    + " has SegmentRotation schema_hash but payload does not parse",
                            e);
                }
                long sealedSegId = payload.getSegmentIndex();
                long sealedLeafCount = payload.getLeafCount();
                byte[] sealedRoot = payload.getSegmentRoot().toByteArray();
                byte[] boundaryHash = lifecycle.parentHash().toByteArray();
                if (sealedLeafCount <= 0) {
                    throw new ProofGenerationException(
                            "lifecycle event at index "
                                    + idx
                                    + " describes empty segment "
                                    + sealedSegId
                                    + " — cannot emit boundary inclusion path");
                }
                long boundaryLeafIndex = sealedLeafCount - 1L;
                List<byte[]> siblings =
                        SegmentMerkleTree.inclusionPathForEvent(
                                cas,
                                subject.getProducerId(),
                                shardId,
                                sealedSegId,
                                boundaryLeafIndex);
                byte[] encodedPath = encodeOwpPath(boundaryHash, siblings, boundaryLeafIndex);
                chainBuilder.addAnchors(ByteString.copyFrom(sealedRoot));
                chainBuilder.addMerklePaths(ByteString.copyFrom(encodedPath));
            }
            // Final segment (events after the last lifecycle event): inline root, empty path.
            int firstIdxOfLastSegment = lifecycleIndices.get(lifecycleIndices.size() - 1);
            List<byte[]> lastSegmentLeaves = new ArrayList<>();
            for (int j = firstIdxOfLastSegment; j < events.size(); j++) {
                lastSegmentLeaves.add(events.get(j).hash().toByteArray());
            }
            merkleRoot = MerkleTree.computeRoot(lastSegmentLeaves);
            chainBuilder.addAnchors(ByteString.copyFrom(merkleRoot));
            chainBuilder.addMerklePaths(ByteString.EMPTY);
        }

        ProofSubject finalSubject =
                subject.toBuilder()
                        .setEventCount(events.size())
                        .setFromHash(ByteString.copyFrom(GENESIS_ZEROS))
                        .setToHash(ByteString.copyFrom(merkleRoot))
                        .build();

        ProducerIdentity producer = buildProducerIdentity(source, subject.getProducerId());

        if (analysisFlags.contains(AnalysisFlag.CORROBORATION)) {
            CorroborationAnalysis corroboration =
                    new CorroborationComputer(spkiFingerprint(producer)).compute(events);
            chainBuilder.setCorroboration(corroboration);
        }
        if (analysisFlags.contains(AnalysisFlag.CAUSAL)) {
            List<CausalLink> causalLinks = new CausalLinkAssessor().assess(events);
            chainBuilder.addAllCausalLinks(causalLinks);
        }
        // TIMING analysis is contract-only; the v1 generator does not emit ContractProof, so
        // a TIMING flag without a contract is a no-op. The CLI surfaces this in --verbose
        // output. Keeping the flag accepted avoids breaking forward-compat once contract
        // proofs land in week 6.

        ChainProof chainProof = chainBuilder.build();
        VerificationResult verification = selfAttestedVerification();
        SchemaRegistry schemas = source.schemaRegistry();
        OndeWitnessProof unsigned =
                OndeWitnessProof.newBuilder()
                        .setVersion(OwpProtocol.PACKED_VERSION)
                        .setGeneratedAtHlc(generatedAtHlc)
                        .setSubject(finalSubject)
                        .setChainProof(chainProof)
                        .setProducer(producer)
                        .setVerification(verification)
                        .setSchemas(schemas)
                        .build();

        byte[] signature;
        try {
            signature = sign(unsigned.toByteArray());
        } catch (GeneralSecurityException e) {
            throw new ProofGenerationException("ECDSA P-256 signing failed", e);
        }

        return unsigned.toBuilder().setProofSignature(ByteString.copyFrom(signature)).build();
    }

    /**
     * Find indices of {@code SegmentRotation} lifecycle events in the proof's event list. A
     * lifecycle event is identified by its schema_hash matching {@link
     * LifecycleSchemaHashes#SEGMENT_ROTATION}.
     */
    private static List<Integer> findLifecycleIndices(List<OndeEvent> events) {
        List<Integer> out = new ArrayList<>();
        for (int i = 0; i < events.size(); i++) {
            if (Arrays.equals(events.get(i).schemaHash(), LifecycleSchemaHashes.SEGMENT_ROTATION)) {
                out.add(i);
            }
        }
        return out;
    }

    /**
     * Encode a within-segment inclusion path per OWP §5.2 + D43.8: 32-byte leaf prefix followed by
     * 33-byte sibling steps. The position byte at each step is derived from the running leaf index
     * parity — even = sibling on RIGHT (0x01), odd = sibling on LEFT (0x00). See {@code
     * OwpVerifier.walk} for the matching reconstruction logic.
     */
    static byte[] encodeOwpPath(byte[] leafHash, List<byte[]> siblings, long leafIndex) {
        if (leafHash.length != 32) {
            throw new IllegalArgumentException(
                    "leaf hash must be 32 bytes, got " + leafHash.length);
        }
        ByteBuffer buf = ByteBuffer.allocate(32 + siblings.size() * 33);
        buf.put(leafHash);
        long idx = leafIndex;
        for (byte[] sibling : siblings) {
            if (sibling.length != 32) {
                throw new IllegalArgumentException(
                        "sibling hash must be 32 bytes, got " + sibling.length);
            }
            // Verifier walk: pos == 0x00 → SHA-256(sibling || current), pos == 0x01 →
            // SHA-256(current || sibling).
            // If our index at this level is EVEN, current is left and sibling is right → pos =
            // 0x01.
            // If our index is ODD, current is right and sibling is left → pos = 0x00.
            buf.put((idx & 1L) == 1L ? (byte) 0x00 : (byte) 0x01);
            buf.put(sibling);
            idx >>>= 1;
        }
        return buf.array();
    }

    private static List<OndeEvent> drainEvents(ProofSubject subject, EventSource source)
            throws ProofGenerationException {
        try (Stream<OndeEvent> stream =
                source.events(subject.getProducerId(), subject.getFromHlc(), subject.getToHlc())) {
            return stream.toList();
        } catch (RuntimeException e) {
            throw new ProofGenerationException("EventSource failed while iterating", e);
        }
    }

    private static ProducerIdentity buildProducerIdentity(EventSource source, String producerId)
            throws ProofGenerationException {
        PublicKey publicKey = source.publicKeyFor(producerId);
        if (publicKey == null) {
            throw new ProofGenerationException(
                    "EventSource returned null public key for producer " + producerId);
        }
        byte[] spkiDer = publicKey.getEncoded();
        if (spkiDer == null) {
            throw new ProofGenerationException(
                    "public key for "
                            + producerId
                            + " does not export SubjectPublicKeyInfo (algorithm "
                            + publicKey.getAlgorithm()
                            + ")");
        }
        byte[] fingerprint;
        try {
            fingerprint = MessageDigest.getInstance(SHA256).digest(spkiDer);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 must be available", e);
        }
        byte[] pemBytes = pemEncode(spkiDer);
        return ProducerIdentity.newBuilder()
                .setPublicKeyPem(ByteString.copyFrom(pemBytes))
                .setKeyFingerprint(HexFormat.of().formatHex(fingerprint))
                .setValidFromHlc(0L)
                .build();
    }

    private static VerificationResult selfAttestedVerification() {
        return VerificationResult.newBuilder()
                .setIntegrity(VerificationStatus.VERIFIED)
                .setOrdering(VerificationStatus.VERIFIED)
                .setAuthenticity(VerificationStatus.VERIFIED)
                .setCompleteness(VerificationStatus.VERIFIED)
                .setSummary("Native Mode: Onde Store self-attested clean proof")
                .build();
    }

    private byte[] sign(byte[] toSign) throws GeneralSecurityException {
        Signature signer = Signature.getInstance(SIGNATURE_ALGORITHM);
        signer.initSign(signingKey);
        signer.update(toSign);
        return signer.sign();
    }

    /**
     * PEM-encode SubjectPublicKeyInfo DER bytes per RFC 7468. Wraps Base64 at 64 columns and frames
     * with the standard "PUBLIC KEY" markers — what {@code openssl pkey -pubin} accepts and what
     * the verifier extracts via {@code java.security.cert} factories.
     */
    static byte[] pemEncode(byte[] spkiDer) {
        StringBuilder sb = new StringBuilder(((spkiDer.length + 2) / 3) * 4 + 64);
        sb.append("-----BEGIN PUBLIC KEY-----\n");
        String base64 = Base64.getEncoder().encodeToString(spkiDer);
        for (int i = 0; i < base64.length(); i += 64) {
            sb.append(base64, i, Math.min(i + 64, base64.length())).append('\n');
        }
        sb.append("-----END PUBLIC KEY-----\n");
        return sb.toString().getBytes(StandardCharsets.US_ASCII);
    }

    /**
     * Convenience: build the proof and frame it as on-disk {@code .owp} bytes via {@code
     * OwpFileWriter}. Saves callers a two-line dance when they don't need to inspect the proof
     * before serialising.
     */
    public byte[] generateOwpBytes(ProofSubject subject, EventSource source)
            throws ProofGenerationException, IOException {
        return io.onde.verify.gen.OwpFileWriter.encode(generate(subject, source));
    }

    /**
     * Decode the producer's hex-encoded {@code key_fingerprint} into raw bytes. Helper for the
     * corroboration computer which expects a 32-byte fingerprint.
     */
    private static byte[] spkiFingerprint(ProducerIdentity producer) {
        return HexFormat.of().parseHex(producer.getKeyFingerprint());
    }

    /** Compile-time constants shared between the generator and {@link OwpProtocol}. */
    static final class OwpProtocol {
        /** "SHA256" — matches OwpFileWriter.HASH_ALGORITHM and ChainProof.algorithm. */
        static final String HASH_ALGORITHM = "SHA256";

        /** OWP v1.0.0 packed as {@code (1 << 16) | (0 << 8) | 0 = 65536}. */
        static final int PACKED_VERSION = 1 << 16;

        private OwpProtocol() {}
    }
}
