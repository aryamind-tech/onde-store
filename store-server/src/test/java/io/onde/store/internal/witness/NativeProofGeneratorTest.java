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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.cbor.CBORFactory;
import com.google.protobuf.ByteString;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.verify.MerkleTree;
import io.onde.verify.gen.EventSource;
import io.onde.verify.gen.OwpFileWriter;
import io.onde.verify.gen.ProofGenerationException;
import io.onde.verify.spec.OndeWitnessProof;
import io.onde.verify.spec.ProofSubject;
import io.onde.verify.spec.SchemaRegistry;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.ECGenParameterSpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import io.onde.store.internal.witness.NativeProofGenerator;
import io.onde.store.internal.witness.OndeStoreEventSource;
/**
 * End-to-end tests for {@link NativeProofGenerator} using an in-memory {@link EventSource}. These
 * exercise the full generation pipeline — Merkle root, producer identity, self-attested
 * verification, ECDSA signing — against a deterministic fixture so we can assert on every emitted
 * field. {@link OndeStoreEventSource} (the storage-side bridge) is exercised by {@link
 * OndeStoreEventSourceTest}.
 */
class NativeProofGeneratorTest {

    private static KeyPair producerKeyPair;

    @BeforeAll
    static void generateProducerKey() throws Exception {
        // Deterministic-enough seed for tests: keys are regenerated per JVM, but the
        // properties we assert on (round-trip signing, fingerprint length, PEM framing) are
        // independent of the specific key bytes.
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("EC");
        kpg.initialize(new ECGenParameterSpec("secp256r1"), new SecureRandom());
        producerKeyPair = kpg.generateKeyPair();
    }

    @Test
    void generatesProofWithCorrectMerkleRootAndSignature() throws Exception {
        List<OndeEvent> events = sampleEvents(4);
        EventSource source = new InMemoryEventSource(events, producerKeyPair.getPublic());

        ProofSubject input =
                ProofSubject.newBuilder()
                        .setLog("payments")
                        .setProducerId("test/payments")
                        .setFromHlc(1L)
                        .setToHlc(4L)
                        .build();

        NativeProofGenerator gen =
                new NativeProofGenerator(producerKeyPair.getPrivate(), /* generatedAtHlc= */ 5L);
        OndeWitnessProof proof = gen.generate(input, source);

        // 1. Subject was filled in.
        assertThat(proof.getSubject().getEventCount()).isEqualTo(4L);
        assertThat(proof.getSubject().getFromHash().toByteArray()).isEqualTo(new byte[32]);

        // 2. Merkle root in subject.to_hash matches a fresh computation.
        byte[] expectedRoot =
                MerkleTree.computeRoot(events.stream().map(e -> e.hash().toByteArray()).toList());
        assertThat(proof.getSubject().getToHash().toByteArray()).isEqualTo(expectedRoot);

        // 3. ChainProof shape: 2 anchors, single empty merkle path, SHA256, full audit.
        assertThat(proof.getChainProof().getAnchorsCount()).isEqualTo(2);
        assertThat(proof.getChainProof().getAnchors(0).toByteArray()).isEqualTo(new byte[32]);
        assertThat(proof.getChainProof().getAnchors(1).toByteArray()).isEqualTo(expectedRoot);
        assertThat(proof.getChainProof().getMerklePathsCount()).isEqualTo(1);
        assertThat(proof.getChainProof().getMerklePaths(0)).isEqualTo(ByteString.EMPTY);
        assertThat(proof.getChainProof().getAlgorithm()).isEqualTo("SHA256");
        assertThat(proof.getChainProof().getFullAudit()).isTrue();

        // 4. Producer identity: fingerprint matches DER hash, PEM framed correctly.
        byte[] spkiDer = producerKeyPair.getPublic().getEncoded();
        byte[] expectedFingerprint = MessageDigest.getInstance("SHA-256").digest(spkiDer);
        assertThat(proof.getProducer().getKeyFingerprint())
                .isEqualTo(HexFormat.of().formatHex(expectedFingerprint));
        String pem = proof.getProducer().getPublicKeyPem().toStringUtf8();
        assertThat(pem).startsWith("-----BEGIN PUBLIC KEY-----\n");
        assertThat(pem).endsWith("-----END PUBLIC KEY-----\n");

        // 5. Self-attested verification dimensions.
        assertThat(proof.getVerification().getIntegrity().name()).isEqualTo("VERIFIED");
        assertThat(proof.getVerification().getOrdering().name()).isEqualTo("VERIFIED");
        assertThat(proof.getVerification().getAuthenticity().name()).isEqualTo("VERIFIED");
        assertThat(proof.getVerification().getCompleteness().name()).isEqualTo("VERIFIED");

        // 6. Signature verifies under the producer's public key over fields 1–8.
        OndeWitnessProof unsigned = proof.toBuilder().clearProofSignature().build();
        Signature verifier = Signature.getInstance("SHA256withECDSA");
        verifier.initVerify(producerKeyPair.getPublic());
        verifier.update(unsigned.toByteArray());
        assertThat(verifier.verify(proof.getProofSignature().toByteArray())).isTrue();
    }

    @Test
    void filtersEventsOutsideHlcRange() throws Exception {
        // 6 events with HLCs 1..6; subject asks for HLC 2..4 → 3 events.
        List<OndeEvent> events = sampleEvents(6);
        EventSource source = new InMemoryEventSource(events, producerKeyPair.getPublic());

        ProofSubject input =
                ProofSubject.newBuilder()
                        .setLog("payments")
                        .setProducerId("test/payments")
                        .setFromHlc(2L)
                        .setToHlc(4L)
                        .build();

        OndeWitnessProof proof =
                new NativeProofGenerator(producerKeyPair.getPrivate(), 7L).generate(input, source);
        assertThat(proof.getSubject().getEventCount()).isEqualTo(3L);
    }

    @Test
    void emptyRangeIsRejected() {
        EventSource source = new InMemoryEventSource(List.of(), producerKeyPair.getPublic());
        ProofSubject input =
                ProofSubject.newBuilder()
                        .setLog("empty")
                        .setProducerId("test/empty")
                        .setFromHlc(0L)
                        .setToHlc(10L)
                        .build();
        NativeProofGenerator gen = new NativeProofGenerator(producerKeyPair.getPrivate(), 1L);
        assertThatThrownBy(() -> gen.generate(input, source))
                .isInstanceOf(ProofGenerationException.class)
                .hasMessageContaining("no events in HLC range");
    }

    @Test
    void missingProducerIdIsRejected() {
        EventSource source = new InMemoryEventSource(List.of(), producerKeyPair.getPublic());
        ProofSubject input = ProofSubject.newBuilder().setFromHlc(0L).setToHlc(1L).build();
        NativeProofGenerator gen = new NativeProofGenerator(producerKeyPair.getPrivate(), 1L);
        assertThatThrownBy(() -> gen.generate(input, source))
                .isInstanceOf(ProofGenerationException.class)
                .hasMessageContaining("producer_id");
    }

    @Test
    void invertedHlcRangeIsRejected() {
        EventSource source = new InMemoryEventSource(List.of(), producerKeyPair.getPublic());
        ProofSubject input =
                ProofSubject.newBuilder()
                        .setLog("payments")
                        .setProducerId("test/payments")
                        .setFromHlc(10L)
                        .setToHlc(5L)
                        .build();
        NativeProofGenerator gen = new NativeProofGenerator(producerKeyPair.getPrivate(), 1L);
        assertThatThrownBy(() -> gen.generate(input, source))
                .isInstanceOf(ProofGenerationException.class)
                .hasMessageContaining("from_hlc > subject.to_hlc");
    }

    @Test
    void encodedOwpFileVerifiesEndToEnd() throws Exception {
        List<OndeEvent> events = sampleEvents(3);
        EventSource source = new InMemoryEventSource(events, producerKeyPair.getPublic());
        ProofSubject input =
                ProofSubject.newBuilder()
                        .setLog("audit")
                        .setProducerId("test/audit")
                        .setFromHlc(1L)
                        .setToHlc(3L)
                        .build();
        NativeProofGenerator gen = new NativeProofGenerator(producerKeyPair.getPrivate(), 4L);
        byte[] owpBytes = gen.generateOwpBytes(input, source);

        // 1. Magic prefix.
        assertThat(Arrays.copyOfRange(owpBytes, 0, 4)).isEqualTo(OwpFileWriter.MAGIC);

        // 2. CBOR header decodes; fields look right.
        ObjectMapper mapper = new ObjectMapper(new CBORFactory());
        JsonNode header = mapper.readTree(Arrays.copyOfRange(owpBytes, 4, owpBytes.length));
        long payloadLen = header.get("len").asLong();
        assertThat(payloadLen).isPositive();
        assertThat(header.get("ct").asText()).isEqualTo("application/onde.witness.v1");

        // 3. Tail bytes (the protobuf payload) decode to a proof whose signature verifies.
        byte[] payload =
                Arrays.copyOfRange(owpBytes, (int) (owpBytes.length - payloadLen), owpBytes.length);
        OndeWitnessProof decoded = OndeWitnessProof.parseFrom(payload);
        OndeWitnessProof unsigned = decoded.toBuilder().clearProofSignature().build();
        Signature verifier = Signature.getInstance("SHA256withECDSA");
        verifier.initVerify(producerKeyPair.getPublic());
        verifier.update(unsigned.toByteArray());
        assertThat(verifier.verify(decoded.getProofSignature().toByteArray())).isTrue();
    }

    @Test
    void pemEncodingHasStandardLineWrapping() {
        byte[] dummy = new byte[200];
        for (int i = 0; i < dummy.length; i++) {
            dummy[i] = (byte) i;
        }
        byte[] pem = NativeProofGenerator.pemEncode(dummy);
        String text = new String(pem);
        // Header / footer present and line-wrapped at 64 chars.
        for (String line : text.split("\n")) {
            assertThat(line.length()).isLessThanOrEqualTo(64);
        }
        assertThat(text).startsWith("-----BEGIN PUBLIC KEY-----");
        assertThat(text).endsWith("-----END PUBLIC KEY-----\n");
    }

    // ----- helpers -----

    private static List<OndeEvent> sampleEvents(int n) {
        List<OndeEvent> out = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            byte[] hashBytes = new byte[32];
            Arrays.fill(hashBytes, (byte) (i + 1));
            byte[] schemaHash = new byte[32];
            byte[] producerKeyFingerprint = new byte[32];
            out.add(
                    new OndeEvent(
                            new EventHash(hashBytes),
                            EventHash.GENESIS,
                            /* hlc= */ i + 1,
                            schemaHash,
                            producerKeyFingerprint,
                            new byte[] {(byte) i},
                            new byte[64],
                            List.of()));
        }
        return out;
    }

    private static final class InMemoryEventSource implements EventSource {
        private final List<OndeEvent> events;
        private final PublicKey publicKey;

        InMemoryEventSource(List<OndeEvent> events, PublicKey publicKey) {
            this.events = Objects.requireNonNull(events);
            this.publicKey = Objects.requireNonNull(publicKey);
        }

        @Override
        public Stream<OndeEvent> events(String producerId, long fromHlc, long toHlc) {
            return events.stream().filter(e -> e.hlc() >= fromHlc && e.hlc() <= toHlc);
        }

        @Override
        public PublicKey publicKeyFor(String producerId) {
            return publicKey;
        }

        @Override
        public SchemaRegistry schemaRegistry() {
            return SchemaRegistry.getDefaultInstance();
        }
    }

    @SuppressWarnings("unused")
    private static byte[] sha256(byte[] in) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(in);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
