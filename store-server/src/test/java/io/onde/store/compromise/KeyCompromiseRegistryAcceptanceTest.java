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
package io.onde.store.compromise;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.compromise.KeyCompromiseDeclaration;
import io.onde.protocol.compromise.KeyCompromiseWarning;
import io.onde.protocol.compromise.UnauthorizedReporterException;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import io.onde.verify.chain.ChainVerificationResult;
import io.onde.verify.chain.ChainVerifier;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.onde.store.internal.compromise.KeyCompromiseScanner;
/**
 * Acceptance tests for prompt 04.03 — Key Revocation with Compromise Window.
 *
 * <p>Five invariants from the prompt:
 *
 * <ol>
 *   <li>Declare a compromise, generate a proof over the compromised range, verify the warning is
 *       embedded.
 *   <li>Generate a proof over a non-compromised range — no warning.
 *   <li>Overlapping compromise windows are handled — multiple warnings emitted.
 *   <li>Chain integrity still verifies despite the key compromise.
 *   <li>{@code key.compromised} events without authority signature are rejected (anti-pattern
 *       guard).
 * </ol>
 *
 * <p>The "proof" abstraction here is just "the list of OndeEvents the Witness would package" — week
 * 5 turns this into a real {@code .owp}, but T19's chain-scan logic is independent of the .owp
 * serialisation and can be exercised today through {@link KeyCompromiseRegistry#overlapping} and
 * {@link KeyCompromiseScanner#scan}.
 */
class KeyCompromiseRegistryAcceptanceTest {

    private static final String PRODUCER = "payment-service";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext producer;

    @BeforeEach
    void open() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        producer = ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp);
    }

    @AfterEach
    void close() throws IOException {
        if (producer != null) {
            producer.close();
        }
    }

    @Test
    @DisplayName("declare a compromise, scan a proof over the compromised range — warning embedded")
    void warningEmbeddedForCompromisedRange() throws Exception {
        byte[] producerFp = producer.producerKeyFingerprint();

        // Three events in chain order — events 1 and 2 will fall inside the compromise window.
        OndeEvent e1 = producer.writeEvent("e1".getBytes());
        OndeEvent e2 = producer.writeEvent("e2".getBytes());
        OndeEvent e3 = producer.writeEvent("e3".getBytes());

        long from = e1.hlc();
        long until = e2.hlc();

        byte[] replacement = fingerprint(0xAA);
        producer.compromise().declare(producerFp, from, until, producerFp, replacement);

        // Witness-side: find candidate declarations that overlap the proof's HLC range, then
        // scan the proof events for affected entries.
        List<OndeEvent> proof = List.of(e1, e2, e3);
        long proofFrom = e1.hlc();
        long proofUntil = e3.hlc();
        List<KeyCompromiseDeclaration> candidates =
                producer.compromise().overlapping(proofFrom, proofUntil);
        List<KeyCompromiseWarning> warnings = KeyCompromiseScanner.scan(proof, candidates);

        assertThat(warnings).hasSize(1);
        KeyCompromiseWarning w = warnings.get(0);
        assertThat(w.compromisedKeyFingerprint()).isEqualTo(producerFp);
        assertThat(w.suspectedFromHlc()).isEqualTo(from);
        assertThat(w.suspectedUntilHlc()).isEqualTo(until);
        assertThat(w.replacementKeyFingerprint()).isEqualTo(replacement);
        assertThat(w.affectedEvents()).containsExactly(e1.hash(), e2.hash());
    }

    @Test
    @DisplayName("scan a proof over a non-compromised range — no warning")
    void noWarningForNonCompromisedRange() throws Exception {
        byte[] producerFp = producer.producerKeyFingerprint();

        OndeEvent e1 = producer.writeEvent("e1".getBytes());
        OndeEvent e2 = producer.writeEvent("e2".getBytes());
        OndeEvent e3 = producer.writeEvent("e3".getBytes());

        // Compromise window covers a stale HLC range strictly before the events written above.
        producer.compromise().declare(producerFp, 1L, 2L, producerFp, fingerprint(0xAA));

        List<KeyCompromiseDeclaration> candidates =
                producer.compromise().overlapping(e1.hlc(), e3.hlc());
        // overlapping() correctly excludes the stale window.
        assertThat(candidates).isEmpty();

        // Even if a caller passes the stale declaration to the scanner, no proof event matches.
        List<KeyCompromiseDeclaration> all = producer.compromise().list();
        assertThat(all).hasSize(1);
        List<KeyCompromiseWarning> warnings = KeyCompromiseScanner.scan(List.of(e1, e2, e3), all);
        assertThat(warnings).isEmpty();
    }

    @Test
    @DisplayName("overlapping compromise windows are handled — multiple warnings emitted")
    void overlappingWindowsHandled() throws Exception {
        byte[] producerFp = producer.producerKeyFingerprint();

        OndeEvent e1 = producer.writeEvent("e1".getBytes());
        OndeEvent e2 = producer.writeEvent("e2".getBytes());
        OndeEvent e3 = producer.writeEvent("e3".getBytes());
        OndeEvent e4 = producer.writeEvent("e4".getBytes());

        byte[] replacementA = fingerprint(0xAA);
        byte[] replacementB = fingerprint(0xBB);

        // Declaration A covers e1..e3.
        producer.compromise().declare(producerFp, e1.hlc(), e3.hlc(), producerFp, replacementA);
        // Declaration B covers e2..e4 — overlaps A on e2 and e3.
        producer.compromise().declare(producerFp, e2.hlc(), e4.hlc(), producerFp, replacementB);

        List<OndeEvent> proof = List.of(e1, e2, e3, e4);
        List<KeyCompromiseDeclaration> candidates =
                producer.compromise().overlapping(e1.hlc(), e4.hlc());
        assertThat(candidates).hasSize(2);

        List<KeyCompromiseWarning> warnings = KeyCompromiseScanner.scan(proof, candidates);
        assertThat(warnings).hasSize(2);

        KeyCompromiseWarning wA = warnings.get(0);
        KeyCompromiseWarning wB = warnings.get(1);
        assertThat(wA.replacementKeyFingerprint()).isEqualTo(replacementA);
        assertThat(wA.affectedEvents()).containsExactly(e1.hash(), e2.hash(), e3.hash());
        assertThat(wB.replacementKeyFingerprint()).isEqualTo(replacementB);
        assertThat(wB.affectedEvents()).containsExactly(e2.hash(), e3.hash(), e4.hash());

        // e2 and e3 legitimately appear in both warnings — the overlap is real.
        assertThat(wA.affectedEvents()).contains(e2.hash(), e3.hash());
        assertThat(wB.affectedEvents()).contains(e2.hash(), e3.hash());
    }

    @Test
    @DisplayName("chain integrity still VERIFIED despite a key-compromise declaration")
    void chainIntegrityUnaffectedByCompromise() throws Exception {
        byte[] producerFp = producer.producerKeyFingerprint();

        OndeEvent e1 = producer.writeEvent("e1".getBytes());
        OndeEvent e2 = producer.writeEvent("e2".getBytes());
        OndeEvent e3 = producer.writeEvent("e3".getBytes());

        producer.compromise()
                .declare(producerFp, e1.hlc(), e3.hlc(), producerFp, fingerprint(0xAA));

        // Data chain still verifies front-to-back.
        ChainVerificationResult dataResult =
                ChainVerifier.verify(producer.events(), EventHash.GENESIS);
        assertThat(dataResult.isVerified()).isTrue();
        assertThat(((ChainVerificationResult.Verified) dataResult).eventCount()).isEqualTo(3L);

        // Compromise sibling chain also verifies — same hash-chain primitives.
        ProducerContext sibling = producer.compromiseChain().orElseThrow();
        ChainVerificationResult sibResult =
                ChainVerifier.verify(sibling.events(), EventHash.GENESIS);
        assertThat(sibResult.isVerified()).isTrue();

        // Sanity: at least one warning exists for the proof — the AUTHENTICITY layer is what
        // fires, not the chain-integrity layer.
        List<KeyCompromiseWarning> warnings =
                KeyCompromiseScanner.scan(
                        List.of(e1, e2, e3), producer.compromise().overlapping(e1.hlc(), e3.hlc()));
        assertThat(warnings).hasSize(1);
        assertThat(warnings.get(0).affectedEvents())
                .containsExactly(e1.hash(), e2.hash(), e3.hash());
    }

    @Test
    @DisplayName(
            "declare rejects a reportedBy that is not the chain's signing key — authority check")
    void declareRejectsForeignReportedBy() throws Exception {
        byte[] producerFp = producer.producerKeyFingerprint();
        byte[] foreignFp = fingerprint(0xDE);

        assertThatThrownBy(
                        () ->
                                producer.compromise()
                                        .declare(producerFp, 0L, 1L, foreignFp, fingerprint(0xAA)))
                .isInstanceOf(UnauthorizedReporterException.class);

        // No event was appended — the rejection happens before the chain write.
        assertThat(producer.compromise().list()).isEmpty();
    }

    @Test
    @DisplayName("list returns declarations in chain (insertion) order")
    void listInsertionOrder() throws Exception {
        byte[] producerFp = producer.producerKeyFingerprint();

        producer.compromise().declare(producerFp, 100L, 200L, producerFp, fingerprint(0x01));
        producer.compromise().declare(producerFp, 300L, 400L, producerFp, fingerprint(0x02));
        producer.compromise().declare(producerFp, 500L, 600L, producerFp, fingerprint(0x03));

        List<KeyCompromiseDeclaration> all = producer.compromise().list();
        assertThat(all).hasSize(3);
        assertThat(all.get(0).suspectedFromHlc()).isEqualTo(100L);
        assertThat(all.get(1).suspectedFromHlc()).isEqualTo(300L);
        assertThat(all.get(2).suspectedFromHlc()).isEqualTo(500L);
    }

    @Test
    @DisplayName("declarations persist across context reopen — compromise chain is on disk")
    void persistAcrossReopen() throws Exception {
        byte[] producerFp = producer.producerKeyFingerprint();
        long from = 100L;
        long until = 200L;
        producer.compromise().declare(producerFp, from, until, producerFp, fingerprint(0xAA));
        producer.close();

        KeyPair kp2 = new KeyManager().generateKeyPair();
        ProducerContext reopened =
                ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp2);
        try {
            List<KeyCompromiseDeclaration> all = reopened.compromise().list();
            assertThat(all).hasSize(1);
            assertThat(all.get(0).suspectedFromHlc()).isEqualTo(from);
            assertThat(all.get(0).suspectedUntilHlc()).isEqualTo(until);
            assertThat(all.get(0).compromisedKeyFingerprint()).isEqualTo(producerFp);
        } finally {
            reopened.close();
        }
        producer = null; // already closed; prevent @AfterEach double-close
    }

    @Test
    @DisplayName("scanner ignores events whose fingerprint differs from the compromised key")
    void scannerIgnoresUnrelatedFingerprints() throws Exception {
        // Build a synthetic proof containing one event whose fingerprint matches the compromise
        // declaration's compromised_key_fingerprint, and one whose doesn't.
        byte[] compromisedFp = fingerprint(0x11);
        byte[] otherFp = fingerprint(0x22);
        byte[] replacement = fingerprint(0x33);

        OndeEvent matching = producer.writeEvent("matching".getBytes());
        OndeEvent unrelated = producer.writeEvent("unrelated".getBytes());

        // We pass the compromised fingerprint via a fabricated declaration — the registry isn't
        // involved here because we want to test scanner pure logic, not the chain.
        KeyCompromiseDeclaration decl =
                new KeyCompromiseDeclaration(
                        matching.producerKeyFingerprint(),
                        matching.hlc(),
                        unrelated.hlc(),
                        matching.producerKeyFingerprint(),
                        replacement);

        // Build a synthetic event with a different hash and a different fingerprint — it must
        // NOT be flagged because the fingerprint does not match the compromise declaration.
        EventHash foreignHash =
                new EventHash(io.onde.protocol.event.EventHash.GENESIS.toByteArray());
        // GENESIS is all-zero — distinct from any real event hash.
        OndeEvent foreign =
                new OndeEvent(
                        new EventHash(fingerprint(0x77)),
                        matching.parentHash(),
                        matching.hlc(),
                        matching.schemaHash(),
                        otherFp,
                        matching.payload(),
                        matching.producerSignature(),
                        matching.intendedAfter());

        // Suppress unused-warning on compromisedFp + foreignHash — kept as documentation.
        assertThat(compromisedFp).hasSize(EventHash.LENGTH);
        assertThat(foreignHash).isNotNull();

        List<KeyCompromiseWarning> warnings =
                KeyCompromiseScanner.scan(List.of(matching, foreign, unrelated), List.of(decl));
        assertThat(warnings).hasSize(1);
        // foreign has otherFp — it must NOT appear among affected events.
        assertThat(warnings.get(0).affectedEvents()).doesNotContain(foreign.hash());
        assertThat(warnings.get(0).affectedEvents()).contains(matching.hash(), unrelated.hash());
    }

    @Test
    @DisplayName("compromise() rejected on a compromise chain — no recursion")
    void rejectsRecursiveCompromise() throws Exception {
        producer.compromise(); // open the sibling
        ProducerContext sibling = producer.compromiseChain().orElseThrow();
        assertThatThrownBy(sibling::compromise).isInstanceOf(IllegalStateException.class);
    }

    private static byte[] fingerprint(int fill) {
        byte[] out = new byte[EventHash.LENGTH];
        java.util.Arrays.fill(out, (byte) fill);
        return out;
    }
}
