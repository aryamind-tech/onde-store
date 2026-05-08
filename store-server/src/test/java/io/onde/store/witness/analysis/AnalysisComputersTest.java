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
package io.onde.store.witness.analysis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.verify.spec.CausalAssessment;
import io.onde.verify.spec.CausalLink;
import io.onde.verify.spec.CommitmentTimingAnalysis;
import io.onde.verify.spec.CorroborationAnalysis;
import io.onde.verify.spec.CorroborationConfidence;
import io.onde.verify.spec.HlcConfidence;
import io.onde.verify.spec.TimingAssessment;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

import io.onde.store.internal.witness.analysis.CausalLinkAssessor;
import io.onde.store.internal.witness.analysis.CommitmentTimingAnalyzer;
import io.onde.store.internal.witness.analysis.CorroborationComputer;
/**
 * Unit tests for the three T31 store-side analyzers and the {@link AnalysisFlag} CSV parser. Each
 * test exercises a single analyzer with a deterministic event set so the assertion is on field
 * values, not statistical properties.
 */
class AnalysisComputersTest {

    @Test
    void corroborationComputerReportsZeroForNoIntendedAfter() {
        List<OndeEvent> events = List.of(event(1, 1L, fingerprint(0x01), List.of()));
        CorroborationAnalysis a = new CorroborationComputer(fingerprint(0x01)).compute(events);
        assertThat(a.getCorroborationIndex()).isZero();
        assertThat(a.getConfidence()).isEqualTo(CorroborationConfidence.CORROBORATION_LOW);
    }

    @Test
    void corroborationComputerCountsIntendedAfterEdges() {
        // Two events, both with intended_after entries — produces a non-zero corroboration count.
        EventHash predecessor = new EventHash(repeated((byte) 0x99));
        List<OndeEvent> events =
                List.of(
                        event(1, 1L, fingerprint(0x01), List.of()),
                        event(2, 2L, fingerprint(0x01), List.of(predecessor)));
        CorroborationAnalysis a = new CorroborationComputer(fingerprint(0x01)).compute(events);
        assertThat(a.getCorroborationIndex()).isPositive();
        assertThat(a.getNote()).isNotEmpty();
    }

    @Test
    void corroborationComputerRejectsBadFingerprint() {
        assertThatThrownBy(() -> new CorroborationComputer(new byte[10]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void commitmentTimingPreTrigger() {
        CommitmentTimingAnalysis a =
                new CommitmentTimingAnalyzer().analyze(100, 200, HlcConfidence.HLC_HIGH);
        assertThat(a.getAssessment()).isEqualTo(TimingAssessment.PRE_TRIGGER);
        assertThat(a.getDeltaMs()).isEqualTo(-100);
    }

    @Test
    void commitmentTimingSimultaneous() {
        CommitmentTimingAnalysis a =
                new CommitmentTimingAnalyzer().analyze(200, 200, HlcConfidence.HLC_MEDIUM);
        assertThat(a.getAssessment()).isEqualTo(TimingAssessment.SIMULTANEOUS);
        assertThat(a.getDeltaMs()).isZero();
    }

    @Test
    void commitmentTimingPostTrigger() {
        CommitmentTimingAnalysis a =
                new CommitmentTimingAnalyzer().analyze(300, 100, HlcConfidence.HLC_LOW);
        assertThat(a.getAssessment()).isEqualTo(TimingAssessment.POST_TRIGGER);
        assertThat(a.getDeltaMs()).isEqualTo(200);
        assertThat(a.getHlcConfidence()).isEqualTo(HlcConfidence.HLC_LOW);
    }

    @Test
    void causalLinkAssessorCoherentForOrderedHlcs() {
        OndeEvent first = event(1, 100L, fingerprint(0x01), List.of());
        OndeEvent second = event(2, 200L, fingerprint(0x01), List.of(first.hash()));
        List<CausalLink> links = new CausalLinkAssessor().assess(List.of(first, second));
        assertThat(links).hasSize(1);
        assertThat(links.get(0).getAssessment()).isEqualTo(CausalAssessment.COHERENT);
        assertThat(links.get(0).getDeltaMs()).isEqualTo(100);
    }

    @Test
    void causalLinkAssessorImpossibleForReversedHlcs() {
        OndeEvent first = event(1, 200L, fingerprint(0x01), List.of());
        OndeEvent second = event(2, 100L, fingerprint(0x01), List.of(first.hash()));
        List<CausalLink> links = new CausalLinkAssessor().assess(List.of(first, second));
        assertThat(links).hasSize(1);
        assertThat(links.get(0).getAssessment()).isEqualTo(CausalAssessment.IMPOSSIBLE);
        assertThat(links.get(0).getNote()).containsIgnoringCase("clock skew or tampering");
    }

    @Test
    void causalLinkAssessorSuspiciousForSimultaneousHlcs() {
        OndeEvent first = event(1, 200L, fingerprint(0x01), List.of());
        OndeEvent second = event(2, 200L, fingerprint(0x01), List.of(first.hash()));
        List<CausalLink> links = new CausalLinkAssessor().assess(List.of(first, second));
        assertThat(links).hasSize(1);
        assertThat(links.get(0).getAssessment()).isEqualTo(CausalAssessment.SUSPICIOUS);
    }

    @Test
    void causalLinkAssessorIgnoresOutOfProofPredecessors() {
        EventHash unknownPredecessor = new EventHash(repeated((byte) 0xAA));
        OndeEvent only = event(1, 100L, fingerprint(0x01), List.of(unknownPredecessor));
        List<CausalLink> links = new CausalLinkAssessor().assess(List.of(only));
        assertThat(links).isEmpty();
    }

    @Test
    void analysisFlagParsesCsv() {
        Set<AnalysisFlag> flags = AnalysisFlag.parse("corroboration,timing,causal");
        assertThat(flags).isEqualTo(EnumSet.allOf(AnalysisFlag.class));
    }

    @Test
    void analysisFlagAcceptsEmpty() {
        assertThat(AnalysisFlag.parse("")).isEmpty();
        assertThat(AnalysisFlag.parse("  ")).isEmpty();
    }

    @Test
    void analysisFlagIsCaseInsensitive() {
        assertThat(AnalysisFlag.parse("Causal, Timing"))
                .isEqualTo(EnumSet.of(AnalysisFlag.CAUSAL, AnalysisFlag.TIMING));
    }

    @Test
    void analysisFlagRejectsUnknownToken() {
        assertThatThrownBy(() -> AnalysisFlag.parse("corroboration,bogus"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bogus");
    }

    // ----- helpers -----

    private static byte[] fingerprint(int seed) {
        byte[] out = new byte[32];
        Arrays.fill(out, (byte) seed);
        return out;
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }

    private static OndeEvent event(int seed, long hlc, byte[] producerFp, List<EventHash> after) {
        byte[] hash = new byte[32];
        Arrays.fill(hash, (byte) seed);
        byte[] schemaHash = new byte[32];
        return new OndeEvent(
                new EventHash(hash),
                EventHash.GENESIS,
                hlc,
                schemaHash,
                producerFp,
                new byte[] {(byte) seed},
                new byte[64],
                after);
    }
}
