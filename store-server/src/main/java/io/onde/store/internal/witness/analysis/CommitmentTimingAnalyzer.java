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
package io.onde.store.internal.witness.analysis;

import io.onde.verify.spec.CommitmentTimingAnalysis;
import io.onde.verify.spec.HlcConfidence;
import io.onde.verify.spec.TimingAssessment;

/**
 * Computes a T31 §36.2 {@link CommitmentTimingAnalysis} from raw commitment / trigger HLCs. The MVP
 * analyzer treats HLCs as approximately wall-clock-aligned (the v1 producer's HLC ticks with {@code
 * System.currentTimeMillis()}) so {@code delta_ms} reduces to a subtraction.
 *
 * <p>Only contract-bearing proofs use this analyzer. Plain log proofs (the common case) leave
 * {@code ContractProof.commitment_timing_analysis} unset and the {@link
 * io.onde.verify.analysis.AnalysisInterpreter} treats it as absent.
 *
 * <p>Threading: stateless / thread-safe.
 */
public final class CommitmentTimingAnalyzer {

    /** Threshold below which two HLCs are considered SIMULTANEOUS (1 ms). */
    public static final long SIMULTANEOUS_THRESHOLD_MS = 1L;

    public CommitmentTimingAnalyzer() {}

    /**
     * Build the timing analysis. {@code hlcConfidence} is supplied externally because the analyzer
     * cannot determine HLC quality from a single HLC pair; the caller decides based on its
     * knowledge of the cluster's clock-skew budget.
     */
    public CommitmentTimingAnalysis analyze(
            long commitmentHlc, long triggerHlc, HlcConfidence hlcConfidence) {
        long deltaMs = commitmentHlc - triggerHlc;
        TimingAssessment assessment;
        if (Math.abs(deltaMs) <= SIMULTANEOUS_THRESHOLD_MS) {
            assessment = TimingAssessment.SIMULTANEOUS;
        } else if (deltaMs < 0) {
            assessment = TimingAssessment.PRE_TRIGGER;
        } else {
            assessment = TimingAssessment.POST_TRIGGER;
        }
        return CommitmentTimingAnalysis.newBuilder()
                .setCommitmentHlc(commitmentHlc)
                .setTriggerHlc(triggerHlc)
                .setDeltaMs(deltaMs)
                .setAssessment(assessment)
                .setHlcConfidence(hlcConfidence == null ? HlcConfidence.HLC_UNKNOWN : hlcConfidence)
                .build();
    }
}
