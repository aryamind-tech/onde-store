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

import java.util.EnumSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Selector for which T31 analyses the {@code onde witness} CLI should compute and embed in a
 * generated proof. The set of selectors maps directly onto the three analysis fields the proof
 * carries (per SPEC_DECISIONS.md D28):
 *
 * <ul>
 *   <li>{@link #CORROBORATION} → {@code chain_proof.corroboration}
 *   <li>{@link #TIMING} → {@code contract.commitment_timing_analysis} (only meaningful for contract
 *       proofs; the analyzer is a no-op for plain log proofs)
 *   <li>{@link #CAUSAL} → {@code chain_proof.causal_links}
 * </ul>
 */
public enum AnalysisFlag {
    CORROBORATION,
    TIMING,
    CAUSAL;

    /**
     * Parse a comma-separated CLI argument such as {@code "corroboration,timing,causal"} into a
     * set. Tokens are case-insensitive and trimmed; unknown tokens raise {@link
     * IllegalArgumentException}.
     */
    public static Set<AnalysisFlag> parse(String csv) {
        Objects.requireNonNull(csv, "csv");
        Set<AnalysisFlag> out = EnumSet.noneOf(AnalysisFlag.class);
        if (csv.isBlank()) {
            return out;
        }
        for (String token : csv.split(",")) {
            String t = token.trim().toLowerCase(Locale.ROOT);
            if (t.isEmpty()) {
                continue;
            }
            switch (t) {
                case "corroboration":
                    out.add(CORROBORATION);
                    break;
                case "timing":
                    out.add(TIMING);
                    break;
                case "causal":
                    out.add(CAUSAL);
                    break;
                default:
                    throw new IllegalArgumentException(
                            "unknown --analysis token '"
                                    + token.trim()
                                    + "' (expected one of: corroboration, timing, causal)");
            }
        }
        return out;
    }
}
