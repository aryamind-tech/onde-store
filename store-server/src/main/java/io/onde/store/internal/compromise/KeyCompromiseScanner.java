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
package io.onde.store.internal.compromise;

import io.onde.protocol.compromise.KeyCompromiseDeclaration;
import io.onde.protocol.compromise.KeyCompromiseWarning;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.compromise.KeyCompromiseRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Scans a list of proof events against a list of declared key compromises and emits one {@link
 * KeyCompromiseWarning} per overlapping declaration (T19, prompt 04.03).
 *
 * <p>This is the read-side half of the prompt's "chain scanning" requirement — Onde Witness (week
 * 5) calls {@link KeyCompromiseRegistry#overlapping(long, long)} to find candidate declarations,
 * then passes the proof's events through this scanner to identify exactly which events fall in each
 * compromise window. Events flagged by a warning are marked AUTHENTICITY_UNVERIFIED in the
 * generated {@code .owp}; the chain hash sequence remains independently VERIFIED via {@link
 * io.onde.verify.chain.ChainVerifier}.
 *
 * <h2>Overlapping windows</h2>
 *
 * <p>Multiple declarations may cover overlapping HLC ranges or even the exact same range — both
 * cases are handled correctly: one warning is emitted per declaration, and the same event hash may
 * legitimately appear in multiple warnings (once per matching declaration). The verifier UI is
 * expected to render both warnings in full.
 *
 * <h2>Empty-result semantics</h2>
 *
 * <p>If a declaration's window overlaps the proof range but no proof event falls inside it (e.g.
 * the producer was offline, or the proof omits the affected events), {@link #scan(List, List)}
 * omits that declaration. There is nothing to flag, so emitting an affected-list-of-zero would be
 * noise. The Witness can still call {@link KeyCompromiseRegistry#overlapping} directly if it wants
 * to surface "a compromise was declared for a key your proof references but no events from your
 * proof fall in the window".
 */
public final class KeyCompromiseScanner {

    private KeyCompromiseScanner() {
        // utility class — not instantiable
    }

    /**
     * Inspect {@code proofEvents} against {@code declarations} and emit one warning per declaration
     * that affects at least one event in the proof.
     *
     * @param proofEvents events in the proof, in any order — the scanner does not require chain
     *     order
     * @param declarations the candidate compromise declarations, typically the result of {@link
     *     KeyCompromiseRegistry#overlapping(long, long)} called with the proof's HLC range
     */
    public static List<KeyCompromiseWarning> scan(
            List<OndeEvent> proofEvents, List<KeyCompromiseDeclaration> declarations) {
        Objects.requireNonNull(proofEvents, "proofEvents");
        Objects.requireNonNull(declarations, "declarations");

        List<KeyCompromiseWarning> warnings = new ArrayList<>();
        for (KeyCompromiseDeclaration decl : declarations) {
            List<EventHash> affected = new ArrayList<>();
            for (OndeEvent event : proofEvents) {
                if (decl.covers(event.hlc(), event.producerKeyFingerprint())) {
                    affected.add(event.hash());
                }
            }
            if (!affected.isEmpty()) {
                warnings.add(KeyCompromiseWarning.of(decl, affected));
            }
        }
        return warnings;
    }
}
