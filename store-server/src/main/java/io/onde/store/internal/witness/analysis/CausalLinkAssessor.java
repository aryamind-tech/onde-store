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

import com.google.protobuf.ByteString;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.verify.spec.CausalAssessment;
import io.onde.verify.spec.CausalLink;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Assesses T31 §36.3 causal links across a sequence of events. For each event that declares {@code
 * intended_after} causal predecessors, the assessor looks up the predecessor in the same proof's
 * event set (when present) and assesses whether the temporal relationship is COHERENT
 * (predecessor's HLC is strictly less), SUSPICIOUS (within 1 ms — possibly clock skew), or
 * IMPOSSIBLE (predecessor's HLC is greater).
 *
 * <p>Predecessors that are NOT in the proof's event set produce no CausalLink entry — the assessor
 * cannot tell whether they happened before without out-of-band data. A future analyzer with
 * cluster-wide HLC index access could resolve those as well.
 *
 * <p>Threading: stateless / thread-safe.
 */
public final class CausalLinkAssessor {

    /** Threshold below which two HLCs are flagged SUSPICIOUS rather than COHERENT. */
    public static final long SUSPICION_THRESHOLD_MS = 1L;

    public CausalLinkAssessor() {}

    public List<CausalLink> assess(List<OndeEvent> events) {
        Objects.requireNonNull(events, "events");
        Map<EventHash, OndeEvent> byHash = new HashMap<>();
        for (OndeEvent e : events) {
            byHash.put(e.hash(), e);
        }
        List<CausalLink> out = new ArrayList<>();
        for (OndeEvent event : events) {
            for (EventHash predecessorHash : event.intendedAfter()) {
                OndeEvent predecessor = byHash.get(predecessorHash);
                if (predecessor == null) {
                    // Out-of-proof predecessor; skip — we have no timing to compare.
                    continue;
                }
                long deltaMs = event.hlc() - predecessor.hlc();
                CausalAssessment assessment;
                String note = "";
                if (deltaMs > SUSPICION_THRESHOLD_MS) {
                    assessment = CausalAssessment.COHERENT;
                } else if (deltaMs >= -SUSPICION_THRESHOLD_MS
                        && deltaMs <= SUSPICION_THRESHOLD_MS) {
                    assessment = CausalAssessment.SUSPICIOUS;
                    note = "predecessor and successor HLCs within " + SUSPICION_THRESHOLD_MS + "ms";
                } else {
                    assessment = CausalAssessment.IMPOSSIBLE;
                    note = "predecessor HLC > successor HLC; clock skew or tampering";
                }
                out.add(
                        CausalLink.newBuilder()
                                .setFrom(ByteString.copyFrom(predecessorHash.toByteArray()))
                                .setTo(ByteString.copyFrom(event.hash().toByteArray()))
                                .setAssessment(assessment)
                                .setDeltaMs(deltaMs)
                                .setNote(note)
                                .build());
            }
        }
        return out;
    }
}
