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

import io.onde.protocol.compromise.KeyCompromiseDeclaration;
import io.onde.protocol.compromise.KeyCompromiseEventCodec;
import io.onde.protocol.compromise.KeyCompromiseWarning;
import io.onde.protocol.compromise.UnauthorizedReporterException;
import io.onde.protocol.compromise.proto.KeyCompromisedEvent;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * Producer-side key-compromise registry handle (T19, prompt 04.03). Returned by {@link
 * ProducerContext#compromise()}; combines a declare path (writes to the {@code
 * compromise/<producerId>} sibling chain) with list / overlap-scan paths used by Onde Witness when
 * generating a proof.
 *
 * <h2>Threat model</h2>
 *
 * <p>If a producer's private key is compromised, signatures it produced inside the compromise
 * window are no longer trustworthy: an attacker holding the key could have forged events with valid
 * signatures. The hash chain still proves <em>ordering and tamper-evidence</em> — modifying a past
 * event invalidates every subsequent hash — so chain integrity is unaffected. Only authenticity
 * weakens, and only inside the declared window. See {@link KeyCompromiseWarning}.
 *
 * <h2>Declare flow</h2>
 *
 * <ol>
 *   <li>Validate fields via {@link KeyCompromiseEventCodec#encode} (sizes, replacement-differs,
 *       window orientation).
 *   <li>Verify the {@code reportedBy} fingerprint matches the compromise-chain signing key — this
 *       is the chain context's {@link ProducerContext#producerKeyFingerprint()}. The OndeEvent
 *       envelope's ECDSA signature is the authoritative attribution; rejecting a mismatched {@code
 *       reportedBy} prevents a writer from spoofing a different reporter.
 *   <li>Encode the {@link KeyCompromisedEvent} payload (with {@code "OKC1"} magic).
 *   <li>Append to the {@code compromise/<producerId>} chain via the sibling {@link
 *       ProducerContext}. The append + CAS provide invariant I2 (no chain break) for the compromise
 *       chain — same guarantee data chains have.
 * </ol>
 *
 * <p>Self-report vs. authority: the producer self-reports by writing through its own (post-key-
 * rotation) chain context — {@code reportedBy} is then the producer's new fingerprint, which is
 * also the chain signer. A designated authority reports by writing through their own chain context
 * with their own keypair; the same registry contract applies, just with a different
 * compromise-chain producerId. Either way the chain entry's ECDSA signature unambiguously
 * attributes the declaration.
 *
 * <h2>List &amp; overlap flows</h2>
 *
 * <p>{@link #list()} walks the compromise chain end-to-end. {@link #overlapping(long, long)}
 * filters that walk against an HLC range — the typical Onde Witness call when building a proof:
 * "give me every declaration whose window touches [proofFrom, proofUntil]". The chain is small
 * (compromises are exceptional, not routine) so a linear scan is fine and avoids needing a separate
 * index.
 */
public final class KeyCompromiseRegistry {

    private final ProducerContext compromiseChainContext;

    /**
     * Construct a registry bound to a compromise-chain context. Normally the caller does NOT invoke
     * this directly — {@link ProducerContext#compromise()} wires it up. Exposed so authority-side
     * setups (where the compromise chain is owned by a separate keypair) can attach a registry to a
     * context they manage themselves.
     */
    public KeyCompromiseRegistry(ProducerContext compromiseChainContext) {
        this.compromiseChainContext =
                Objects.requireNonNull(compromiseChainContext, "compromiseChainContext");
    }

    /**
     * Declare a key compromise. Validates the payload, verifies that {@code reportedBy} matches the
     * compromise-chain signing key, and appends a {@code key.compromised} event to the compromise
     * sibling chain.
     *
     * @return the recorded {@link KeyCompromiseDeclaration}
     * @throws UnauthorizedReporterException if {@code reportedBy} is not the chain's own signing
     *     key — the chain's ECDSA signature must attribute the declaration to the named reporter
     * @throws IllegalArgumentException if any payload field violates its contract (size,
     *     replacement-differs, window orientation)
     */
    public KeyCompromiseDeclaration declare(
            byte[] compromisedKeyFingerprint,
            long suspectedFromHlc,
            long suspectedUntilHlc,
            byte[] reportedBy,
            byte[] replacementKeyFingerprint)
            throws IOException {
        Objects.requireNonNull(reportedBy, "reportedBy");
        byte[] chainFingerprint = compromiseChainContext.producerKeyFingerprint();
        if (!Arrays.equals(reportedBy, chainFingerprint)) {
            throw new UnauthorizedReporterException(
                    "reportedBy fingerprint does not match the compromise-chain signing key — "
                            + "the chain's ECDSA signature must attribute the declaration to the "
                            + "named reporter (producer self-report or authority must each write "
                            + "through their own keypair's chain context)");
        }

        byte[] payload =
                KeyCompromiseEventCodec.encode(
                        compromisedKeyFingerprint,
                        suspectedFromHlc,
                        suspectedUntilHlc,
                        reportedBy,
                        replacementKeyFingerprint);
        compromiseChainContext.writeEvent(payload);

        return new KeyCompromiseDeclaration(
                compromisedKeyFingerprint,
                suspectedFromHlc,
                suspectedUntilHlc,
                reportedBy,
                replacementKeyFingerprint);
    }

    /**
     * Every declaration on this compromise chain, in chain (insertion) order. Empty list if no
     * compromises have been declared.
     */
    public List<KeyCompromiseDeclaration> list() {
        List<KeyCompromiseDeclaration> out = new ArrayList<>();
        for (Iterator<OndeEvent> it = compromiseChainContext.events(); it.hasNext(); ) {
            OndeEvent event = it.next();
            byte[] payload = event.payload();
            if (!KeyCompromiseEventCodec.isCompromisePayload(payload)) {
                continue;
            }
            KeyCompromiseEventCodec.tryDecode(payload)
                    .map(KeyCompromiseDeclaration::from)
                    .ifPresent(out::add);
        }
        return out;
    }

    /**
     * Filter {@link #list()} to declarations whose compromise window overlaps the inclusive HLC
     * range {@code [rangeFromHlc, rangeUntilHlc]}. Multiple declarations may be returned if their
     * windows overlap with the range and/or with each other — the caller (Onde Witness in week 5)
     * is expected to surface every match in the generated proof.
     *
     * @throws IllegalArgumentException if {@code rangeFromHlc > rangeUntilHlc}
     */
    public List<KeyCompromiseDeclaration> overlapping(long rangeFromHlc, long rangeUntilHlc) {
        if (rangeFromHlc > rangeUntilHlc) {
            throw new IllegalArgumentException(
                    "rangeFromHlc ("
                            + rangeFromHlc
                            + ") must not exceed rangeUntilHlc ("
                            + rangeUntilHlc
                            + ")");
        }
        List<KeyCompromiseDeclaration> out = new ArrayList<>();
        for (KeyCompromiseDeclaration decl : list()) {
            if (decl.overlaps(rangeFromHlc, rangeUntilHlc)) {
                out.add(decl);
            }
        }
        return out;
    }

    /**
     * The underlying compromise-chain context — exposed for tests and Onde Witness proof
     * generation.
     */
    public ProducerContext compromiseChain() {
        return compromiseChainContext;
    }
}
