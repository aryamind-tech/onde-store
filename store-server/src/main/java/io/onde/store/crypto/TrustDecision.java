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
package io.onde.store.crypto;

/**
 * The outcome of a {@link TrustEstablishmentPolicy#evaluateUnknownPeer} call (D46.2, prompt 09.10).
 *
 * <ul>
 *   <li>{@link #TRUST_AND_RECORD} — accept the peer connection AND write a {@code
 *       node.trust-established} event to the node-trust log so future restarts and other cluster
 *       members trust the same cert without re-prompting the policy.
 *   <li>{@link #REFUSE} — reject the peer; the TLS handshake fails. No log entry is written.
 * </ul>
 *
 * <p>Custom policy implementations return {@code TRUST_AND_RECORD} when their trust criteria are
 * satisfied (CA verification passed, fingerprint pre-shared, etc.) and {@code REFUSE} otherwise.
 * The recording side-effect is the responsibility of the framework — the policy does not write the
 * trust event itself.
 */
public enum TrustDecision {
    TRUST_AND_RECORD,
    REFUSE
}
