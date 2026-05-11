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
package io.onde.store.license;

/**
 * Raised by {@link LicenseVerifier} when the supplied Store license key is missing, malformed,
 * expired, or otherwise un-trustable. The message is intentionally customer-facing and points at
 * {@code support@onde.io}; {@code OndeNodeMain.main} converts it into a fail-fast exit-2.
 *
 * <p>Mirror of the equivalent witness-server class shipped by 07.02 Phase 4 — kept as a separate
 * type (rather than depending across private repos) per the 08.01 "pick the simpler option"
 * guidance. A future refactor may extract a shared {@code onde-license-core} library.
 */
public class LicenseVerificationException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public LicenseVerificationException(String message) {
        super(message);
    }

    public LicenseVerificationException(String message, Throwable cause) {
        super(message, cause);
    }
}
