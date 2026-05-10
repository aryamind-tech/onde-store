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
package io.onde.store.anchor;

import io.onde.store.anchor.StoreTimeAnchoringConfig.TsaEndpoint;

/**
 * Adapter SPI for talking to an RFC 3161 trusted-timestamp authority — store-side mirror of {@code
 * io.onde.witness.core.anchor.TsaClient} (D50.3, prompt 09.14).
 *
 * <p>Production deployments use a JDK HTTP-backed implementation that POSTs a {@code TimeStampReq}
 * to the configured TSA endpoint per RFC 3161. Tests stub this interface directly so the
 * scheduler/emitter path can be exercised without network.
 */
public interface StoreTsaClient {

    byte[] requestToken(TsaEndpoint endpoint, byte[] sha256ChainHead) throws TsaClientException;

    /** Wraps any TSA-side failure so the scheduler can swallow it cleanly. */
    final class TsaClientException extends Exception {
        private static final long serialVersionUID = 1L;

        public TsaClientException(String message) {
            super(message);
        }

        public TsaClientException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
