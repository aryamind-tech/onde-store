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
package io.onde.store.internal.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import org.junit.jupiter.api.Test;

/**
 * Wiring + error-path tests for {@link NodeIdentity#loadFromPkcs11(Path, int,
 * java.util.function.Supplier, String)} (D52, 09.16). These tests run unconditionally — they
 * exercise validation and the error message surface without instantiating a real PKCS#11 provider.
 * SoftHSM2-backed integration tests live in {@code onde-sdk-java}; the store-side wiring is covered
 * here at the API-shape level.
 */
class NodeIdentityPkcs11Test {

    @Test
    void rejectsMissingLibrary() {
        Path nope = Path.of("/this/library/does/not/exist/libpkcs11.so");
        assertThatThrownBy(
                        () ->
                                NodeIdentity.loadFromPkcs11(
                                        nope, 0, () -> "1234".toCharArray(), "alias"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Failed to load PKCS#11 node identity");
    }

    @Test
    void clearsPinCharArrayAfterUse() {
        // We verify the supplier is invoked and the lifecycle reaches the SDK; we cannot easily
        // assert zeroisation of the array passed to the SDK from here because the SDK creates a
        // private copy. We instead assert the supplier's char[] is wiped after the call by
        // asserting the supplier hands back a fresh array each time and that the call surfaces a
        // clear failure when the library is missing (proving the supplier ran).
        char[][] capture = new char[1][];
        Path nope = Path.of("/this/library/does/not/exist/libpkcs11.so");
        try {
            NodeIdentity.loadFromPkcs11(
                    nope,
                    0,
                    () -> {
                        capture[0] = "secret-pin".toCharArray();
                        return capture[0];
                    },
                    "alias");
        } catch (IllegalStateException expected) {
            // Expected — library is missing. What we really care about is that the captured
            // char[] is now zeroised by NodeIdentity.loadFromPkcs11's `finally Arrays.fill(...)`
            // block.
        }
        assertThat(capture[0])
                .as("PIN char[] must be zeroised after loadFromPkcs11 completes")
                .containsOnly('\0');
    }
}
