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
package io.onde.store;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

/**
 * Argument-parser tests for {@link OndeNodeMain.Args}. Covers the legacy software-key path and the
 * new PKCS#11 flags introduced by D52 (prompt 09.16). Pure value-extraction — no node start.
 */
class OndeNodeMainArgsTest {

    @Test
    void defaultsWhenOnlyDataDirSupplied() {
        OndeNodeMain.Args parsed = OndeNodeMain.Args.parse(new String[] {"--data-dir=/tmp/onde"});
        assertThat(parsed.port()).isEqualTo(7000);
        assertThat(parsed.pkcs11Library()).isNull();
        assertThat(parsed.pkcs11Slot()).isZero();
        assertThat(parsed.pkcs11PinEnv()).isEqualTo("ONDE_PKCS11_PIN");
    }

    @Test
    void parsesPkcs11Flags() {
        OndeNodeMain.Args parsed =
                OndeNodeMain.Args.parse(
                        new String[] {
                            "--data-dir=/tmp/onde",
                            "--pkcs11-library=/usr/lib/softhsm/libsofthsm2.so",
                            "--pkcs11-slot=3",
                            "--pkcs11-alias=onde-node-key",
                            "--pkcs11-pin-env=MY_HSM_PIN"
                        });
        assertThat(parsed.pkcs11Library())
                .isEqualTo(java.nio.file.Path.of("/usr/lib/softhsm/libsofthsm2.so"));
        assertThat(parsed.pkcs11Slot()).isEqualTo(3);
        assertThat(parsed.pkcs11Alias()).isEqualTo("onde-node-key");
        assertThat(parsed.pkcs11PinEnv()).isEqualTo("MY_HSM_PIN");
    }

    @Test
    void pkcs11LibraryWithoutAliasRejected() {
        assertThatThrownBy(
                        () ->
                                OndeNodeMain.Args.parse(
                                        new String[] {
                                            "--data-dir=/tmp/onde",
                                            "--pkcs11-library=/usr/lib/softhsm/libsofthsm2.so"
                                        }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("--pkcs11-alias");
    }

    @Test
    void unknownFlagRejected() {
        assertThatThrownBy(
                        () ->
                                OndeNodeMain.Args.parse(
                                        new String[] {"--data-dir=/tmp/onde", "--bogus-flag=foo"}))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("unknown flag");
    }
}
