/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */
package io.onde.store.crypto;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Thrown by {@link KeyManager#loadPrivateKey(Path, char[])} when the supplied passphrase fails to
 * decrypt the PKCS#8 envelope. Carries no passphrase material in its message — only the file path.
 */
public final class WrongPassphraseException extends IOException {

    private static final long serialVersionUID = 1L;

    public WrongPassphraseException(Path file) {
        super("Incorrect passphrase for encrypted private key at " + file);
    }
}
