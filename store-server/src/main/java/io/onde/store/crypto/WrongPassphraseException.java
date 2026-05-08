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
