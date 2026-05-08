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

import java.io.Console;

/**
 * Resolves the passphrase used to encrypt or decrypt the node private key. Order of precedence:
 *
 * <ol>
 *   <li>Environment variable {@code ONDE_KEY_PASSPHRASE}.
 *   <li>Interactive prompt on {@link System#console()}.
 * </ol>
 *
 * <p>Both branches return a fresh {@code char[]}; the caller is expected to {@code Arrays.fill(buf,
 * '\0')} once finished.
 *
 * <p>This class never logs, never echoes, and never persists passphrase material. The environment
 * lookup uses {@link System#getenv(String)} so the value never lands in {@link
 * System#getProperties()} or any other structure that might be dumped to a heap snapshot.
 */
public final class PassphraseProvider {

    /** Name of the environment variable consulted first. */
    public static final String ENV_VAR = "ONDE_KEY_PASSPHRASE";

    /** Default prompt shown on the interactive fallback. */
    public static final String DEFAULT_PROMPT = "Onde key passphrase: ";

    private PassphraseProvider() {}

    /** {@code resolve(DEFAULT_PROMPT)}. */
    public static char[] resolve() {
        return resolve(DEFAULT_PROMPT);
    }

    /**
     * @throws IllegalStateException if neither the env var nor an interactive console is available,
     *     or if the supplied passphrase is empty
     */
    public static char[] resolve(String prompt) {
        String env = System.getenv(ENV_VAR);
        if (env != null && !env.isEmpty()) {
            return env.toCharArray();
        }
        Console console = System.console();
        if (console == null) {
            throw new IllegalStateException(
                    "Cannot read passphrase: set " + ENV_VAR + " or run with an interactive TTY");
        }
        char[] entered = console.readPassword("%s", prompt);
        if (entered == null || entered.length == 0) {
            throw new IllegalStateException("Empty passphrase");
        }
        return entered;
    }
}
