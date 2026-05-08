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
package io.onde.store.cas;

import io.onde.protocol.event.EventHash;
import java.nio.file.Path;
import java.util.HexFormat;

/**
 * Helper main class for {@code CasStoreTest.recoversAfterCrashViaWalReplay}. Runs in a forked JVM:
 *
 * <ol>
 *   <li>Open a {@link CasStore} at the given path.
 *   <li>Insert one CAS head and one dedup entry.
 *   <li>Call {@link CasStore#flush()} so the WAL is fsync'd to disk.
 *   <li>Hard-exit via {@link Runtime#halt} to simulate a JVM crash: skips finalizers, shutdown
 *       hooks, and {@code CasStore.close}.
 * </ol>
 *
 * <p>The parent process then opens the same path with a fresh {@code CasStore} and asserts the
 * writes survived via WAL replay.
 *
 * <p>Argument layout: {@code <dbPath> <headKey> <newHashHex> <tokenHex> <dedupHashHex>}.
 */
public final class CasStoreCrashHelper {

    private CasStoreCrashHelper() {}

    public static void main(String[] args) {
        if (args.length != 5) {
            System.err.println(
                    "Usage: CasStoreCrashHelper <dbPath> <headKey> <newHashHex> "
                            + "<tokenHex> <dedupHashHex>");
            Runtime.getRuntime().halt(2);
            return;
        }
        Path dbPath = Path.of(args[0]);
        String headKey = args[1];
        EventHash newHead = EventHash.fromHex(args[2]);
        byte[] token = HexFormat.of().parseHex(args[3]);
        EventHash dedupHash = EventHash.fromHex(args[4]);

        CasStore store = new CasStore(dbPath);
        boolean casOk = store.compareAndSwap(headKey, EventHash.GENESIS, newHead);
        if (!casOk) {
            System.err.println("compareAndSwap failed unexpectedly");
            Runtime.getRuntime().halt(3);
        }
        boolean dedupOk = store.putDedupEntry(token, dedupHash);
        if (!dedupOk) {
            System.err.println("putDedupEntry failed unexpectedly");
            Runtime.getRuntime().halt(4);
        }
        store.flush();
        // Hard exit — skip CasStore.close() to simulate a crash.
        Runtime.getRuntime().halt(0);
    }
}
