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
package io.onde.store.internal.segment;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;

/**
 * Best-effort unmapping of {@link MappedByteBuffer} instances obtained via {@link
 * java.nio.channels.FileChannel#map}. The JDK does not expose a public unmap operation for these
 * buffers, so we go through {@code sun.misc.Unsafe.invokeCleaner} — the same path used by Lucene,
 * Kafka, Cassandra, and Chronicle. If the lookup fails (non-HotSpot JVM, restricted environment) we
 * fall back to GC-driven cleanup, which means the underlying file may stay locked on Windows until
 * the cleaner runs.
 */
public final class BufferUnmapper {

    private static final MethodHandle INVOKE_CLEANER = init();

    private BufferUnmapper() {}

    private static MethodHandle init() {
        try {
            Class<?> unsafeClass = Class.forName("sun.misc.Unsafe");
            Field theUnsafeField = unsafeClass.getDeclaredField("theUnsafe");
            theUnsafeField.setAccessible(true);
            Object theUnsafe = theUnsafeField.get(null);
            Method invokeCleaner = unsafeClass.getMethod("invokeCleaner", ByteBuffer.class);
            return MethodHandles.lookup().unreflect(invokeCleaner).bindTo(theUnsafe);
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }

    /** Releases the OS-level mapping. Safe to call once per buffer. */
    public static void unmap(MappedByteBuffer buffer) {
        if (INVOKE_CLEANER == null || buffer == null) {
            return;
        }
        try {
            INVOKE_CLEANER.invoke((ByteBuffer) buffer);
        } catch (Throwable ignored) {
            // best-effort — the cleaner will eventually run on GC
        }
    }
}
