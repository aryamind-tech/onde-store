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

import java.io.IOException;
import java.nio.MappedByteBuffer;

/**
 * Fixed 64-byte header written at offset 0 of every Onde segment file.
 *
 * <pre>
 * 0x00  4 bytes   magic       "ONDE" (0x4F 0x4E 0x44 0x45)
 * 0x04  4 bytes   version     int, big-endian (currently 1)
 * 0x08  8 bytes   segmentId   long, big-endian
 * 0x10  8 bytes   createdAt   long millis since epoch, big-endian
 * 0x18  40 bytes  reserved    zero-filled, available for future use
 * </pre>
 *
 * <p>All multi-byte fields are big-endian, matching the default order of {@link
 * java.nio.ByteBuffer}.
 */
public final class SegmentHeader {

    /** Total size of the header in bytes. */
    public static final int SIZE = 64;

    /** ASCII "ONDE" packed into a big-endian int. */
    public static final int MAGIC = 0x4F4E4445;

    /** Header schema version recognised by this build. */
    public static final int VERSION = 1;

    private static final int MAGIC_OFFSET = 0;
    private static final int VERSION_OFFSET = 4;
    private static final int SEGMENT_ID_OFFSET = 8;
    private static final int CREATED_AT_OFFSET = 16;
    private static final int RESERVED_OFFSET = 24;
    private static final int RESERVED_SIZE = SIZE - RESERVED_OFFSET;

    private final long segmentId;
    private final long createdAtMillis;

    public SegmentHeader(long segmentId, long createdAtMillis) {
        this.segmentId = segmentId;
        this.createdAtMillis = createdAtMillis;
    }

    public long segmentId() {
        return segmentId;
    }

    public long createdAtMillis() {
        return createdAtMillis;
    }

    /** Write this header into the first {@value #SIZE} bytes of {@code buffer}. */
    public void writeTo(MappedByteBuffer buffer) {
        if (buffer.capacity() < SIZE) {
            throw new IllegalArgumentException(
                    "Buffer capacity " + buffer.capacity() + " < header size " + SIZE);
        }
        buffer.putInt(MAGIC_OFFSET, MAGIC);
        buffer.putInt(VERSION_OFFSET, VERSION);
        buffer.putLong(SEGMENT_ID_OFFSET, segmentId);
        buffer.putLong(CREATED_AT_OFFSET, createdAtMillis);
        // Explicitly zero the reserved region — fresh maps over sparse files
        // already read as zero, but a reused file may carry stale bytes.
        for (int i = 0; i < RESERVED_SIZE; i++) {
            buffer.put(RESERVED_OFFSET + i, (byte) 0);
        }
    }

    /** Read and validate a header from the first {@value #SIZE} bytes of {@code buffer}. */
    public static SegmentHeader readFrom(MappedByteBuffer buffer) throws IOException {
        if (buffer.capacity() < SIZE) {
            throw new CorruptedSegmentException(
                    "Buffer capacity " + buffer.capacity() + " < header size " + SIZE);
        }
        int magic = buffer.getInt(MAGIC_OFFSET);
        if (magic != MAGIC) {
            throw new CorruptedSegmentException(
                    String.format("Bad magic 0x%08X, expected 0x%08X (\"ONDE\")", magic, MAGIC));
        }
        int version = buffer.getInt(VERSION_OFFSET);
        if (version != VERSION) {
            throw new CorruptedSegmentException(
                    "Unsupported segment version " + version + ", supported: " + VERSION);
        }
        long id = buffer.getLong(SEGMENT_ID_OFFSET);
        long createdAt = buffer.getLong(CREATED_AT_OFFSET);
        return new SegmentHeader(id, createdAt);
    }
}
