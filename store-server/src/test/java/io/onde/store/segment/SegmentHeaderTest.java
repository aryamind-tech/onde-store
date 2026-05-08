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
package io.onde.store.segment;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileChannel.MapMode;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.onde.store.internal.segment.CorruptedSegmentException;
import io.onde.store.internal.segment.SegmentHeader;
class SegmentHeaderTest {

    @Test
    void roundTripsAcrossWriteAndRead(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("hdr.bin");
        try (FileChannel ch = open(file)) {
            MappedByteBuffer buf = ch.map(MapMode.READ_WRITE, 0, SegmentHeader.SIZE * 2L);
            new SegmentHeader(0xDEAD_BEEFL, 1_700_000_000_000L).writeTo(buf);
            SegmentHeader read = SegmentHeader.readFrom(buf);
            assertEquals(0xDEAD_BEEFL, read.segmentId());
            assertEquals(1_700_000_000_000L, read.createdAtMillis());
        }
    }

    @Test
    void rejectsBadMagic(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("bad.bin");
        try (FileChannel ch = open(file)) {
            MappedByteBuffer buf = ch.map(MapMode.READ_WRITE, 0, SegmentHeader.SIZE * 2L);
            buf.putInt(0, 0xCAFEBABE);
            assertThrows(CorruptedSegmentException.class, () -> SegmentHeader.readFrom(buf));
        }
    }

    @Test
    void rejectsUnknownVersion(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("ver.bin");
        try (FileChannel ch = open(file)) {
            MappedByteBuffer buf = ch.map(MapMode.READ_WRITE, 0, SegmentHeader.SIZE * 2L);
            new SegmentHeader(1L, 1L).writeTo(buf);
            buf.putInt(4, 999);
            assertThrows(CorruptedSegmentException.class, () -> SegmentHeader.readFrom(buf));
        }
    }

    private static FileChannel open(Path file) throws IOException {
        return FileChannel.open(
                file, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
    }
}
