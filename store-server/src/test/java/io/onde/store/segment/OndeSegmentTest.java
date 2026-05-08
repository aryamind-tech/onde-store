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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.onde.store.internal.segment.CorruptedSegmentException;
import io.onde.store.internal.segment.SegmentHeader;
class OndeSegmentTest {

    @Test
    void appendsAndReadsTenThousandKilobyteEvents(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("seg-bulk.ondelog");
        long max = 32L * 1024 * 1024;
        int count = 10_000;
        int size = 1024;
        long[] offsets = new long[count];
        try (OndeSegment segment = new OndeSegment(file, max)) {
            for (int i = 0; i < count; i++) {
                offsets[i] = segment.append(payload(i, size));
            }
            segment.fsync();
            for (int i = 0; i < count; i++) {
                assertArrayEquals(
                        payload(i, size),
                        segment.read(offsets[i]),
                        "mismatch at index " + i + " offset " + offsets[i]);
            }
            assertEquals(
                    SegmentHeader.SIZE + (long) count * (OndeSegment.RECORD_OVERHEAD + size),
                    segment.size());
        }
    }

    @Test
    void throwsSegmentFullWhenOutOfSpace(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("seg-tight.ondelog");
        // Header (64) + two 100-byte records (each 108 bytes) = 280 bytes used.
        // A third 108-byte record would need 388 — set max to 300 so the third fits nowhere.
        long max = SegmentHeader.SIZE + 2 * (OndeSegment.RECORD_OVERHEAD + 100) + 20;
        try (OndeSegment segment = new OndeSegment(file, max)) {
            byte[] body = new byte[100];
            segment.append(body);
            segment.append(body);
            SegmentFullException ex =
                    assertThrows(SegmentFullException.class, () -> segment.append(body));
            assertEquals(max, ex.maxSize());
            assertEquals(OndeSegment.RECORD_OVERHEAD + 100, ex.requestedRecordBytes());
        }
    }

    @Test
    void corruptionFiresListener(@TempDir Path tmp) throws IOException {
        // Gap 4 acceptance: a CRC failure must invoke the CorruptionListener so the node-level
        // health state can transition to READ_ONLY.
        Path file = tmp.resolve("seg-listener.ondelog");
        byte[] body = "payload".getBytes();
        AtomicReference<String> capturedDetail = new AtomicReference<>();
        AtomicReference<Throwable> capturedCause = new AtomicReference<>();
        CorruptionListener listener =
                (detail, cause) -> {
                    capturedDetail.set(detail);
                    capturedCause.set(cause);
                };
        try (OndeSegment segment = new OndeSegment(file, 4096, listener)) {
            long offset = segment.append(body);
            segment.fsync();
            try (FileChannel ch =
                    FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long target = offset + OndeSegment.LENGTH_FIELD_SIZE + 2;
                ByteBuffer one = ByteBuffer.allocate(1);
                ch.read(one, target);
                byte flipped = (byte) (one.get(0) ^ 0x10);
                one.clear();
                one.put(0, flipped);
                ch.write(one, target);
                ch.force(true);
            }
            assertThrows(CorruptedSegmentException.class, () -> segment.read(offset));
        }
        assertTrue(capturedDetail.get() != null && capturedDetail.get().contains("seg-listener"));
        assertTrue(capturedCause.get() instanceof CorruptedSegmentException);
    }

    @Test
    void detectsCrcCorruptionOnRead(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("seg-crc.ondelog");
        byte[] body = "hello world".getBytes();
        try (OndeSegment segment = new OndeSegment(file, 4096)) {
            long offset = segment.append(body);
            segment.fsync();
            // Sanity: clean read works.
            assertArrayEquals(body, segment.read(offset));
            // Flip one bit inside the payload region via a sibling channel.
            // mmap and pwrite share the page cache on Linux, so the change
            // is visible through the segment's mapped buffer.
            try (FileChannel ch =
                    FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                long target = offset + OndeSegment.LENGTH_FIELD_SIZE + 3;
                ByteBuffer one = ByteBuffer.allocate(1);
                ch.read(one, target);
                byte flipped = (byte) (one.get(0) ^ 0x40);
                one.clear();
                one.put(0, flipped);
                ch.write(one, target);
                ch.force(true);
            }
            assertThrows(CorruptedSegmentException.class, () -> segment.read(offset));
        }
    }

    @Test
    void concurrentReadsDoNotRaceWithWrites(@TempDir Path tmp) throws Exception {
        Path file = tmp.resolve("seg-concurrent.ondelog");
        long max = 16L * 1024 * 1024;
        int total = 5_000;
        int size = 256;
        long[] offsets = new long[total];
        AtomicLong publishedCount = new AtomicLong(0);
        AtomicReference<Throwable> readerError = new AtomicReference<>();
        AtomicBoolean writerDone = new AtomicBoolean(false);
        int readers = 4;

        try (OndeSegment segment = new OndeSegment(file, max)) {
            ExecutorService pool = Executors.newFixedThreadPool(readers);
            CountDownLatch start = new CountDownLatch(1);
            for (int t = 0; t < readers; t++) {
                pool.submit(
                        () -> {
                            try {
                                start.await();
                                int reads = 0;
                                while (reads < total) {
                                    long count = publishedCount.get();
                                    if (count == 0) {
                                        if (writerDone.get()) {
                                            return;
                                        }
                                        Thread.onSpinWait();
                                        continue;
                                    }
                                    int n = ThreadLocalRandom.current().nextInt((int) count);
                                    byte[] actual = segment.read(offsets[n]);
                                    byte[] expected = payload(n, size);
                                    if (!Arrays.equals(actual, expected)) {
                                        throw new AssertionError(
                                                "mismatch reading index "
                                                        + n
                                                        + " offset "
                                                        + offsets[n]);
                                    }
                                    reads++;
                                }
                            } catch (Throwable th) {
                                readerError.compareAndSet(null, th);
                            }
                        });
            }
            start.countDown();
            for (int i = 0; i < total; i++) {
                offsets[i] = segment.append(payload(i, size));
                // publishedCount.set provides happens-before: readers seeing
                // count >= i+1 also see offsets[i].
                publishedCount.set(i + 1);
            }
            writerDone.set(true);
            pool.shutdown();
            assertTrue(
                    pool.awaitTermination(60, TimeUnit.SECONDS),
                    "reader pool did not terminate within timeout");
            Throwable err = readerError.get();
            if (err != null) {
                fail("Concurrent reader observed an inconsistent state: " + err, err);
            }
            for (int i = 0; i < total; i++) {
                assertArrayEquals(payload(i, size), segment.read(offsets[i]));
            }
        }
    }

    @Test
    void reopensExistingSegmentAndRecoversTail(@TempDir Path tmp) throws IOException {
        Path file = tmp.resolve("seg-reopen.ondelog");
        long max = 1L << 16;
        long firstOffset;
        long secondOffset;
        long segmentId;
        try (OndeSegment segment = new OndeSegment(file, max)) {
            firstOffset = segment.append("first".getBytes());
            secondOffset = segment.append("second".getBytes());
            segment.fsync();
            segmentId = segment.header().segmentId();
        }
        try (OndeSegment segment = new OndeSegment(file, max)) {
            assertEquals(
                    segmentId, segment.header().segmentId(), "segment id should survive reopen");
            assertArrayEquals("first".getBytes(), segment.read(firstOffset));
            assertArrayEquals("second".getBytes(), segment.read(secondOffset));
            long thirdOffset = segment.append("third".getBytes());
            assertArrayEquals("third".getBytes(), segment.read(thirdOffset));
        }
    }

    @Test
    void readBeforeAppendThrowsIllegalArgument(@TempDir Path tmp) throws IOException {
        try (OndeSegment segment = new OndeSegment(tmp.resolve("s.ondelog"), 4096)) {
            assertThrows(IllegalArgumentException.class, () -> segment.read(SegmentHeader.SIZE));
            assertThrows(IllegalArgumentException.class, () -> segment.read(0));
        }
    }

    private static byte[] payload(int seed, int size) {
        byte[] out = new byte[size];
        for (int i = 0; i < size; i++) {
            out[i] = (byte) ((seed * 31 + i) & 0xFF);
        }
        return out;
    }
}
