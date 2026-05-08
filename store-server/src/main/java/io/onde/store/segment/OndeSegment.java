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

import io.onde.store.internal.segment.BufferUnmapper;
import io.onde.store.internal.segment.CorruptedSegmentException;
import io.onde.store.internal.segment.SegmentHeader;
import java.io.IOException;
import java.lang.invoke.VarHandle;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileChannel.MapMode;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.CRC32;

/**
 * Fixed-size, append-only segment backed by a single {@link MappedByteBuffer}.
 *
 * <p>This is the foundation of Onde's write path (T5 — Write Path): a memory-mapped file that holds
 * a contiguous run of length-prefixed, CRC-checked records, written by exactly one thread and
 * readable by any number of threads concurrently.
 *
 * <h2>Layout</h2>
 *
 * <p>A {@link SegmentHeader} occupies the first {@value SegmentHeader#SIZE} bytes. Records follow:
 *
 * <pre>
 * +------+------------+-------+
 * |  len |  payload   |  crc  |
 * | (4B) |  (len B)   | (4B)  |
 * +------+------------+-------+
 * </pre>
 *
 * <p>{@code len} and {@code crc} are big-endian 32-bit ints. {@code crc} is the {@link CRC32} of
 * the payload bytes only.
 *
 * <h2>Concurrency model</h2>
 *
 * <ul>
 *   <li>Exactly one writer thread invokes {@link #append(byte[])} and {@link #fsync()}.
 *   <li>Any number of reader threads invoke {@link #read(long)} concurrently with the writer, but
 *       only with offsets returned by appends that have already returned.
 *   <li>{@link #size()} is safe to call from any thread.
 *   <li>{@link #close()} must not race with appends or reads.
 * </ul>
 *
 * <p>Lock-freedom comes from a single {@link AtomicLong} write position. The writer publishes a
 * record by storing the new position after the bytes have been written; readers acquire the
 * position before reading. Absolute (positional) {@code ByteBuffer} accessors avoid mutating any
 * per-buffer state, so readers do not need their own {@code duplicate()}.
 *
 * <h2>Limits</h2>
 *
 * <p>{@code maxSizeBytes} is capped at {@link Integer#MAX_VALUE} — the addressable range of one
 * {@code MappedByteBuffer}. Files larger than that require multiple segments, which is the
 * responsibility of the layer above. Default segment size is {@value #DEFAULT_MAX_SIZE} bytes (128
 * MiB).
 */
public final class OndeSegment implements AutoCloseable {

    /** Default segment size: 128 MiB. */
    public static final int DEFAULT_MAX_SIZE = 128 * 1024 * 1024;

    /** Bytes consumed by the length prefix in front of every record. */
    public static final int LENGTH_FIELD_SIZE = 4;

    /** Bytes consumed by the CRC32 trailer behind every record. */
    public static final int CRC_FIELD_SIZE = 4;

    /** Per-record framing overhead = length prefix + CRC trailer. */
    public static final int RECORD_OVERHEAD = LENGTH_FIELD_SIZE + CRC_FIELD_SIZE;

    private final Path file;
    private final int maxSizeBytes;
    private final FileChannel channel;
    private final MappedByteBuffer buffer;
    private final SegmentHeader header;
    private final AtomicLong writePosition;
    private final CorruptionListener corruptionListener;
    private volatile boolean closed;

    /**
     * Open or create a segment at {@code file} sized to {@code maxSizeBytes}.
     *
     * <p>If the file does not exist (or is shorter than the header) it is created and a fresh
     * header is written. Otherwise the existing header is validated and the write position is
     * recovered by scanning records from the end of the header until the first invalid one —
     * anything past that is treated as torn or unwritten and will be overwritten by the next
     * append.
     */
    public OndeSegment(Path file, long maxSizeBytes) throws IOException {
        this(file, maxSizeBytes, CorruptionListener.NONE);
    }

    /**
     * Variant accepting a {@link CorruptionListener} that fires on first detection of
     * non-recoverable corruption (failed CRC, header magic mismatch, etc.). The listener runs
     * synchronously inside {@link #read} — implementations must be fast and side-effect-only.
     */
    public OndeSegment(Path file, long maxSizeBytes, CorruptionListener corruptionListener)
            throws IOException {
        Objects.requireNonNull(file, "file");
        this.corruptionListener =
                corruptionListener == null ? CorruptionListener.NONE : corruptionListener;
        if (maxSizeBytes <= SegmentHeader.SIZE + RECORD_OVERHEAD) {
            throw new IllegalArgumentException(
                    "maxSizeBytes "
                            + maxSizeBytes
                            + " too small (must exceed header + record overhead = "
                            + (SegmentHeader.SIZE + RECORD_OVERHEAD)
                            + ")");
        }
        if (maxSizeBytes > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "maxSizeBytes "
                            + maxSizeBytes
                            + " exceeds MappedByteBuffer addressable range "
                            + Integer.MAX_VALUE);
        }
        this.file = file;
        this.maxSizeBytes = (int) maxSizeBytes;

        FileChannel ch =
                FileChannel.open(
                        file,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE);
        boolean ok = false;
        try {
            boolean isNew = ch.size() < SegmentHeader.SIZE;
            this.channel = ch;
            this.buffer = ch.map(MapMode.READ_WRITE, 0, this.maxSizeBytes);
            if (isNew) {
                this.header =
                        new SegmentHeader(
                                ThreadLocalRandom.current().nextLong() & Long.MAX_VALUE,
                                System.currentTimeMillis());
                this.header.writeTo(this.buffer);
                this.buffer.force(0, SegmentHeader.SIZE);
                this.writePosition = new AtomicLong(SegmentHeader.SIZE);
            } else {
                this.header = SegmentHeader.readFrom(this.buffer);
                this.writePosition = new AtomicLong(recoverTail(this.buffer, this.maxSizeBytes));
            }
            ok = true;
        } finally {
            if (!ok) {
                ch.close();
            }
        }
    }

    /**
     * Append {@code eventBytes} as a single record and return the offset at which it starts (i.e.
     * the offset of its 4-byte length prefix).
     *
     * <p>Atomicity: a partially-written record is never observable. The record is published to
     * readers only after all of length, payload, and CRC have been written.
     */
    public long append(byte[] eventBytes) throws SegmentFullException {
        Objects.requireNonNull(eventBytes, "eventBytes");
        if (closed) {
            throw new IllegalStateException("Segment is closed: " + file);
        }
        long offset = writePosition.get();
        int recordSize = RECORD_OVERHEAD + eventBytes.length;
        long recordEnd = offset + recordSize;
        if (recordEnd > maxSizeBytes) {
            throw new SegmentFullException(offset, maxSizeBytes, recordSize);
        }
        int crc = computeCrc(eventBytes);
        int intOffset = (int) offset;
        buffer.putInt(intOffset, eventBytes.length);
        buffer.put(intOffset + LENGTH_FIELD_SIZE, eventBytes, 0, eventBytes.length);
        buffer.putInt(intOffset + LENGTH_FIELD_SIZE + eventBytes.length, crc);
        // Off-heap MappedByteBuffer writes are not ordered with respect to the volatile store
        // below on weakly-ordered hardware (ARM). Insert an explicit release fence so a reader
        // that observes the new writePosition is guaranteed to see the bytes we just wrote.
        // On x86 (TSO) this is a no-op at the hardware level but the JIT still respects it.
        VarHandle.releaseFence();
        // Volatile write — establishes happens-before with reader's get().
        writePosition.set(recordEnd);
        return offset;
    }

    /**
     * Read the record stored at {@code offset}. Verifies CRC32 before returning.
     *
     * @throws IllegalStateException if this segment has been closed
     * @throws IllegalArgumentException if {@code offset} is inside the header or at/past the
     *     current write position (i.e. the caller is asking for a record that has not been
     *     published yet)
     * @throws CorruptedSegmentException if the record's length field is malformed or its CRC32 does
     *     not match the stored payload
     */
    public byte[] read(long offset) throws IOException {
        if (closed) {
            throw new IllegalStateException("Segment is closed: " + file);
        }
        long writePos = writePosition.get();
        if (offset < SegmentHeader.SIZE) {
            throw new IllegalArgumentException(
                    "offset " + offset + " is inside the header (size " + SegmentHeader.SIZE + ")");
        }
        if (offset + LENGTH_FIELD_SIZE > writePos) {
            throw new IllegalArgumentException(
                    "offset " + offset + " is at or past the write position " + writePos);
        }
        int intOffset = (int) offset;
        int length = buffer.getInt(intOffset);
        int maxRecordPayload = maxSizeBytes - SegmentHeader.SIZE - RECORD_OVERHEAD;
        if (length < 0 || length > maxRecordPayload) {
            throw new CorruptedSegmentException(
                    "Invalid record length " + length + " at offset " + offset);
        }
        long end = offset + LENGTH_FIELD_SIZE + length + CRC_FIELD_SIZE;
        if (end > writePos) {
            throw new CorruptedSegmentException(
                    "Record at offset " + offset + " extends past write position " + writePos);
        }
        byte[] data = new byte[length];
        buffer.get(intOffset + LENGTH_FIELD_SIZE, data, 0, length);
        int storedCrc = buffer.getInt(intOffset + LENGTH_FIELD_SIZE + length);
        int actualCrc = computeCrc(data);
        if (storedCrc != actualCrc) {
            CorruptedSegmentException ex =
                    new CorruptedSegmentException(
                            String.format(
                                    "CRC32 mismatch at offset %d: stored=0x%08X actual=0x%08X",
                                    offset, storedCrc, actualCrc));
            // Fire the listener BEFORE throwing so the node-level health state transitions
            // even if the caller swallows the exception. Listener is best-effort — its own
            // exceptions must not mask the corruption error.
            try {
                corruptionListener.onCorruption("segment " + file + " offset " + offset, ex);
            } catch (RuntimeException ignored) {
                // listener errors must not mask the original corruption
            }
            throw ex;
        }
        return data;
    }

    /**
     * Iterate over every published record from the start of the segment to the current write
     * position. Snapshots the position at construction — records appended after iteration starts
     * are not visible. Single-threaded use only: each {@link Iterator#next()} reads the next record
     * sequentially and advances the cursor.
     */
    public Iterator<byte[]> records() {
        if (closed) {
            throw new IllegalStateException("Segment is closed: " + file);
        }
        final long endExclusive = writePosition.get();
        return new Iterator<byte[]>() {
            private long cursor = SegmentHeader.SIZE;

            @Override
            public boolean hasNext() {
                return cursor < endExclusive;
            }

            @Override
            public byte[] next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                try {
                    byte[] data = read(cursor);
                    cursor += RECORD_OVERHEAD + data.length;
                    return data;
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            }
        };
    }

    /** Force all written bytes to durable storage. */
    public void fsync() throws IOException {
        if (closed) {
            throw new IllegalStateException("Segment is closed: " + file);
        }
        buffer.force();
    }

    /** Bytes used so far, including the header. */
    public long size() {
        return writePosition.get();
    }

    /** Maximum size of this segment in bytes. */
    public long maxSize() {
        return maxSizeBytes;
    }

    /** The backing file. */
    public Path file() {
        return file;
    }

    /** The header read or written at construction time. */
    public SegmentHeader header() {
        return header;
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        IOException firstFailure = null;
        try {
            buffer.force();
        } catch (RuntimeException e) {
            firstFailure = new IOException("force() failed during close", e);
        }
        try {
            BufferUnmapper.unmap(buffer);
        } catch (RuntimeException e) {
            if (firstFailure == null) {
                firstFailure = new IOException("unmap failed during close", e);
            }
        }
        try {
            channel.close();
        } catch (IOException e) {
            if (firstFailure == null) {
                firstFailure = e;
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    static int computeCrc(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return (int) crc.getValue();
    }

    /**
     * Walk records forward from the end of the header and return the offset just past the last
     * fully-valid record. A record is valid iff its length is positive and in-range, its bytes are
     * mapped, and its CRC matches.
     */
    private static long recoverTail(MappedByteBuffer buffer, int maxSize) {
        long pos = SegmentHeader.SIZE;
        int maxRecordPayload = maxSize - SegmentHeader.SIZE - RECORD_OVERHEAD;
        while (pos + RECORD_OVERHEAD <= maxSize) {
            int length = buffer.getInt((int) pos);
            // Defence against torn writes whose length field happens to look
            // like a huge integer: refuse to allocate anything that could not
            // legitimately fit in this segment.
            if (length <= 0 || length > maxRecordPayload) {
                break;
            }
            long end = pos + LENGTH_FIELD_SIZE + length + CRC_FIELD_SIZE;
            if (end > maxSize) {
                break;
            }
            byte[] data = new byte[length];
            buffer.get((int) pos + LENGTH_FIELD_SIZE, data, 0, length);
            int storedCrc = buffer.getInt((int) (pos + LENGTH_FIELD_SIZE + length));
            if (storedCrc != computeCrc(data)) {
                break;
            }
            pos = end;
        }
        return pos;
    }
}
