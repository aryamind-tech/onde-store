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
package io.onde.store.internal.read;

import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.internal.segment.CorruptedSegmentException;
import io.onde.store.internal.segment.SegmentHeader;
import io.onde.store.segment.OndeSegment;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.zip.CRC32;

/**
 * Decodes the on-disk layout of a closed {@link OndeSegment} from a heap {@code byte[]} into its
 * sequence of {@link OndeEvent}s, and computes the segment's per-event Merkle root.
 *
 * <p>This is the trustworthy counterpart of {@link OndeSegment#records()}: instead of reading
 * through a memory-mapped file, it walks bytes already pulled into the JVM heap by the read cache
 * (T19). Every record has its CRC32 checked the same way {@link OndeSegment#read(long)} checks it,
 * so a flipped bit between disk and the cache is caught here rather than silently served to
 * consumers.
 *
 * <p>The Merkle root is computed over the in-segment event hashes. Each event already carries its
 * 32-byte SHA-256 at the tail of its {@link OndeEventCodec} record, so the reader can extract
 * hashes without recomputing them. The root is the last node of the standard
 * "duplicate-last-on-odd" binary Merkle tree of those hashes.
 */
public final class SegmentReader {

    private SegmentReader() {}

    /**
     * Iterate every event in {@code segmentBytes} (the full file content of a closed Onde segment)
     * in append order. The iterator validates each record's CRC32 lazily on {@link
     * Iterator#next()}; a corrupt record raises {@link CorruptedSegmentException} wrapped in {@link
     * RuntimeException}.
     */
    public static Iterator<OndeEvent> events(byte[] segmentBytes) {
        Objects.requireNonNull(segmentBytes, "segmentBytes");
        if (segmentBytes.length < SegmentHeader.SIZE) {
            throw new IllegalArgumentException(
                    "segmentBytes shorter than header: " + segmentBytes.length);
        }
        return new RecordIterator(segmentBytes);
    }

    /** Convenience: collect every event into a list. */
    public static List<OndeEvent> readAll(byte[] segmentBytes) {
        List<OndeEvent> out = new ArrayList<>();
        Iterator<OndeEvent> it = events(segmentBytes);
        while (it.hasNext()) {
            out.add(it.next());
        }
        return out;
    }

    /**
     * Compute the Merkle root over the event hashes in {@code segmentBytes}. Returns the 32-byte
     * all-zero hash for an empty segment so the caller has a stable comparison value.
     *
     * <p>Tree shape: pair-wise SHA-256 of adjacent hashes; on an odd-length level the last hash is
     * duplicated, then promoted upward. Same construction as Bitcoin's transaction tree — chosen
     * for ease of verification and for stability across implementations.
     */
    public static byte[] merkleRoot(byte[] segmentBytes) {
        List<byte[]> hashes = extractHashes(segmentBytes);
        if (hashes.isEmpty()) {
            return new byte[EventHash.LENGTH];
        }
        while (hashes.size() > 1) {
            List<byte[]> next = new ArrayList<>((hashes.size() + 1) / 2);
            for (int i = 0; i < hashes.size(); i += 2) {
                byte[] left = hashes.get(i);
                byte[] right = (i + 1 < hashes.size()) ? hashes.get(i + 1) : left;
                next.add(sha256Pair(left, right));
            }
            hashes = next;
        }
        return hashes.get(0);
    }

    /** Number of valid records in the segment. Reads the framing only — not the payloads. */
    public static int eventCount(byte[] segmentBytes) {
        return extractHashes(segmentBytes).size();
    }

    private static List<byte[]> extractHashes(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        if (bytes.length < SegmentHeader.SIZE) {
            return List.of();
        }
        List<byte[]> hashes = new ArrayList<>();
        int pos = SegmentHeader.SIZE;
        while (pos + OndeSegment.RECORD_OVERHEAD <= bytes.length) {
            int length = readInt(bytes, pos);
            // Ranges checked against the buffer rather than against the file's nominal max:
            // we work from a heap copy, so the only ceiling is the byte[] length.
            if (length <= 0 || length > bytes.length - pos - OndeSegment.RECORD_OVERHEAD) {
                break;
            }
            int payloadStart = pos + OndeSegment.LENGTH_FIELD_SIZE;
            int crcOffset = payloadStart + length;
            int storedCrc = readInt(bytes, crcOffset);
            CRC32 crc = new CRC32();
            crc.update(bytes, payloadStart, length);
            if ((int) crc.getValue() != storedCrc) {
                throw new RuntimeException(
                        new CorruptedSegmentException(
                                String.format(
                                        "CRC32 mismatch at offset %d: stored=0x%08X actual=0x%08X",
                                        pos, storedCrc, (int) crc.getValue())));
            }
            // The encoded event ends with a 32-byte hash (see OndeEventCodec). Slice it out
            // without doing the full decode — the Merkle root only needs the identity hashes.
            byte[] hash = new byte[EventHash.LENGTH];
            System.arraycopy(bytes, crcOffset - EventHash.LENGTH, hash, 0, EventHash.LENGTH);
            hashes.add(hash);
            pos = crcOffset + OndeSegment.CRC_FIELD_SIZE;
        }
        return hashes;
    }

    private static int readInt(byte[] b, int pos) {
        return ((b[pos] & 0xFF) << 24)
                | ((b[pos + 1] & 0xFF) << 16)
                | ((b[pos + 2] & 0xFF) << 8)
                | (b[pos + 3] & 0xFF);
    }

    private static byte[] sha256Pair(byte[] left, byte[] right) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(left);
            md.update(right);
            return md.digest();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    /** Sequential, single-thread iterator over decoded events. */
    private static final class RecordIterator implements Iterator<OndeEvent> {
        private final byte[] bytes;
        private int pos;

        RecordIterator(byte[] bytes) {
            this.bytes = bytes;
            this.pos = SegmentHeader.SIZE;
        }

        @Override
        public boolean hasNext() {
            if (pos + OndeSegment.RECORD_OVERHEAD > bytes.length) {
                return false;
            }
            int length = readInt(bytes, pos);
            if (length <= 0) {
                return false;
            }
            return pos + OndeSegment.RECORD_OVERHEAD + length <= bytes.length;
        }

        @Override
        public OndeEvent next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            int length = readInt(bytes, pos);
            int payloadStart = pos + OndeSegment.LENGTH_FIELD_SIZE;
            int crcOffset = payloadStart + length;
            int storedCrc = readInt(bytes, crcOffset);
            CRC32 crc = new CRC32();
            crc.update(bytes, payloadStart, length);
            if ((int) crc.getValue() != storedCrc) {
                throw new RuntimeException(
                        new CorruptedSegmentException(
                                String.format(
                                        "CRC32 mismatch at offset %d: stored=0x%08X actual=0x%08X",
                                        pos, storedCrc, (int) crc.getValue())));
            }
            byte[] payload = new byte[length];
            System.arraycopy(bytes, payloadStart, payload, 0, length);
            pos = crcOffset + OndeSegment.CRC_FIELD_SIZE;
            return OndeEventCodec.decode(payload);
        }
    }
}
