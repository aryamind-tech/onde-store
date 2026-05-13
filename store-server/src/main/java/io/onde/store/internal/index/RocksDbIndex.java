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
package io.onde.store.internal.index;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.lifecycle.proto.IndexEntry;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteOptions;

/**
 * Three-column-family RocksDB-backed query index for Onde Store (D45.1, prompt 09.09). Stores
 * primary event hashes keyed by three orthogonal access patterns:
 *
 * <ul>
 *   <li>{@code cf_type_time}: {@code event_type ‖ hlc ‖ producer_seq → event_hash} — supports "all
 *       events of type X in [t1, t2]" prefix scans.
 *   <li>{@code cf_seq}: {@code producer_seq → event_hash} — supports "events s1..s2" range scans.
 *   <li>{@code cf_schema}: {@code schema_hash ‖ hlc → event_hash} — supports "all events with
 *       schema H in [t1, t2]" prefix scans.
 * </ul>
 *
 * <h2>Key encoding (D45.1)</h2>
 *
 * <ul>
 *   <li>{@code event_type}: 2-byte big-endian unsigned length prefix + UTF-8 bytes. Bounded to 256
 *       UTF-8 bytes by {@code IndexEntryCodec} so the length always fits in a uint16.
 *   <li>{@code hlc}: 8 bytes big-endian signed int64. Matches §3.3 wire format.
 *   <li>{@code producer_seq}: 8 bytes big-endian unsigned int64. Lexicographic byte order matches
 *       numeric order for non-negative values (which producer_seq always is).
 *   <li>{@code schema_hash}: 32 raw bytes.
 * </ul>
 *
 * <h2>Index stores hashes only (D45 anti-pattern)</h2>
 *
 * <p>RocksDB values are exactly 32 bytes — the primary event's chain hash. Full events live in
 * Chronicle Queue segments; the caller fetches them via existing chain-read APIs after the index
 * yields the matching hashes. Storing full events would duplicate storage and double the tampering
 * surface.
 *
 * <h2>Threading</h2>
 *
 * <p>{@code RocksDbIndex} is safe for concurrent reads + writes. RocksDB's {@link
 * OptimisticTransactionDB}-equivalent guarantees aren't needed here — index writes are
 * synchronous-with-primary-append (D45.6) and per primary-append they touch each CF at most once,
 * so there's no compound transactional surface.
 */
public final class RocksDbIndex implements AutoCloseable {

    static {
        // Loads the bundled native shared library once per JVM. Idempotent.
        RocksDB.loadLibrary();
    }

    private static final String CF_TYPE_TIME = "cf_type_time";
    private static final String CF_SEQ = "cf_seq";
    private static final String CF_SCHEMA = "cf_schema";

    private final RocksDB db;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final ColumnFamilyHandle defaultCf;
    private final ColumnFamilyHandle typeTimeCf;
    private final ColumnFamilyHandle seqCf;
    private final ColumnFamilyHandle schemaCf;
    private final WriteOptions writeOptions;
    private final ReadOptions readOptions;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public RocksDbIndex(Path dbPath) {
        Objects.requireNonNull(dbPath, "dbPath");
        try {
            Files.createDirectories(dbPath);
        } catch (IOException e) {
            throw new RocksDbIndexException("Cannot create index directory " + dbPath, e);
        }
        this.dbOptions =
                new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
        this.cfOptions = new ColumnFamilyOptions();
        List<ColumnFamilyDescriptor> descriptors =
                List.of(
                        new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_TYPE_TIME.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_SEQ.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_SCHEMA.getBytes(StandardCharsets.UTF_8), cfOptions));
        List<ColumnFamilyHandle> handles = new ArrayList<>(descriptors.size());
        RocksDB opened;
        try {
            opened = RocksDB.open(dbOptions, dbPath.toString(), descriptors, handles);
        } catch (RocksDBException e) {
            this.dbOptions.close();
            this.cfOptions.close();
            throw new RocksDbIndexException("Cannot open index DB at " + dbPath, e);
        }
        this.db = opened;
        this.defaultCf = handles.get(0);
        this.typeTimeCf = handles.get(1);
        this.seqCf = handles.get(2);
        this.schemaCf = handles.get(3);
        this.writeOptions = new WriteOptions();
        this.readOptions = new ReadOptions();
    }

    /**
     * Insert one entry into all three column families. Idempotent — re-inserting the same (entry →
     * hash) tuple is a no-op. Per D45.6 this is called synchronously per primary-event append.
     */
    public void put(IndexEntry entry) {
        ensureOpen();
        Objects.requireNonNull(entry, "entry");
        byte[] hash = entry.getPrimaryEventHash().toByteArray();
        if (hash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "primary_event_hash must be "
                            + EventHash.LENGTH
                            + " bytes, got "
                            + hash.length);
        }
        try {
            // cf_type_time — only emit if event_type is non-empty (events without a type are
            // queryable only by sequence and schema).
            if (!entry.getEventType().isEmpty()) {
                byte[] typeKey =
                        encodeTypeTimeKey(
                                entry.getEventType(), entry.getHlc(), entry.getProducerSeq());
                db.put(typeTimeCf, writeOptions, typeKey, hash);
            }
            // cf_seq — always; producer_seq is required.
            byte[] seqKey = encodeSeqKey(entry.getProducerSeq());
            db.put(seqCf, writeOptions, seqKey, hash);
            // cf_schema — only emit if schema_hash is non-empty.
            if (!entry.getSchemaHash().isEmpty()) {
                byte[] schemaKey =
                        encodeSchemaKey(entry.getSchemaHash().toByteArray(), entry.getHlc());
                db.put(schemaCf, writeOptions, schemaKey, hash);
            }
        } catch (RocksDBException e) {
            throw new RocksDbIndexException("index put failed", e);
        }
    }

    /**
     * Range scan over {@code cf_type_time} for one event_type, returning hashes whose HLC falls in
     * [{@code fromHlc}, {@code toHlc}] (inclusive). Iteration order matches key sort order (HLC
     * ascending, then producer_seq for tiebreak). Empty list if no matches.
     */
    public List<byte[]> getByEventType(String eventType, long fromHlc, long toHlc) {
        ensureOpen();
        Objects.requireNonNull(eventType, "eventType");
        if (eventType.isEmpty()) {
            throw new IllegalArgumentException("eventType must not be empty");
        }
        if (fromHlc > toHlc) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + fromHlc + " > " + toHlc);
        }
        byte[] prefix = encodeTypeTimePrefix(eventType);
        byte[] startKey = encodeTypeTimeKey(eventType, fromHlc, 0L);
        byte[] endKeyExclusive = encodeTypeTimeKey(eventType, toHlc, Long.MAX_VALUE);
        return scanInclusive(typeTimeCf, prefix, startKey, endKeyExclusive);
    }

    /**
     * Range scan over {@code cf_seq} for producer_seq in [{@code fromSeq}, {@code toSeq}]
     * inclusive.
     */
    public List<byte[]> getBySeq(long fromSeq, long toSeq) {
        ensureOpen();
        if (fromSeq > toSeq) {
            throw new IllegalArgumentException("fromSeq > toSeq: " + fromSeq + " > " + toSeq);
        }
        byte[] startKey = encodeSeqKey(fromSeq);
        byte[] endKeyInclusive = encodeSeqKey(toSeq);
        // No prefix for cf_seq — every key has the same 8-byte length.
        return scanRange(seqCf, startKey, endKeyInclusive);
    }

    /**
     * Range scan over {@code cf_schema} for one schema_hash, returning hashes whose HLC falls in
     * [{@code fromHlc}, {@code toHlc}] inclusive.
     */
    public List<byte[]> getBySchema(byte[] schemaHash, long fromHlc, long toHlc) {
        ensureOpen();
        Objects.requireNonNull(schemaHash, "schemaHash");
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be " + EventHash.LENGTH + " bytes, got " + schemaHash.length);
        }
        if (fromHlc > toHlc) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + fromHlc + " > " + toHlc);
        }
        byte[] startKey = encodeSchemaKey(schemaHash, fromHlc);
        byte[] endKeyInclusive = encodeSchemaKey(schemaHash, toHlc);
        return scanRange(schemaCf, startKey, endKeyInclusive);
    }

    // -------------------------------------------------------------------------
    // Paginated scans (F-STORE-QUERY-1 / 09.31)
    // -------------------------------------------------------------------------

    /**
     * One page of a paginated index scan. {@code hashes} carries up to {@code limit} event hashes
     * in the order they appear in the underlying column family. {@code nextStartKey} is the raw
     * RocksDB key at which the next page should resume — {@code null} when the scan is exhausted.
     *
     * <p>Callers handle {@code nextStartKey} as opaque bytes; the gRPC layer wraps it in a
     * versioned cursor (see {@code OndeQueryServiceImpl.CursorCodec}).
     */
    public record Page(List<byte[]> hashes, byte[] nextStartKey) {
        public Page {
            Objects.requireNonNull(hashes, "hashes");
            hashes = List.copyOf(hashes);
        }
    }

    /**
     * Paginated range scan over {@code cf_type_time}. {@code startKeyInclusive} resumes a previous
     * scan: when non-null the iterator seeks to that key and includes it. {@code limit} caps the
     * returned page; the iterator over-fetches by one to detect whether more pages exist (the
     * over-fetched key becomes {@link Page#nextStartKey}).
     */
    public Page pageByEventType(
            String eventType, long fromHlc, long toHlc, byte[] startKeyInclusive, int limit) {
        ensureOpen();
        Objects.requireNonNull(eventType, "eventType");
        if (eventType.isEmpty()) {
            throw new IllegalArgumentException("eventType must not be empty");
        }
        if (fromHlc > toHlc) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + fromHlc + " > " + toHlc);
        }
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive: " + limit);
        }
        byte[] prefix = encodeTypeTimePrefix(eventType);
        byte[] startKey =
                startKeyInclusive != null
                        ? startKeyInclusive
                        : encodeTypeTimeKey(eventType, fromHlc, 0L);
        byte[] endKey = encodeTypeTimeKey(eventType, toHlc, Long.MAX_VALUE);
        return pageScan(typeTimeCf, prefix, startKey, endKey, limit);
    }

    /**
     * Paginated range scan over {@code cf_seq}. Same {@code startKeyInclusive} semantics as {@link
     * #pageByEventType(String, long, long, byte[], int)}.
     */
    public Page pageBySeq(long fromSeq, long toSeq, byte[] startKeyInclusive, int limit) {
        ensureOpen();
        if (fromSeq > toSeq) {
            throw new IllegalArgumentException("fromSeq > toSeq: " + fromSeq + " > " + toSeq);
        }
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive: " + limit);
        }
        byte[] startKey = startKeyInclusive != null ? startKeyInclusive : encodeSeqKey(fromSeq);
        byte[] endKey = encodeSeqKey(toSeq);
        return pageScan(seqCf, /* prefix */ null, startKey, endKey, limit);
    }

    /** Paginated range scan over {@code cf_schema}. Same {@code startKeyInclusive} semantics. */
    public Page pageBySchema(
            byte[] schemaHash, long fromHlc, long toHlc, byte[] startKeyInclusive, int limit) {
        ensureOpen();
        Objects.requireNonNull(schemaHash, "schemaHash");
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be " + EventHash.LENGTH + " bytes, got " + schemaHash.length);
        }
        if (fromHlc > toHlc) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + fromHlc + " > " + toHlc);
        }
        if (limit <= 0) {
            throw new IllegalArgumentException("limit must be positive: " + limit);
        }
        byte[] startKey =
                startKeyInclusive != null
                        ? startKeyInclusive
                        : encodeSchemaKey(schemaHash, fromHlc);
        byte[] endKey = encodeSchemaKey(schemaHash, toHlc);
        // cf_schema keys are fixed-length 40 bytes and always start with the schema hash, so we
        // pass the schema_hash as the prefix bound to keep the iterator from leaking into adjacent
        // schemas if the caller resumes from a stale cursor.
        byte[] prefix = Arrays.copyOf(schemaHash, EventHash.LENGTH);
        return pageScan(schemaCf, prefix, startKey, endKey, limit);
    }

    /**
     * Generic paginated scan helper. Returns up to {@code limit} hashes in [{@code startKey},
     * {@code endKey}] inclusive, bounded by {@code prefix} (may be null). When more hashes exist
     * beyond {@code limit} the over-fetched key becomes {@link Page#nextStartKey}.
     */
    private Page pageScan(
            ColumnFamilyHandle cf, byte[] prefix, byte[] startKey, byte[] endKey, int limit) {
        List<byte[]> out = new ArrayList<>(Math.min(limit, 256));
        byte[] nextStartKey = null;
        try (RocksIterator it = db.newIterator(cf, readOptions)) {
            it.seek(startKey);
            while (it.isValid()) {
                byte[] key = it.key();
                if (prefix != null && !startsWith(key, prefix)) {
                    break;
                }
                if (Arrays.compareUnsigned(key, endKey) > 0) {
                    break;
                }
                if (out.size() == limit) {
                    // Over-fetch by one: the very next valid key is the cursor for the next page.
                    nextStartKey = key;
                    break;
                }
                out.add(it.value());
                it.next();
            }
        }
        return new Page(out, nextStartKey);
    }

    // -------------------------------------------------------------------------
    // Count helpers (F-STORE-QUERY-ERGONOMICS COUNT RPCs)
    // -------------------------------------------------------------------------

    /**
     * Count matching keys in {@code cf_type_time} for {@code eventType} within HLC range [{@code
     * fromHlc}, {@code toHlc}] inclusive. Keys-only iteration — no value materialisation.
     */
    public long countByEventType(String eventType, long fromHlc, long toHlc) {
        ensureOpen();
        Objects.requireNonNull(eventType, "eventType");
        if (eventType.isEmpty()) {
            throw new IllegalArgumentException("eventType must not be empty");
        }
        if (fromHlc > toHlc) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + fromHlc + " > " + toHlc);
        }
        byte[] prefix = encodeTypeTimePrefix(eventType);
        byte[] startKey = encodeTypeTimeKey(eventType, fromHlc, 0L);
        byte[] endKey = encodeTypeTimeKey(eventType, toHlc, Long.MAX_VALUE);
        return countRange(typeTimeCf, prefix, startKey, endKey);
    }

    /** Count matching keys in {@code cf_seq} for {@code [fromSeq, toSeq]} inclusive. */
    public long countBySeq(long fromSeq, long toSeq) {
        ensureOpen();
        if (fromSeq > toSeq) {
            throw new IllegalArgumentException("fromSeq > toSeq: " + fromSeq + " > " + toSeq);
        }
        byte[] startKey = encodeSeqKey(fromSeq);
        byte[] endKey = encodeSeqKey(toSeq);
        return countRange(seqCf, /* prefix */ null, startKey, endKey);
    }

    /** Count matching keys in {@code cf_schema} for {@code schemaHash} + HLC range. */
    public long countBySchema(byte[] schemaHash, long fromHlc, long toHlc) {
        ensureOpen();
        Objects.requireNonNull(schemaHash, "schemaHash");
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be " + EventHash.LENGTH + " bytes, got " + schemaHash.length);
        }
        if (fromHlc > toHlc) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + fromHlc + " > " + toHlc);
        }
        byte[] startKey = encodeSchemaKey(schemaHash, fromHlc);
        byte[] endKey = encodeSchemaKey(schemaHash, toHlc);
        byte[] prefix = Arrays.copyOf(schemaHash, EventHash.LENGTH);
        return countRange(schemaCf, prefix, startKey, endKey);
    }

    /**
     * Keys-only iteration counting matches in [{@code startKey}, {@code endKey}] inclusive, bounded
     * by {@code prefix} (may be null). O(N) where N = matches; no value materialisation.
     */
    private long countRange(ColumnFamilyHandle cf, byte[] prefix, byte[] startKey, byte[] endKey) {
        long count = 0L;
        try (RocksIterator it = db.newIterator(cf, readOptions)) {
            it.seek(startKey);
            while (it.isValid()) {
                byte[] key = it.key();
                if (prefix != null && !startsWith(key, prefix)) {
                    break;
                }
                if (Arrays.compareUnsigned(key, endKey) > 0) {
                    break;
                }
                count++;
                it.next();
            }
        }
        return count;
    }

    /**
     * Drop every entry across all three CFs. Used by {@link IndexManager} during D45.5 rebuild
     * recovery — caller wipes the CFs then re-inserts via chain replay.
     */
    public void clearAll() {
        ensureOpen();
        try {
            for (ColumnFamilyHandle cf : List.of(typeTimeCf, seqCf, schemaCf)) {
                try (RocksIterator it = db.newIterator(cf, readOptions)) {
                    it.seekToFirst();
                    while (it.isValid()) {
                        db.delete(cf, writeOptions, it.key());
                        it.next();
                    }
                }
            }
        } catch (RocksDBException e) {
            throw new RocksDbIndexException("index clearAll failed", e);
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            readOptions.close();
            writeOptions.close();
            schemaCf.close();
            seqCf.close();
            typeTimeCf.close();
            defaultCf.close();
            db.close();
            cfOptions.close();
            dbOptions.close();
        }
    }

    // -------------------------------------------------------------------------
    // Key encoding helpers (D45.1)
    // -------------------------------------------------------------------------

    /**
     * cf_type_time key: {@code [u16 type_len_BE][type UTF-8 bytes][i64 hlc BE][u64 seq BE]}.
     *
     * <p>{@code event_type} is ≤ 256 UTF-8 bytes per IndexEntryCodec. The 2-byte length prefix
     * gives a uint16 — adequate for any bounded event_type. We store the length prefix so a
     * prefix-scan over a known event_type produces an unambiguous prefix (otherwise "abc" and
     * "abcd" share a prefix and the scan can't disambiguate).
     */
    static byte[] encodeTypeTimeKey(String eventType, long hlc, long producerSeq) {
        byte[] typeBytes = eventType.getBytes(StandardCharsets.UTF_8);
        if (typeBytes.length > 0xFFFF) {
            throw new IllegalArgumentException("event_type encoded length exceeds u16");
        }
        ByteBuffer buf = ByteBuffer.allocate(2 + typeBytes.length + 8 + 8);
        buf.putShort((short) typeBytes.length);
        buf.put(typeBytes);
        buf.putLong(hlc);
        buf.putLong(producerSeq);
        return buf.array();
    }

    /** cf_type_time prefix: {@code [u16 type_len_BE][type UTF-8 bytes]}. */
    static byte[] encodeTypeTimePrefix(String eventType) {
        byte[] typeBytes = eventType.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(2 + typeBytes.length);
        buf.putShort((short) typeBytes.length);
        buf.put(typeBytes);
        return buf.array();
    }

    /** cf_seq key: {@code [u64 producer_seq BE]}. */
    static byte[] encodeSeqKey(long producerSeq) {
        ByteBuffer buf = ByteBuffer.allocate(8);
        buf.putLong(producerSeq);
        return buf.array();
    }

    /** cf_schema key: {@code [32B schema_hash][i64 hlc BE]}. */
    static byte[] encodeSchemaKey(byte[] schemaHash, long hlc) {
        ByteBuffer buf = ByteBuffer.allocate(32 + 8);
        buf.put(schemaHash);
        buf.putLong(hlc);
        return buf.array();
    }

    // -------------------------------------------------------------------------
    // Range-scan helpers
    // -------------------------------------------------------------------------

    /**
     * Scan over keys with {@code prefix} in [startKey, endKeyExclusive). Used by {@code
     * cf_type_time} which has variable-length keys — the prefix bound prevents leakage into
     * adjacent event_types.
     */
    private List<byte[]> scanInclusive(
            ColumnFamilyHandle cf, byte[] prefix, byte[] startKey, byte[] endKeyExclusive) {
        List<byte[]> out = new ArrayList<>();
        try (RocksIterator it = db.newIterator(cf, readOptions)) {
            it.seek(startKey);
            while (it.isValid()) {
                byte[] key = it.key();
                if (!startsWith(key, prefix)) {
                    break;
                }
                if (Arrays.compareUnsigned(key, endKeyExclusive) > 0) {
                    break;
                }
                out.add(it.value());
                it.next();
            }
        }
        return out;
    }

    /**
     * Scan over fixed-size keys in [startKey, endKey] inclusive. Used by {@code cf_seq} and {@code
     * cf_schema} where a single-prefix bound is sufficient.
     */
    private List<byte[]> scanRange(ColumnFamilyHandle cf, byte[] startKey, byte[] endKey) {
        List<byte[]> out = new ArrayList<>();
        try (RocksIterator it = db.newIterator(cf, readOptions)) {
            it.seek(startKey);
            while (it.isValid()) {
                byte[] key = it.key();
                if (Arrays.compareUnsigned(key, endKey) > 0) {
                    break;
                }
                out.add(it.value());
                it.next();
            }
        }
        return out;
    }

    private static boolean startsWith(byte[] key, byte[] prefix) {
        if (key.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (key[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("RocksDbIndex is closed");
        }
    }
}
