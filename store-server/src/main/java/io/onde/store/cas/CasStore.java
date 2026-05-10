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

import com.google.protobuf.InvalidProtocolBufferException;
import io.onde.protocol.event.EventHash;
import io.onde.store.cas.proto.ActiveSetMetadata;
import io.onde.store.cas.proto.DegradationMetadata;
import io.onde.store.cas.proto.SegmentMetadata;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.OptimisticTransactionDB;
import org.rocksdb.ReadOptions;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.Status;
import org.rocksdb.Transaction;
import org.rocksdb.WriteOptions;

/**
 * RocksDB-backed compare-and-swap state store. Holds these column families:
 *
 * <ul>
 *   <li>{@code cf_heads} — current head per {@code "producerId/shardId"} key. Variable-length
 *       value: 32 bytes (legacy hash-only, written by {@link #compareAndSwap(String, EventHash,
 *       EventHash)}) OR 48 bytes (full {@link io.onde.sdk.persistence.ChainHead} triple — hash +
 *       producerSeq + hlc — written by {@link #compareAndSwapTriple} per D47.3 / 09.11.1). Read via
 *       {@link #getHead(String, int)} (hash only, both layouts) or {@link #getHeadTriple} (full
 *       triple, legacy entries surface seq=0/hlc=0). Updated only via the two CAS methods, the
 *       mechanism behind invariant I2 (no chain break after ack) and I4 (no double primary per
 *       shard).
 *   <li>{@code cf_dedup} — idempotency-token → resulting event hash, the index behind invariant I3
 *       (no duplicate ack per idempotency token). Mutated only via {@link #putDedupEntry(byte[],
 *       EventHash)}, an atomic put-if-absent.
 *   <li>{@code cf_segments} — segment metadata Protobuf records (see {@link
 *       io.onde.store.cas.proto.SegmentMetadata}). No public methods in this prompt; will be wired
 *       up when segment rollover lands.
 *   <li>{@code cf_merkle_nodes} — segment Merkle tree nodes. Key format {@code
 *       producerId/shardId/segmentId/level/index} (UTF-8); value is a 32-byte SHA-256 hash. The
 *       full internal node set is stored at segment-seal time so an O(log N) inclusion path can be
 *       served indefinitely afterwards by reading log(N) keys (T18.5.2). Used by {@code
 *       io.onde.server.merkle.SegmentMerkleTree}; no direct public methods on this class.
 *   <li>{@code cf_degradation} — DEGRADED-window metadata per event (T5 §10.3, T6 §11.1).
 *   <li>{@code cf_active_set_meta} — per-event active-set metadata (T6 §10.3, prompt 02.07b).
 *   <li>{@code cf_schemas} — schema-hash → SchemaEvent payload bytes (T26, prompt 04.01).
 *       Consumer-side cache so the schema chain is walked at most once per unknown {@code
 *       schema_hash}. Cache key is the 32-byte schema_hash; value is the on-the-wire SchemaEvent
 *       payload bytes (including the {@code "OSP1"} magic). See {@link
 *       io.onde.protocol.schema.SchemaEventCodec} for the wire layout.
 * </ul>
 *
 * <p>Concurrency is handled by RocksDB itself via {@link OptimisticTransactionDB} — no external
 * locking required. Multiple threads may call any of the public methods concurrently.
 *
 * <p>Durability defaults follow RocksDB defaults: writes go to the WAL but are not fsync'd
 * per-write. Call {@link #flush()} to establish a durability barrier (fsyncs the WAL and flushes
 * memtables).
 */
public class CasStore implements AutoCloseable {

    static {
        // Loads the bundled native shared library once per JVM. Idempotent.
        RocksDB.loadLibrary();
    }

    private static final String CF_HEADS = "cf_heads";
    private static final String CF_DEDUP = "cf_dedup";
    private static final String CF_SEGMENTS = "cf_segments";
    private static final String CF_MERKLE_NODES = "cf_merkle_nodes";
    private static final String CF_DEGRADATION = "cf_degradation";
    private static final String CF_ACTIVE_SET_META = "cf_active_set_meta";
    private static final String CF_SCHEMAS = "cf_schemas";

    /** D43 — immutable per-segment {root, leaf_count} written once at seal time. */
    private static final String CF_SEGMENT_META = "cf_segment_meta";

    /** D47.3 — per-consumer checkpoint position (consumerId/producerId → ChainHead bytes). */
    private static final String CF_CONSUMER_STATE = "cf_consumer_state";

    private final OptimisticTransactionDB db;
    private final ColumnFamilyHandle defaultCf;
    private final ColumnFamilyHandle headsCf;
    private final ColumnFamilyHandle dedupCf;
    private final ColumnFamilyHandle segmentsCf;
    private final ColumnFamilyHandle merkleNodesCf;
    private final ColumnFamilyHandle degradationCf;
    private final ColumnFamilyHandle activeSetMetaCf;
    private final ColumnFamilyHandle schemasCf;
    private final ColumnFamilyHandle segmentMetaCf;
    private final ColumnFamilyHandle consumerStateCf;
    private final DBOptions dbOptions;
    private final ColumnFamilyOptions cfOptions;
    private final WriteOptions writeOptions;
    private final ReadOptions readOptions;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public CasStore(Path dbPath) {
        Objects.requireNonNull(dbPath, "dbPath");
        try {
            Files.createDirectories(dbPath);
        } catch (java.io.IOException e) {
            throw new CasStoreException("Cannot create db directory " + dbPath, e);
        }

        this.dbOptions =
                new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true);
        this.cfOptions = new ColumnFamilyOptions();

        // RocksDB requires the default CF to be listed at open time, even
        // though we never read or write it ourselves.
        List<ColumnFamilyDescriptor> descriptors =
                List.of(
                        new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_HEADS.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_DEDUP.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_SEGMENTS.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_MERKLE_NODES.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_DEGRADATION.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_ACTIVE_SET_META.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_SCHEMAS.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_SEGMENT_META.getBytes(StandardCharsets.UTF_8), cfOptions),
                        new ColumnFamilyDescriptor(
                                CF_CONSUMER_STATE.getBytes(StandardCharsets.UTF_8), cfOptions));
        List<ColumnFamilyHandle> handles = new ArrayList<>(descriptors.size());

        OptimisticTransactionDB opened;
        try {
            opened =
                    OptimisticTransactionDB.open(
                            dbOptions, dbPath.toString(), descriptors, handles);
        } catch (RocksDBException e) {
            this.dbOptions.close();
            this.cfOptions.close();
            throw new CasStoreException("Cannot open RocksDB at " + dbPath, e);
        }

        this.db = opened;
        this.defaultCf = handles.get(0);
        this.headsCf = handles.get(1);
        this.dedupCf = handles.get(2);
        this.segmentsCf = handles.get(3);
        this.merkleNodesCf = handles.get(4);
        this.degradationCf = handles.get(5);
        this.activeSetMetaCf = handles.get(6);
        this.schemasCf = handles.get(7);
        this.segmentMetaCf = handles.get(8);
        this.consumerStateCf = handles.get(9);
        this.writeOptions = new WriteOptions();
        this.readOptions = new ReadOptions();
    }

    /**
     * Format the {@code cf_heads} key for a given producer / shard pair. Exposed so callers of
     * {@link #compareAndSwap} produce identical keys to those read by {@link #getHead(String,
     * int)}.
     */
    public static String headKey(String producerId, int shardId) {
        Objects.requireNonNull(producerId, "producerId");
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative, got " + shardId);
        }
        return producerId + "/" + shardId;
    }

    /**
     * Atomically replace the head at {@code key} with {@code newHash}, but only if the current head
     * equals {@code expectedHash}. A missing entry is treated as {@link EventHash#GENESIS} for the
     * comparison.
     *
     * @return {@code true} on success, {@code false} if either the stored hash did not match {@code
     *     expectedHash} or another transaction committed a conflicting write before this one's
     *     commit
     */
    public boolean compareAndSwap(String key, EventHash expectedHash, EventHash newHash) {
        ensureOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(expectedHash, "expectedHash");
        Objects.requireNonNull(newHash, "newHash");
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        try (Transaction tx = db.beginTransaction(writeOptions)) {
            byte[] current = tx.getForUpdate(readOptions, headsCf, keyBytes, /* exclusive */ true);
            EventHash currentHash;
            if (current == null) {
                currentHash = EventHash.GENESIS;
            } else if (current.length == EventHash.LENGTH) {
                currentHash = new EventHash(current);
            } else if (current.length == EventHash.LENGTH + 16) {
                // Triple-mode entry written by compareAndSwapTriple (D47.3 / 09.11.1). Legacy
                // hash-only callers see only the leading hash; seq + hlc are intentionally
                // discarded on the write below, since this caller didn't supply replacements.
                byte[] hashBytes = new byte[EventHash.LENGTH];
                System.arraycopy(current, 0, hashBytes, 0, EventHash.LENGTH);
                currentHash = new EventHash(hashBytes);
            } else {
                tx.rollback();
                throw new CasStoreException(
                        "Corrupt cf_heads value for "
                                + key
                                + ": unexpected length "
                                + current.length);
            }
            if (!currentHash.equals(expectedHash)) {
                tx.rollback();
                return false;
            }
            // Legacy path writes 32-byte hash-only value. A subsequent getHeadTriple read of this
            // entry surfaces a best-effort triple (seq=0, hlc=0), matching the pre-09.11.1
            // contract for callers that never wrote the triple.
            tx.put(headsCf, keyBytes, newHash.toByteArray());
            try {
                tx.commit();
                return true;
            } catch (RocksDBException e) {
                if (isConflict(e)) {
                    return false;
                }
                throw e;
            }
        } catch (RocksDBException e) {
            throw new CasStoreException("compareAndSwap failed for key " + key, e);
        }
    }

    /**
     * Read the current head at the given producer / shard. Returns {@link EventHash#GENESIS} when
     * no head has ever been written.
     *
     * <p>The cf_heads value is variable length (32 or 48 bytes — see {@link #compareAndSwapTriple}
     * and {@link #getHeadTriple}). This method always returns the leading 32-byte hash regardless
     * of which write path produced the entry, preserving the legacy hash-only contract.
     */
    public EventHash getHead(String producerId, int shardId) {
        ensureOpen();
        try {
            byte[] value =
                    db.get(headsCf, headKey(producerId, shardId).getBytes(StandardCharsets.UTF_8));
            if (value == null) {
                return EventHash.GENESIS;
            }
            // Triple-mode entries (48 bytes) carry the hash in the leading 32 bytes.
            if (value.length == EventHash.LENGTH) {
                return new EventHash(value);
            }
            if (value.length == EventHash.LENGTH + 16) {
                byte[] hashBytes = new byte[EventHash.LENGTH];
                System.arraycopy(value, 0, hashBytes, 0, EventHash.LENGTH);
                return new EventHash(hashBytes);
            }
            throw new CasStoreException(
                    "Corrupt cf_heads value for "
                            + headKey(producerId, shardId)
                            + ": unexpected length "
                            + value.length);
        } catch (RocksDBException e) {
            throw new CasStoreException("getHead failed", e);
        }
    }

    /**
     * Triple-aware read for the SDK chain-head adapter (D47.3). Returns the full {@link ChainHead}
     * triple (hash + producerSeq + hlc) for the producer / shard, or {@link Optional#empty()} when
     * no head has ever been written.
     *
     * <p>Backward compatible: if the on-disk value was written by the legacy {@link
     * #compareAndSwap(String, EventHash, EventHash)} path (32 bytes — hash only), this method
     * synthesises a triple with {@code producerSeq = 0} and {@code hlc = 0}. New writers SHOULD use
     * {@link #compareAndSwapTriple} so subsequent reads carry real seq + hlc.
     */
    public Optional<io.onde.sdk.persistence.ChainHead> getHeadTriple(
            String producerId, int shardId) {
        ensureOpen();
        try {
            byte[] value =
                    db.get(headsCf, headKey(producerId, shardId).getBytes(StandardCharsets.UTF_8));
            if (value == null) {
                return Optional.empty();
            }
            return Optional.of(decodeHeadValue(value, headKey(producerId, shardId)));
        } catch (RocksDBException e) {
            throw new CasStoreException("getHeadTriple failed", e);
        }
    }

    /**
     * Triple-aware compare-and-swap for the SDK chain-head adapter (D47.3). Atomically replaces the
     * head at {@code key} with the full {@code next} triple, but only if the current on-disk hash
     * equals {@code expected.hash()}. seq + hlc on {@code expected} are NOT compared — they are
     * informational and may be best-effort zero on legacy entries; the CAS contract is hash-based
     * to preserve compatibility with the legacy {@link #compareAndSwap(String, EventHash,
     * EventHash)} path that may have written the prior value.
     *
     * <p>Writes a 48-byte value layout:
     *
     * <pre>
     *   [0  .. 32)  next.hash().toByteArray()
     *   [32 .. 40)  uint64 BE — next.producerSeq()
     *   [40 .. 48)  int64 BE  — next.hlc()
     * </pre>
     *
     * @return {@code true} on success, {@code false} if the on-disk hash did not match {@code
     *     expected.hash()} or another transaction committed a conflicting write
     */
    public boolean compareAndSwapTriple(
            String key,
            io.onde.sdk.persistence.ChainHead expected,
            io.onde.sdk.persistence.ChainHead next) {
        ensureOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(next, "next");
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        try (Transaction tx = db.beginTransaction(writeOptions)) {
            byte[] current = tx.getForUpdate(readOptions, headsCf, keyBytes, /* exclusive */ true);
            EventHash currentHash;
            if (current == null) {
                currentHash = EventHash.GENESIS;
            } else if (current.length == EventHash.LENGTH) {
                currentHash = new EventHash(current);
            } else if (current.length == EventHash.LENGTH + 16) {
                byte[] hashBytes = new byte[EventHash.LENGTH];
                System.arraycopy(current, 0, hashBytes, 0, EventHash.LENGTH);
                currentHash = new EventHash(hashBytes);
            } else {
                tx.rollback();
                throw new CasStoreException(
                        "Corrupt cf_heads value for "
                                + key
                                + ": unexpected length "
                                + current.length);
            }
            if (!currentHash.equals(expected.hash())) {
                tx.rollback();
                return false;
            }
            tx.put(headsCf, keyBytes, encodeHeadTriple(next));
            try {
                tx.commit();
                return true;
            } catch (RocksDBException e) {
                if (isConflict(e)) {
                    return false;
                }
                throw e;
            }
        } catch (RocksDBException e) {
            throw new CasStoreException("compareAndSwapTriple failed for key " + key, e);
        }
    }

    private static byte[] encodeHeadTriple(io.onde.sdk.persistence.ChainHead head) {
        java.nio.ByteBuffer buf = java.nio.ByteBuffer.allocate(EventHash.LENGTH + 16);
        buf.put(head.hash().toByteArray());
        buf.putLong(head.producerSeq());
        buf.putLong(head.hlc());
        return buf.array();
    }

    private static io.onde.sdk.persistence.ChainHead decodeHeadValue(byte[] value, String key) {
        if (value.length == EventHash.LENGTH) {
            // Legacy hash-only entry: synthesise a best-effort triple with seq=0, hlc=0.
            return new io.onde.sdk.persistence.ChainHead(new EventHash(value), 0L, 0L);
        }
        if (value.length == EventHash.LENGTH + 16) {
            byte[] hashBytes = new byte[EventHash.LENGTH];
            System.arraycopy(value, 0, hashBytes, 0, EventHash.LENGTH);
            java.nio.ByteBuffer buf = java.nio.ByteBuffer.wrap(value, EventHash.LENGTH, 16);
            long seq = buf.getLong();
            long hlc = buf.getLong();
            return new io.onde.sdk.persistence.ChainHead(new EventHash(hashBytes), seq, hlc);
        }
        throw new CasStoreException(
                "Corrupt cf_heads value for " + key + ": unexpected length " + value.length);
    }

    /**
     * Atomic put-if-absent for the dedup index.
     *
     * @return {@code true} if the token was inserted (not previously seen); {@code false} if the
     *     token already mapped to some event hash
     */
    public boolean putDedupEntry(byte[] idempotencyToken, EventHash eventHash) {
        ensureOpen();
        Objects.requireNonNull(idempotencyToken, "idempotencyToken");
        Objects.requireNonNull(eventHash, "eventHash");
        if (idempotencyToken.length == 0) {
            throw new IllegalArgumentException("idempotencyToken must not be empty");
        }
        byte[] tokenCopy = idempotencyToken.clone();
        try (Transaction tx = db.beginTransaction(writeOptions)) {
            byte[] existing = tx.getForUpdate(readOptions, dedupCf, tokenCopy, true);
            if (existing != null) {
                tx.rollback();
                return false;
            }
            tx.put(dedupCf, tokenCopy, eventHash.toByteArray());
            try {
                tx.commit();
                return true;
            } catch (RocksDBException e) {
                if (isConflict(e)) {
                    return false;
                }
                throw e;
            }
        } catch (RocksDBException e) {
            throw new CasStoreException("putDedupEntry failed", e);
        }
    }

    /** Look up the event hash a token previously resolved to. */
    public Optional<EventHash> getDedupEntry(byte[] idempotencyToken) {
        ensureOpen();
        Objects.requireNonNull(idempotencyToken, "idempotencyToken");
        try {
            byte[] value = db.get(dedupCf, idempotencyToken);
            return value == null ? Optional.empty() : Optional.of(new EventHash(value));
        } catch (RocksDBException e) {
            throw new CasStoreException("getDedupEntry failed", e);
        }
    }

    // ----- cf_segments — segment metadata (T18 Read Cache; T32 §segment file index) -----

    /**
     * Persist (or overwrite) {@code metadata} for one segment of the given producer / shard.
     * Idempotent — last write wins. Backed by Protobuf serialisation of {@link SegmentMetadata}.
     */
    public void putSegmentMetadata(
            String producerId, int shardId, long segmentId, SegmentMetadata metadata) {
        ensureOpen();
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(metadata, "metadata");
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative");
        }
        if (segmentId < 0) {
            throw new IllegalArgumentException("segmentId must be non-negative");
        }
        try {
            db.put(
                    segmentsCf,
                    writeOptions,
                    segmentKey(producerId, shardId, segmentId),
                    metadata.toByteArray());
        } catch (RocksDBException e) {
            throw new CasStoreException(
                    "putSegmentMetadata failed for " + producerId + "/" + shardId + "/" + segmentId,
                    e);
        }
    }

    /** Read back the metadata for one segment. */
    public Optional<SegmentMetadata> getSegmentMetadata(
            String producerId, int shardId, long segmentId) {
        ensureOpen();
        try {
            byte[] value = db.get(segmentsCf, segmentKey(producerId, shardId, segmentId));
            if (value == null) {
                return Optional.empty();
            }
            return Optional.of(SegmentMetadata.parseFrom(value));
        } catch (RocksDBException e) {
            throw new CasStoreException("getSegmentMetadata failed", e);
        } catch (InvalidProtocolBufferException e) {
            throw new CasStoreException("Corrupt segment metadata", e);
        }
    }

    /**
     * List every segment for the given producer / shard, in ascending {@code segmentId} order.
     * Returns an empty list when no segments have been registered yet.
     */
    public List<SegmentMetadata> listSegments(String producerId, int shardId) {
        ensureOpen();
        Objects.requireNonNull(producerId, "producerId");
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative");
        }
        byte[] prefix = segmentKeyPrefix(producerId, shardId);
        List<SegmentMetadata> out = new ArrayList<>();
        try (RocksIterator it = db.newIterator(segmentsCf, readOptions)) {
            it.seek(prefix);
            while (it.isValid()) {
                byte[] k = it.key();
                if (!startsWith(k, prefix)) {
                    break;
                }
                try {
                    out.add(SegmentMetadata.parseFrom(it.value()));
                } catch (InvalidProtocolBufferException e) {
                    throw new CasStoreException(
                            "Corrupt segment metadata under "
                                    + new String(k, StandardCharsets.UTF_8),
                            e);
                }
                it.next();
            }
        }
        return out;
    }

    // ----- cf_segment_meta — D43 sealed-segment {root, leaf_count} (Phase 2b-ii) -----

    /**
     * Persist the immutable D43 cryptographic snapshot for a sealed segment: the Merkle root over
     * its event-hash leaves and the leaf count. Idempotent — last write wins, but in normal
     * operation each segment is sealed exactly once. Distinct from cf_segments / SegmentMetadata
     * which is operational state and updated multiple times across a segment's lifecycle.
     */
    public void putSegmentMetaEntry(
            String producerId,
            int shardId,
            long segmentId,
            io.onde.store.cas.proto.SegmentMetaEntry entry) {
        ensureOpen();
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(entry, "entry");
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative");
        }
        if (segmentId < 0) {
            throw new IllegalArgumentException("segmentId must be non-negative");
        }
        try {
            db.put(
                    segmentMetaCf,
                    writeOptions,
                    segmentKey(producerId, shardId, segmentId),
                    entry.toByteArray());
        } catch (RocksDBException e) {
            throw new CasStoreException(
                    "putSegmentMetaEntry failed for "
                            + producerId
                            + "/"
                            + shardId
                            + "/"
                            + segmentId,
                    e);
        }
    }

    /** Read back the D43 sealed-segment snapshot, or empty if not yet sealed. */
    public Optional<io.onde.store.cas.proto.SegmentMetaEntry> getSegmentMetaEntry(
            String producerId, int shardId, long segmentId) {
        ensureOpen();
        try {
            byte[] value = db.get(segmentMetaCf, segmentKey(producerId, shardId, segmentId));
            if (value == null) {
                return Optional.empty();
            }
            return Optional.of(io.onde.store.cas.proto.SegmentMetaEntry.parseFrom(value));
        } catch (RocksDBException e) {
            throw new CasStoreException("getSegmentMetaEntry failed", e);
        } catch (InvalidProtocolBufferException e) {
            throw new CasStoreException("Corrupt segment meta entry", e);
        }
    }

    /**
     * Build the cf_segments key. Segment id is rendered as a 16-digit zero-padded decimal so
     * RocksDB's lexicographic iteration matches numeric order.
     */
    static byte[] segmentKey(String producerId, int shardId, long segmentId) {
        return (producerId + "/" + shardId + "/" + String.format("%016d", segmentId))
                .getBytes(StandardCharsets.UTF_8);
    }

    static byte[] segmentKeyPrefix(String producerId, int shardId) {
        return (producerId + "/" + shardId + "/").getBytes(StandardCharsets.UTF_8);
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

    // ----- cf_merkle_nodes — segment Merkle tree nodes (T18.5, prompt 05.01) -----

    /**
     * Persist one Merkle tree node. The {@code key} is composed by {@link #merkleNodeKey(String,
     * int, long, int, long)}. Idempotent — written once at segment seal, never modified.
     */
    public void putMerkleNode(byte[] key, byte[] hash) {
        ensureOpen();
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(hash, "hash");
        if (hash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "merkle node hash must be " + EventHash.LENGTH + " bytes, got " + hash.length);
        }
        try {
            db.put(merkleNodesCf, writeOptions, key, hash);
        } catch (RocksDBException e) {
            throw new CasStoreException("putMerkleNode failed", e);
        }
    }

    /** Read a single Merkle node by key. */
    public Optional<byte[]> getMerkleNode(byte[] key) {
        ensureOpen();
        Objects.requireNonNull(key, "key");
        try {
            byte[] value = db.get(merkleNodesCf, key);
            return value == null ? Optional.empty() : Optional.of(value);
        } catch (RocksDBException e) {
            throw new CasStoreException("getMerkleNode failed", e);
        }
    }

    /**
     * Build the cf_merkle_nodes key. Layout: {@code producerId/shardId/segmentId/level/index} with
     * segmentId, level, and index zero-padded so RocksDB's lexicographic iteration matches numeric
     * order (T18.5.2).
     */
    public static byte[] merkleNodeKey(
            String producerId, int shardId, long segmentId, int level, long index) {
        Objects.requireNonNull(producerId, "producerId");
        if (shardId < 0 || segmentId < 0 || level < 0 || index < 0) {
            throw new IllegalArgumentException(
                    "shardId/segmentId/level/index must be non-negative");
        }
        return (producerId
                        + "/"
                        + shardId
                        + "/"
                        + String.format("%016d", segmentId)
                        + "/"
                        + String.format("%04d", level)
                        + "/"
                        + String.format("%016d", index))
                .getBytes(StandardCharsets.UTF_8);
    }

    // ----- cf_degradation — DEGRADED window metadata (T5 §10.3, T6 §11.1) -----

    /**
     * Record an event as written during a DEGRADED window. {@code metadata.restored_at} should be
     * {@code 0} on the initial write — call {@link #markEventRestored(EventHash, long)} once the
     * backup acks the replayed event.
     */
    public void putDegradationEntry(EventHash eventHash, DegradationMetadata metadata) {
        ensureOpen();
        Objects.requireNonNull(eventHash, "eventHash");
        Objects.requireNonNull(metadata, "metadata");
        try {
            db.put(degradationCf, writeOptions, eventHash.toByteArray(), metadata.toByteArray());
        } catch (RocksDBException e) {
            throw new CasStoreException("putDegradationEntry failed for " + eventHash.toHex(), e);
        }
    }

    /**
     * @return the degradation metadata for the event, or {@link Optional#empty()} if the event was
     *     written cleanly (REGIONAL durability)
     */
    public Optional<DegradationMetadata> getDegradationEntry(EventHash eventHash) {
        ensureOpen();
        Objects.requireNonNull(eventHash, "eventHash");
        try {
            byte[] value = db.get(degradationCf, eventHash.toByteArray());
            if (value == null) {
                return Optional.empty();
            }
            return Optional.of(DegradationMetadata.parseFrom(value));
        } catch (RocksDBException e) {
            throw new CasStoreException("getDegradationEntry failed", e);
        } catch (InvalidProtocolBufferException e) {
            throw new CasStoreException("Corrupt degradation metadata", e);
        }
    }

    /**
     * Mark a previously-DEGRADED event as recovered: sets {@code restored_at} on the existing
     * cf_degradation entry. No-op if the event has no entry. The entry is intentionally kept (not
     * deleted) so audits can prove the event ever passed through DEGRADED — see T5 §10.3 "An
     * auditor querying Onde Witness sees the complete history including degradation windows".
     */
    public void markEventRestored(EventHash eventHash, long restoredAtMillis) {
        ensureOpen();
        Objects.requireNonNull(eventHash, "eventHash");
        Optional<DegradationMetadata> existing = getDegradationEntry(eventHash);
        if (existing.isEmpty()) {
            return;
        }
        DegradationMetadata updated =
                existing.get().toBuilder().setRestoredAt(restoredAtMillis).build();
        putDegradationEntry(eventHash, updated);
    }

    /**
     * List degradation entries whose {@code restored_at} is still 0 — the set of events that remain
     * unreplayed after a DEGRADED window closed. Exposed for monitoring and for the recovery replay
     * loop in {@code GracePeriodManager}.
     */
    public List<EventHash> listPendingDegradedEvents() {
        ensureOpen();
        List<EventHash> out = new ArrayList<>();
        try (RocksIterator it = db.newIterator(degradationCf, readOptions)) {
            it.seekToFirst();
            while (it.isValid()) {
                try {
                    DegradationMetadata md = DegradationMetadata.parseFrom(it.value());
                    if (md.getRestoredAt() == 0L) {
                        out.add(new EventHash(it.key()));
                    }
                } catch (InvalidProtocolBufferException e) {
                    throw new CasStoreException(
                            "Corrupt degradation metadata under " + new EventHash(it.key()).toHex(),
                            e);
                }
                it.next();
            }
        }
        return out;
    }

    // ----- cf_active_set_meta — per-event active-set metadata (prompt 02.07b, I-AS-4) -----

    /**
     * Persist (or overwrite) the active-set {@code metadata} that was in force when {@code
     * eventHash} was acked. Idempotent — the metadata is operational provenance, not part of the
     * event's identity, and the canonical hash preimage intentionally does not include it.
     */
    public void putActiveSetMetadata(EventHash eventHash, ActiveSetMetadata metadata) {
        ensureOpen();
        Objects.requireNonNull(eventHash, "eventHash");
        Objects.requireNonNull(metadata, "metadata");
        try {
            db.put(activeSetMetaCf, writeOptions, eventHash.toByteArray(), metadata.toByteArray());
        } catch (RocksDBException e) {
            throw new CasStoreException("putActiveSetMetadata failed for " + eventHash.toHex(), e);
        }
    }

    /**
     * @return the active-set metadata recorded at write time, or {@link Optional#empty()} if the
     *     event predates the multi-backup wiring or was written without an active set (single-node
     *     / legacy path)
     */
    public Optional<ActiveSetMetadata> getActiveSetMetadata(EventHash eventHash) {
        ensureOpen();
        Objects.requireNonNull(eventHash, "eventHash");
        try {
            byte[] value = db.get(activeSetMetaCf, eventHash.toByteArray());
            if (value == null) {
                return Optional.empty();
            }
            return Optional.of(ActiveSetMetadata.parseFrom(value));
        } catch (RocksDBException e) {
            throw new CasStoreException("getActiveSetMetadata failed", e);
        } catch (InvalidProtocolBufferException e) {
            throw new CasStoreException("Corrupt active-set metadata", e);
        }
    }

    // ----- cf_schemas — schema-hash → SchemaEvent payload bytes (T26, prompt 04.01) -----

    /**
     * Cache the SchemaEvent payload bytes for a given schema hash. Idempotent — schemas are
     * content-addressed (the hash IS the SHA-256 of the descriptor + version), so two writes for
     * the same hash always carry the same bytes.
     *
     * <p>Value is the on-the-wire SchemaEvent payload (including the {@code "OSP1"} magic prefix),
     * the same bytes that travel over the schema chain. Storing the magic-prefixed form means a
     * later cache-hit goes through the exact same {@link io.onde.protocol.schema.SchemaEventCodec}
     * decode path as a chain-walk, with no special case for cached values.
     */
    public void putCachedSchema(byte[] schemaHash, byte[] schemaPayloadBytes) {
        ensureOpen();
        Objects.requireNonNull(schemaHash, "schemaHash");
        Objects.requireNonNull(schemaPayloadBytes, "schemaPayloadBytes");
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be " + EventHash.LENGTH + " bytes, got " + schemaHash.length);
        }
        try {
            db.put(schemasCf, writeOptions, schemaHash.clone(), schemaPayloadBytes.clone());
        } catch (RocksDBException e) {
            throw new CasStoreException(
                    "putCachedSchema failed for " + new EventHash(schemaHash).toHex(), e);
        }
    }

    /**
     * @return the cached SchemaEvent payload bytes (with magic prefix) for {@code schemaHash}, or
     *     {@link Optional#empty()} if the consumer has not yet seen this schema. A miss means the
     *     resolver should fall back to walking the {@code schemas/<producerId>} chain.
     */
    public Optional<byte[]> getCachedSchema(byte[] schemaHash) {
        ensureOpen();
        Objects.requireNonNull(schemaHash, "schemaHash");
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be " + EventHash.LENGTH + " bytes, got " + schemaHash.length);
        }
        try {
            byte[] value = db.get(schemasCf, schemaHash);
            return value == null ? Optional.empty() : Optional.of(value);
        } catch (RocksDBException e) {
            throw new CasStoreException("getCachedSchema failed", e);
        }
    }

    /**
     * Format the {@code cf_consumer_state} key for a given consumer / producer pair. Exposed so
     * callers produce identical keys to those read by {@link #getConsumerCheckpoint}.
     */
    public static String consumerStateKey(String consumerId, String producerId) {
        Objects.requireNonNull(consumerId, "consumerId");
        Objects.requireNonNull(producerId, "producerId");
        return consumerId + "/" + producerId;
    }

    /**
     * Persist a consumer's checkpoint position (D47.3). Idempotent — re-recording the same {@code
     * (consumerId, producerId, value)} tuple is a no-op semantically; the bytes are overwritten
     * verbatim.
     */
    public void putConsumerCheckpoint(String consumerId, String producerId, byte[] value) {
        ensureOpen();
        Objects.requireNonNull(value, "value");
        try {
            db.put(
                    consumerStateCf,
                    consumerStateKey(consumerId, producerId).getBytes(StandardCharsets.UTF_8),
                    value);
        } catch (RocksDBException e) {
            throw new CasStoreException("putConsumerCheckpoint failed", e);
        }
    }

    /** Read a consumer's last-recorded checkpoint, or empty if none has been recorded. */
    public Optional<byte[]> getConsumerCheckpoint(String consumerId, String producerId) {
        ensureOpen();
        try {
            byte[] value =
                    db.get(
                            consumerStateCf,
                            consumerStateKey(consumerId, producerId)
                                    .getBytes(StandardCharsets.UTF_8));
            return value == null ? Optional.empty() : Optional.of(value);
        } catch (RocksDBException e) {
            throw new CasStoreException("getConsumerCheckpoint failed", e);
        }
    }

    /**
     * Force the WAL to disk. Establishes a durability barrier — every successful write that
     * completed before this call survives JVM crash (and OS crash, modulo the disk's own write
     * barrier).
     */
    public void flush() {
        ensureOpen();
        try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            db.flush(flushOptions);
        } catch (RocksDBException e) {
            throw new CasStoreException("flush failed", e);
        }
        try {
            db.flushWal(/* sync */ true);
        } catch (RocksDBException e) {
            throw new CasStoreException("flushWal failed", e);
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // Close in reverse construction order so handles are released
        // before the database backing them.
        closeQuietly(consumerStateCf);
        closeQuietly(schemasCf);
        closeQuietly(activeSetMetaCf);
        closeQuietly(degradationCf);
        closeQuietly(merkleNodesCf);
        closeQuietly(segmentsCf);
        closeQuietly(dedupCf);
        closeQuietly(headsCf);
        closeQuietly(defaultCf);
        closeQuietly(db);
        closeQuietly(readOptions);
        closeQuietly(writeOptions);
        closeQuietly(cfOptions);
        closeQuietly(dbOptions);
    }

    /** Internal accessor for the segments CF — used by future prompts. */
    ColumnFamilyHandle segmentsColumnFamily() {
        return segmentsCf;
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("CasStore is closed");
        }
    }

    private static boolean isConflict(RocksDBException e) {
        Status status = e.getStatus();
        if (status == null) {
            return false;
        }
        Status.Code code = status.getCode();
        return code == Status.Code.Busy || code == Status.Code.TryAgain;
    }

    private static void closeQuietly(AutoCloseable c) {
        if (c == null) {
            return;
        }
        try {
            c.close();
        } catch (Exception ignored) {
            // best-effort during shutdown
        }
    }
}
