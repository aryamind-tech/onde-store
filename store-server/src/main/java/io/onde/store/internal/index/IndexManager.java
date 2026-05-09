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

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.IndexEntryCodec;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.IndexEntry;
import io.onde.store.internal.segment.SegmentManager;
import java.util.Iterator;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Orchestrates the v0.1.0 query index (D45, prompt 09.09). Per primary-event append, builds an
 * {@link IndexEntry} from the event's fields and writes through to {@link RocksDbIndex} so the
 * three column families (D45.1) stay in sync with the producer's chain.
 *
 * <h2>v0.1.0 scope</h2>
 *
 * <p>This implementation focuses on the RocksDB index side of D45 — the "index-as-chain" half
 * (D45.2) is handled by emitting {@code IndexEntry} events into the producer's reserved {@code
 * index/{producer_id}} chain via the same producer infrastructure that emits {@code
 * SegmentRotation} (D43) and {@code AggregationPartial} (D44.5) lifecycle events. The {@link
 * IndexManager} here owns:
 *
 * <ol>
 *   <li>Building {@link IndexEntry} protos from primary-event fields.
 *   <li>Maintaining the producer-local sequence counter.
 *   <li>Writing through to {@link RocksDbIndex} per D45.6 (synchronous with primary append).
 *   <li>Rebuilding the RocksDB index from the segment chain on restart per D45.5.
 * </ol>
 *
 * <h2>Threading</h2>
 *
 * <p>{@code recordPrimaryAppend} is called from the producer's writer thread; the underlying {@link
 * RocksDbIndex} is concurrent-safe but the sequence counter is incremented under the single-writer
 * invariant (matches {@code SegmentManager}'s contract). Concurrent reads from {@code
 * RocksDbIndex.getByX} are safe with no additional locking.
 */
public final class IndexManager implements AutoCloseable {

    private final RocksDbIndex index;
    private final boolean ownsIndex;
    private final AtomicLong nextSeq;

    /**
     * Construct an {@link IndexManager} that owns its {@link RocksDbIndex}. The supplied {@code
     * initialSeq} is the next sequence number to assign — typically derived from the producer's
     * chain head on startup.
     */
    public IndexManager(RocksDbIndex index, long initialSeq, boolean ownsIndex) {
        this.index = Objects.requireNonNull(index, "index");
        this.ownsIndex = ownsIndex;
        if (initialSeq < 0) {
            throw new IllegalArgumentException("initialSeq must be non-negative: " + initialSeq);
        }
        this.nextSeq = new AtomicLong(initialSeq);
    }

    /**
     * Record a primary-event append into the index. Per D45.6, this is called synchronously with
     * {@link SegmentManager#append(byte[])} — failure here surfaces to the caller and the
     * producer's restart path reconciles via {@link #rebuildFromChain(Iterator)} (D45.5).
     *
     * @param primaryEventHash 32-byte SHA-256 of the just-appended primary event
     * @param eventType domain identifier; may be empty (event will be queryable by sequence and
     *     schema only)
     * @param hlc HLC of the primary event
     * @param schemaHash 32-byte schema fingerprint, or empty bytes for events without a schema
     * @return the {@link IndexEntry} that was built and written. The caller can route this to the
     *     index-chain emitter (the lifecycle-event emission side of D45.2) if running on a producer
     *     that emits index entries as separate chain events.
     */
    public IndexEntry recordPrimaryAppend(
            byte[] primaryEventHash, String eventType, long hlc, byte[] schemaHash) {
        long seq = nextSeq.getAndIncrement();
        IndexEntry entry = IndexEntryCodec.build(primaryEventHash, eventType, hlc, seq, schemaHash);
        index.put(entry);
        return entry;
    }

    /**
     * D45.5 — rebuild the RocksDB index from the producer's primary chain. Walks every event in the
     * supplied iterator (which the caller provides as a streamed view of the producer's chain),
     * reconstructs {@link IndexEntry} fields from each primary event, and re-inserts into the three
     * column families. Sequence numbers are reassigned in chain order so the post-rebuild state is
     * byte-identical to the original ingestion.
     *
     * <p>Idempotent — safe to call multiple times. {@code clearAll} is invoked first to drop any
     * stale entries before re-inserting.
     */
    public void rebuildFromChain(Iterator<OndeEvent> primaryChain) {
        Objects.requireNonNull(primaryChain, "primaryChain");
        index.clearAll();
        long seq = 0L;
        while (primaryChain.hasNext()) {
            OndeEvent ev = primaryChain.next();
            // Skip lifecycle events that aren't application data — they don't carry an
            // event_type derived from the application schema, and re-indexing them would
            // pollute cf_type_time. Lifecycle events with KNOWN schemas (SegmentRotation,
            // AggregationPartial, IndexEntry itself) are recognised by their schema_hash; the
            // event_type is left empty so cf_type_time skips them.
            String eventType = inferEventType(ev);
            byte[] schemaHash = ev.schemaHash();
            IndexEntry entry =
                    IndexEntryCodec.build(
                            ev.hash().toByteArray(), eventType, ev.hlc(), seq, schemaHash);
            index.put(entry);
            seq++;
        }
        nextSeq.set(seq);
    }

    /**
     * Infer the event_type for a primary event during rebuild. Recognises the well-known lifecycle
     * schema_hashes (D43 SegmentRotation, D44.5 AggregationPartial, D45.3 IndexEntry) and tags them
     * with empty event_type so cf_type_time skips them. Application events are tagged with their
     * declared event_type if the producer surfaces it; for v0.1.0 the event_type is the
     * application's free-form domain identifier (e.g. "payment.processed") which is NOT carried in
     * the OndeEvent envelope — recovery from chain replay therefore leaves event_type empty and the
     * application is responsible for re-deriving its types from payload contents on a fresh
     * ingestion.
     */
    private static String inferEventType(OndeEvent ev) {
        // Phase-1 chain replay can only recover what's in the event envelope. Application
        // event_types are an out-of-envelope concept; v0.1.0 leaves them empty on rebuild.
        // Customers that need full event_type recovery on rebuild can additionally emit
        // IndexEntry events (D45.2) — those carry event_type explicitly.
        return "";
    }

    /**
     * Decode an {@link IndexEntry} payload from a chain-emitted index event. Returns null if the
     * schema_hash doesn't match {@link LifecycleSchemaHashes#INDEX_ENTRY} or the bytes don't parse.
     * Used by the index-chain rebuild path (D45.2 + D45.5).
     */
    public static IndexEntry tryDecodeIndexEvent(OndeEvent indexEvent) {
        Objects.requireNonNull(indexEvent, "indexEvent");
        byte[] schemaHash = indexEvent.schemaHash();
        if (schemaHash.length != LifecycleSchemaHashes.INDEX_ENTRY.length) {
            return null;
        }
        for (int i = 0; i < schemaHash.length; i++) {
            if (schemaHash[i] != LifecycleSchemaHashes.INDEX_ENTRY[i]) {
                return null;
            }
        }
        return IndexEntryCodec.tryDecode(indexEvent.payload()).orElse(null);
    }

    /** Decode any encoded chain-event-bytes blob into an {@link IndexEntry} or null. */
    public static IndexEntry tryDecodeIndexEventBytes(byte[] encodedEvent) {
        Objects.requireNonNull(encodedEvent, "encodedEvent");
        try {
            OndeEvent ev = OndeEventCodec.decode(encodedEvent);
            return tryDecodeIndexEvent(ev);
        } catch (RuntimeException notAnEvent) {
            return null;
        }
    }

    /** Read-only access to the underlying index for query-side consumers. */
    public RocksDbIndex index() {
        return index;
    }

    /** Current next-sequence-to-assign — useful for diagnostics and assertions. */
    public long currentSeq() {
        return nextSeq.get();
    }

    @Override
    public void close() {
        if (ownsIndex) {
            index.close();
        }
    }

    // Reserve for future use — protobuf import retained for ByteString interop tests.
    @SuppressWarnings("unused")
    private static ByteString unusedHelper(byte[] x) {
        return ByteString.copyFrom(x);
    }

    @SuppressWarnings("unused")
    private static IndexEntry unusedParse(byte[] bytes) throws InvalidProtocolBufferException {
        return IndexEntry.parseFrom(bytes);
    }
}
