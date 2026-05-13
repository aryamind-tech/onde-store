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
package io.onde.store.producer;

import com.google.protobuf.ByteString;
import io.onde.protocol.chain.HashComputer;
import io.onde.protocol.codec.MultiPartyEventCodec;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.compromise.KeyCompromiseProducerId;
import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.MultiPartyMode;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.RotationTrigger;
import io.onde.protocol.lifecycle.proto.SegmentRotation;
import io.onde.protocol.producer.FsyncMode;
import io.onde.protocol.producer.ReplicationException;
import io.onde.protocol.producer.WriteResult;
import io.onde.protocol.schema.SchemaProducerId;
import io.onde.protocol.tag.TagProducerId;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import io.onde.store.cas.CasStore;
import io.onde.store.compromise.KeyCompromiseRegistry;
import io.onde.store.internal.segment.SegmentManager;
import io.onde.store.internal.segment.SegmentRotationEmitter;
import io.onde.store.internal.segment.SegmentRotationManager;
import io.onde.store.internal.segment.SegmentRotationOccurredException;
import io.onde.store.schema.SchemaRegistry;
import io.onde.store.segment.CorruptionListener;
import io.onde.store.segment.OndeSegment;
import io.onde.store.tag.TagRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Minimum viable wiring of the four week-1 subsystems — segment, CAS, HLC, signer — into the
 * happy-path producer write described in T5.
 *
 * <p>This is deliberately not a "framework". It is the smallest amount of glue that lets an
 * integration test exercise all the pieces together. It does not implement segment rotation,
 * sharding, replication, schema resolution, or causal context propagation — those live in later
 * prompts.
 *
 * <h2>Threading contract</h2>
 *
 * <p><strong>Single-writer.</strong> Exactly one thread may call {@link #writeEvent(byte[])} and
 * {@link #flush()}. The {@link CasStore} and {@link OndeSegment} are individually thread-safe but
 * the per-instance {@code writesSinceFsync} counter and the underlying {@link OndeSegment#append}
 * contract are not — exposing {@code writeEvent} to concurrent callers will silently corrupt the
 * segment. Multi-writer support belongs in a later prompt that introduces a writer queue or
 * shard-router. {@link #events()}, {@link #currentHead()}, and accessors are safe from any thread.
 *
 * <h2>Write sequence (per the prompt)</h2>
 *
 * <ol>
 *   <li>Read current head from {@link CasStore#getHead}.
 *   <li>{@link HybridLogicalClock#now()} for the timestamp.
 *   <li>Build canonical preimage with {@link HashComputer#preimage}.
 *   <li>Hash and sign that preimage.
 *   <li>{@link OndeSegment#append} the encoded event (gets segment offset).
 *   <li>{@link CasStore#compareAndSwap} from {@code currentHead} to the new hash. On loss, retry —
 *       the segment append left an orphan record, which is fine (segment is append-only; orphan is
 *       harmless and skippable on read).
 * </ol>
 */
public final class ProducerContext implements AutoCloseable {

    /** Default size of the active segment file: 128 MiB. */
    public static final long DEFAULT_SEGMENT_SIZE = OndeSegment.DEFAULT_MAX_SIZE;

    /** Default batch size for {@link FsyncMode#PER_BATCH}. */
    public static final int DEFAULT_BATCH_SIZE = 1000;

    /** Default fsync mode — matches T5 §9.1 and the implementation guide week-1 default. */
    public static final FsyncMode DEFAULT_FSYNC_MODE = FsyncMode.PER_BATCH;

    private final String producerId;
    private final int shardId;
    private final SegmentManager segments;
    private final CasStore cas;
    private final HybridLogicalClock clock;
    private final EventSigner signer;

    /**
     * Active schema hash applied to every new event's hash preimage. Mutable — replaced atomically
     * by {@link #setActiveSchema} after a {@link SchemaRegistry#publish} succeeds. Volatile because
     * a snapshot read happens on every {@link #doWrite} from the writer thread but tests may assert
     * the value from another thread.
     *
     * <p>Initialised to 32 zero bytes — the placeholder identity for "no schema yet" — and stays
     * that way until the producer publishes its first schema.
     */
    private volatile byte[] schemaHash;

    private final byte[] producerKeyFingerprint;
    private final String headKey;
    private final FsyncMode fsyncMode;
    private final int batchSize;
    private long writesSinceFsync;

    // -----------------------------------------------------------------
    // Sibling-chain support — retained so {@link #schemas()} can lazily
    // open the {@code schemas/<producerId>} sibling without re-asking the
    // caller for the keypair, segment size, and listener.
    // -----------------------------------------------------------------

    private final Path dataDir;
    private final long segmentSize;
    private final KeyPair keyPair;
    private final CorruptionListener corruptionListener;

    /**
     * Lazily-opened schema-chain sibling (T26, prompt 04.01). Created on first {@link #schemas()}
     * call; closed by {@link #close()}. Null until first use.
     */
    private volatile ProducerContext schemaChain;

    private volatile SchemaRegistry schemaRegistry;

    /**
     * Lazily-opened tags-chain sibling (T17, prompt 04.02). Created on first {@link #tags()} call;
     * closed by {@link #close()}. Null until first use.
     */
    private volatile ProducerContext tagsChain;

    private volatile TagRegistry tagRegistry;

    /**
     * Lazily-opened compromise-chain sibling (T19, prompt 04.03). Created on first {@link
     * #compromise()} call; closed by {@link #close()}. Null until first use.
     */
    private volatile ProducerContext compromiseChain;

    private volatile KeyCompromiseRegistry compromiseRegistry;

    /**
     * Optional D45 index manager attached via {@link
     * #attachIndexManager(io.onde.store.internal.index.IndexManager)} after construction. When
     * non-null, {@link #doWrite} records every successful primary append into the index so the
     * {@code OndeQueryService} RPCs (F-STORE-QUERY-1) return populated results in production.
     * Null in code paths that don't query (replication-only followers, legacy tests).
     */
    private volatile io.onde.store.internal.index.IndexManager indexManager;

    /**
     * Internal monitor for {@link #appendReplicatedEvent(io.onde.protocol.event.OndeEvent)}. Kept
     * separate from {@link #writeEvent} (which is single-writer-from-caller) so a primary that is
     * also receiving replication into a follower instance does not artificially serialise its own
     * writes through this lock.
     */
    private final Object replicationLock = new Object();

    private ProducerContext(
            String producerId,
            int shardId,
            SegmentManager segments,
            CasStore cas,
            HybridLogicalClock clock,
            EventSigner signer,
            byte[] schemaHash,
            byte[] producerKeyFingerprint,
            FsyncMode fsyncMode,
            int batchSize,
            Path dataDir,
            long segmentSize,
            KeyPair keyPair,
            CorruptionListener corruptionListener) {
        this.producerId = producerId;
        this.shardId = shardId;
        this.segments = segments;
        this.cas = cas;
        this.clock = clock;
        this.signer = signer;
        this.schemaHash = schemaHash;
        this.producerKeyFingerprint = producerKeyFingerprint;
        this.headKey = CasStore.headKey(producerId, shardId);
        this.fsyncMode = fsyncMode;
        this.batchSize = batchSize;
        this.writesSinceFsync = 0L;
        this.dataDir = dataDir;
        this.segmentSize = segmentSize;
        this.keyPair = keyPair;
        this.corruptionListener = corruptionListener;
    }

    /**
     * Open or create a producer context rooted at {@code dataDir}.
     *
     * <p>Creates / opens:
     *
     * <ul>
     *   <li>{@code dataDir/<producerId>-<shardId>.ondelog} — single active segment
     *   <li>{@code dataDir/cas/} — RocksDB compare-and-swap store
     * </ul>
     *
     * <p>If the segment already contains events, the HLC is recovered by locating the chain head
     * (per CAS) inside the segment and seeding the clock with that event's HLC, satisfying the
     * "must survive process restart" constraint without persisting a separate clock file.
     */
    public static ProducerContext open(
            Path dataDir, String producerId, int shardId, long segmentSize, KeyPair keyPair)
            throws IOException {
        return open(
                dataDir,
                producerId,
                shardId,
                segmentSize,
                keyPair,
                DEFAULT_FSYNC_MODE,
                DEFAULT_BATCH_SIZE);
    }

    /**
     * Open with an explicit fsync mode. {@code batchSize} is honoured only for {@link
     * FsyncMode#PER_BATCH} — for the other modes it is ignored.
     *
     * <p>Both halves of {@code keyPair} are needed: the private key drives the {@link EventSigner}
     * and the public key derives the producer-key fingerprint that goes into every event's hash
     * preimage (T28 §19.2).
     */
    public static ProducerContext open(
            Path dataDir,
            String producerId,
            int shardId,
            long segmentSize,
            KeyPair keyPair,
            FsyncMode fsyncMode,
            int batchSize)
            throws IOException {
        return open(
                dataDir,
                producerId,
                shardId,
                segmentSize,
                keyPair,
                fsyncMode,
                batchSize,
                CorruptionListener.NONE);
    }

    /**
     * Open with an explicit {@link CorruptionListener} (prompt 02.08, T3 fault model). Fired by any
     * {@link OndeSegment} owned by this producer when a CRC mismatch is detected on read; the
     * production server wires this to {@link
     * io.onde.server.health.NodeHealthState#asCorruptionListener()} so corruption transitions the
     * node into READ_ONLY mode.
     */
    public static ProducerContext open(
            Path dataDir,
            String producerId,
            int shardId,
            long segmentSize,
            KeyPair keyPair,
            FsyncMode fsyncMode,
            int batchSize,
            CorruptionListener corruptionListener)
            throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(keyPair, "keyPair");
        Objects.requireNonNull(keyPair.getPrivate(), "keyPair.private");
        Objects.requireNonNull(keyPair.getPublic(), "keyPair.public");
        Objects.requireNonNull(fsyncMode, "fsyncMode");
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got " + batchSize);
        }
        CorruptionListener listener =
                corruptionListener == null ? CorruptionListener.NONE : corruptionListener;

        Files.createDirectories(dataDir);
        Path segmentDir = dataDir.resolve("segments");
        Path casPath = dataDir.resolve("cas");

        CasStore cas = new CasStore(casPath);
        SegmentManager segments;
        try {
            segments =
                    SegmentManager.open(
                            segmentDir, producerId, shardId, segmentSize, cas, listener);
        } catch (IOException | RuntimeException e) {
            cas.close();
            throw e;
        }

        long initialHlc = recoverHlc(segments, cas, producerId, shardId);
        HybridLogicalClock clock = new HybridLogicalClock(initialHlc);
        EventSigner signer = new EventSigner(keyPair.getPrivate());
        byte[] schemaHash = new byte[EventHash.LENGTH]; // placeholder — schema registry lands later
        byte[] producerKeyFingerprint = KeyFingerprint.fingerprint(keyPair.getPublic());

        // D43 / F-8: emitter is NOT installed here. ProducerContext.open is used for both primary
        // and follower contexts; followers must NOT emit lifecycle events independently
        // (canonical events arrive via replication). The primary's startup path
        // ({@link io.onde.store.OndeNodeServer#start}) calls {@link #enableLifecycleEmission()}
        // explicitly; backups call it during promote(). See SPEC_DECISIONS D43.6 / F-8.
        return new ProducerContext(
                producerId,
                shardId,
                segments,
                cas,
                clock,
                signer,
                schemaHash,
                producerKeyFingerprint,
                fsyncMode,
                batchSize,
                dataDir,
                segmentSize,
                keyPair,
                listener);
    }

    /**
     * Attach an {@link io.onde.store.internal.index.IndexManager} so successful primary appends are
     * also recorded into the D45 query index (cf_seq, cf_schema, cf_type_time). The reference is
     * kept until {@link #close()}; the caller owns the manager's lifecycle.
     *
     * <p>Calling this more than once on the same context throws — index attachment is single-shot
     * to avoid races against the writer thread.
     */
    public void attachIndexManager(io.onde.store.internal.index.IndexManager im) {
        Objects.requireNonNull(im, "indexManager");
        if (this.indexManager != null) {
            throw new IllegalStateException("IndexManager already attached");
        }
        this.indexManager = im;
    }

    /** The attached {@link io.onde.store.internal.index.IndexManager}, or {@code null}. */
    public io.onde.store.internal.index.IndexManager indexManager() {
        return indexManager;
    }

    /**
     * Install the SegmentRotation lifecycle-event emitter on this context's {@link SegmentManager}.
     * After this call, every rotation fires a signed SegmentRotation event into the new segment as
     * leaf 0 (Q-LE-2 / Q-LE-3) and CAS-advances the chain head to that event's hash.
     *
     * <p>F-8 contract: this MUST only be called on a context that owns the producer chain — i.e.
     * the active primary. Followers, while still replicating from a primary, must not emit; they
     * persist replicated lifecycle events alongside regular events. During backup-to-primary
     * promotion, install the emitter as part of the promotion sequence after the new primary has
     * taken ownership of the chain head but before it accepts its first client write.
     *
     * <p>Idempotent: calling more than once just re-installs the same {@code this::emit} reference.
     * Single-writer invariant — must be called from the same thread that drives writes (or before
     * any writes start), since {@link SegmentManager#setRotationEmitter} is not thread-safe with
     * concurrent {@code append}.
     */
    public void enableLifecycleEmission() {
        segments.setRotationEmitter(this::emitSegmentRotationEvent);
    }

    /**
     * Append, sign, and CAS-commit a new event with the given payload. Retries on CAS conflict — a
     * typical single-writer integration test never sees a conflict, but the retry is the correct
     * semantics. No idempotency check (the call always appends).
     *
     * <p><strong>Single-writer only.</strong> Calling this concurrently from multiple threads will
     * silently corrupt the active segment (overlapping writes via the underlying {@link
     * OndeSegment#append}, which is not internally synchronised) and produce orphan records that
     * fail chain verification. This is asserted by the contract test {@code
     * SingleNodeProducerIntegrationTest.concurrentWritersBreakTheContract}.
     */
    public OndeEvent writeEvent(byte[] payload) throws IOException {
        WriteResult result = writeEvent(payload, null, List.of());
        // Without an idempotency token we cannot get a Deduplicated result.
        return ((WriteResult.Written) result).event();
    }

    /**
     * Idempotent write — checks {@code idempotencyToken} against the dedup index first.
     *
     * <p>If the token has already been used, the prior event's hash is returned in {@link
     * WriteResult.Deduplicated}; nothing is appended to the chain. Otherwise a new event is built,
     * signed, and CAS-committed exactly as in the no-token overload, and on success the token →
     * hash mapping is recorded in the dedup index. This is the mechanism behind invariant I3 ("no
     * duplicate ack per idempotency token").
     *
     * <p>Pass {@code null} for {@code idempotencyToken} to skip the dedup machinery entirely.
     */
    public WriteResult writeEvent(byte[] payload, byte[] idempotencyToken) throws IOException {
        return writeEvent(payload, idempotencyToken, List.of());
    }

    /**
     * Causal-write overload (prompt 03.01) — exposes {@code intendedAfter} so the producer can
     * declare cross-producer causal dependencies that the consumer's {@code Ordering.CAUSAL} mode
     * (T10 §7.3) honours via the reorder buffer (invariant I6). The list is folded into the
     * canonical hash preimage, so causality is part of event identity — not a metadata side-band.
     *
     * <p>{@code intendedAfter} may be empty. Pass {@code null} for {@code idempotencyToken} to skip
     * the dedup machinery; pass an empty list (or use the two-arg overload) when there is no
     * declared predecessor relationship.
     */
    public WriteResult writeEvent(
            byte[] payload, byte[] idempotencyToken, List<EventHash> intendedAfter)
            throws IOException {
        return writeEvent(payload, /* eventType */ "", idempotencyToken, intendedAfter);
    }

    /**
     * F-STORE-QUERY-1: eventType-aware overload. {@code eventType} is an out-of-envelope domain
     * identifier recorded into the D45 query index (cf_type_time) when an {@link
     * io.onde.store.internal.index.IndexManager} is attached. Empty string skips type indexing
     * but still records into cf_seq and cf_schema. The event itself is byte-identical to what the
     * non-eventType overload produces — eventType is index-side only.
     */
    public WriteResult writeEvent(
            byte[] payload,
            String eventType,
            byte[] idempotencyToken,
            List<EventHash> intendedAfter)
            throws IOException {
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(eventType, "eventType");
        Objects.requireNonNull(intendedAfter, "intendedAfter");
        if (idempotencyToken != null) {
            Optional<EventHash> existing = cas.getDedupEntry(idempotencyToken);
            if (existing.isPresent()) {
                return new WriteResult.Deduplicated(existing.get());
            }
        }
        OndeEvent event = doWrite(payload, intendedAfter, /* schemaHashOverride */ null, eventType);
        if (idempotencyToken != null) {
            // Best-effort put-if-absent. If a concurrent writer with the same token raced us
            // and won, the false return tells us — but we have already written the event and
            // committed the head. Surface the existing entry as deduplicated.
            boolean inserted = cas.putDedupEntry(idempotencyToken, event.hash());
            if (!inserted) {
                EventHash other =
                        cas.getDedupEntry(idempotencyToken)
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "putDedupEntry returned false but"
                                                                + " getDedupEntry returned empty"));
                return new WriteResult.Deduplicated(other);
            }
        }
        return new WriteResult.Written(event);
    }

    /**
     * Write a by-reference event (PM.01, spec v2.4). The {@link
     * io.onde.protocol.content.ContentRef} is encoded into the canonical payload bytes via {@link
     * io.onde.protocol.content.ContentRefCodec#encode}, and the event's schema_hash is overridden
     * to the well-known {@link io.onde.protocol.content.ContentRefSchema#SCHEMA_HASH} regardless of
     * this producer's active application schema. Verifiers and consumers detect the by-reference
     * mode via that schema_hash.
     */
    public WriteResult writeRefEvent(
            io.onde.protocol.content.ContentRef ref,
            byte[] idempotencyToken,
            List<EventHash> intendedAfter)
            throws IOException {
        Objects.requireNonNull(ref, "ref");
        Objects.requireNonNull(intendedAfter, "intendedAfter");
        if (idempotencyToken != null) {
            Optional<EventHash> existing = cas.getDedupEntry(idempotencyToken);
            if (existing.isPresent()) {
                return new WriteResult.Deduplicated(existing.get());
            }
        }
        byte[] payload = io.onde.protocol.content.ContentRefCodec.encode(ref);
        OndeEvent event =
                doWrite(
                        payload,
                        intendedAfter,
                        io.onde.protocol.content.ContentRefSchema.SCHEMA_HASH);
        if (idempotencyToken != null) {
            boolean inserted = cas.putDedupEntry(idempotencyToken, event.hash());
            if (!inserted) {
                EventHash other =
                        cas.getDedupEntry(idempotencyToken)
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "putDedupEntry returned false but"
                                                                + " getDedupEntry returned"
                                                                + " empty"));
                return new WriteResult.Deduplicated(other);
            }
        }
        return new WriteResult.Written(event);
    }

    /**
     * Append a lifecycle event with a caller-supplied schema hash (D50.1 — used by the external
     * time-anchor scheduler to write {@code ExternalTimeAnchor} events with {@link
     * LifecycleSchemaHashes#EXTERNAL_TIME_ANCHOR}). The {@code payload} is the serialized lifecycle
     * proto bytes (e.g. {@code ExternalTimeAnchorCodec.encode(...)}); the per-event {@code
     * schemaHash} replaces this producer's active application schema for this single write so the
     * lifecycle event lands as a chain leaf with the well-known lifecycle schema-hash discriminator
     * verifiers use to recognise it.
     *
     * <p>Same single-writer contract as {@link #writeEvent(byte[])}. Intended for in-process
     * lifecycle emitters (segment rotation, external time anchor); customer code should use {@link
     * #writeEvent(byte[])}.
     *
     * @param payload serialized lifecycle proto bytes; must be non-null and non-empty
     * @param schemaHash 32-byte SHA-256 lifecycle schema hash; must equal one of the {@link
     *     LifecycleSchemaHashes} constants
     * @return the just-written event (already CAS-committed and on-chain)
     */
    public OndeEvent writeLifecycleEvent(byte[] payload, byte[] schemaHash) throws IOException {
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(schemaHash, "schemaHash");
        if (payload.length == 0) {
            throw new IllegalArgumentException("lifecycle payload must not be empty");
        }
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be " + EventHash.LENGTH + " bytes, got " + schemaHash.length);
        }
        return doWrite(payload, List.of(), schemaHash);
    }

    /**
     * Append an event received via SYNC replication from the primary (T6 §11.1). The event is
     * written as-is — its hash, signature, HLC, and producer-key fingerprint are not recomputed;
     * the primary already produced and signed it. This call validates only chain continuity: the
     * event's {@code parent_hash} must equal the local chain head, and the subsequent CAS swap must
     * succeed.
     *
     * <p>Unlike {@link #writeEvent(byte[])}, this method is internally synchronised and may be
     * invoked from any thread. The intended caller is the gRPC bidi-stream handler on the follower,
     * which delivers events in the order the primary committed them.
     *
     * <p>The follower's {@link io.onde.protocol.time.HybridLogicalClock HLC} is advanced past the
     * event's HLC so that any future writes after promotion produce strictly greater HLCs.
     *
     * @throws ReplicationException if {@code event.parentHash()} does not equal the local head
     *     (chain break) or if the local CAS swap fails (concurrent writer detected — should not
     *     happen on a healthy follower)
     */
    public void appendReplicatedEvent(OndeEvent event) throws IOException, ReplicationException {
        Objects.requireNonNull(event, "event");
        synchronized (replicationLock) {
            EventHash currentHead = cas.getHead(producerId, shardId);
            if (!event.parentHash().equals(currentHead)) {
                throw new ReplicationException(
                        "chain break at follower: event "
                                + event.hash()
                                + " has parent "
                                + event.parentHash()
                                + " but local head is "
                                + currentHead);
            }
            // Hash-on-receive verification (prompt 02.10, Gap D). The wire-stamped hash is
            // a single SHA-256, so recomputing it from the canonical preimage is a couple of
            // microseconds — negligible vs the ECDSA path the producer ran. A mismatch here
            // indicates either in-flight corruption (rare under gRPC framing + TLS) or a
            // malicious upstream forging events with a valid parent.
            //
            // D49 / 09.13: dispatch on multi-party mode. Single-party events use the v3.0.7
            // preimage (D43.5 byte-identity preserved); multi-party events use the extended
            // preimage from HashComputer.preimageMultiParty.
            byte[] preimage =
                    event.multiPartyMode() == MultiPartyMode.NONE
                            ? HashComputer.preimage(
                                    event.parentHash(),
                                    event.hlc(),
                                    event.schemaHash(),
                                    event.producerKeyFingerprint(),
                                    event.payload(),
                                    event.intendedAfter())
                            : HashComputer.preimageMultiParty(
                                    event.parentHash(),
                                    event.hlc(),
                                    event.schemaHash(),
                                    event.producerKeyFingerprint(),
                                    event.multiPartyMode(),
                                    event.additionalSigners(),
                                    event.thresholdRequired(),
                                    event.payload(),
                                    event.intendedAfter());
            EventHash recomputed = new EventHash(sha256(preimage));
            if (!recomputed.equals(event.hash())) {
                throw new ReplicationException.HashMismatch(
                        "hash mismatch on replication receive: stored="
                                + event.hash()
                                + " computed="
                                + recomputed
                                + ". Network corruption or malicious producer suspected.");
            }
            byte[] encoded =
                    event.multiPartyMode() == MultiPartyMode.NONE
                            ? OndeEventCodec.encode(event)
                            : MultiPartyEventCodec.encode(event);
            // D43 / F-8: feed the leaf so the follower's per-segment Merkle tree mirrors the
            // primary's. On a follower the SegmentManager's emitter is NO_OP (lifecycle events
            // arrive via replication, not local emission), so SegmentRotationOccurredException
            // cannot be thrown here. Catching it would mask a configuration error: if the
            // follower's emitter is somehow non-NO_OP, lifecycle events would diverge between
            // primary and follower chains.
            segments.appendWithLeaf(encoded, event.hash().toByteArray());
            if (!cas.compareAndSwap(headKey, currentHead, event.hash())) {
                throw new ReplicationException(
                        "follower CAS swap failed for event "
                                + event.hash()
                                + " — head moved unexpectedly (concurrent writer?)");
            }
            clock.update(event.hlc());
            applyFsyncPolicy();
        }
    }

    private OndeEvent doWrite(byte[] payload, List<EventHash> intendedAfter) throws IOException {
        return doWrite(payload, intendedAfter, /* schemaHashOverride= */ null, "");
    }

    /** Legacy 3-arg overload retained for callers that don't supply eventType. */
    OndeEvent doWrite(byte[] payload, List<EventHash> intendedAfter, byte[] schemaHashOverride)
            throws IOException {
        return doWrite(payload, intendedAfter, schemaHashOverride, "");
    }

    /**
     * Internal write path that allows the schema_hash and event_type to be overridden per-event.
     * Used by the by-reference payload mode (PM.01, spec v2.4) so events of the well-known {@link
     * io.onde.protocol.content.ContentRefSchema#SCHEMA_HASH} can land on a chain whose default
     * schema is an application schema; and by the eventType-aware {@link #writeEvent(byte[],
     * String, byte[], List)} so the D45 index is populated synchronously with the append.
     */
    OndeEvent doWrite(
            byte[] payload,
            List<EventHash> intendedAfter,
            byte[] schemaHashOverride,
            String eventType)
            throws IOException {
        // Snapshot the caller's list so a later mutation by the caller cannot retroactively
        // change the canonical hash preimage we computed below.
        List<EventHash> intendedAfterSnapshot = List.copyOf(intendedAfter);
        // Snapshot the active schema hash for this whole write — a concurrent SchemaRegistry
        // .publish() landing mid-CAS-loop must not change which schema this event references.
        // If a per-write override is supplied (by-reference events), use that instead.
        byte[] activeSchemaHash = schemaHashOverride != null ? schemaHashOverride : this.schemaHash;
        while (true) {
            EventHash currentHead = cas.getHead(producerId, shardId);
            long hlc = clock.now();
            byte[] preimage =
                    HashComputer.preimage(
                            currentHead,
                            hlc,
                            activeSchemaHash,
                            producerKeyFingerprint,
                            payload,
                            intendedAfterSnapshot);
            EventHash newHash = new EventHash(sha256(preimage));
            byte[] signature = signer.sign(preimage);
            OndeEvent event =
                    new OndeEvent(
                            newHash,
                            currentHead,
                            hlc,
                            activeSchemaHash,
                            producerKeyFingerprint,
                            payload,
                            signature,
                            intendedAfterSnapshot);
            byte[] encoded = OndeEventCodec.encode(event);
            // D43: feed the event hash into the active segment's Merkle tree as a leaf. Orphaned
            // events (CAS-loop losers) also get added — the per-segment Merkle root is the
            // physical-layer commitment over EVERY record present in the segment file. Chain-level
            // canonicality is authenticated separately by parent_hash chaining, not by the tree.
            try {
                segments.appendWithLeaf(encoded, newHash.toByteArray());
            } catch (SegmentRotationOccurredException rotated) {
                // Rotation fired and emitted a lifecycle event; head has advanced. Recompute the
                // preimage against the new head so this event chains off the lifecycle event.
                continue;
            }
            if (cas.compareAndSwap(headKey, currentHead, newHash)) {
                // F-STORE-QUERY-1: synchronous index write per D45.6. The index manager is
                // optional — replication-only followers and legacy tests don't attach one.
                io.onde.store.internal.index.IndexManager im = this.indexManager;
                if (im != null) {
                    im.recordPrimaryAppend(
                            newHash.toByteArray(), eventType, hlc, activeSchemaHash);
                }
                applyFsyncPolicy();
                return event;
            }
            // CAS lost — head moved underneath us. Loop and rebuild against
            // the new head. The just-appended record is now an orphan in
            // the segment; future readers skip orphans because the chain
            // walk follows hashes, not file offsets.
        }
    }

    /**
     * D43 / Q-LE-1/2/3 — produce a signed {@link SegmentRotation} lifecycle event committing the
     * just-sealed segment. Called inline by {@link SegmentManager#rotate} from the writer thread,
     * so single-writer invariants hold; CAS-publishing the new chain head here is safe.
     *
     * <p>Payload describes the JUST-SEALED segment ({@code segment_index} = sealed id, {@code
     * segment_root} / {@code leaf_count} = sealed tree's root + count, {@code parent_segment_root}
     * = root of the segment before that). The event itself lives as leaf 0 of the NEW segment, with
     * {@code parent_hash} linking back to the prior segment's last event so chain continuity is
     * preserved across the segment boundary.
     */
    private SegmentRotationEmitter.EmittedRotationEvent emitSegmentRotationEvent(
            SegmentRotationEmitter.RotationContext rotCtx) {
        long hlc = clock.now();
        SegmentRotation payload =
                SegmentRotation.newBuilder()
                        .setSegmentIndex(rotCtx.sealedSegmentId())
                        .setSegmentRoot(ByteString.copyFrom(rotCtx.sealedSegmentRoot()))
                        .setParentSegmentRoot(ByteString.copyFrom(rotCtx.parentSegmentRoot()))
                        .setLeafCount(rotCtx.sealedLeafCount())
                        .setRotationHlc(hlc)
                        .setTrigger(mapRotationTrigger(rotCtx.trigger()))
                        .build();
        byte[] payloadBytes = payload.toByteArray();
        EventHash currentHead = cas.getHead(producerId, shardId);
        byte[] preimage =
                HashComputer.preimage(
                        currentHead,
                        hlc,
                        LifecycleSchemaHashes.SEGMENT_ROTATION,
                        producerKeyFingerprint,
                        payloadBytes,
                        List.of());
        EventHash newHash = new EventHash(sha256(preimage));
        byte[] signature = signer.sign(preimage);
        OndeEvent event =
                new OndeEvent(
                        newHash,
                        currentHead,
                        hlc,
                        LifecycleSchemaHashes.SEGMENT_ROTATION,
                        producerKeyFingerprint,
                        payloadBytes,
                        signature,
                        List.of());
        byte[] encoded = OndeEventCodec.encode(event);
        // Single-writer invariant: only the rotating thread (= the producer's write thread) is
        // here. CAS shouldn't fail. If it does, surface loudly — silent skip would corrupt the
        // chain because the lifecycle event would land in the segment without head update.
        if (!cas.compareAndSwap(headKey, currentHead, newHash)) {
            throw new IllegalStateException(
                    "CAS lost during SegmentRotation lifecycle event emission for "
                            + producerId
                            + "/"
                            + shardId
                            + " — concurrent head mutation violates single-writer invariant");
        }
        return new SegmentRotationEmitter.EmittedRotationEvent(encoded, newHash.toByteArray());
    }

    private static RotationTrigger mapRotationTrigger(SegmentRotationManager.Trigger t) {
        return switch (t) {
            case TIME_BASED -> RotationTrigger.TIME_BASED;
            case SIZE_BASED -> RotationTrigger.SIZE_BASED;
            case NONE -> RotationTrigger.ROTATION_TRIGGER_UNSPECIFIED;
        };
    }

    /** Honour the configured {@link FsyncMode} after a successful CAS commit. */
    private void applyFsyncPolicy() throws IOException {
        switch (fsyncMode) {
            case PER_WRITE -> flush();
            case PER_BATCH -> {
                writesSinceFsync++;
                if (writesSinceFsync >= batchSize) {
                    flush();
                    writesSinceFsync = 0L;
                }
            }
            case OS -> {
                // No-op — durability deferred until explicit flush() or OS page-cache flush.
            }
        }
    }

    /** Iterate every event currently visible across all segments, in chain order. */
    public Iterator<OndeEvent> events() {
        return OndeEventCodec.events(segments.records());
    }

    /**
     * Walk the chain from {@code fromHash} forward and return events whose active-set metadata (T6
     * §10.3, prompt 02.07b/02.08b — invariant I-AS-4) is missing from {@link
     * io.onde.store.cas.CasStore#getActiveSetMetadata}. Bounded scan: examines at most {@code
     * maxResults} events AND returns at most {@code maxResults} missing entries — whichever bound
     * trips first. This keeps the startup audit O(N) but capped at {@code maxResults}, suitable
     * even on multi-million-event chains.
     *
     * <p>{@code fromHash == GENESIS} (or empty bytes) starts the walk at the head of chain.
     * Otherwise the walker skips forward until it finds the event whose parent matches {@code
     * fromHash}, then begins checking from the next event.
     *
     * @return list of missing-metadata event hashes in chain order
     */
    public List<EventHash> findEventsMissingActiveSetMetadata(EventHash fromHash, int maxResults) {
        Objects.requireNonNull(fromHash, "fromHash");
        if (maxResults <= 0) {
            return List.of();
        }
        List<EventHash> missing = new java.util.ArrayList<>();
        boolean inRange = fromHash.equals(EventHash.GENESIS);
        int scanned = 0;
        for (Iterator<OndeEvent> it = events(); it.hasNext(); ) {
            OndeEvent event = it.next();
            if (!inRange) {
                if (event.parentHash().equals(fromHash) || event.hash().equals(fromHash)) {
                    inRange = true;
                    if (event.hash().equals(fromHash)) {
                        // The boundary event itself is the anchor — start checking from the
                        // next event so callers asking "from this hash forward" don't get the
                        // anchor in their results.
                        continue;
                    }
                } else {
                    continue;
                }
            }
            if (cas.getActiveSetMetadata(event.hash()).isEmpty()) {
                missing.add(event.hash());
                if (missing.size() >= maxResults) {
                    return missing;
                }
            }
            scanned++;
            if (scanned >= maxResults) {
                return missing;
            }
        }
        return missing;
    }

    /** Force segments + CAS WAL to disk. Establishes a durability barrier. */
    public void flush() throws IOException {
        segments.fsync();
        cas.flush();
    }

    /** Currently-active segment — exposed for tests that target on-disk byte ranges. */
    public OndeSegment segment() {
        return segments.activeSegment();
    }

    /**
     * Read-only segment directory — exposed for diagnostics and tests that need to enumerate the
     * closed-segment list. The implementation type is internal; callers see only the {@link
     * io.onde.store.segment.SegmentDirectory} contract.
     */
    public io.onde.store.segment.SegmentDirectory segments() {
        return segments;
    }

    public CasStore cas() {
        return cas;
    }

    public String producerId() {
        return producerId;
    }

    public int shardId() {
        return shardId;
    }

    public EventHash currentHead() {
        return cas.getHead(producerId, shardId);
    }

    /**
     * 32-byte SHA-256 of the producer's DER-encoded public key (T28 §19.2). Same bytes that get
     * stamped into every event's hash preimage. Returned as a defensive copy because the
     * fingerprint is a stable identity and the array must not be mutated by the caller.
     */
    public byte[] producerKeyFingerprint() {
        return producerKeyFingerprint.clone();
    }

    /**
     * Currently-active schema hash — the 32-byte SHA-256 stamped into every event written by this
     * producer until {@link SchemaRegistry#publish} replaces it. Returned as a defensive copy.
     *
     * <p>Until the first publish, this is 32 zero bytes — the placeholder identity that says "no
     * schema yet". Pre-schema events are still well-formed chain entries (the {@code schema_hash}
     * field is required by {@link OndeEvent}); they simply reference the all-zero schema, which
     * never appears on the schemas chain and so cannot be resolved to a descriptor. Decoders must
     * treat the all-zero hash as "no descriptor available, payload is opaque bytes".
     */
    public byte[] activeSchemaHash() {
        return schemaHash.clone();
    }

    /**
     * Replace the active schema hash. Called by {@link SchemaRegistry#publish} after the schema
     * event has been committed to the {@code schemas/<producerId>} chain — <strong>never invoke
     * directly</strong>.
     *
     * <p>The public surface for changing schemas is {@link #schemas()}{@code .publish(...)}, which
     * atomically writes the schema event and then mutates this field. Direct mutation would risk
     * producing data events whose {@code schema_hash} references a descriptor that has not yet been
     * (or will never be) published to the chain — undecodable on the consumer side. Public only
     * because {@link SchemaRegistry} lives in a different package.
     */
    public void setActiveSchema(byte[] newSchemaHash) {
        Objects.requireNonNull(newSchemaHash, "newSchemaHash");
        if (newSchemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "schemaHash must be "
                            + EventHash.LENGTH
                            + " bytes, got "
                            + newSchemaHash.length);
        }
        this.schemaHash = newSchemaHash.clone();
    }

    /**
     * Lazily-opened schema-registry handle for this producer (T26, prompt 04.01). Returns a {@link
     * SchemaRegistry} bound to this context (the data chain) and a sibling chain at {@code
     * schemas/<producerId>} rooted at {@code dataDir/schemas/}.
     *
     * <p>The first call opens the sibling chain — its own segment directory and its own RocksDB CAS
     * instance, both under {@code dataDir/schemas/}. Subsequent calls return the same registry. The
     * sibling is closed by {@link #close()} so the caller never has to manage it.
     *
     * <p>Calling this on a chain that is already a schema chain (producerId starts with {@code
     * schemas/}) throws — schema chains are not themselves schema-versioned, both to avoid
     * recursion and because the SchemaEvent proto is the registry's bootstrap schema, baked into
     * the codec.
     *
     * @throws IOException if the sibling chain cannot be opened (segment dir, RocksDB lock, etc.)
     * @throws IllegalStateException if this context is itself a schema chain
     */
    public SchemaRegistry schemas() throws IOException {
        if (schemaRegistry != null) {
            return schemaRegistry;
        }
        synchronized (this) {
            if (schemaRegistry != null) {
                return schemaRegistry;
            }
            if (SchemaProducerId.isSchemaChain(producerId)) {
                throw new IllegalStateException(
                        "schemas() called on a schema chain — schema chains are themselves not"
                                + " schema-versioned to avoid bootstrap recursion");
            }
            Path schemaDir = dataDir.resolve("schemas");
            ProducerContext sibling =
                    ProducerContext.open(
                            schemaDir,
                            SchemaProducerId.forProducer(producerId),
                            shardId,
                            segmentSize,
                            keyPair,
                            fsyncMode,
                            batchSize,
                            corruptionListener);
            this.schemaChain = sibling;
            this.schemaRegistry = new SchemaRegistry(this, sibling);
        }
        return schemaRegistry;
    }

    /**
     * The schema-chain sibling, if {@link #schemas()} has been called at least once. Exposed for
     * tests that want to inspect the {@code schemas/<producerId>} chain directly. {@link
     * Optional#empty()} otherwise.
     */
    public Optional<ProducerContext> schemaChain() {
        return Optional.ofNullable(schemaChain);
    }

    /**
     * Lazily-opened tag-registry handle for this producer (T17, prompt 04.02). Returns a {@link
     * TagRegistry} bound to this context (the data chain) and a sibling chain at {@code
     * tags/<producerId>} rooted at {@code dataDir/tags/}.
     *
     * <p>The first call opens the sibling chain — its own segment directory and its own RocksDB CAS
     * instance, both under {@code dataDir/tags/}. Subsequent calls return the same registry. The
     * sibling is closed by {@link #close()} so the caller never has to manage it.
     *
     * <p>Calling this on a chain that is already a tags chain (producerId starts with {@code
     * tags/}) throws — tags chains do not themselves carry tags.
     *
     * @throws IOException if the sibling chain cannot be opened (segment dir, RocksDB lock, etc.)
     * @throws IllegalStateException if this context is itself a tags chain
     */
    public TagRegistry tags() throws IOException {
        if (tagRegistry != null) {
            return tagRegistry;
        }
        synchronized (this) {
            if (tagRegistry != null) {
                return tagRegistry;
            }
            if (TagProducerId.isTagChain(producerId)) {
                throw new IllegalStateException(
                        "tags() called on a tags chain — tags chains do not carry tags themselves");
            }
            Path tagsDir = dataDir.resolve("tags");
            ProducerContext sibling =
                    ProducerContext.open(
                            tagsDir,
                            TagProducerId.forProducer(producerId),
                            shardId,
                            segmentSize,
                            keyPair,
                            fsyncMode,
                            batchSize,
                            corruptionListener);
            this.tagsChain = sibling;
            this.tagRegistry = new TagRegistry(this, sibling);
        }
        return tagRegistry;
    }

    /**
     * The tags-chain sibling, if {@link #tags()} has been called at least once. Exposed for tests
     * that want to inspect the {@code tags/<producerId>} chain directly.
     */
    public Optional<ProducerContext> tagsChain() {
        return Optional.ofNullable(tagsChain);
    }

    /**
     * Lazily-opened key-compromise registry handle for this producer (T19, prompt 04.03). Returns a
     * {@link KeyCompromiseRegistry} bound to a sibling chain at {@code compromise/<producerId>}
     * rooted at {@code dataDir/compromise/}.
     *
     * <p>The first call opens the sibling chain — its own segment directory and its own RocksDB CAS
     * instance. Subsequent calls return the same registry. The sibling is closed by {@link
     * #close()} so the caller never has to manage it.
     *
     * <p>Calling this on a chain that is already a compromise chain (producerId starts with {@code
     * compromise/}) throws — compromise chains do not themselves carry compromise declarations.
     *
     * <p>The keypair used to open the sibling is the same one that drives this producer's data
     * chain. That makes this the <em>self-report</em> entry point: the OndeEvent envelope on the
     * compromise chain is signed by the producer's current keypair, and {@link
     * KeyCompromiseRegistry#declare} requires the {@code reportedBy} fingerprint to match. An
     * authority-side declaration is published from the authority's own chain context (with their
     * own keypair) and is therefore independent of this method.
     *
     * @throws IOException if the sibling chain cannot be opened (segment dir, RocksDB lock, etc.)
     * @throws IllegalStateException if this context is itself a compromise chain
     */
    public KeyCompromiseRegistry compromise() throws IOException {
        if (compromiseRegistry != null) {
            return compromiseRegistry;
        }
        synchronized (this) {
            if (compromiseRegistry != null) {
                return compromiseRegistry;
            }
            if (KeyCompromiseProducerId.isCompromiseChain(producerId)) {
                throw new IllegalStateException(
                        "compromise() called on a compromise chain — compromise chains do not"
                                + " themselves carry compromise declarations");
            }
            Path compromiseDir = dataDir.resolve("compromise");
            ProducerContext sibling =
                    ProducerContext.open(
                            compromiseDir,
                            KeyCompromiseProducerId.forProducer(producerId),
                            shardId,
                            segmentSize,
                            keyPair,
                            fsyncMode,
                            batchSize,
                            corruptionListener);
            this.compromiseChain = sibling;
            this.compromiseRegistry = new KeyCompromiseRegistry(sibling);
        }
        return compromiseRegistry;
    }

    /**
     * The compromise-chain sibling, if {@link #compromise()} has been called at least once. Exposed
     * for tests that want to inspect the {@code compromise/<producerId>} chain directly.
     */
    public Optional<ProducerContext> compromiseChain() {
        return Optional.ofNullable(compromiseChain);
    }

    public FsyncMode fsyncMode() {
        return fsyncMode;
    }

    public int batchSize() {
        return batchSize;
    }

    @Override
    public void close() throws IOException {
        IOException firstFailure = null;
        // Close the sibling chains first — they sit on their own RocksDB instances, so an
        // exception here must not prevent us from closing this chain's resources.
        if (schemaChain != null) {
            try {
                schemaChain.close();
            } catch (IOException e) {
                firstFailure = e;
            }
        }
        if (tagsChain != null) {
            try {
                tagsChain.close();
            } catch (IOException e) {
                if (firstFailure == null) {
                    firstFailure = e;
                }
            }
        }
        if (compromiseChain != null) {
            try {
                compromiseChain.close();
            } catch (IOException e) {
                if (firstFailure == null) {
                    firstFailure = e;
                }
            }
        }
        try {
            flush();
        } catch (IOException e) {
            if (firstFailure == null) {
                firstFailure = e;
            }
        }
        try {
            segments.close();
        } catch (IOException e) {
            if (firstFailure == null) {
                firstFailure = e;
            }
        }
        try {
            cas.close();
        } catch (RuntimeException e) {
            if (firstFailure == null) {
                firstFailure = new IOException("CasStore close failed", e);
            }
        }
        if (firstFailure != null) {
            throw firstFailure;
        }
    }

    private static long recoverHlc(
            SegmentManager segments, CasStore cas, String producerId, int shardId) {
        EventHash head = cas.getHead(producerId, shardId);
        if (head.equals(EventHash.GENESIS)) {
            return 0L;
        }
        // Linear scan across every segment to find the head event. O(N) — acceptable on startup.
        Iterator<OndeEvent> it = OndeEventCodec.events(segments.records());
        long lastSeen = 0L;
        while (it.hasNext()) {
            OndeEvent e = it.next();
            if (e.hlc() > lastSeen) {
                lastSeen = e.hlc();
            }
            if (e.hash().equals(head)) {
                return e.hlc();
            }
        }
        // Head hash exists in CAS but not in segment — probably a torn
        // segment after a crash. Fall back to the largest HLC we did see;
        // monotonicity is preserved on the next now() call.
        return lastSeen;
    }

    private static byte[] sha256(byte[] in) {
        try {
            return java.security.MessageDigest.getInstance("SHA-256").digest(in);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
