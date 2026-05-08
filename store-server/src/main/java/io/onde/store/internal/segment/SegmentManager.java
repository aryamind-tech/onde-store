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

import com.google.protobuf.ByteString;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.SegmentMetaEntry;
import io.onde.store.cas.proto.SegmentMetadata;
import io.onde.store.internal.merkle.SegmentMerkleTree;
import io.onde.store.internal.segment.SegmentRotationManager.Trigger;
import io.onde.store.segment.CorruptionListener;
import io.onde.store.segment.OndeSegment;
import io.onde.store.segment.SegmentFullException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * Owns the chain of {@link OndeSegment} files for one producer/shard. Rotates onto a fresh segment
 * when the active one signals {@link SegmentFullException} on append, and persists the segment list
 * (id, size, event count, lifecycle timestamps) into {@link CasStore}'s {@code cf_segments} column
 * family so the chain survives restart.
 *
 * <p>File naming convention: {@code <dataDir>/<producerId>-<shardId>-<segmentId>.ondelog} where
 * {@code segmentId} is monotonically increasing from 0. Older segments are immutable; only the
 * highest-id segment is open for writing.
 *
 * <h2>Threading</h2>
 *
 * <p><strong>Single-writer, multi-reader.</strong> Exactly one thread may invoke {@link
 * #append(byte[])}, {@link #fsync()}, or {@link #close()} — the per-instance write fields ({@code
 * active}, {@code activeSegmentId}, {@code activeEventCount}) are not synchronised against
 * concurrent writers. Reader-side methods ({@link #records()}, {@link #closedSegmentIds()}, {@link
 * #activeSegment()}, {@link #closedSegmentCount()}) are safe to call from any thread concurrently
 * with the writer because:
 *
 * <ul>
 *   <li>{@code closedSegments} is a {@link ConcurrentSkipListMap} — its iterators are
 *       weakly-consistent (no {@link java.util.ConcurrentModificationException}), and a writer's
 *       {@code put} during a concurrent reader's iteration is safe.
 *   <li>Each {@link OndeSegment} returned to a reader is itself thread-safe (CRC-checked record
 *       reads use {@code volatile} writePosition with an explicit release fence — see {@link
 *       OndeSegment#records()}).
 *   <li>A reader may briefly observe a partially-rotated state where the active reference points to
 *       the new segment but the old one is also visible in {@code closedSegments}. Both views are
 *       consistent at their own boundaries — events are not duplicated because each segment's
 *       iterator snapshots its own write position at construction.
 * </ul>
 *
 * <p>The single-writer contract is enforced by the caller (typically {@link
 * io.onde.store.producer.ProducerContext}'s outer write lock). Exposing {@link #append(byte[])} to
 * concurrent writers will silently corrupt the segment.
 */
public final class SegmentManager implements AutoCloseable, io.onde.store.segment.SegmentDirectory {

    private final CasStore cas;
    private final String producerId;
    private final int shardId;
    private final long segmentSize;
    private final Path dataDir;
    private final CorruptionListener corruptionListener;

    /**
     * Decides when to rotate based on D43 triggers (UTC hour-of-day, soft byte cap). Independent of
     * {@link SegmentFullException}, which is the hard file-capacity bound. Immutable, thread-safe,
     * pure decision logic — see {@link SegmentRotationManager}.
     */
    private final SegmentRotationManager rotationManager;

    /**
     * Strategy for emitting the SegmentRotation lifecycle event on each rotation. Defaults to
     * {@link SegmentRotationEmitter#NO_OP}; ProducerContext installs a real emitter via {@link
     * #setRotationEmitter(SegmentRotationEmitter)} immediately after open. Single-writer invariant:
     * must be set before any thread calls {@link #append(byte[])}.
     */
    private SegmentRotationEmitter rotationEmitter = SegmentRotationEmitter.NO_OP;

    /**
     * 32-byte zero sentinel — the "parent root" slot for the very first segment in a producer
     * chain. Mirrors the proto3 default for {@code SegmentRotation.parent_segment_root} so chain
     * verification is unambiguous: bytes match exactly between producer-side persistence and the
     * lifecycle-event payload.
     */
    private static final byte[] ZERO_ROOT = new byte[EventHash.LENGTH];

    /**
     * Closed (read-only) segments keyed by their segment id, sorted ascending. {@link
     * ConcurrentSkipListMap} so reader threads can iterate {@code values()} / {@code keySet()}
     * concurrently with the single writer's {@code put} during {@link #rotate()} without throwing
     * {@link java.util.ConcurrentModificationException} or producing torn keys.
     */
    private final NavigableMap<Long, OndeSegment> closedSegments = new ConcurrentSkipListMap<>();

    /** Currently-active (read-write) segment. Never null between open and close. */
    private OndeSegment active;

    private long activeSegmentId;
    private long activeEventCount;

    /**
     * Wall-clock millis when the active segment was created (or recovered from disk). Updated on
     * every {@link #rotate(Trigger)} so the D43 time-based trigger and the persisted {@code
     * SegmentMetadata.created_at} both stay accurate.
     *
     * <p>(Previously {@code final} — that left every closed-segment metadata record after the first
     * rotation using the original segment's createdAt. Existing tests asserted only {@code > 0} so
     * the staleness was invisible. D43 needs a real per-segment last-rotated timestamp, so this is
     * tracked correctly now.)
     */
    private long activeCreatedAt;

    /** Reason the most recent rotation fired; {@code null} until the first rotation. */
    private Trigger lastRotationTrigger;

    /**
     * D43 per-segment Merkle tree. Replaced on every rotation: the old tree is sealed (persisting
     * its nodes to {@code cf_merkle_nodes} and root to {@code cf_segments.merkle_root +
     * cf_segment_meta}) and a fresh empty tree is opened for the new active segment. May be {@code
     * null} when no leaves have been fed yet — callers using {@link #append(byte[])} (no leaf hash)
     * leave the tree empty for that segment, which means seal-on-rotate is skipped.
     */
    private SegmentMerkleTree activeTree;

    /**
     * D43.2 R3 anchor — the sealed Merkle root of the previous segment, or {@link #ZERO_ROOT} for
     * the very first segment. Updated on rotation after the previous tree is sealed. Surfaced for
     * the SegmentRotation lifecycle event payload (parent_segment_root field) and recovered on
     * restart by reading {@code cf_segment_meta} for the highest closed segment.
     */
    private byte[] parentSegmentRoot;

    private boolean closed;

    private SegmentManager(
            CasStore cas,
            String producerId,
            int shardId,
            long segmentSize,
            Path dataDir,
            OndeSegment active,
            long activeSegmentId,
            long activeEventCount,
            long activeCreatedAt,
            CorruptionListener corruptionListener,
            SegmentRotationManager rotationManager,
            byte[] parentSegmentRoot,
            SegmentMerkleTree activeTree) {
        this.cas = cas;
        this.producerId = producerId;
        this.shardId = shardId;
        this.segmentSize = segmentSize;
        this.dataDir = dataDir;
        this.active = active;
        this.activeSegmentId = activeSegmentId;
        this.activeEventCount = activeEventCount;
        this.activeCreatedAt = activeCreatedAt;
        this.corruptionListener =
                corruptionListener == null ? CorruptionListener.NONE : corruptionListener;
        this.rotationManager = rotationManager == null ? defaultRotationManager() : rotationManager;
        this.parentSegmentRoot = parentSegmentRoot != null ? parentSegmentRoot : ZERO_ROOT;
        this.activeTree = activeTree;
    }

    private static SegmentRotationManager defaultRotationManager() {
        // Defaults that match OndeNodeServerConfig: 00:00 UTC, 128 MiB. Existing tests using small
        // {@code segmentSize} are unaffected because 128 MiB is well above the file-capacity bound.
        return new SegmentRotationManager(0, 134_217_728L);
    }

    /**
     * Open or create a segment manager rooted at {@code dataDir}. Recovers the existing segment
     * list from {@code cas}, opens every prior segment read-only, and prepares the highest-id one
     * as the active read-write segment. If no segments exist, segment 0 is created.
     *
     * <p>{@code cas} is borrowed, not owned — the caller is responsible for closing it.
     */
    public static SegmentManager open(
            Path dataDir, String producerId, int shardId, long segmentSize, CasStore cas)
            throws IOException {
        return open(dataDir, producerId, shardId, segmentSize, cas, CorruptionListener.NONE, null);
    }

    /**
     * Variant accepting a {@link CorruptionListener} that fires on any segment's CRC failure
     * (prompt 02.08, T3 fault model). The listener is propagated to every {@link OndeSegment}
     * opened by this manager — current active and any recovered closed segments.
     */
    public static SegmentManager open(
            Path dataDir,
            String producerId,
            int shardId,
            long segmentSize,
            CasStore cas,
            CorruptionListener corruptionListener)
            throws IOException {
        return open(dataDir, producerId, shardId, segmentSize, cas, corruptionListener, null);
    }

    /**
     * Variant accepting a {@link SegmentRotationManager} that drives D43 time-based / soft-size-cap
     * rotation in addition to the file-capacity-driven rotation triggered by {@link
     * SegmentFullException}. Pass {@code null} to use the defaults (00:00 UTC, 128 MiB) —
     * equivalent to the no-arg overload.
     */
    public static SegmentManager open(
            Path dataDir,
            String producerId,
            int shardId,
            long segmentSize,
            CasStore cas,
            CorruptionListener corruptionListener,
            SegmentRotationManager rotationManager)
            throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(producerId, "producerId");
        Objects.requireNonNull(cas, "cas");
        CorruptionListener listener =
                corruptionListener == null ? CorruptionListener.NONE : corruptionListener;
        Files.createDirectories(dataDir);
        // producerId may contain '/' (e.g. T14 lifecycle/{producerId} chains), in which case
        // fileFor produces a path with sub-directories. Ensure they exist before we open the
        // first segment.
        Path firstSegmentParent = fileFor(dataDir, producerId, shardId, 0L).getParent();
        if (firstSegmentParent != null && !firstSegmentParent.equals(dataDir)) {
            Files.createDirectories(firstSegmentParent);
        }

        List<SegmentMetadata> existing = cas.listSegments(producerId, shardId);

        long activeId;
        long activeEventCount;
        long activeCreatedAt;
        OndeSegment activeSegment;
        SegmentManager mgr;
        if (existing.isEmpty()) {
            activeId = 0L;
            activeEventCount = 0L;
            activeCreatedAt = System.currentTimeMillis();
            activeSegment =
                    new OndeSegment(
                            fileFor(dataDir, producerId, shardId, activeId), segmentSize, listener);
            mgr =
                    new SegmentManager(
                            cas,
                            producerId,
                            shardId,
                            segmentSize,
                            dataDir,
                            activeSegment,
                            activeId,
                            activeEventCount,
                            activeCreatedAt,
                            listener,
                            rotationManager,
                            ZERO_ROOT,
                            new SegmentMerkleTree(producerId, shardId, activeId));
            mgr.persistActiveMetadata();
            return mgr;
        }

        // Existing segments — open the closed ones read-only, claim the highest as active.
        // Order matters: the iteration order from CasStore.listSegments is ascending segment id.
        SegmentMetadata last = existing.get(existing.size() - 1);
        activeId = last.getSegmentId();
        activeEventCount = last.getEventCount();
        activeCreatedAt = last.getCreatedAt();
        activeSegment =
                new OndeSegment(
                        fileFor(dataDir, producerId, shardId, activeId), segmentSize, listener);
        // D43 recovery: parent root is the most-recent-closed segment's sealed root from
        // cf_segment_meta. If the previous segment wasn't sealed (legacy data, or producer was
        // killed before its first rotation completed), fall back to ZERO_ROOT — chain verification
        // will surface the discontinuity.
        byte[] recoveredParentRoot = ZERO_ROOT;
        if (existing.size() >= 2) {
            long prevId = existing.get(existing.size() - 2).getSegmentId();
            recoveredParentRoot =
                    cas.getSegmentMetaEntry(producerId, shardId, prevId)
                            .map(e -> e.getSegmentRoot().toByteArray())
                            .filter(b -> b.length == EventHash.LENGTH)
                            .orElse(ZERO_ROOT);
        }
        // D43.4 / F-7: replay the active segment's events into a fresh tree so its in-memory
        // Merkle state is byte-identical to pre-restart. O(N) over the active segment's leaves.
        // Best-effort: if a record fails to decode as an OndeEvent (e.g. legacy test fixtures that
        // use {@link #append(byte[])} with arbitrary bytes), we skip merkle replay for that record.
        // The producer path always feeds encoded OndeEvents via {@link #appendWithLeaf}, so in
        // production every record decodes cleanly.
        SegmentMerkleTree recoveredTree = new SegmentMerkleTree(producerId, shardId, activeId);
        Iterator<byte[]> activeRecords = activeSegment.records();
        while (activeRecords.hasNext()) {
            byte[] raw = activeRecords.next();
            try {
                OndeEvent decoded = OndeEventCodec.decode(raw);
                recoveredTree.appendLeaf(decoded.hash().toByteArray());
            } catch (RuntimeException notAnOndeEvent) {
                // Non-OndeEvent record — abandon merkle replay for this segment to avoid a
                // partially-populated tree. The active segment's tree will be empty until the next
                // rotation, which is consistent with what would have happened pre-D43.
                recoveredTree = new SegmentMerkleTree(producerId, shardId, activeId);
                break;
            }
        }
        mgr =
                new SegmentManager(
                        cas,
                        producerId,
                        shardId,
                        segmentSize,
                        dataDir,
                        activeSegment,
                        activeId,
                        activeEventCount,
                        activeCreatedAt,
                        listener,
                        rotationManager,
                        recoveredParentRoot,
                        recoveredTree);
        for (int i = 0; i < existing.size() - 1; i++) {
            SegmentMetadata md = existing.get(i);
            OndeSegment seg =
                    new OndeSegment(
                            fileFor(dataDir, producerId, shardId, md.getSegmentId()),
                            segmentSize,
                            listener);
            mgr.closedSegments.put(md.getSegmentId(), seg);
        }
        return mgr;
    }

    /**
     * Append {@code eventBytes} to the active segment. If the active segment is full, rotates onto
     * a new one (new {@code segment_id = current + 1}, new file, fresh {@code SegmentHeader}) and
     * retries the append. Returns the per-segment offset of the appended record.
     *
     * @return the byte offset within the (possibly post-rotation) active segment
     */
    public long append(byte[] eventBytes) throws IOException {
        return appendWithLeaf(eventBytes, null);
    }

    /**
     * Append {@code eventBytes} AND, when {@code eventHash} is non-null, register that hash as a
     * Merkle leaf for the active segment. This is the D43-aware producer entrypoint — {@link
     * io.onde.store.producer.ProducerContext} should always pass the event's 32-byte hash (computed
     * during {@link io.onde.protocol.chain.HashComputer#preimage} signing) so the per- segment
     * Merkle tree is fed and can be sealed at rotation time. Passing {@code null} preserves the
     * legacy behaviour of {@link #append(byte[])} for callers that don't yet have a hash (existing
     * tests, recovery fixtures).
     */
    public long appendWithLeaf(byte[] eventBytes, byte[] eventHash) throws IOException {
        ensureOpen();
        // D43 pre-check: time-of-day / soft-byte-cap triggers fire BEFORE the next append so the
        // event lands on the post-rotation segment. SegmentFullException-driven rotation below
        // remains the file-level capacity bound.
        Trigger trigger =
                rotationManager.shouldRotate(active.size(), Instant.ofEpochMilli(activeCreatedAt));
        if (trigger != Trigger.NONE) {
            rotate(trigger);
            // When the caller is chain-linkage-aware (eventHash != null) AND rotation emitted a
            // lifecycle event, the head has advanced; the caller's preimage is stale. Surface that
            // explicitly so the caller can re-read the head and recompute. Legacy callers
            // (eventHash
            // null, NO_OP emitter) keep the transparent rotate-and-append semantic.
            if (eventHash != null && rotationEmitter != SegmentRotationEmitter.NO_OP) {
                throw new SegmentRotationOccurredException(trigger);
            }
        }
        try {
            long offset = active.append(eventBytes);
            activeEventCount++;
            if (eventHash != null && activeTree != null) {
                activeTree.appendLeaf(eventHash);
            }
            return offset;
        } catch (SegmentFullException firstFail) {
            rotate(Trigger.SIZE_BASED);
            // Same chain-linkage rule: if the rotation emitted a lifecycle event, abort and let
            // the caller retry against the new head rather than appending the event with a stale
            // parent_hash.
            if (eventHash != null && rotationEmitter != SegmentRotationEmitter.NO_OP) {
                throw new SegmentRotationOccurredException(Trigger.SIZE_BASED);
            }
            try {
                long offset = active.append(eventBytes);
                activeEventCount++;
                if (eventHash != null && activeTree != null) {
                    activeTree.appendLeaf(eventHash);
                }
                return offset;
            } catch (SegmentFullException secondFail) {
                // Event larger than a whole segment — caller mistake.
                throw new IOException(
                        "Event of "
                                + eventBytes.length
                                + " bytes does not fit in a segment of "
                                + segmentSize
                                + " bytes",
                        secondFail);
            }
        }
    }

    /**
     * Iterate every record across every segment owned by this manager, in chronological
     * (segment-then-offset) order. Safe to call from any thread concurrently with the single writer
     * (see class-level threading section). Each returned iterator is itself stateful and
     * single-threaded — share the SegmentManager across threads, not one iterator instance.
     */
    public Iterator<byte[]> records() {
        ensureOpen();
        List<Iterator<byte[]>> chain = new ArrayList<>(closedSegments.size() + 1);
        for (OndeSegment seg : closedSegments.values()) {
            chain.add(seg.records());
        }
        chain.add(active.records());
        return concat(chain);
    }

    /** fsync the active segment AND persist the latest metadata for it. */
    public void fsync() throws IOException {
        ensureOpen();
        active.fsync();
        persistActiveMetadata();
    }

    /** Currently-active segment — package-visible accessor for tests and the codec. */
    public OndeSegment activeSegment() {
        return active;
    }

    /** Id of the currently-active segment. */
    public long activeSegmentId() {
        return activeSegmentId;
    }

    /** Event count appended to the currently-active segment. */
    public long activeEventCount() {
        return activeEventCount;
    }

    /** Wall-clock millis when the active segment was created (or last rotated onto). */
    public long activeCreatedAtMs() {
        return activeCreatedAt;
    }

    /**
     * Reason the most recent rotation fired, or {@code null} if no rotation has occurred during
     * this {@code SegmentManager}'s lifetime. Used by the lifecycle-event emission path to
     * attribute the rotation cause; callers must observe it from the writer thread (single-writer
     * invariant).
     */
    public Trigger lastRotationTrigger() {
        return lastRotationTrigger;
    }

    /**
     * Install the lifecycle-event emitter that signs and publishes a {@code SegmentRotation} event
     * at every rotation. Must be called once, before the first append, by the producer that owns
     * this {@code SegmentManager}. Single-writer invariant — not thread-safe with concurrent
     * appends.
     */
    public void setRotationEmitter(SegmentRotationEmitter emitter) {
        this.rotationEmitter = emitter == null ? SegmentRotationEmitter.NO_OP : emitter;
    }

    /**
     * D43.2 R3 — sealed Merkle root of the previous segment, or 32 zero bytes for the very first
     * segment in a producer chain. Surfaced for the SegmentRotation lifecycle event payload's
     * {@code parent_segment_root} field. Writer-thread-observed; single-writer invariant applies.
     */
    public byte[] parentSegmentRoot() {
        return parentSegmentRoot.clone();
    }

    /**
     * Number of leaves currently fed into the active segment's Merkle tree. Equals {@link
     * #activeEventCount()} when the producer always uses {@link #appendWithLeaf(byte[], byte[])};
     * may be less if some appends used the legacy hash-less {@link #append(byte[])} entrypoint.
     * {@code 0} when the tree has not yet received any leaves.
     */
    public long activeMerkleLeafCount() {
        return activeTree == null ? 0L : activeTree.leafCount();
    }

    /**
     * Read-only snapshot of the active segment's current Merkle root, or {@code null} when the tree
     * is empty. Useful for in-flight verification and tests; the persisted root is only written on
     * rotation via {@link SegmentMerkleTree#seal(CasStore)}.
     */
    public byte[] activeMerkleRootSnapshot() {
        return activeTree == null ? null : activeTree.currentRoot();
    }

    /** Number of closed (immutable) segments preceding the active one. */
    public int closedSegmentCount() {
        return closedSegments.size();
    }

    /** All segment ids, ascending — closed segments first, then the active one. */
    public List<Long> segmentIds() {
        List<Long> out = new ArrayList<>(closedSegments.size() + 1);
        out.addAll(closedSegments.keySet());
        out.add(activeSegmentId);
        return List.copyOf(out);
    }

    /**
     * Ascending list of closed (immutable) segment ids. Excludes the currently-active segment.
     * Stable ordering: order matches chronological append order because closed segments arrive in
     * increasing-id order during {@link #rotate()}.
     */
    public List<Long> closedSegmentIds() {
        return List.copyOf(closedSegments.keySet());
    }

    /**
     * Filesystem path for the segment with id {@code segmentId}. Exposed so the read cache can pull
     * bytes from closed segments without going through {@link OndeSegment} (which would mmap them
     * again).
     */
    public Path segmentFile(long segmentId) {
        return fileFor(dataDir, producerId, shardId, segmentId);
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        IOException firstFail = null;
        try {
            active.fsync();
            persistActiveMetadata();
        } catch (IOException e) {
            firstFail = e;
        }
        try {
            active.close();
        } catch (IOException e) {
            if (firstFail == null) {
                firstFail = e;
            }
        }
        for (OndeSegment seg : closedSegments.values()) {
            try {
                seg.close();
            } catch (IOException e) {
                if (firstFail == null) {
                    firstFail = e;
                }
            }
        }
        if (firstFail != null) {
            throw firstFail;
        }
    }

    private void rotate(Trigger trigger) throws IOException {
        // Mark the current active segment as closed in metadata.
        active.fsync();
        // D43: seal the per-segment Merkle tree if it has any leaves. This (a) persists the tree's
        // internal nodes to cf_merkle_nodes for later inclusion-proof generation, and (b) sets
        // SegmentMetadata.merkle_root inside cf_segments. A separate (root, leaf_count) snapshot is
        // also written to cf_segment_meta so the producer-restart path can read parent-root in O(1)
        // without re-loading SegmentMetadata.
        byte[] sealedRoot = ZERO_ROOT;
        long sealedLeafCount = 0L;
        if (activeTree != null && activeTree.leafCount() > 0) {
            sealedRoot = activeTree.seal(cas);
            sealedLeafCount = activeTree.leafCount();
            cas.putSegmentMetaEntry(
                    producerId,
                    shardId,
                    activeSegmentId,
                    SegmentMetaEntry.newBuilder()
                            .setSegmentRoot(ByteString.copyFrom(sealedRoot))
                            .setLeafCount(sealedLeafCount)
                            .build());
        }
        SegmentMetadata closedMd =
                SegmentMetadata.newBuilder()
                        .setSegmentId(activeSegmentId)
                        .setByteSize(active.size())
                        .setEventCount(activeEventCount)
                        .setCreatedAt(activeCreatedAt)
                        .setClosedAt(System.currentTimeMillis())
                        .setMerkleRoot(ByteString.copyFrom(sealedRoot))
                        .build();
        cas.putSegmentMetadata(producerId, shardId, activeSegmentId, closedMd);
        closedSegments.put(activeSegmentId, active);

        // Open the next segment — propagate the corruption listener so a future CRC failure
        // on any post-rotation segment also escalates to the node's health state.
        long nextId = activeSegmentId + 1;
        OndeSegment next =
                new OndeSegment(
                        fileFor(dataDir, producerId, shardId, nextId),
                        segmentSize,
                        corruptionListener);
        long now = System.currentTimeMillis();
        this.active = next;
        this.activeSegmentId = nextId;
        this.activeEventCount = 0L;
        this.activeCreatedAt = now;
        this.lastRotationTrigger = trigger;
        // D43.2 R3: parent_segment_root for the NEW segment's lifecycle event is the sealed root
        // of the just-closed segment (or ZERO_ROOT if the closed segment had no leaves).
        byte[] sealedSegmentParentRoot = this.parentSegmentRoot;
        this.parentSegmentRoot = sealedRoot;
        this.activeTree = new SegmentMerkleTree(producerId, shardId, nextId);
        // The "active" record gets closed_at = 0 to signal "still open".
        SegmentMetadata openMd =
                SegmentMetadata.newBuilder()
                        .setSegmentId(nextId)
                        .setByteSize(next.size())
                        .setEventCount(0)
                        .setCreatedAt(now)
                        .setClosedAt(0L)
                        .build();
        cas.putSegmentMetadata(producerId, shardId, nextId, openMd);

        // Q-LE-2: emit the SegmentRotation lifecycle event INLINE — directly to the new segment,
        // bypassing append() to suppress recursive rotation evaluation. Q-LE-3: lifecycle event
        // becomes leaf 0 of the new tree with parent_hash linking back to the prior segment's last
        // event (the emitter reads cas.getHead and CAS-publishes the new chain head).
        // The emitter describes the JUST-SEALED segment (sealedSegmentId, sealedRoot,
        // sealedSegmentParentRoot, sealedLeafCount); the lifecycle event itself lives in segment
        // {@code nextId} as a chain commitment of the seal.
        SegmentRotationEmitter.EmittedRotationEvent emitted =
                rotationEmitter.emit(
                        new SegmentRotationEmitter.RotationContext(
                                activeSegmentIdSnapshotForEmit(nextId),
                                sealedRoot,
                                sealedSegmentParentRoot,
                                sealedLeafCount,
                                trigger));
        if (emitted != null) {
            // Append directly to the new segment (NOT via SegmentManager.append — would re-check
            // rotation). Single-writer invariant: only the rotating thread is here.
            try {
                next.append(emitted.encoded());
            } catch (SegmentFullException impossiblyHuge) {
                // Lifecycle event would not fit in a fresh segment — extremely unlikely (the
                // event is small), but surface as IOException rather than corrupting state.
                throw new IOException(
                        "SegmentRotation lifecycle event ("
                                + emitted.encoded().length
                                + " bytes) does not fit in a fresh segment of "
                                + segmentSize
                                + " bytes",
                        impossiblyHuge);
            }
            this.activeEventCount = 1L;
            if (activeTree != null) {
                activeTree.appendLeaf(emitted.eventHash());
            }
        }
    }

    /** Returns the id of the segment that was just sealed (the prior active segment id). */
    private long activeSegmentIdSnapshotForEmit(long currentNewId) {
        return currentNewId - 1L;
    }

    /** Update the cf_segments record for the currently-active segment. */
    private void persistActiveMetadata() {
        SegmentMetadata md =
                SegmentMetadata.newBuilder()
                        .setSegmentId(activeSegmentId)
                        .setByteSize(active.size())
                        .setEventCount(activeEventCount)
                        .setCreatedAt(activeCreatedAt)
                        .setClosedAt(0L)
                        .build();
        cas.putSegmentMetadata(producerId, shardId, activeSegmentId, md);
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("SegmentManager is closed");
        }
    }

    static Path fileFor(Path dataDir, String producerId, int shardId, long segmentId) {
        return dataDir.resolve(
                producerId + "-" + shardId + "-" + String.format("%016d", segmentId) + ".ondelog");
    }

    private static Iterator<byte[]> concat(List<Iterator<byte[]>> iterators) {
        return new Iterator<byte[]>() {
            private int idx = 0;

            @Override
            public boolean hasNext() {
                while (idx < iterators.size()) {
                    if (iterators.get(idx).hasNext()) {
                        return true;
                    }
                    idx++;
                }
                return false;
            }

            @Override
            public byte[] next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return iterators.get(idx).next();
            }
        };
    }
}
