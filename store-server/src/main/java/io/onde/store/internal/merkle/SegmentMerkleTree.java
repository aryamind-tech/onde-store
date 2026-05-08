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
package io.onde.store.internal.merkle;

import io.onde.protocol.event.EventHash;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.SegmentMetadata;
import io.onde.verify.MerkleTree;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Producer-side Merkle tree for a single segment. Wraps the pure-math primitives in {@link
 * MerkleTree} (Onde Verify, Apache 2.0) with the I/O concerns that only Onde Store has — reading
 * event hashes from a closed segment, persisting the full internal node set into RocksDB's {@code
 * cf_merkle_nodes} column family, and stamping the final root into {@code cf_segments} at seal time
 * (T18.5).
 *
 * <h2>Modular split</h2>
 *
 * <p>The verification side of Merkle (recomputing a root from a leaf + sibling path) lives in
 * {@code io.onde.verify.MerkleTree} so it works without any server. This class is the
 * generation-and-storage side: it depends on {@code onde-verify} for the math but is itself BUSL
 * because it reaches into segment files and RocksDB. Verifiers never need this class — they get by
 * with the leaf hash, the path, the expected root, and the producer signature, all of which travel
 * inside the {@code .owp} file.
 *
 * <h2>Lifecycle</h2>
 *
 * <ol>
 *   <li>Construct an instance with the segment's identity. {@link #appendLeaf(byte[])} as each
 *       event's chain hash becomes available.
 *   <li>{@link #currentRoot()} produces a snapshot of the root if a proof is needed mid-segment. It
 *       re-runs the full O(N) Merkle build — fine for the cold paths it's used on, not intended for
 *       the hot write path.
 *   <li>{@link #seal(CasStore)} at segment-close time. This writes the full internal node set to
 *       {@code cf_merkle_nodes} and stamps the root into {@code cf_segments.merkle_root}. After
 *       seal, callers use the static {@link #rootForSegment} and {@link #inclusionPathForEvent}
 *       lookups against the persisted state.
 * </ol>
 *
 * <h2>Threading</h2>
 *
 * <p>Single-writer per instance — the rolling state is not synchronised. The expected caller is the
 * same single writer that owns {@code SegmentManager.append}.
 */
public final class SegmentMerkleTree {

    /** Width of the {@code level} component in cf_merkle_nodes keys (zero-padded). */
    private static final int MAX_TREE_DEPTH = 9999;

    private final String producerId;
    private final int shardId;
    private final long segmentId;
    private final List<byte[]> leaves;

    /** Open a fresh rolling tree for an empty segment. */
    public SegmentMerkleTree(String producerId, int shardId, long segmentId) {
        Objects.requireNonNull(producerId, "producerId");
        if (shardId < 0) {
            throw new IllegalArgumentException("shardId must be non-negative");
        }
        if (segmentId < 0) {
            throw new IllegalArgumentException("segmentId must be non-negative");
        }
        this.producerId = producerId;
        this.shardId = shardId;
        this.segmentId = segmentId;
        this.leaves = new ArrayList<>();
    }

    /** Append one event's 32-byte chain hash to the rolling tree. */
    public void appendLeaf(byte[] eventHash) {
        Objects.requireNonNull(eventHash, "eventHash");
        if (eventHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException(
                    "eventHash must be " + EventHash.LENGTH + " bytes, got " + eventHash.length);
        }
        leaves.add(eventHash.clone());
    }

    /** Number of leaves accumulated so far. */
    public int leafCount() {
        return leaves.size();
    }

    /**
     * Snapshot of the current Merkle root, computed from the leaves accumulated so far via {@link
     * MerkleTree#computeRoot}. Returns {@code null} when no leaves have been appended yet (empty
     * tree has no root). Each call is O(N) — intended for cold paths.
     */
    public byte[] currentRoot() {
        if (leaves.isEmpty()) {
            return null;
        }
        return MerkleTree.computeRoot(leaves);
    }

    /**
     * Seal this tree against {@code cas}. Computes the final root, persists every internal node
     * (and the leaves) to {@code cf_merkle_nodes}, and stamps the root into {@code
     * cf_segments.merkle_root}. Returns the 32-byte root.
     *
     * <p>The seal is idempotent at the data layer — re-sealing produces the same bytes against the
     * same leaves — but callers should not rely on overwrite semantics. Once the segment is closed
     * and sealed, its leaves are immutable.
     */
    public byte[] seal(CasStore cas) {
        Objects.requireNonNull(cas, "cas");
        if (leaves.isEmpty()) {
            throw new IllegalStateException(
                    "cannot seal empty segment " + producerId + "/" + shardId + "/" + segmentId);
        }

        List<List<byte[]>> levels = buildAllLevels(leaves);
        for (int level = 0; level < levels.size(); level++) {
            List<byte[]> nodes = levels.get(level);
            for (int idx = 0; idx < nodes.size(); idx++) {
                cas.putMerkleNode(
                        CasStore.merkleNodeKey(producerId, shardId, segmentId, level, idx),
                        nodes.get(idx));
            }
        }

        byte[] root = levels.get(levels.size() - 1).get(0);
        Optional<SegmentMetadata> existing = cas.getSegmentMetadata(producerId, shardId, segmentId);
        SegmentMetadata.Builder builder =
                existing.map(SegmentMetadata::toBuilder).orElseGet(SegmentMetadata::newBuilder);
        SegmentMetadata sealed =
                builder.setSegmentId(segmentId)
                        .setEventCount(leaves.size())
                        .setMerkleRoot(com.google.protobuf.ByteString.copyFrom(root))
                        .build();
        cas.putSegmentMetadata(producerId, shardId, segmentId, sealed);
        return root;
    }

    // ----- static lookups against sealed segments -----

    /**
     * Fetch the Merkle root persisted at seal time. Returns empty when the segment is not yet
     * sealed (its {@code merkle_root} field is empty) or when no metadata exists for it.
     */
    public static Optional<byte[]> rootForSegment(
            CasStore cas, String producerId, int shardId, long segmentId) {
        Objects.requireNonNull(cas, "cas");
        Optional<SegmentMetadata> md = cas.getSegmentMetadata(producerId, shardId, segmentId);
        if (md.isEmpty()) {
            return Optional.empty();
        }
        com.google.protobuf.ByteString root = md.get().getMerkleRoot();
        if (root.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(root.toByteArray());
    }

    /**
     * Compute the inclusion path for the leaf at {@code leafIndex} in the sealed segment. The
     * returned list is the sibling-only form consumed by {@link MerkleTree#verifyInclusion}: the
     * verifier pairs each sibling with the running hash on the side derived from {@code leafIndex}
     * parity at each level.
     *
     * <p>An empty list is returned for a single-leaf segment — the leaf is itself the root and
     * needs no siblings to prove inclusion.
     *
     * @throws IllegalStateException if the segment has no metadata, no merkle_root, or expected
     *     intermediate nodes are missing from {@code cf_merkle_nodes}.
     * @throws IllegalArgumentException if {@code leafIndex} is out of range.
     */
    public static List<byte[]> inclusionPathForEvent(
            CasStore cas, String producerId, int shardId, long segmentId, long leafIndex) {
        Objects.requireNonNull(cas, "cas");
        if (leafIndex < 0) {
            throw new IllegalArgumentException("leafIndex must be non-negative, got " + leafIndex);
        }

        SegmentMetadata md =
                cas.getSegmentMetadata(producerId, shardId, segmentId)
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "no segment metadata for "
                                                        + producerId
                                                        + "/"
                                                        + shardId
                                                        + "/"
                                                        + segmentId));
        long leafCount = md.getEventCount();
        if (leafCount <= 0) {
            throw new IllegalStateException(
                    "segment " + producerId + "/" + shardId + "/" + segmentId + " has no leaves");
        }
        if (leafIndex >= leafCount) {
            throw new IllegalArgumentException(
                    "leafIndex " + leafIndex + " >= leafCount " + leafCount);
        }
        if (md.getMerkleRoot().isEmpty()) {
            throw new IllegalStateException(
                    "segment "
                            + producerId
                            + "/"
                            + shardId
                            + "/"
                            + segmentId
                            + " has no merkle_root (not sealed?)");
        }

        List<byte[]> path = new ArrayList<>();
        long currentIndex = leafIndex;
        long levelSize = leafCount;
        int level = 0;
        while (levelSize > 1) {
            long siblingIndex;
            if ((currentIndex & 1L) == 1L) {
                siblingIndex = currentIndex - 1L;
            } else if (currentIndex + 1L < levelSize) {
                siblingIndex = currentIndex + 1L;
            } else {
                // Odd level, even index at the tail: duplicate-last rule (OWP §5.2).
                siblingIndex = currentIndex;
            }
            final int currentLevel = level;
            final long currentSibling = siblingIndex;
            byte[] sibling =
                    cas.getMerkleNode(
                                    CasStore.merkleNodeKey(
                                            producerId,
                                            shardId,
                                            segmentId,
                                            currentLevel,
                                            currentSibling))
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "missing merkle node at level "
                                                            + currentLevel
                                                            + " sibling idx "
                                                            + currentSibling
                                                            + " for segment "
                                                            + producerId
                                                            + "/"
                                                            + shardId
                                                            + "/"
                                                            + segmentId));
            path.add(sibling);

            currentIndex >>>= 1;
            levelSize = (levelSize + 1L) / 2L;
            level++;
            if (level > MAX_TREE_DEPTH) {
                throw new IllegalStateException("merkle depth exceeded " + MAX_TREE_DEPTH);
            }
        }
        return path;
    }

    // ----- internals -----

    /**
     * Build every level of the tree and return them ordered leaves → root. Mirrors the canonical
     * construction in OWP_SPECIFICATION §5.2 / {@link MerkleTree#computeRoot} byte-for- byte; the
     * duplication ensures producer and verifier always agree on the persisted node set.
     */
    private static List<List<byte[]>> buildAllLevels(List<byte[]> leafHashes) {
        List<List<byte[]>> levels = new ArrayList<>();
        List<byte[]> level = new ArrayList<>(leafHashes.size());
        for (byte[] leaf : leafHashes) {
            level.add(leaf.clone());
        }
        levels.add(level);

        java.security.MessageDigest digest;
        try {
            digest = java.security.MessageDigest.getInstance("SHA-256");
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 must be available", e);
        }
        while (level.size() > 1) {
            List<byte[]> next = new ArrayList<>((level.size() + 1) / 2);
            for (int i = 0; i < level.size(); i += 2) {
                byte[] left = level.get(i);
                byte[] right = (i + 1 < level.size()) ? level.get(i + 1) : level.get(i);
                digest.reset();
                digest.update(left);
                digest.update(right);
                next.add(digest.digest());
            }
            levels.add(next);
            level = next;
        }
        return levels;
    }
}
