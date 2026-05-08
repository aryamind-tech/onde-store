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
package io.onde.store.merkle;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.EventHash;
import io.onde.store.cas.CasStore;
import io.onde.store.cas.proto.SegmentMetadata;
import io.onde.store.internal.merkle.SegmentMerkleTree;
import io.onde.verify.MerkleTree;
import java.io.IOException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Tests {@link SegmentMerkleTree} in isolation against a real on-disk {@link CasStore}. The point
 * of every test is to confirm two properties together:
 *
 * <ol>
 *   <li>The producer-side seal/lookup APIs in this class persist a coherent tree.
 *   <li>The persisted tree is verifiable purely through {@link MerkleTree} from {@code onde-verify}
 *       — i.e. the modular split actually works: the verifier uses no Onde Store code, only the
 *       Apache-2.0 library.
 * </ol>
 */
class SegmentMerkleTreeTest {

    private static final String PRODUCER = "test/producer";
    private static final int SHARD = 0;
    private static final long SEGMENT = 7L;

    @TempDir Path tempDir;

    private CasStore cas;

    @BeforeEach
    void setUp() {
        cas = new CasStore(tempDir.resolve("rocks"));
    }

    @AfterEach
    void tearDown() {
        if (cas != null) {
            cas.close();
        }
    }

    @Test
    void appendingLeavesTracksLeafCount() {
        SegmentMerkleTree tree = new SegmentMerkleTree(PRODUCER, SHARD, SEGMENT);
        assertThat(tree.leafCount()).isZero();
        assertThat(tree.currentRoot()).isNull();

        tree.appendLeaf(leaf(0x11));
        tree.appendLeaf(leaf(0x22));
        tree.appendLeaf(leaf(0x33));
        assertThat(tree.leafCount()).isEqualTo(3);
        assertThat(tree.currentRoot()).isNotNull();
        assertThat(tree.currentRoot()).hasSize(MerkleTree.HASH_LENGTH);
    }

    @Test
    void currentRootMatchesPureMerkleTreeOverAllLeaves() {
        SegmentMerkleTree tree = new SegmentMerkleTree(PRODUCER, SHARD, SEGMENT);
        List<byte[]> reference = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            byte[] h = leaf(i + 1);
            tree.appendLeaf(h);
            reference.add(h);
            assertThat(tree.currentRoot())
                    .as("currentRoot at i=%d", i)
                    .isEqualTo(MerkleTree.computeRoot(reference));
        }
    }

    @Test
    void sealEmptyTreeIsRejected() {
        SegmentMerkleTree tree = new SegmentMerkleTree(PRODUCER, SHARD, SEGMENT);
        assertThatThrownBy(() -> tree.seal(cas)).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void sealPersistsRootIntoCfSegments() {
        SegmentMerkleTree tree = appendN(4);
        byte[] root = tree.seal(cas);

        Optional<SegmentMetadata> md = cas.getSegmentMetadata(PRODUCER, SHARD, SEGMENT);
        assertThat(md).isPresent();
        assertThat(md.get().getMerkleRoot().toByteArray()).isEqualTo(root);
        assertThat(md.get().getEventCount()).isEqualTo(4L);

        Optional<byte[]> fetched = SegmentMerkleTree.rootForSegment(cas, PRODUCER, SHARD, SEGMENT);
        assertThat(fetched).isPresent();
        assertThat(fetched.get()).isEqualTo(root);
    }

    @Test
    void rootForSegmentReturnsEmptyWhenSegmentMissing() {
        Optional<byte[]> root = SegmentMerkleTree.rootForSegment(cas, "no/such", 0, 999L);
        assertThat(root).isEmpty();
    }

    @Test
    void rootForSegmentReturnsEmptyWhenMetadataExistsButNotSealed() {
        SegmentMetadata openMd =
                SegmentMetadata.newBuilder().setSegmentId(SEGMENT).setEventCount(0).build();
        cas.putSegmentMetadata(PRODUCER, SHARD, SEGMENT, openMd);

        Optional<byte[]> root = SegmentMerkleTree.rootForSegment(cas, PRODUCER, SHARD, SEGMENT);
        assertThat(root).isEmpty();
    }

    @Test
    void inclusionPathForSingleLeafSegmentIsEmpty() {
        SegmentMerkleTree tree = appendN(1);
        byte[] root = tree.seal(cas);

        List<byte[]> path =
                SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, SEGMENT, 0L);
        assertThat(path).isEmpty();
        assertThat(MerkleTree.verifyInclusion(leaf(1), 0, path, root)).isTrue();
    }

    @Test
    void inclusionPathVerifiesEveryLeafInBalancedSegment() {
        SegmentMerkleTree tree = appendN(8);
        byte[] root = tree.seal(cas);

        for (int i = 0; i < 8; i++) {
            List<byte[]> path =
                    SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, SEGMENT, i);
            assertThat(MerkleTree.verifyInclusion(leaf(i + 1), i, path, root))
                    .as("inclusion at i=%d", i)
                    .isTrue();
        }
    }

    @Test
    void inclusionPathVerifiesEveryLeafInOddSegmentTriggeringDuplicateLast() {
        // 5 events: levels go 5 → 3 → 2 → 1, with duplicate-last at levels 0 and 1.
        SegmentMerkleTree tree = appendN(5);
        byte[] root = tree.seal(cas);

        for (int i = 0; i < 5; i++) {
            List<byte[]> path =
                    SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, SEGMENT, i);
            assertThat(MerkleTree.verifyInclusion(leaf(i + 1), i, path, root))
                    .as("inclusion at i=%d (odd-segment)", i)
                    .isTrue();
        }
    }

    @Test
    void inclusionPathVerifiesAcrossManyLeafCountsEndToEnd() {
        // Cover every leaf count 1..9 — exercises every parity combination through
        // multiple levels of duplicate-last. Each iteration uses a fresh segmentId so
        // the cf_merkle_nodes keyspace per iteration stays disjoint.
        for (int n = 1; n <= 9; n++) {
            long thisSeg = 100L + n;
            SegmentMerkleTree tree = new SegmentMerkleTree(PRODUCER, SHARD, thisSeg);
            for (int i = 0; i < n; i++) {
                tree.appendLeaf(leaf(i + 1));
            }
            byte[] root = tree.seal(cas);
            for (int i = 0; i < n; i++) {
                List<byte[]> path =
                        SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, thisSeg, i);
                assertThat(MerkleTree.verifyInclusion(leaf(i + 1), i, path, root))
                        .as("n=%d idx=%d", n, i)
                        .isTrue();
            }
        }
    }

    @Test
    void persistedNodesSurviveCasReopen() {
        SegmentMerkleTree tree = appendN(6);
        byte[] root = tree.seal(cas);
        cas.flush();
        cas.close();

        cas = new CasStore(tempDir.resolve("rocks"));
        Optional<byte[]> fetched = SegmentMerkleTree.rootForSegment(cas, PRODUCER, SHARD, SEGMENT);
        assertThat(fetched).isPresent();
        assertThat(fetched.get()).isEqualTo(root);

        for (int i = 0; i < 6; i++) {
            List<byte[]> path =
                    SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, SEGMENT, i);
            assertThat(MerkleTree.verifyInclusion(leaf(i + 1), i, path, root)).isTrue();
        }
    }

    @Test
    void inclusionPathForUnsealedSegmentFails() {
        // Open metadata only — no merkle_root yet.
        SegmentMetadata openMd =
                SegmentMetadata.newBuilder().setSegmentId(SEGMENT).setEventCount(3L).build();
        cas.putSegmentMetadata(PRODUCER, SHARD, SEGMENT, openMd);

        assertThatThrownBy(
                        () ->
                                SegmentMerkleTree.inclusionPathForEvent(
                                        cas, PRODUCER, SHARD, SEGMENT, 0L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("merkle_root");
    }

    @Test
    void inclusionPathOutOfRangeFails() {
        appendN(4).seal(cas);
        assertThatThrownBy(
                        () ->
                                SegmentMerkleTree.inclusionPathForEvent(
                                        cas, PRODUCER, SHARD, SEGMENT, 4L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                SegmentMerkleTree.inclusionPathForEvent(
                                        cas, PRODUCER, SHARD, SEGMENT, -1L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void inclusionPathForMissingSegmentFails() {
        assertThatThrownBy(
                        () ->
                                SegmentMerkleTree.inclusionPathForEvent(
                                        cas, PRODUCER, SHARD, 9999L, 0L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("no segment metadata");
    }

    @Test
    void appendLeafRejectsWrongLengthHash() {
        SegmentMerkleTree tree = new SegmentMerkleTree(PRODUCER, SHARD, SEGMENT);
        assertThatThrownBy(() -> tree.appendLeaf(new byte[16]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void multipleSegmentsArePersistedIndependently() {
        // Confirms cf_merkle_nodes keys are properly scoped by (producer, shard, segment).
        // Two different segments under the same producer must not collide.
        SegmentMerkleTree treeA = new SegmentMerkleTree(PRODUCER, SHARD, 1L);
        SegmentMerkleTree treeB = new SegmentMerkleTree(PRODUCER, SHARD, 2L);
        for (int i = 0; i < 4; i++) {
            treeA.appendLeaf(leaf(i + 1));
            treeB.appendLeaf(leaf(i + 50));
        }
        byte[] rootA = treeA.seal(cas);
        byte[] rootB = treeB.seal(cas);
        assertThat(rootA).isNotEqualTo(rootB);

        // Inclusion in A under index 2 must reconstruct rootA, not rootB.
        List<byte[]> pathA = SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, 1L, 2L);
        assertThat(MerkleTree.verifyInclusion(leaf(3), 2, pathA, rootA)).isTrue();
        assertThat(MerkleTree.verifyInclusion(leaf(3), 2, pathA, rootB)).isFalse();

        // Inclusion in B under index 2 reconstructs rootB.
        List<byte[]> pathB = SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, 2L, 2L);
        assertThat(MerkleTree.verifyInclusion(leaf(52), 2, pathB, rootB)).isTrue();
    }

    @Test
    void persistedRootMatchesOndeVerifyComputeRoot() {
        // Sanity: SegmentMerkleTree must produce byte-identical roots to the standalone
        // verifier's computeRoot. If these ever drift, the producer/verifier split is
        // broken and proofs become unverifiable.
        List<byte[]> leaves = new ArrayList<>();
        for (int i = 0; i < 11; i++) {
            leaves.add(leaf(i + 1));
        }
        SegmentMerkleTree tree = new SegmentMerkleTree(PRODUCER, SHARD, SEGMENT);
        for (byte[] h : leaves) {
            tree.appendLeaf(h);
        }
        byte[] persistedRoot = tree.seal(cas);
        byte[] expectedRoot = MerkleTree.computeRoot(leaves);
        assertThat(persistedRoot).isEqualTo(expectedRoot);
    }

    @Test
    void invariantIMerkle1ASingleByteFlipChangesEveryAffectedPath()
            throws IOException, NoSuchAlgorithmException {
        // I-MERKLE-1 (T18.5.8): tampering with any byte of any event must change the leaf
        // hash and therefore the root. Verify that a tampered leaf at index 3 fails to
        // verify under the genuine root via the unmodified path.
        SegmentMerkleTree tree = appendN(8);
        byte[] root = tree.seal(cas);

        byte[] originalLeaf = leaf(4); // the leaf that goes at index 3 (i+1 == 4)
        byte[] tampered = originalLeaf.clone();
        tampered[0] ^= 0x01;

        List<byte[]> path =
                SegmentMerkleTree.inclusionPathForEvent(cas, PRODUCER, SHARD, SEGMENT, 3L);

        assertThat(MerkleTree.verifyInclusion(originalLeaf, 3, path, root)).isTrue();
        assertThat(MerkleTree.verifyInclusion(tampered, 3, path, root)).isFalse();

        // Sanity-check: SHA-256 of the tampered bytes really differs.
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        assertThat(md.digest(originalLeaf)).isNotEqualTo(md.digest(tampered));
    }

    // ----- helpers -----

    /** Build a 32-byte leaf where every byte equals {@code seed}. */
    private static byte[] leaf(int seed) {
        byte[] out = new byte[EventHash.LENGTH];
        Arrays.fill(out, (byte) seed);
        return out;
    }

    /**
     * Append {@code n} deterministic leaves to a fresh tree (does not seal). Returns the tree so
     * callers can decide whether to seal, snapshot, or check {@link
     * SegmentMerkleTree#currentRoot()}.
     */
    private SegmentMerkleTree appendN(int n) {
        SegmentMerkleTree tree = new SegmentMerkleTree(PRODUCER, SHARD, SEGMENT);
        for (int i = 0; i < n; i++) {
            tree.appendLeaf(leaf(i + 1));
        }
        return tree;
    }
}
