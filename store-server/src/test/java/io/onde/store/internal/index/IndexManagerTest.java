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

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.proto.IndexEntry;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IndexManagerTest {

    private static final byte[] SCHEMA = repeated((byte) 0x55);

    @Test
    void recordPrimaryAppendAssignsMonotonicSequence(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, /* initialSeq= */ 0L, false)) {
            IndexEntry e1 = mgr.recordPrimaryAppend(repeated((byte) 0x01), "t", 100L, SCHEMA);
            IndexEntry e2 = mgr.recordPrimaryAppend(repeated((byte) 0x02), "t", 200L, SCHEMA);
            IndexEntry e3 = mgr.recordPrimaryAppend(repeated((byte) 0x03), "t", 300L, SCHEMA);

            assertThat(e1.getProducerSeq()).isZero();
            assertThat(e2.getProducerSeq()).isEqualTo(1L);
            assertThat(e3.getProducerSeq()).isEqualTo(2L);
            assertThat(mgr.currentSeq()).isEqualTo(3L);
        }
    }

    @Test
    void recordPrimaryAppendWritesThroughToAllThreeColumnFamilies(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            byte[] hash = repeated((byte) 0xAB);
            mgr.recordPrimaryAppend(hash, "payment.processed", 100L, SCHEMA);

            // All three CFs should yield the hash.
            assertThat(idx.getByEventType("payment.processed", 0L, 1000L)).hasSize(1);
            assertThat(idx.getBySeq(0L, 0L)).hasSize(1);
            assertThat(idx.getBySchema(SCHEMA, 0L, 1000L)).hasSize(1);
        }
    }

    @Test
    void initialSeqStartsCounting(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, /* initialSeq= */ 100L, false)) {
            IndexEntry e = mgr.recordPrimaryAppend(repeated((byte) 0x10), "t", 1L, SCHEMA);
            assertThat(e.getProducerSeq()).isEqualTo(100L);
            assertThat(mgr.currentSeq()).isEqualTo(101L);
        }
    }

    /**
     * D45.5 — rebuild the RocksDB index from chain replay. clearAll first, then re-insert with
     * monotonically reassigned sequences. Sub-corpus per primary event is byte-identical to the
     * original ingestion (event_type is empty per inferEventType comment, but cf_seq + cf_schema
     * entries are present).
     */
    @Test
    void rebuildFromChainRepopulatesIndex(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            // Pollute the index with stale entries.
            mgr.recordPrimaryAppend(repeated((byte) 0xFF), "stale", 999L, SCHEMA);
            assertThat(idx.getBySeq(0L, 0L)).hasSize(1);

            // Synthesize a 5-event chain.
            List<OndeEvent> chain = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                chain.add(syntheticEvent(repeated((byte) (0x10 + i)), i, SCHEMA));
            }

            mgr.rebuildFromChain(chain.iterator());

            // Stale entry purged; new entries present with sequences 0..4.
            assertThat(idx.getBySeq(0L, 4L)).hasSize(5);
            // Schema-keyed lookup now matches all 5 events.
            assertThat(idx.getBySchema(SCHEMA, 0L, 1000L)).hasSize(5);
            // Sequence counter advanced past the rebuild.
            assertThat(mgr.currentSeq()).isEqualTo(5L);
        }
    }

    @Test
    void rebuildFromEmptyChainResetsCounter(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, /* initialSeq= */ 99L, false)) {
            mgr.recordPrimaryAppend(repeated((byte) 0x10), "t", 1L, SCHEMA);
            mgr.rebuildFromChain(java.util.Collections.<OndeEvent>emptyIterator());
            assertThat(idx.getBySeq(0L, 999L)).isEmpty();
            assertThat(mgr.currentSeq()).isZero();
        }
    }

    @Test
    void closeDoesNotCloseSharedIndex(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            IndexManager mgr = new IndexManager(idx, 0L, /* ownsIndex= */ false);
            mgr.recordPrimaryAppend(repeated((byte) 0xAA), "t", 1L, SCHEMA);
            mgr.close();
            // Index is still usable because the manager doesn't own it.
            assertThat(idx.getBySeq(0L, 0L)).hasSize(1);
        }
    }

    private static OndeEvent syntheticEvent(byte[] hash, long hlc, byte[] schemaHash) {
        return new OndeEvent(
                new EventHash(hash),
                EventHash.GENESIS,
                hlc,
                schemaHash,
                new byte[32],
                "payload".getBytes(),
                new byte[64],
                List.of());
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
