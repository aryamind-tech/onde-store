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
package io.onde.store.query;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.store.internal.index.IndexManager;
import io.onde.store.internal.index.RocksDbIndex;
import java.nio.file.Path;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class QueryBuilderTest {

    private static final byte[] SCHEMA_A = repeated((byte) 0xAA);
    private static final byte[] SCHEMA_B = repeated((byte) 0xBB);

    @Test
    void byEventTypeAndTime(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            mgr.recordPrimaryAppend(repeated((byte) 0x01), "payment.processed", 100L, SCHEMA_A);
            mgr.recordPrimaryAppend(repeated((byte) 0x02), "payment.processed", 200L, SCHEMA_A);
            mgr.recordPrimaryAppend(repeated((byte) 0x03), "order.placed", 150L, SCHEMA_B);

            QueryResult r =
                    new QueryBuilder(idx)
                            .eventType("payment.processed")
                            .fromHlc(0L)
                            .toHlc(1000L)
                            .execute();

            assertThat(r.size()).isEqualTo(2);
            assertThat(r.filter()).isEqualTo(QueryResult.QueryFilter.BY_EVENT_TYPE_AND_TIME);
            assertThat(r.eventHashes().get(0)).containsExactly(repeated((byte) 0x01));
            assertThat(r.eventHashes().get(1)).containsExactly(repeated((byte) 0x02));
        }
    }

    @Test
    void bySequenceRange(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            for (int i = 0; i < 10; i++) {
                mgr.recordPrimaryAppend(repeated((byte) i), "t", i, SCHEMA_A);
            }

            QueryResult r = new QueryBuilder(idx).fromSeq(2L).toSeq(5L).execute();

            assertThat(r.size()).isEqualTo(4);
            assertThat(r.filter()).isEqualTo(QueryResult.QueryFilter.BY_SEQUENCE_RANGE);
        }
    }

    @Test
    void bySchemaAndTime(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            mgr.recordPrimaryAppend(repeated((byte) 0x10), "t", 100L, SCHEMA_A);
            mgr.recordPrimaryAppend(repeated((byte) 0x11), "t", 200L, SCHEMA_A);
            mgr.recordPrimaryAppend(repeated((byte) 0x12), "t", 150L, SCHEMA_B);

            QueryResult r =
                    new QueryBuilder(idx).schemaHash(SCHEMA_A).fromHlc(0L).toHlc(1000L).execute();

            assertThat(r.size()).isEqualTo(2);
            assertThat(r.filter()).isEqualTo(QueryResult.QueryFilter.BY_SCHEMA_AND_TIME);
        }
    }

    @Test
    void emptyResultOnNoMatch(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            mgr.recordPrimaryAppend(repeated((byte) 0x01), "t", 100L, SCHEMA_A);

            QueryResult r =
                    new QueryBuilder(idx)
                            .eventType("non-existent")
                            .fromHlc(0L)
                            .toHlc(1000L)
                            .execute();

            assertThat(r.isEmpty()).isTrue();
        }
    }

    @Test
    void rejectsConflictingFilters(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            QueryBuilder builder =
                    new QueryBuilder(idx).eventType("payment.processed").schemaHash(SCHEMA_A);
            assertThatThrownBy(builder::execute)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("conflicting filters");
        }
    }

    @Test
    void rejectsConflictingTypeAndSeq(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            QueryBuilder builder = new QueryBuilder(idx).eventType("payment.processed").fromSeq(0L);
            assertThatThrownBy(builder::execute)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("conflicting filters");
        }
    }

    @Test
    void rejectsNoFilter(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            assertThatThrownBy(() -> new QueryBuilder(idx).execute())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("at least one filter");
        }
    }

    @Test
    void rejectsInvertedHlcRange(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            QueryBuilder b = new QueryBuilder(idx).eventType("t").fromHlc(200L).toHlc(100L);
            assertThatThrownBy(b::execute)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("fromHlc > toHlc");
        }
    }

    @Test
    void rejectsEmptyEventType(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            assertThatThrownBy(() -> new QueryBuilder(idx).eventType(""))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsWrongLengthSchemaHash(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            assertThatThrownBy(() -> new QueryBuilder(idx).schemaHash(new byte[16]))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsNegativeSeq(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            assertThatThrownBy(() -> new QueryBuilder(idx).fromSeq(-1L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void singleUseAfterExecute(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            QueryBuilder b = new QueryBuilder(idx).fromSeq(0L).toSeq(0L);
            b.execute();
            assertThatThrownBy(b::execute)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("single-use");
        }
    }

    /**
     * Acceptance criterion test corpus: 1000-event chain queryable by all three primitives, results
     * match expected hashes byte-identical.
     */
    @Test
    void thousandEventCorpusByAllThreePrimitives(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            // Generate 1000 events with two alternating types and two alternating schemas.
            byte[][] hashes = new byte[1000][];
            for (int i = 0; i < 1000; i++) {
                hashes[i] = new byte[32];
                hashes[i][0] = (byte) (i >> 8);
                hashes[i][1] = (byte) i;
                String type = (i % 2 == 0) ? "even" : "odd";
                byte[] schema = (i % 4 < 2) ? SCHEMA_A : SCHEMA_B;
                mgr.recordPrimaryAppend(hashes[i], type, /* hlc= */ i, schema);
            }

            // (a) by event type "even" → exactly 500 hashes (even indices 0, 2, 4, ...).
            QueryResult byType =
                    new QueryBuilder(idx).eventType("even").fromHlc(0L).toHlc(2000L).execute();
            assertThat(byType.size()).isEqualTo(500);

            // (b) by sequence 100..199 → exactly 100 hashes.
            QueryResult bySeq = new QueryBuilder(idx).fromSeq(100L).toSeq(199L).execute();
            assertThat(bySeq.size()).isEqualTo(100);

            // (c) by schema A in [0, 999] → exactly 500 hashes (i%4 < 2).
            QueryResult bySchema =
                    new QueryBuilder(idx).schemaHash(SCHEMA_A).fromHlc(0L).toHlc(2000L).execute();
            assertThat(bySchema.size()).isEqualTo(500);

            // Spot-check: bySeq[0] must be hashes[100] byte-identical.
            assertThat(bySeq.eventHashes().get(0)).containsExactly(hashes[100]);
            assertThat(bySeq.eventHashes().get(99)).containsExactly(hashes[199]);
        }
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
