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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.onde.protocol.lifecycle.proto.IndexEntry;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RocksDbIndexTest {

    private static final byte[] SCHEMA_A = repeated((byte) 0xAA);
    private static final byte[] SCHEMA_B = repeated((byte) 0xBB);

    @Test
    void putAndGetByEventType(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            byte[] hash1 = repeated((byte) 0x01);
            byte[] hash2 = repeated((byte) 0x02);
            byte[] hash3 = repeated((byte) 0x03);
            idx.put(entry(hash1, "payment.processed", 100L, 0L, SCHEMA_A));
            idx.put(entry(hash2, "payment.processed", 200L, 1L, SCHEMA_A));
            idx.put(entry(hash3, "order.placed", 150L, 2L, SCHEMA_B));

            // Range covers both payment events.
            List<byte[]> result = idx.getByEventType("payment.processed", 0L, 1000L);
            assertThat(result).hasSize(2);
            assertThat(result.get(0)).containsExactly(hash1);
            assertThat(result.get(1)).containsExactly(hash2);

            // Different type isolated.
            result = idx.getByEventType("order.placed", 0L, 1000L);
            assertThat(result).hasSize(1);
            assertThat(result.get(0)).containsExactly(hash3);

            // Range excludes one event.
            result = idx.getByEventType("payment.processed", 150L, 250L);
            assertThat(result).hasSize(1);
            assertThat(result.get(0)).containsExactly(hash2);
        }
    }

    @Test
    void getByEventTypeIsExclusiveOfDifferentType(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            byte[] hashA = repeated((byte) 0xA1);
            byte[] hashB = repeated((byte) 0xB2);
            idx.put(entry(hashA, "abc", 100L, 0L, SCHEMA_A));
            idx.put(entry(hashB, "abcd", 100L, 1L, SCHEMA_A));

            // "abc" prefix MUST NOT leak "abcd" entries.
            List<byte[]> result = idx.getByEventType("abc", 0L, 1000L);
            assertThat(result).hasSize(1);
            assertThat(result.get(0)).containsExactly(hashA);

            result = idx.getByEventType("abcd", 0L, 1000L);
            assertThat(result).hasSize(1);
            assertThat(result.get(0)).containsExactly(hashB);
        }
    }

    @Test
    void putAndGetBySeq(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            for (int i = 0; i < 10; i++) {
                idx.put(entry(repeated((byte) i), "type", i, i, SCHEMA_A));
            }
            List<byte[]> result = idx.getBySeq(2L, 5L);
            assertThat(result).hasSize(4);
            for (int i = 0; i < 4; i++) {
                assertThat(result.get(i)).containsExactly(repeated((byte) (i + 2)));
            }
        }
    }

    @Test
    void getBySeqInclusiveBounds(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            idx.put(entry(repeated((byte) 0x10), "t", 0L, 10L, SCHEMA_A));
            idx.put(entry(repeated((byte) 0x11), "t", 0L, 11L, SCHEMA_A));
            idx.put(entry(repeated((byte) 0x12), "t", 0L, 12L, SCHEMA_A));

            // Inclusive both ends.
            assertThat(idx.getBySeq(10L, 12L)).hasSize(3);
            assertThat(idx.getBySeq(11L, 11L)).hasSize(1);
            assertThat(idx.getBySeq(11L, 11L).get(0)).containsExactly(repeated((byte) 0x11));
            assertThat(idx.getBySeq(13L, 99L)).isEmpty();
        }
    }

    @Test
    void putAndGetBySchema(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            byte[] hashA = repeated((byte) 0xA1);
            byte[] hashB = repeated((byte) 0xB2);
            byte[] hashC = repeated((byte) 0xC3);
            idx.put(entry(hashA, "t", 100L, 0L, SCHEMA_A));
            idx.put(entry(hashB, "t", 200L, 1L, SCHEMA_A));
            idx.put(entry(hashC, "t", 150L, 2L, SCHEMA_B));

            List<byte[]> a = idx.getBySchema(SCHEMA_A, 0L, 1000L);
            assertThat(a).hasSize(2);

            List<byte[]> b = idx.getBySchema(SCHEMA_B, 0L, 1000L);
            assertThat(b).hasSize(1);
            assertThat(b.get(0)).containsExactly(hashC);

            List<byte[]> aRanged = idx.getBySchema(SCHEMA_A, 150L, 250L);
            assertThat(aRanged).hasSize(1);
            assertThat(aRanged.get(0)).containsExactly(hashB);
        }
    }

    @Test
    void emptyEventTypeNotIndexedInTypeTimeCf(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            byte[] hash = repeated((byte) 0xFE);
            // event_type is empty — D45.1 says cf_type_time only for typed events.
            idx.put(entry(hash, "", 100L, 0L, SCHEMA_A));

            // Still queryable by sequence.
            assertThat(idx.getBySeq(0L, 99L)).hasSize(1);
            assertThat(idx.getBySchema(SCHEMA_A, 0L, 1000L)).hasSize(1);
            // But not by any non-empty event_type — and getByEventType rejects empty input.
            assertThatThrownBy(() -> idx.getByEventType("", 0L, 1000L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void emptySchemaHashNotIndexedInSchemaCf(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            byte[] hash = repeated((byte) 0xFD);
            idx.put(entry(hash, "t", 100L, 0L, new byte[0]));

            assertThat(idx.getBySeq(0L, 99L)).hasSize(1);
            assertThat(idx.getByEventType("t", 0L, 1000L)).hasSize(1);
            assertThat(idx.getBySchema(SCHEMA_A, 0L, 1000L)).isEmpty();
        }
    }

    @Test
    void durabilityAcrossReopen(@TempDir Path tmp) {
        Path dir = tmp.resolve("idx");
        byte[] hash = repeated((byte) 0xCC);
        try (RocksDbIndex idx = new RocksDbIndex(dir)) {
            idx.put(entry(hash, "type", 100L, 0L, SCHEMA_A));
        }
        try (RocksDbIndex idx = new RocksDbIndex(dir)) {
            assertThat(idx.getByEventType("type", 0L, 1000L)).hasSize(1);
            assertThat(idx.getByEventType("type", 0L, 1000L).get(0)).containsExactly(hash);
        }
    }

    @Test
    void clearAllRemovesEveryEntry(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            idx.put(entry(repeated((byte) 0x01), "t", 100L, 0L, SCHEMA_A));
            idx.put(entry(repeated((byte) 0x02), "t", 200L, 1L, SCHEMA_B));
            assertThat(idx.getByEventType("t", 0L, 1000L)).hasSize(2);

            idx.clearAll();

            assertThat(idx.getByEventType("t", 0L, 1000L)).isEmpty();
            assertThat(idx.getBySeq(0L, 99L)).isEmpty();
            assertThat(idx.getBySchema(SCHEMA_A, 0L, 1000L)).isEmpty();
        }
    }

    @Test
    void rejectsInvertedRanges(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            assertThatThrownBy(() -> idx.getByEventType("t", 100L, 50L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> idx.getBySeq(100L, 50L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> idx.getBySchema(SCHEMA_A, 100L, 50L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void rejectsWrongLengthSchemaHashOnLookup(@TempDir Path tmp) {
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"))) {
            assertThatThrownBy(() -> idx.getBySchema(new byte[16], 0L, 1L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void closedIndexRejectsCalls(@TempDir Path tmp) {
        RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
        idx.close();
        assertThatThrownBy(() -> idx.getBySeq(0L, 1L))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    private static IndexEntry entry(
            byte[] primaryHash, String eventType, long hlc, long producerSeq, byte[] schemaHash) {
        return IndexEntry.newBuilder()
                .setPrimaryEventHash(ByteString.copyFrom(primaryHash))
                .setEventType(eventType)
                .setHlc(hlc)
                .setProducerSeq(producerSeq)
                .setSchemaHash(ByteString.copyFrom(schemaHash))
                .build();
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        Arrays.fill(out, b);
        return out;
    }
}
