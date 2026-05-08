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
package io.onde.store.read;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.OndeEvent;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.onde.store.internal.read.SegmentReader;
class SegmentReaderTest {

    private static final String PRODUCER = "payments";
    private static final int SHARD = 0;

    /** Small enough that a few hundred events trigger a rotation. */
    private static final long SEGMENT_SIZE = 16 * 1024L;

    @Test
    void roundTripsEventsAcrossASegmentBoundary(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        Path data = tmp.resolve("data");
        try (ProducerContext producer =
                ProducerContext.open(data, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            // Write enough events that a rotation closes segment 0 and opens segment 1.
            int n = 200;
            for (int i = 0; i < n; i++) {
                producer.writeEvent(("event-" + i).getBytes());
            }
            producer.flush();

            assertThat(producer.segments().closedSegmentIds()).isNotEmpty();
            long firstClosedId = producer.segments().closedSegmentIds().get(0);
            byte[] segmentBytes =
                    Files.readAllBytes(producer.segments().segmentFile(firstClosedId));

            // Decoded events form a contiguous prefix of the chain — chain order preserved.
            List<OndeEvent> decoded = SegmentReader.readAll(segmentBytes);
            assertThat(decoded).isNotEmpty();
            for (int i = 0; i < decoded.size() - 1; i++) {
                assertThat(decoded.get(i + 1).parentHash())
                        .as("event %d parent must equal event %d hash", i + 1, i)
                        .isEqualTo(decoded.get(i).hash());
            }
            // First event's payload corresponds to the first event written.
            assertThat(new String(decoded.get(0).payload())).isEqualTo("event-0");
        }
    }

    @Test
    void merkleRootIsDeterministicAndStable(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        Path data = tmp.resolve("data");
        try (ProducerContext producer =
                ProducerContext.open(data, PRODUCER, SHARD, SEGMENT_SIZE, kp)) {
            for (int i = 0; i < 100; i++) {
                producer.writeEvent(("payload-" + i).getBytes());
            }
            producer.flush();
            assertThat(producer.segments().closedSegmentIds()).isNotEmpty();
            long id = producer.segments().closedSegmentIds().get(0);
            byte[] bytes = Files.readAllBytes(producer.segments().segmentFile(id));

            byte[] first = SegmentReader.merkleRoot(bytes);
            byte[] again = SegmentReader.merkleRoot(bytes);
            assertThat(first).hasSize(32).isEqualTo(again);

            // Flipping a single byte in the segment changes the root (or fails CRC mid-walk).
            byte[] tampered = bytes.clone();
            tampered[tampered.length / 2] ^= (byte) 0xFF;
            try {
                byte[] tamperedRoot = SegmentReader.merkleRoot(tampered);
                assertThat(tamperedRoot).isNotEqualTo(first);
            } catch (RuntimeException expected) {
                // CRC mismatch surfaced — the root function caught the change loudly. OK.
            }
        }
    }

    @Test
    void emptySegmentReturnsZeroRoot() {
        byte[] headerOnly = new byte[64];
        // Magic bytes "ONDE" so the prefix passes basic header checks.
        headerOnly[0] = 'O';
        headerOnly[1] = 'N';
        headerOnly[2] = 'D';
        headerOnly[3] = 'E';
        assertThat(SegmentReader.merkleRoot(headerOnly)).hasSize(32).containsOnly(0);
        assertThat(SegmentReader.eventCount(headerOnly)).isZero();
        assertThat(SegmentReader.events(headerOnly).hasNext()).isFalse();
    }

    @Test
    void rejectsBytesShorterThanHeader() {
        assertThatThrownBy(() -> SegmentReader.events(new byte[32]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shorter than header");
    }
}
