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
package io.onde.store.anchor;

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.ExternalTimeAnchorCodec;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.proto.ExternalTimeAnchor;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.Iterator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests for {@link DefaultStoreAnchorEmitter} (D50.7 / 09.07.1.2). Exercises the path from
 * the SPI's {@code emitAnchor} call through to a chain leaf with the right schema_hash and the
 * right ExternalTimeAnchor proto contents — byte-for-byte equal to {@code
 * ExternalTimeAnchorCodec.encode(...)} so cross-impl conformance vectors keep matching.
 */
class DefaultStoreAnchorEmitterTest {

    @Test
    @DisplayName("emitAnchor writes a chain leaf whose payload byte-equals ExternalTimeAnchorCodec.encode")
    void emitAnchorWritesChainLeafByteEqualToCodec(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer = openProducer(tmp, kp)) {
            // Seed the chain with one ordinary event so we have a non-genesis head.
            producer.writeEvent("seed".getBytes());

            DefaultStoreAnchorEmitter emitter = new DefaultStoreAnchorEmitter(producer);
            byte[] head = producer.currentHead().toByteArray();
            byte[] token = new byte[] {0x30, 0x05, 0x01, 0x02, 0x03, 0x04, 0x05}; // mock RFC 3161
            String tsa = "Mock-TSA";
            long hlc = 12_345L;
            emitter.emitAnchor(producer.producerId(), head, token, tsa, hlc);

            // Walk the chain — last event must be the anchor lifecycle event.
            OndeEvent last = lastEvent(producer);
            assertThat(last.schemaHash())
                    .containsExactly(LifecycleSchemaHashes.EXTERNAL_TIME_ANCHOR);

            // Payload must byte-equal ExternalTimeAnchorCodec.encode for the same inputs — this
            // is the cross-impl conformance contract (Java verifier, Python verifier, WASM
            // verifier all re-encode and compare).
            byte[] expectedPayload = ExternalTimeAnchorCodec.encode(head, token, tsa, hlc);
            assertThat(last.payload()).containsExactly(expectedPayload);

            // Decode the proto and assert each field — defence in depth against a future codec
            // refactor that breaks one of the four fields silently.
            ExternalTimeAnchor decoded =
                    ExternalTimeAnchorCodec.tryDecode(last.payload()).orElseThrow();
            assertThat(decoded.getAnchoredChainHash().toByteArray()).containsExactly(head);
            assertThat(decoded.getRfc3161Token().toByteArray()).containsExactly(token);
            assertThat(decoded.getTsaIdentity()).isEqualTo(tsa);
            assertThat(decoded.getAnchoredHlc()).isEqualTo(hlc);

            // Chain head advanced to this anchor event — anchors are real chain leaves.
            assertThat(producer.currentHead()).isEqualTo(last.hash());
        }
    }

    @Test
    @DisplayName("emitAnchor for the wrong producer id is dropped (logged) — no chain mutation")
    void wrongProducerIdIsDropped(@TempDir Path tmp) throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        try (ProducerContext producer = openProducer(tmp, kp)) {
            producer.writeEvent("seed".getBytes());
            var headBefore = producer.currentHead();

            new DefaultStoreAnchorEmitter(producer)
                    .emitAnchor(
                            "some-other-producer",
                            new byte[32],
                            new byte[] {0x30, 0x00},
                            "X",
                            1L);

            assertThat(producer.currentHead()).isEqualTo(headBefore);
        }
    }

    private static ProducerContext openProducer(Path tmp, KeyPair kp) throws IOException {
        ProducerContext p =
                ProducerContext.open(
                        tmp.resolve("data"),
                        "payments",
                        0,
                        ProducerContext.DEFAULT_SEGMENT_SIZE,
                        kp,
                        ProducerContext.DEFAULT_FSYNC_MODE,
                        ProducerContext.DEFAULT_BATCH_SIZE);
        p.enableLifecycleEmission();
        return p;
    }

    private static OndeEvent lastEvent(ProducerContext producer) {
        OndeEvent last = null;
        for (Iterator<OndeEvent> it = producer.events(); it.hasNext(); ) {
            last = it.next();
        }
        if (last == null) {
            throw new IllegalStateException("no events on chain");
        }
        return last;
    }
}
