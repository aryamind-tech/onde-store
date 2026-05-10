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

import io.onde.protocol.lifecycle.ExternalTimeAnchorCodec;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default {@link StoreAnchorEmitter} implementation that builds an {@code ExternalTimeAnchor}
 * lifecycle event via {@link ExternalTimeAnchorCodec#encode} and appends it to the hosted {@link
 * ProducerContext}'s chain via {@link ProducerContext#writeLifecycleEvent} (D50.1 / D50.7, prompt
 * 09.07.1.2). The event lands as an ordinary chain leaf — signed by the producer key, hash-chained
 * to the previous head, segment-rotation-aware — exactly like every other lifecycle event.
 *
 * <p>Single-producer for now: the emitter holds one {@link ProducerContext}. When multi-producer
 * routing lands in a later prompt this widens to a producer-id → context map; the emitter SPI
 * already takes a producer-id parameter so the upgrade is additive.
 *
 * <p>Per D50.3, anchor emission must never block chain writes. This emitter is invoked off the
 * scheduler thread (single-thread-per-store) and is internally synchronised against the producer's
 * single-writer contract. Failures during {@code writeLifecycleEvent} are logged at WARN and
 * swallowed so the next scheduler tick simply tries again — chain integrity (via the per-write
 * single-writer thread) is unaffected.
 */
public final class DefaultStoreAnchorEmitter implements StoreAnchorEmitter {

    private static final Logger LOG = LoggerFactory.getLogger(DefaultStoreAnchorEmitter.class);

    private final ProducerContext producer;

    public DefaultStoreAnchorEmitter(ProducerContext producer) {
        this.producer = Objects.requireNonNull(producer, "producer");
    }

    @Override
    public synchronized void emitAnchor(
            String producerId, byte[] chainHead, byte[] token, String tsaIdentity, long hlc) {
        if (!producer.producerId().equals(producerId)) {
            // Wrong producer for this single-producer store. The scheduler should never route
            // here under the current single-producer wiring; log loudly so a future
            // multi-producer wire-up bug surfaces instead of being silently dropped.
            LOG.warn(
                    "anchor for producer {} routed to emitter bound to {} — dropping",
                    producerId,
                    producer.producerId());
            return;
        }
        Objects.requireNonNull(chainHead, "chainHead");
        Objects.requireNonNull(token, "token");
        Objects.requireNonNull(tsaIdentity, "tsaIdentity");
        try {
            // D50.1 — produce the canonical ExternalTimeAnchor proto bytes. The codec's input
            // contract enforces the 32-byte chain-head length and the non-empty token. The
            // resulting bytes are byte-identical to what every cross-impl verifier (Java, Python,
            // WASM) re-encodes for cross-impl conformance vectors.
            byte[] payload =
                    ExternalTimeAnchorCodec.encode(chainHead, token, tsaIdentity, hlc);
            producer.writeLifecycleEvent(payload, LifecycleSchemaHashes.EXTERNAL_TIME_ANCHOR);
            LOG.debug(
                    "emitted ExternalTimeAnchor on producer {} via TSA {} (payload={}b, token={}b,"
                            + " hlc={})",
                    producerId,
                    tsaIdentity,
                    payload.length,
                    token.length,
                    hlc);
        } catch (IOException e) {
            LOG.warn(
                    "failed to write ExternalTimeAnchor on producer {} via TSA {}: {}",
                    producerId,
                    tsaIdentity,
                    e.getMessage());
        } catch (RuntimeException e) {
            LOG.warn(
                    "unexpected {} writing ExternalTimeAnchor on producer {} via TSA {}: {}",
                    e.getClass().getSimpleName(),
                    producerId,
                    tsaIdentity,
                    e.getMessage());
        }
    }
}
