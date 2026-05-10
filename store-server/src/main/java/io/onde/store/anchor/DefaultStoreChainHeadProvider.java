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

import io.onde.protocol.event.EventHash;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.producer.ProducerContext;
import java.util.List;
import java.util.Objects;

/**
 * Default {@link StoreChainHeadProvider} implementation backed by a single hosted {@link
 * ProducerContext} (D50.7, prompt 09.07.1.2). The Store currently hosts one producer per node
 * (single-shard, single-producer); when multi-producer routing lands in a later prompt this
 * provider grows into a wrapper around a producer-id → context map. The SPI contract already takes
 * a list of producer ids per tick, so the upgrade is additive.
 *
 * <p>The {@link HybridLogicalClock} is sampled per tick — anchors should reflect the wall-clock at
 * tick time, not at provider construction time.
 */
public final class DefaultStoreChainHeadProvider implements StoreChainHeadProvider {

    private final ProducerContext producer;
    private final HybridLogicalClock clock;

    public DefaultStoreChainHeadProvider(ProducerContext producer, HybridLogicalClock clock) {
        this.producer = Objects.requireNonNull(producer, "producer");
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public List<String> producerIds() {
        return List.of(producer.producerId());
    }

    @Override
    public byte[] currentHeadHash(String producerId) {
        if (!producer.producerId().equals(producerId)) {
            return null;
        }
        EventHash head = producer.currentHead();
        if (head == null || head.equals(EventHash.GENESIS)) {
            // No events on this chain yet — anchoring an empty chain is meaningless; the
            // scheduler treats null as "skip this producer this tick".
            return null;
        }
        return head.toByteArray();
    }

    @Override
    public long currentHlc(String producerId) {
        if (!producer.producerId().equals(producerId)) {
            return 0L;
        }
        return clock.now();
    }
}
