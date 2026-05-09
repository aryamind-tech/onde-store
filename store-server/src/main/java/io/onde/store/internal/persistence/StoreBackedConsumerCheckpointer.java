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
package io.onde.store.internal.persistence;

import io.onde.protocol.event.EventHash;
import io.onde.sdk.persistence.ChainHead;
import io.onde.sdk.persistence.ConsumerCheckpointer;
import io.onde.store.cas.CasStore;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.Optional;

/**
 * Store-backed implementation of {@link ConsumerCheckpointer} (D47.3, prompt 09.11). Persists
 * checkpoints in a new {@code cf_consumer_state} column family on a {@link CasStore}. Each entry is
 * keyed by {@code consumerId/producerId} and stores a fixed 48-byte payload:
 *
 * <pre>
 *   [0  .. 32)  EventHash (chain hash at the checkpointed position)
 *   [32 .. 40)  uint64 BE — producer-seq at that position
 *   [40 .. 48)  int64 BE  — HLC at that position
 * </pre>
 *
 * <p>Phase 0 reconnaissance confirmed no prior consumer-checkpoint state exists in onde-store, so
 * this is a greenfield CF rather than an adaptation of existing infrastructure.
 */
public final class StoreBackedConsumerCheckpointer implements ConsumerCheckpointer {

    private static final int VALUE_LENGTH = EventHash.LENGTH + 8 + 8;

    private final CasStore cas;

    public StoreBackedConsumerCheckpointer(CasStore cas) {
        this.cas = Objects.requireNonNull(cas, "cas");
    }

    @Override
    public Optional<ChainHead> getCheckpoint(String consumerId, String producerId) {
        Optional<byte[]> raw = cas.getConsumerCheckpoint(consumerId, producerId);
        if (raw.isEmpty()) {
            return Optional.empty();
        }
        return Optional.of(decode(raw.get()));
    }

    @Override
    public void recordCheckpoint(String consumerId, String producerId, ChainHead position) {
        Objects.requireNonNull(position, "position");
        cas.putConsumerCheckpoint(consumerId, producerId, encode(position));
    }

    private static byte[] encode(ChainHead head) {
        ByteBuffer buf = ByteBuffer.allocate(VALUE_LENGTH);
        buf.put(head.hash().toByteArray());
        buf.putLong(head.producerSeq());
        buf.putLong(head.hlc());
        return buf.array();
    }

    private static ChainHead decode(byte[] bytes) {
        if (bytes.length != VALUE_LENGTH) {
            throw new IllegalStateException(
                    "Corrupt consumer checkpoint value: expected "
                            + VALUE_LENGTH
                            + " bytes, got "
                            + bytes.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(bytes);
        byte[] hashBytes = new byte[EventHash.LENGTH];
        buf.get(hashBytes);
        long seq = buf.getLong();
        long hlc = buf.getLong();
        return new ChainHead(new EventHash(hashBytes), seq, hlc);
    }
}
