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
package io.onde.store.codec;

import com.google.protobuf.ByteString;
import io.onde.proto.OndeEventProto;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import java.util.ArrayList;
import java.util.List;

/**
 * Wire-form codec for {@link OndeEvent}.
 *
 * <p>Public-API utility extracted from the now-internal gRPC service implementation
 * ({@code OndeNodeServiceImpl}) so that public types in {@code io.onde.store.replication}
 * (notably {@link io.onde.store.replication.ReplicationStreamClient}) can encode events for
 * the wire without depending on internal classes.
 *
 * <p>Resolution per PO.03 (D6 public-vs-internal classification).
 */
public final class OndeEventProtoCodec {

    private OndeEventProtoCodec() {}

    /** Convert an in-memory {@link OndeEvent} to its wire form. */
    public static OndeEventProto toProto(OndeEvent e) {
        OndeEventProto.Builder b =
                OndeEventProto.newBuilder()
                        .setHash(ByteString.copyFrom(e.hash().toByteArray()))
                        .setParentHash(ByteString.copyFrom(e.parentHash().toByteArray()))
                        .setHlc(e.hlc())
                        .setSchemaHash(ByteString.copyFrom(e.schemaHash()))
                        .setProducerKeyFingerprint(ByteString.copyFrom(e.producerKeyFingerprint()))
                        .setPayload(ByteString.copyFrom(e.payload()))
                        .setSignature(ByteString.copyFrom(e.producerSignature()));
        for (EventHash ia : e.intendedAfter()) {
            b.addIntendedAfter(ByteString.copyFrom(ia.toByteArray()));
        }
        return b.build();
    }

    /** Inverse of {@link #toProto(OndeEvent)} — used by the backup's replicate handler. */
    public static OndeEvent fromProto(OndeEventProto p) {
        List<EventHash> intendedAfter = new ArrayList<>(p.getIntendedAfterCount());
        for (int i = 0; i < p.getIntendedAfterCount(); i++) {
            intendedAfter.add(new EventHash(p.getIntendedAfter(i).toByteArray()));
        }
        return new OndeEvent(
                new EventHash(p.getHash().toByteArray()),
                new EventHash(p.getParentHash().toByteArray()),
                p.getHlc(),
                p.getSchemaHash().toByteArray(),
                p.getProducerKeyFingerprint().toByteArray(),
                p.getPayload().toByteArray(),
                p.getSignature().toByteArray(),
                intendedAfter);
    }
}
