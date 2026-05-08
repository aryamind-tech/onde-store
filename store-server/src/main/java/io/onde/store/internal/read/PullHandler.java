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
package io.onde.store.internal.read;

import com.google.protobuf.ByteString;
import io.onde.proto.OndeEventProto;
import io.onde.proto.PullRequest;
import io.onde.proto.PullResponse;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.internal.OndeNodeServiceImpl;
import io.onde.store.internal.segment.SegmentManager;
import io.onde.store.producer.ProducerContext;
import io.onde.store.read.ReadCache;
import io.onde.store.segment.OndeSegment;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * Implements the consumer-pull walk described in T8 §13.1, on top of {@link ReadCache} for closed
 * segments. Open segments still read directly from the {@link OndeSegment#records() mmap'd active
 * segment}.
 *
 * <h2>Concurrency / snapshot semantics</h2>
 *
 * <p>Each pull samples the segment list once at entry (closed ids + active segment + a pre-built
 * records-iterator over the active segment). A subsequent rotation made by the single writer thread
 * does not invalidate the snapshot — the active segment's iterator pre-recorded its write position,
 * and closed segments are immutable after rotation. Events appended to the post-snapshot active
 * segment are simply not visible to this pull and the client picks them up on the next round.
 *
 * <h2>Selection</h2>
 *
 * <p>We walk every event in chain order, identifying the start of the requested range by the {@code
 * from_hash → parent_hash} match. {@code from_hash == GENESIS} (or empty bytes on the wire) means
 * "from the beginning". The handler stops as soon as one of the budgets is hit: {@code max_events}
 * events emitted, or adding the next event would push the byte total past {@code max_bytes}. The
 * first event is always emitted regardless of byte budget so a single very-large payload still
 * makes progress.
 *
 * <p>{@code next_hash} is the hash of the last emitted event, or {@code from_hash} when no events
 * were emitted (caller's anchor unchanged).
 */
public final class PullHandler {

    /** Default cap if {@code max_events} ≤ 0 is supplied on the wire. */
    public static final int DEFAULT_MAX_EVENTS = 1000;

    /** Default cap if {@code max_bytes} ≤ 0 is supplied on the wire. */
    public static final int DEFAULT_MAX_BYTES = 1 << 20;

    private final ProducerContext producer;
    private final ReadCache cache;

    public PullHandler(ProducerContext producer, ReadCache cache) {
        this.producer = Objects.requireNonNull(producer, "producer");
        this.cache = Objects.requireNonNull(cache, "cache");
    }

    /** Build a {@link PullResponse} for {@code request}. Stateless from call to call. */
    public PullResponse handle(PullRequest request) {
        Objects.requireNonNull(request, "request");
        ByteString fromHashBs = request.getFromHash();
        EventHash fromHash =
                fromHashBs.isEmpty() ? EventHash.GENESIS : new EventHash(fromHashBs.toByteArray());
        int maxEvents = request.getMaxEvents() <= 0 ? DEFAULT_MAX_EVENTS : request.getMaxEvents();
        int maxBytes = request.getMaxBytes() <= 0 ? DEFAULT_MAX_BYTES : request.getMaxBytes();

        SegmentManager segments = (SegmentManager) producer.segments();
        // Snapshot — see class javadoc. closedSegmentIds() is immutable on iteration; the
        // active iterator pre-records its write position so concurrent rotation is harmless.
        List<Long> closedIds = segments.closedSegmentIds();
        OndeSegment activeSeg = segments.activeSegment();
        Iterator<byte[]> activeRecords = activeSeg.records();

        PullResponse.Builder builder = PullResponse.newBuilder();
        EventHash lastHash = fromHash;
        int collected = 0;
        int byteBudget = 0;
        boolean inRange = fromHash.equals(EventHash.GENESIS);

        outer:
        for (Iterator<OndeEvent> source : iterators(closedIds, activeRecords)) {
            while (source.hasNext()) {
                OndeEvent event;
                try {
                    event = source.next();
                } catch (NoSuchElementException eos) {
                    break;
                }
                if (!inRange) {
                    if (event.parentHash().equals(fromHash)) {
                        inRange = true;
                    } else {
                        continue;
                    }
                }
                OndeEventProto proto = OndeNodeServiceImpl.toProto(event);
                int size = proto.getSerializedSize();
                if (collected > 0 && byteBudget + size > maxBytes) {
                    break outer;
                }
                builder.addEvents(proto);
                byteBudget += size;
                collected++;
                lastHash = event.hash();
                if (collected >= maxEvents) {
                    break outer;
                }
            }
        }

        builder.setNextHash(ByteString.copyFrom(lastHash.toByteArray()));
        return builder.build();
    }

    /** Build the in-order iterator chain — closed segments first, active last. */
    private List<Iterator<OndeEvent>> iterators(
            List<Long> closedIds, Iterator<byte[]> activeRecords) {
        List<Iterator<OndeEvent>> out = new java.util.ArrayList<>(closedIds.size() + 1);
        for (Long id : closedIds) {
            byte[] segmentBytes = cache.getClosedSegment(id);
            out.add(SegmentReader.events(segmentBytes));
        }
        out.add(decoded(activeRecords));
        return out;
    }

    private static Iterator<OndeEvent> decoded(Iterator<byte[]> raw) {
        return new Iterator<OndeEvent>() {
            @Override
            public boolean hasNext() {
                return raw.hasNext();
            }

            @Override
            public OndeEvent next() {
                return OndeEventCodec.decode(raw.next());
            }
        };
    }
}
