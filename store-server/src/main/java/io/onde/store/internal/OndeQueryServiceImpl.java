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
package io.onde.store.internal;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.onde.proto.OndeEventProto;
import io.onde.proto.query.CountByEventTypeRequest;
import io.onde.proto.query.CountBySchemaRequest;
import io.onde.proto.query.CountBySequenceRequest;
import io.onde.proto.query.CountResponse;
import io.onde.proto.query.Filter;
import io.onde.proto.query.OndeQueryServiceGrpc;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryBySchemaRequest;
import io.onde.proto.query.QueryBySequenceRequest;
import io.onde.proto.query.QueryComposedRequest;
import io.onde.proto.query.QueryEventsResponse;
import io.onde.protocol.event.OndeEvent;
import io.onde.store.codec.OndeEventProtoCodec;
import io.onde.store.internal.index.RocksDbIndex;
import io.onde.store.producer.ProducerContext;
import io.onde.store.query.QueryBuilder;
import io.onde.store.query.QueryResult;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Server-side implementation of the F-STORE-QUERY-1 gRPC query surface ({@link
 * OndeQueryServiceGrpc.OndeQueryServiceImplBase}). Three unary RPCs map onto the three RocksDB
 * column families maintained by the in-process {@link RocksDbIndex} via the producer's attached
 * {@link io.onde.store.internal.index.IndexManager}.
 *
 * <h2>Routing</h2>
 *
 * <p>v0.1.x routes all queries to the primary; backups reject with {@code UNAVAILABLE} via {@link
 * BackupQueryServiceImpl}. Future F-STORE-QUERY-3 work may relax this.
 *
 * <h2>Pagination</h2>
 *
 * <p>Cursor-based. The cursor is opaque to clients and carries a 1-byte version tag, a 1-byte RPC
 * discriminator, and the raw RocksDB key bytes at which the next page should resume (inclusive).
 * Clients pass the cursor back verbatim in {@code QueryEventsResponse.next_cursor} on every
 * subsequent request until the server returns an empty next_cursor.
 *
 * <h2>Concurrency</h2>
 *
 * <p>Pulls and queries do not acquire the producer's writeLock; RocksDB LSM iterators are
 * concurrent-safe with writes. The handler is stateless beyond its constructor-injected {@link
 * ProducerContext}.
 */
public final class OndeQueryServiceImpl extends OndeQueryServiceGrpc.OndeQueryServiceImplBase {

    /** Default page size when the client doesn't supply one (or supplies non-positive). */
    static final int DEFAULT_PAGE_SIZE = 100;

    /** Maximum allowed page size per request. */
    static final int MAX_PAGE_SIZE = 1000;

    /**
     * AND composé per-dimension result-set cap. If either filter's pre-intersection scan returns
     * more hashes than this, the handler refuses with {@code RESOURCE_EXHAUSTED}. At 32 bytes per
     * hash, 100K hashes = 3.2 MB per dimension; both sides at the cap = 6.4 MB. Bounds heap usage
     * and signals "query too broad — narrow it before retrying".
     */
    static final int COMPOSED_PER_DIMENSION_CAP = 100_000;

    private final ProducerContext producer;

    public OndeQueryServiceImpl(ProducerContext producer) {
        this.producer = Objects.requireNonNull(producer, "producer");
    }

    @Override
    public void queryByEventType(
            QueryByEventTypeRequest request, StreamObserver<QueryEventsResponse> response) {
        try {
            RocksDbIndex index = requireIndex(response);
            if (index == null) {
                return;
            }
            if (!validateProducer(request.getProducerId(), response)) {
                return;
            }
            String eventType = request.getEventType();
            if (eventType == null || eventType.isEmpty()) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("event_type must not be empty")
                                .asRuntimeException());
                return;
            }
            long fromHlc = request.getFromHlc();
            long toHlc = request.getToHlc() == 0L ? Long.MAX_VALUE : request.getToHlc();
            if (fromHlc < 0 || toHlc < fromHlc) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "invalid HLC range: from="
                                                + fromHlc
                                                + " to="
                                                + request.getToHlc())
                                .asRuntimeException());
                return;
            }
            int pageSize = clampPageSize(request.getPageSize());
            byte[] startKey =
                    CursorCodec.decode(
                            request.getCursor(), CursorCodec.RPC_BY_EVENT_TYPE, response);
            if (startKey == null && !request.getCursor().isEmpty()) {
                return; // CursorCodec.decode already emitted INVALID_ARGUMENT
            }
            RocksDbIndex.Page page =
                    index.pageByEventType(eventType, fromHlc, toHlc, startKey, pageSize);
            QueryEventsResponse out =
                    buildResponse(page, CursorCodec.RPC_BY_EVENT_TYPE, request.getExpandPayload());
            response.onNext(out);
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(internalError("queryByEventType", t));
        }
    }

    @Override
    public void queryBySequence(
            QueryBySequenceRequest request, StreamObserver<QueryEventsResponse> response) {
        try {
            RocksDbIndex index = requireIndex(response);
            if (index == null) {
                return;
            }
            if (!validateProducer(request.getProducerId(), response)) {
                return;
            }
            long fromSeq = request.getFromSeq();
            long toSeq = request.getToSeq() == 0L ? Long.MAX_VALUE : request.getToSeq();
            if (fromSeq < 0 || toSeq < fromSeq) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "invalid seq range: from="
                                                + fromSeq
                                                + " to="
                                                + request.getToSeq())
                                .asRuntimeException());
                return;
            }
            int pageSize = clampPageSize(request.getPageSize());
            byte[] startKey =
                    CursorCodec.decode(request.getCursor(), CursorCodec.RPC_BY_SEQUENCE, response);
            if (startKey == null && !request.getCursor().isEmpty()) {
                return;
            }
            RocksDbIndex.Page page = index.pageBySeq(fromSeq, toSeq, startKey, pageSize);
            QueryEventsResponse out =
                    buildResponse(page, CursorCodec.RPC_BY_SEQUENCE, request.getExpandPayload());
            response.onNext(out);
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(internalError("queryBySequence", t));
        }
    }

    @Override
    public void queryBySchema(
            QueryBySchemaRequest request, StreamObserver<QueryEventsResponse> response) {
        try {
            RocksDbIndex index = requireIndex(response);
            if (index == null) {
                return;
            }
            if (!validateProducer(request.getProducerId(), response)) {
                return;
            }
            byte[] schemaHash = request.getSchemaHash().toByteArray();
            if (schemaHash.length != 32) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "schema_hash must be 32 bytes, got " + schemaHash.length)
                                .asRuntimeException());
                return;
            }
            long fromHlc = request.getFromHlc();
            long toHlc = request.getToHlc() == 0L ? Long.MAX_VALUE : request.getToHlc();
            if (fromHlc < 0 || toHlc < fromHlc) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "invalid HLC range: from="
                                                + fromHlc
                                                + " to="
                                                + request.getToHlc())
                                .asRuntimeException());
                return;
            }
            int pageSize = clampPageSize(request.getPageSize());
            byte[] startKey =
                    CursorCodec.decode(request.getCursor(), CursorCodec.RPC_BY_SCHEMA, response);
            if (startKey == null && !request.getCursor().isEmpty()) {
                return;
            }
            RocksDbIndex.Page page =
                    index.pageBySchema(schemaHash, fromHlc, toHlc, startKey, pageSize);
            QueryEventsResponse out =
                    buildResponse(page, CursorCodec.RPC_BY_SCHEMA, request.getExpandPayload());
            response.onNext(out);
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(internalError("queryBySchema", t));
        }
    }

    @Override
    public void queryComposed(
            QueryComposedRequest request, StreamObserver<QueryEventsResponse> response) {
        try {
            RocksDbIndex index = requireIndex(response);
            if (index == null) {
                return;
            }
            if (!validateProducer(request.getProducerId(), response)) {
                return;
            }
            // Both filters must be present and must be different kinds.
            Filter first = request.getFirst();
            Filter second = request.getSecond();
            if (first.getKindCase() == Filter.KindCase.KIND_NOT_SET
                    || second.getKindCase() == Filter.KindCase.KIND_NOT_SET) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "QueryComposed requires both first and second filters"
                                                + " with their kind oneof set")
                                .asRuntimeException());
                return;
            }
            if (first.getKindCase() == second.getKindCase()) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "QueryComposed filters must be different kinds; both"
                                                + " are "
                                                + first.getKindCase())
                                .asRuntimeException());
                return;
            }

            int pageSize = clampPageSize(request.getPageSize());

            // Run each dimension's single-primitive query via QueryBuilder. Each call returns
            // a List<byte[]> bounded by COMPOSED_PER_DIMENSION_CAP to avoid OOM.
            List<byte[]> aHashes = runFilter(index, first);
            if (aHashes.size() > COMPOSED_PER_DIMENSION_CAP) {
                response.onError(
                        Status.RESOURCE_EXHAUSTED
                                .withDescription(
                                        "first filter returned "
                                                + aHashes.size()
                                                + " hashes, exceeds per-dimension cap "
                                                + COMPOSED_PER_DIMENSION_CAP
                                                + "; narrow the filter before retrying")
                                .asRuntimeException());
                return;
            }
            List<byte[]> bHashes = runFilter(index, second);
            if (bHashes.size() > COMPOSED_PER_DIMENSION_CAP) {
                response.onError(
                        Status.RESOURCE_EXHAUSTED
                                .withDescription(
                                        "second filter returned "
                                                + bHashes.size()
                                                + " hashes, exceeds per-dimension cap "
                                                + COMPOSED_PER_DIMENSION_CAP
                                                + "; narrow the filter before retrying")
                                .asRuntimeException());
                return;
            }

            // Empty dimension → empty page, empty cursor. Not an error.
            if (aHashes.isEmpty() || bHashes.isEmpty()) {
                response.onNext(
                        QueryEventsResponse.newBuilder()
                                .setThrottleHint(QueryEventsResponse.QueryThrottleHint.NONE)
                                .build());
                response.onCompleted();
                return;
            }

            // Intersection: build HashSet from the smaller side, iterate the larger.
            List<byte[]> smaller = aHashes.size() <= bHashes.size() ? aHashes : bHashes;
            List<byte[]> larger = smaller == aHashes ? bHashes : aHashes;
            Set<ByteString> smallerSet = new HashSet<>(smaller.size() * 2);
            for (byte[] h : smaller) {
                smallerSet.add(ByteString.copyFrom(h));
            }
            Set<ByteString> intersected = new HashSet<>(Math.min(smaller.size(), larger.size()));
            for (byte[] h : larger) {
                ByteString key = ByteString.copyFrom(h);
                if (smallerSet.contains(key)) {
                    intersected.add(key);
                }
            }

            if (intersected.isEmpty()) {
                response.onNext(
                        QueryEventsResponse.newBuilder()
                                .setThrottleHint(QueryEventsResponse.QueryThrottleHint.NONE)
                                .build());
                response.onCompleted();
                return;
            }

            // One chain walk: capture (HLC, hash) for each intersected hash, plus the
            // OndeEventProto envelope if expand_payload=true. Single pass covers both needs.
            boolean expand = request.getExpandPayload();
            LinkedHashMap<ByteString, ComposedEntry> entriesByHash =
                    walkChainForComposed(intersected, expand);

            // Sort by (HLC ascending, hash bytes ascending).
            List<ComposedEntry> sorted = new ArrayList<>(entriesByHash.values());
            sorted.sort(
                    Comparator.<ComposedEntry>comparingLong(e -> e.hlc)
                            .thenComparing(
                                    e -> e.hashKey,
                                    Comparator.comparing(ByteString::asReadOnlyByteBuffer)));

            // Cursor seek: if a cursor was supplied, skip past the (HLC, hash) it carries.
            int startIdx = 0;
            ByteString cursor = request.getCursor();
            if (!cursor.isEmpty()) {
                byte[] startKey = CursorCodec.decode(cursor, CursorCodec.RPC_BY_COMPOSED, response);
                if (startKey == null) {
                    return; // decode already emitted INVALID_ARGUMENT
                }
                long[] hlcPair = CursorCodec.decodeComposedHlc(startKey);
                byte[] hashAfter = CursorCodec.decodeComposedHash(startKey);
                if (hlcPair == null || hashAfter == null) {
                    response.onError(
                            Status.INVALID_ARGUMENT
                                    .withDescription(
                                            "QueryComposed cursor body must be 40 bytes (8B HLC"
                                                    + " + 32B hash)")
                                    .asRuntimeException());
                    return;
                }
                long cursorHlc = hlcPair[0];
                ByteString cursorHash = ByteString.copyFrom(hashAfter);
                // Find the first element strictly after (cursorHlc, cursorHash).
                for (int i = 0; i < sorted.size(); i++) {
                    ComposedEntry e = sorted.get(i);
                    int cmpHlc = Long.compare(e.hlc, cursorHlc);
                    if (cmpHlc > 0
                            || (cmpHlc == 0
                                    && e.hashKey
                                                    .asReadOnlyByteBuffer()
                                                    .compareTo(cursorHash.asReadOnlyByteBuffer())
                                            > 0)) {
                        startIdx = i;
                        break;
                    }
                    startIdx = i + 1;
                }
            }

            // Build the page response.
            QueryEventsResponse.Builder b =
                    QueryEventsResponse.newBuilder()
                            .setThrottleHint(QueryEventsResponse.QueryThrottleHint.NONE);
            int endIdx = Math.min(startIdx + pageSize, sorted.size());
            for (int i = startIdx; i < endIdx; i++) {
                ComposedEntry e = sorted.get(i);
                b.addEventHashes(e.hashKey);
                if (expand && e.proto != null) {
                    b.addEvents(e.proto);
                }
            }
            // Next cursor: encode (HLC, hash) of the last-returned element when there are more.
            if (endIdx < sorted.size()) {
                ComposedEntry last = sorted.get(endIdx - 1);
                b.setNextCursor(
                        ByteString.copyFrom(
                                CursorCodec.encodeComposed(last.hlc, last.hashKey.toByteArray())));
            }
            response.onNext(b.build());
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(internalError("queryComposed", t));
        }
    }

    /** Run a single filter dimension via QueryBuilder, returning the matched hashes. */
    private List<byte[]> runFilter(RocksDbIndex index, Filter filter) {
        QueryBuilder qb = new QueryBuilder(index);
        switch (filter.getKindCase()) {
            case EVENT_TYPE -> {
                var et = filter.getEventType();
                if (et.getEventType() == null || et.getEventType().isEmpty()) {
                    throw new IllegalArgumentException(
                            "event_type filter requires non-empty event_type");
                }
                qb.eventType(et.getEventType());
                long fromHlc = et.getFromHlc();
                long toHlc = et.getToHlc() == 0L ? Long.MAX_VALUE : et.getToHlc();
                if (fromHlc < 0 || toHlc < fromHlc) {
                    throw new IllegalArgumentException(
                            "event_type filter invalid HLC range: from="
                                    + fromHlc
                                    + " to="
                                    + et.getToHlc());
                }
                qb.fromHlc(fromHlc).toHlc(toHlc);
            }
            case SEQUENCE -> {
                var s = filter.getSequence();
                long fromSeq = s.getFromSeq();
                long toSeq = s.getToSeq() == 0L ? Long.MAX_VALUE : s.getToSeq();
                if (fromSeq < 0 || toSeq < fromSeq) {
                    throw new IllegalArgumentException(
                            "sequence filter invalid range: from="
                                    + fromSeq
                                    + " to="
                                    + s.getToSeq());
                }
                qb.fromSeq(fromSeq).toSeq(toSeq);
            }
            case SCHEMA -> {
                var sc = filter.getSchema();
                byte[] schemaHash = sc.getSchemaHash().toByteArray();
                if (schemaHash.length != 32) {
                    throw new IllegalArgumentException(
                            "schema filter schema_hash must be 32 bytes, got " + schemaHash.length);
                }
                long fromHlc = sc.getFromHlc();
                long toHlc = sc.getToHlc() == 0L ? Long.MAX_VALUE : sc.getToHlc();
                if (fromHlc < 0 || toHlc < fromHlc) {
                    throw new IllegalArgumentException(
                            "schema filter invalid HLC range: from="
                                    + fromHlc
                                    + " to="
                                    + sc.getToHlc());
                }
                qb.schemaHash(schemaHash).fromHlc(fromHlc).toHlc(toHlc);
            }
            default ->
                    throw new IllegalArgumentException(
                            "filter kind not set or unknown: " + filter.getKindCase());
        }
        QueryResult r = qb.execute();
        return r.eventHashes();
    }

    /**
     * Walk the chain once, capturing for every hash in {@code wanted}: its HLC, the
     * ByteString-keyed hash, and (if {@code expand} is true) the {@link OndeEventProto}. Returns a
     * LinkedHashMap preserving first-seen order; the caller sorts.
     */
    private LinkedHashMap<ByteString, ComposedEntry> walkChainForComposed(
            Set<ByteString> wanted, boolean expand) {
        LinkedHashMap<ByteString, ComposedEntry> out = new LinkedHashMap<>(wanted.size() * 2);
        Iterator<OndeEvent> it = producer.events();
        while (it.hasNext() && out.size() < wanted.size()) {
            OndeEvent e = it.next();
            ByteString key = ByteString.copyFrom(e.hash().toByteArray());
            if (wanted.contains(key)) {
                ComposedEntry entry = new ComposedEntry();
                entry.hashKey = key;
                entry.hlc = e.hlc();
                if (expand) {
                    entry.proto = OndeEventProtoCodec.toProto(e);
                }
                out.put(key, entry);
            }
        }
        return out;
    }

    /** Internal carrier for the (hash, HLC, optional proto) triple per intersected event. */
    private static final class ComposedEntry {
        ByteString hashKey;
        long hlc;
        OndeEventProto proto; // null when expand=false
    }

    @Override
    public void countByEventType(
            CountByEventTypeRequest request, StreamObserver<CountResponse> response) {
        try {
            RocksDbIndex index = requireIndexForCount(response);
            if (index == null) return;
            if (!validateProducerForCount(request.getProducerId(), response)) return;
            String eventType = request.getEventType();
            if (eventType == null || eventType.isEmpty()) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("event_type must not be empty")
                                .asRuntimeException());
                return;
            }
            long fromHlc = request.getFromHlc();
            long toHlc = request.getToHlc() == 0L ? Long.MAX_VALUE : request.getToHlc();
            if (fromHlc < 0 || toHlc < fromHlc) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "invalid HLC range: from="
                                                + fromHlc
                                                + " to="
                                                + request.getToHlc())
                                .asRuntimeException());
                return;
            }
            long count = index.countByEventType(eventType, fromHlc, toHlc);
            response.onNext(
                    CountResponse.newBuilder().setCount(count).setApproximate(false).build());
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription("countByEventType failed: " + t.getMessage())
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    @Override
    public void countBySequence(
            CountBySequenceRequest request, StreamObserver<CountResponse> response) {
        try {
            RocksDbIndex index = requireIndexForCount(response);
            if (index == null) return;
            if (!validateProducerForCount(request.getProducerId(), response)) return;
            long fromSeq = request.getFromSeq();
            long toSeq = request.getToSeq() == 0L ? Long.MAX_VALUE : request.getToSeq();
            if (fromSeq < 0 || toSeq < fromSeq) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "invalid seq range: from="
                                                + fromSeq
                                                + " to="
                                                + request.getToSeq())
                                .asRuntimeException());
                return;
            }
            long count = index.countBySeq(fromSeq, toSeq);
            response.onNext(
                    CountResponse.newBuilder().setCount(count).setApproximate(false).build());
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription("countBySequence failed: " + t.getMessage())
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    @Override
    public void countBySchema(
            CountBySchemaRequest request, StreamObserver<CountResponse> response) {
        try {
            RocksDbIndex index = requireIndexForCount(response);
            if (index == null) return;
            if (!validateProducerForCount(request.getProducerId(), response)) return;
            byte[] schemaHash = request.getSchemaHash().toByteArray();
            if (schemaHash.length != 32) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "schema_hash must be 32 bytes, got " + schemaHash.length)
                                .asRuntimeException());
                return;
            }
            long fromHlc = request.getFromHlc();
            long toHlc = request.getToHlc() == 0L ? Long.MAX_VALUE : request.getToHlc();
            if (fromHlc < 0 || toHlc < fromHlc) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "invalid HLC range: from="
                                                + fromHlc
                                                + " to="
                                                + request.getToHlc())
                                .asRuntimeException());
                return;
            }
            long count = index.countBySchema(schemaHash, fromHlc, toHlc);
            response.onNext(
                    CountResponse.newBuilder().setCount(count).setApproximate(false).build());
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(
                    Status.INTERNAL
                            .withDescription("countBySchema failed: " + t.getMessage())
                            .withCause(t)
                            .asRuntimeException());
        }
    }

    /** Count-side variant of {@link #requireIndex} returning the index or null after emitting. */
    private RocksDbIndex requireIndexForCount(StreamObserver<CountResponse> response) {
        io.onde.store.internal.index.IndexManager im = producer.indexManager();
        if (im == null) {
            response.onError(
                    Status.FAILED_PRECONDITION
                            .withDescription(
                                    "query index not attached to this producer — "
                                            + "F-STORE-QUERY-1 wiring missing")
                            .asRuntimeException());
            return null;
        }
        return im.index();
    }

    /** Count-side variant of {@link #validateProducer}. */
    private boolean validateProducerForCount(
            String requested, StreamObserver<CountResponse> response) {
        if (requested == null || requested.isEmpty()) {
            response.onError(
                    Status.INVALID_ARGUMENT
                            .withDescription("producer_id must not be empty")
                            .asRuntimeException());
            return false;
        }
        if (!producer.producerId().equals(requested)) {
            response.onError(
                    Status.NOT_FOUND
                            .withDescription(
                                    "producer_id '"
                                            + requested
                                            + "' not served by this node (this node serves '"
                                            + producer.producerId()
                                            + "')")
                            .asRuntimeException());
            return false;
        }
        return true;
    }

    // -----------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------

    private RocksDbIndex requireIndex(StreamObserver<QueryEventsResponse> response) {
        io.onde.store.internal.index.IndexManager im = producer.indexManager();
        if (im == null) {
            response.onError(
                    Status.FAILED_PRECONDITION
                            .withDescription(
                                    "query index not attached to this producer — "
                                            + "F-STORE-QUERY-1 wiring missing")
                            .asRuntimeException());
            return null;
        }
        return im.index();
    }

    private boolean validateProducer(
            String requested, StreamObserver<QueryEventsResponse> response) {
        if (requested == null || requested.isEmpty()) {
            response.onError(
                    Status.INVALID_ARGUMENT
                            .withDescription("producer_id must not be empty")
                            .asRuntimeException());
            return false;
        }
        if (!producer.producerId().equals(requested)) {
            response.onError(
                    Status.NOT_FOUND
                            .withDescription(
                                    "producer_id '"
                                            + requested
                                            + "' not served by this node (this node serves '"
                                            + producer.producerId()
                                            + "')")
                            .asRuntimeException());
            return false;
        }
        return true;
    }

    private static int clampPageSize(int requested) {
        if (requested <= 0) {
            return DEFAULT_PAGE_SIZE;
        }
        if (requested > MAX_PAGE_SIZE) {
            throw new IllegalArgumentException(
                    "page_size " + requested + " exceeds max " + MAX_PAGE_SIZE);
        }
        return requested;
    }

    private QueryEventsResponse buildResponse(
            RocksDbIndex.Page page, byte rpcDiscriminator, boolean expandPayload) {
        QueryEventsResponse.Builder b =
                QueryEventsResponse.newBuilder()
                        .setThrottleHint(QueryEventsResponse.QueryThrottleHint.NONE);
        for (byte[] hash : page.hashes()) {
            b.addEventHashes(ByteString.copyFrom(hash));
        }
        byte[] nextKey = page.nextStartKey();
        if (nextKey != null) {
            b.setNextCursor(ByteString.copyFrom(CursorCodec.encode(rpcDiscriminator, nextKey)));
        }
        if (expandPayload && !page.hashes().isEmpty()) {
            Map<ByteString, OndeEventProto> byHash = resolveEventsByHash(page.hashes());
            for (byte[] hash : page.hashes()) {
                OndeEventProto ev = byHash.get(ByteString.copyFrom(hash));
                if (ev != null) {
                    b.addEvents(ev);
                }
                // If null: the hash was in the index but the chain walk did not find a matching
                // event. This is the LSM-weakly-consistent edge case (index entry observed via
                // a snapshot that races a write the chain-walk snapshot hasn't caught yet).
                // Documented in query-api.md; clients see events.size() < event_hashes.size()
                // in rare cases and should re-query the missing hashes via the existing Pull
                // RPC if exact full-event delivery is required.
            }
        }
        return b.build();
    }

    /**
     * Resolve a page of event hashes to their full envelopes via a single chain walk. O(N) wall
     * where N = chain length. Early-exits once every wanted hash has been found.
     *
     * <p>Strategy (a) per F-STORE-QUERY-ERGONOMICS design A1. Future work item: replace with an
     * O(1) per-hash lookup via a new {@code cf_hash_offset} index when corpus size makes the chain
     * walk operationally too heavy (graduation criterion: chain length > ~100K with regular {@code
     * expand_payload=true} traffic).
     */
    private Map<ByteString, OndeEventProto> resolveEventsByHash(List<byte[]> pageHashes) {
        Set<ByteString> wanted = new HashSet<>(pageHashes.size() * 2);
        for (byte[] h : pageHashes) {
            wanted.add(ByteString.copyFrom(h));
        }
        Map<ByteString, OndeEventProto> out = new HashMap<>(pageHashes.size() * 2);
        Iterator<OndeEvent> it = producer.events();
        while (it.hasNext() && out.size() < wanted.size()) {
            OndeEvent e = it.next();
            ByteString key = ByteString.copyFrom(e.hash().toByteArray());
            if (wanted.contains(key)) {
                out.put(key, OndeEventProtoCodec.toProto(e));
            }
        }
        return out;
    }

    private static io.grpc.StatusRuntimeException internalError(String rpc, Throwable t) {
        return Status.INTERNAL
                .withDescription(
                        rpc + " failed: " + t.getClass().getSimpleName() + ": " + t.getMessage())
                .withCause(t)
                .asRuntimeException();
    }

    /**
     * Opaque cursor codec — server-side only. Layout:
     *
     * <pre>
     *   [1B version] [1B rpc_discriminator] [raw RocksDB key bytes...]
     * </pre>
     *
     * The version byte allows future key-layout changes to invalidate stale cursors safely; the
     * discriminator catches clients that accidentally pass a QueryByEventType cursor to
     * QueryBySequence (would otherwise scan into an unrelated CF).
     */
    static final class CursorCodec {

        static final byte VERSION = 0x01;
        static final byte RPC_BY_EVENT_TYPE = 0x01;
        static final byte RPC_BY_SEQUENCE = 0x02;
        static final byte RPC_BY_SCHEMA = 0x03;
        static final byte RPC_BY_COMPOSED = 0x04;

        /** Bytes of an EventHash. Mirrors {@link io.onde.protocol.event.EventHash#LENGTH}. */
        static final int EVENT_HASH_LEN = 32;

        /**
         * Composed cursor body layout: {@code [8B HLC BE signed int64][32B EventHash]} = 40 bytes.
         * The full cursor prepends {@code [1B version][1B rpc=RPC_BY_COMPOSED]} for a total of 42
         * bytes. Encodes the last-returned element's HLC + hash for stable pagination across the
         * intersected, HLC-sorted result.
         */
        static final int COMPOSED_BODY_LEN = 8 + EVENT_HASH_LEN;

        private CursorCodec() {}

        static byte[] encode(byte rpc, byte[] rawKey) {
            byte[] out = new byte[2 + rawKey.length];
            out[0] = VERSION;
            out[1] = rpc;
            System.arraycopy(rawKey, 0, out, 2, rawKey.length);
            return out;
        }

        /** Encode a composed cursor from the last-returned HLC + hash. */
        static byte[] encodeComposed(long lastHlc, byte[] lastHash) {
            if (lastHash.length != EVENT_HASH_LEN) {
                throw new IllegalArgumentException(
                        "composed cursor hash must be " + EVENT_HASH_LEN + " bytes");
            }
            byte[] body = new byte[COMPOSED_BODY_LEN];
            body[0] = (byte) (lastHlc >>> 56);
            body[1] = (byte) (lastHlc >>> 48);
            body[2] = (byte) (lastHlc >>> 40);
            body[3] = (byte) (lastHlc >>> 32);
            body[4] = (byte) (lastHlc >>> 24);
            body[5] = (byte) (lastHlc >>> 16);
            body[6] = (byte) (lastHlc >>> 8);
            body[7] = (byte) lastHlc;
            System.arraycopy(lastHash, 0, body, 8, EVENT_HASH_LEN);
            return encode(RPC_BY_COMPOSED, body);
        }

        /**
         * Decode a composed cursor's (HLC, hash) pair. Caller has already validated the version +
         * RPC discriminator via {@link #decode}. Returns {@code null} on length mismatch.
         */
        static long[] decodeComposedHlc(byte[] rawBody) {
            if (rawBody.length != COMPOSED_BODY_LEN) {
                return null;
            }
            long hlc =
                    ((long) (rawBody[0] & 0xFF) << 56)
                            | ((long) (rawBody[1] & 0xFF) << 48)
                            | ((long) (rawBody[2] & 0xFF) << 40)
                            | ((long) (rawBody[3] & 0xFF) << 32)
                            | ((long) (rawBody[4] & 0xFF) << 24)
                            | ((long) (rawBody[5] & 0xFF) << 16)
                            | ((long) (rawBody[6] & 0xFF) << 8)
                            | (long) (rawBody[7] & 0xFF);
            return new long[] {hlc};
        }

        static byte[] decodeComposedHash(byte[] rawBody) {
            if (rawBody.length != COMPOSED_BODY_LEN) {
                return null;
            }
            byte[] hash = new byte[EVENT_HASH_LEN];
            System.arraycopy(rawBody, 8, hash, 0, EVENT_HASH_LEN);
            return hash;
        }

        /**
         * Decode a cursor or return {@code null} (after emitting an error on {@code response}) if
         * malformed or mismatched. Empty cursor → {@code null} with no error (start of scan).
         */
        static byte[] decode(
                ByteString cursor, byte expectedRpc, StreamObserver<QueryEventsResponse> response) {
            if (cursor == null || cursor.isEmpty()) {
                return null;
            }
            if (cursor.size() < 2) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription("cursor too short (need version + rpc tag)")
                                .asRuntimeException());
                return null;
            }
            byte version = cursor.byteAt(0);
            byte rpc = cursor.byteAt(1);
            if (version != VERSION) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "cursor version 0x"
                                                + Integer.toHexString(version & 0xFF)
                                                + " not supported by this server")
                                .asRuntimeException());
                return null;
            }
            if (rpc != expectedRpc) {
                response.onError(
                        Status.INVALID_ARGUMENT
                                .withDescription(
                                        "cursor RPC discriminator 0x"
                                                + Integer.toHexString(rpc & 0xFF)
                                                + " does not match this RPC 0x"
                                                + Integer.toHexString(expectedRpc & 0xFF))
                                .asRuntimeException());
                return null;
            }
            return cursor.substring(2).toByteArray();
        }
    }
}
