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
import io.onde.proto.query.OndeQueryServiceGrpc;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryBySchemaRequest;
import io.onde.proto.query.QueryBySequenceRequest;
import io.onde.proto.query.QueryEventsResponse;
import io.onde.store.internal.index.RocksDbIndex;
import io.onde.store.producer.ProducerContext;
import java.util.Objects;

/**
 * Server-side implementation of the F-STORE-QUERY-1 gRPC query surface
 * ({@link OndeQueryServiceGrpc.OndeQueryServiceImplBase}). Three unary RPCs map onto the three
 * RocksDB column families maintained by the in-process {@link RocksDbIndex} via the producer's
 * attached {@link io.onde.store.internal.index.IndexManager}.
 *
 * <h2>Routing</h2>
 *
 * <p>v0.1.x routes all queries to the primary; backups reject with {@code UNAVAILABLE} via
 * {@link BackupQueryServiceImpl}. Future F-STORE-QUERY-3 work may relax this.
 *
 * <h2>Pagination</h2>
 *
 * <p>Cursor-based. The cursor is opaque to clients and carries a 1-byte version tag, a 1-byte
 * RPC discriminator, and the raw RocksDB key bytes at which the next page should resume
 * (inclusive). Clients pass the cursor back verbatim in {@code QueryEventsResponse.next_cursor}
 * on every subsequent request until the server returns an empty next_cursor.
 *
 * <h2>Concurrency</h2>
 *
 * <p>Pulls and queries do not acquire the producer's writeLock; RocksDB LSM iterators are
 * concurrent-safe with writes. The handler is stateless beyond its constructor-injected
 * {@link ProducerContext}.
 */
public final class OndeQueryServiceImpl extends OndeQueryServiceGrpc.OndeQueryServiceImplBase {

    /** Default page size when the client doesn't supply one (or supplies non-positive). */
    static final int DEFAULT_PAGE_SIZE = 100;

    /** Maximum allowed page size per request. */
    static final int MAX_PAGE_SIZE = 1000;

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
                    buildResponse(page, CursorCodec.RPC_BY_EVENT_TYPE);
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
                    CursorCodec.decode(
                            request.getCursor(), CursorCodec.RPC_BY_SEQUENCE, response);
            if (startKey == null && !request.getCursor().isEmpty()) {
                return;
            }
            RocksDbIndex.Page page = index.pageBySeq(fromSeq, toSeq, startKey, pageSize);
            QueryEventsResponse out = buildResponse(page, CursorCodec.RPC_BY_SEQUENCE);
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
            QueryEventsResponse out = buildResponse(page, CursorCodec.RPC_BY_SCHEMA);
            response.onNext(out);
            response.onCompleted();
        } catch (IllegalArgumentException e) {
            response.onError(
                    Status.INVALID_ARGUMENT.withDescription(e.getMessage()).asRuntimeException());
        } catch (Throwable t) {
            response.onError(internalError("queryBySchema", t));
        }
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

    private static QueryEventsResponse buildResponse(RocksDbIndex.Page page, byte rpcDiscriminator) {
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
        return b.build();
    }

    private static io.grpc.StatusRuntimeException internalError(String rpc, Throwable t) {
        return Status.INTERNAL
                .withDescription(rpc + " failed: " + t.getClass().getSimpleName() + ": " + t.getMessage())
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

        private CursorCodec() {}

        static byte[] encode(byte rpc, byte[] rawKey) {
            byte[] out = new byte[2 + rawKey.length];
            out[0] = VERSION;
            out[1] = rpc;
            System.arraycopy(rawKey, 0, out, 2, rawKey.length);
            return out;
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
