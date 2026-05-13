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

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.onde.proto.query.CountByEventTypeRequest;
import io.onde.proto.query.CountBySchemaRequest;
import io.onde.proto.query.CountBySequenceRequest;
import io.onde.proto.query.CountResponse;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryBySchemaRequest;
import io.onde.proto.query.QueryBySequenceRequest;
import io.onde.proto.query.QueryEventsResponse;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.index.IndexManager;
import io.onde.store.internal.index.RocksDbIndex;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Unit tests for {@link OndeQueryServiceImpl} covering the three F-STORE-QUERY-1 RPCs.
 *
 * <p>Each test exercises the handler against a real {@link ProducerContext} with a real {@link
 * IndexManager} attached — the cost is small (an in-process RocksDB per @TempDir) and the gain is
 * full validation of the index-read path including cursor stability.
 */
class OndeQueryServiceImplTest {

    private static final String PRODUCER = "query-test-producer";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;
    private static final byte[] SCHEMA_A = repeated((byte) 0xAA);

    @TempDir Path tmp;

    private ProducerContext producer;
    private IndexManager indexManager;
    private RocksDbIndex index;
    private OndeQueryServiceImpl service;

    @BeforeEach
    void setUp() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        producer = ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp);
        index = new RocksDbIndex(tmp.resolve("idx"));
        indexManager = new IndexManager(index, 0L, false);
        producer.attachIndexManager(indexManager);
        service = new OndeQueryServiceImpl(producer);
    }

    @AfterEach
    void tearDown() throws IOException {
        if (indexManager != null) indexManager.close();
        if (index != null) index.close();
        if (producer != null) producer.close();
    }

    // -----------------------------------------------------------------
    // Happy paths
    // -----------------------------------------------------------------

    @Test
    void queryByEventTypeReturnsMatchingHashes() {
        indexManager.recordPrimaryAppend(
                repeated((byte) 0x01), "payment.processed", 100L, SCHEMA_A);
        indexManager.recordPrimaryAppend(
                repeated((byte) 0x02), "payment.processed", 200L, SCHEMA_A);
        indexManager.recordPrimaryAppend(repeated((byte) 0x03), "order.placed", 150L, SCHEMA_A);

        QueryEventsResponse out =
                invokeByEventType(
                        QueryByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("payment.processed")
                                .setFromHlc(0L)
                                .setToHlc(1000L)
                                .build());

        assertThat(out.getEventHashesCount()).isEqualTo(2);
        assertThat(out.getEventHashes(0).toByteArray()).containsExactly(repeated((byte) 0x01));
        assertThat(out.getEventHashes(1).toByteArray()).containsExactly(repeated((byte) 0x02));
        assertThat(out.getNextCursor().isEmpty()).isTrue();
        assertThat(out.getThrottleHint()).isEqualTo(QueryEventsResponse.QueryThrottleHint.NONE);
    }

    @Test
    void queryBySequenceReturnsRange() {
        for (int i = 0; i < 10; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) i), "t", i, SCHEMA_A);
        }

        QueryEventsResponse out =
                invokeBySeq(
                        QueryBySequenceRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setFromSeq(2L)
                                .setToSeq(5L)
                                .build());

        assertThat(out.getEventHashesCount()).isEqualTo(4);
    }

    @Test
    void queryBySchemaReturnsMatchingHashes() {
        byte[] schemaB = repeated((byte) 0xBB);
        indexManager.recordPrimaryAppend(repeated((byte) 0x10), "t", 100L, SCHEMA_A);
        indexManager.recordPrimaryAppend(repeated((byte) 0x11), "t", 200L, SCHEMA_A);
        indexManager.recordPrimaryAppend(repeated((byte) 0x12), "t", 150L, schemaB);

        QueryEventsResponse out =
                invokeBySchema(
                        QueryBySchemaRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setSchemaHash(ByteString.copyFrom(SCHEMA_A))
                                .setFromHlc(0L)
                                .setToHlc(1000L)
                                .build());

        assertThat(out.getEventHashesCount()).isEqualTo(2);
    }

    // -----------------------------------------------------------------
    // Pagination
    // -----------------------------------------------------------------

    @Test
    void pageThroughByEventTypeUsingCursor() {
        // 250 events at sequential HLCs; page_size 100 → 3 pages (100 + 100 + 50).
        for (int i = 0; i < 250; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) (i % 256)), "evt", i, SCHEMA_A);
        }

        List<byte[]> collected = new ArrayList<>();
        ByteString cursor = ByteString.EMPTY;
        int pageCount = 0;
        while (true) {
            QueryEventsResponse out =
                    invokeByEventType(
                            QueryByEventTypeRequest.newBuilder()
                                    .setProducerId(PRODUCER)
                                    .setEventType("evt")
                                    .setFromHlc(0L)
                                    .setToHlc(Long.MAX_VALUE)
                                    .setPageSize(100)
                                    .setCursor(cursor)
                                    .build());
            for (ByteString h : out.getEventHashesList()) {
                collected.add(h.toByteArray());
            }
            pageCount++;
            if (out.getNextCursor().isEmpty()) {
                break;
            }
            cursor = out.getNextCursor();
            if (pageCount > 10) {
                throw new AssertionError("paged more than expected — cursor never exhausted");
            }
        }
        assertThat(collected).hasSize(250);
        assertThat(pageCount).isEqualTo(3);
    }

    @Test
    void cursorIsOpaqueAndCarriesVersionPlusRpcDiscriminator() {
        for (int i = 0; i < 150; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) (i % 256)), "evt", i, SCHEMA_A);
        }
        QueryEventsResponse out =
                invokeByEventType(
                        QueryByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("evt")
                                .setFromHlc(0L)
                                .setToHlc(Long.MAX_VALUE)
                                .setPageSize(100)
                                .build());
        assertThat(out.getNextCursor().isEmpty()).isFalse();
        // [version=0x01][rpc=0x01=BY_EVENT_TYPE][raw RocksDB key bytes]
        assertThat(out.getNextCursor().byteAt(0)).isEqualTo((byte) 0x01);
        assertThat(out.getNextCursor().byteAt(1))
                .isEqualTo(OndeQueryServiceImpl.CursorCodec.RPC_BY_EVENT_TYPE);
    }

    // -----------------------------------------------------------------
    // expand_payload (default-false behaviour at handler level — real
    // events resolution is in OndeQueryServiceIntegrationTest because
    // the unit-test corpus is index-only, not chain-backed)
    // -----------------------------------------------------------------

    @Test
    void expandPayloadDefaultFalseLeavesEventsListEmpty() {
        indexManager.recordPrimaryAppend(repeated((byte) 0x01), "evt", 100L, SCHEMA_A);

        QueryEventsResponse out =
                invokeByEventType(
                        QueryByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("evt")
                                .build());
        assertThat(out.getEventHashesCount()).isEqualTo(1);
        assertThat(out.getEventsCount()).isZero();
    }

    @Test
    void expandPayloadTrueWithIndexOnlyCorpusReturnsEventHashesButZeroEvents() {
        // Index-only corpus (no chain-backed events). expand_payload=true should still
        // return hashes; the chain walk finds no matching events and returns events list
        // smaller than hashes list — documented LSM edge case.
        indexManager.recordPrimaryAppend(repeated((byte) 0x01), "evt", 100L, SCHEMA_A);

        QueryEventsResponse out =
                invokeByEventType(
                        QueryByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("evt")
                                .setExpandPayload(true)
                                .build());
        assertThat(out.getEventHashesCount()).isEqualTo(1);
        assertThat(out.getEventsCount()).isZero();
    }

    // -----------------------------------------------------------------
    // COUNT RPCs (Bloc 3)
    // -----------------------------------------------------------------

    @Test
    void countByEventTypeReturnsExactMatchCount() {
        for (int i = 0; i < 7; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) i), "payment.processed", i, SCHEMA_A);
        }
        for (int i = 0; i < 3; i++) {
            indexManager.recordPrimaryAppend(
                    repeated((byte) (50 + i)), "order.placed", i, SCHEMA_A);
        }

        CountResponse out =
                invokeCountByEventType(
                        CountByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("payment.processed")
                                .build());
        assertThat(out.getCount()).isEqualTo(7L);
        assertThat(out.getApproximate()).isFalse();
    }

    @Test
    void countBySequenceRangeReturnsExactCount() {
        for (int i = 0; i < 20; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) i), "evt", i, SCHEMA_A);
        }

        CountResponse out =
                invokeCountBySequence(
                        CountBySequenceRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setFromSeq(5L)
                                .setToSeq(14L)
                                .build());
        assertThat(out.getCount()).isEqualTo(10L);
    }

    @Test
    void countBySchemaReturnsExactMatchCount() {
        byte[] schemaB = repeated((byte) 0xBB);
        for (int i = 0; i < 12; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) i), "evt", i, SCHEMA_A);
        }
        for (int i = 0; i < 5; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) (50 + i)), "evt", i, schemaB);
        }

        CountResponse out =
                invokeCountBySchema(
                        CountBySchemaRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setSchemaHash(ByteString.copyFrom(SCHEMA_A))
                                .build());
        assertThat(out.getCount()).isEqualTo(12L);
    }

    @Test
    void countOverEmptyRangeReturnsZero() {
        indexManager.recordPrimaryAppend(repeated((byte) 0x01), "evt", 100L, SCHEMA_A);

        CountResponse out =
                invokeCountByEventType(
                        CountByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("never-emitted")
                                .build());
        assertThat(out.getCount()).isZero();
    }

    @Test
    void countByEventTypeRejectsEmptyEventType() {
        StatusRuntimeException err =
                expectCountError(
                        () ->
                                invokeCountByEventType(
                                        CountByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("")
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void countBySchemaRejectsWrongLength() {
        StatusRuntimeException err =
                expectCountError(
                        () ->
                                invokeCountBySchema(
                                        CountBySchemaRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setSchemaHash(ByteString.copyFrom(new byte[16]))
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    // -----------------------------------------------------------------
    // Validation paths
    // -----------------------------------------------------------------

    @Test
    void emptyEventTypeIsInvalidArgument() {
        StatusRuntimeException err =
                expectError(
                        () ->
                                invokeByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("")
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void mismatchedProducerIdIsNotFound() {
        StatusRuntimeException err =
                expectError(
                        () ->
                                invokeByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId("not-the-producer")
                                                .setEventType("evt")
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.NOT_FOUND);
    }

    @Test
    void invalidHlcRangeIsInvalidArgument() {
        StatusRuntimeException err =
                expectError(
                        () ->
                                invokeByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setFromHlc(1000L)
                                                .setToHlc(500L)
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void pageSizeExceedingMaxIsInvalidArgument() {
        StatusRuntimeException err =
                expectError(
                        () ->
                                invokeByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setPageSize(10_000)
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void cursorRpcMismatchIsInvalidArgument() {
        // Encode a cursor with the SEQUENCE discriminator and pass it to BY_EVENT_TYPE.
        for (int i = 0; i < 150; i++) {
            indexManager.recordPrimaryAppend(repeated((byte) (i % 256)), "evt", i, SCHEMA_A);
        }
        QueryEventsResponse seqOut =
                invokeBySeq(
                        QueryBySequenceRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setFromSeq(0L)
                                .setToSeq(Long.MAX_VALUE)
                                .setPageSize(100)
                                .build());
        assertThat(seqOut.getNextCursor().isEmpty()).isFalse();
        ByteString seqCursor = seqOut.getNextCursor();

        StatusRuntimeException err =
                expectError(
                        () ->
                                invokeByEventType(
                                        QueryByEventTypeRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setEventType("evt")
                                                .setCursor(seqCursor)
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(err.getStatus().getDescription()).contains("RPC discriminator");
    }

    @Test
    void schemaHashWrongLengthIsInvalidArgument() {
        StatusRuntimeException err =
                expectError(
                        () ->
                                invokeBySchema(
                                        QueryBySchemaRequest.newBuilder()
                                                .setProducerId(PRODUCER)
                                                .setSchemaHash(ByteString.copyFrom(new byte[16]))
                                                .build()));
        assertThat(err.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    }

    @Test
    void emptyResultReturnsEmptyHashesAndEmptyCursor() {
        QueryEventsResponse out =
                invokeByEventType(
                        QueryByEventTypeRequest.newBuilder()
                                .setProducerId(PRODUCER)
                                .setEventType("never-emitted")
                                .build());
        assertThat(out.getEventHashesCount()).isZero();
        assertThat(out.getNextCursor().isEmpty()).isTrue();
    }

    @Test
    void missingIndexManagerIsFailedPrecondition() throws IOException {
        // Build a producer WITHOUT attaching an IndexManager.
        KeyPair kp = new KeyManager().generateKeyPair();
        ProducerContext bare =
                ProducerContext.open(tmp.resolve("bare"), "bare", 0, SEGMENT_SIZE, kp);
        try {
            OndeQueryServiceImpl bareService = new OndeQueryServiceImpl(bare);
            CollectingObserver obs = new CollectingObserver();
            bareService.queryByEventType(
                    QueryByEventTypeRequest.newBuilder()
                            .setProducerId("bare")
                            .setEventType("evt")
                            .build(),
                    obs);
            assertThat(obs.err.get()).isNotNull();
            StatusRuntimeException sre = (StatusRuntimeException) obs.err.get();
            assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
        } finally {
            bare.close();
        }
    }

    // -----------------------------------------------------------------
    // Test plumbing
    // -----------------------------------------------------------------

    private QueryEventsResponse invokeByEventType(QueryByEventTypeRequest req) {
        CollectingObserver obs = new CollectingObserver();
        service.queryByEventType(req, obs);
        return obs.unwrap();
    }

    private QueryEventsResponse invokeBySeq(QueryBySequenceRequest req) {
        CollectingObserver obs = new CollectingObserver();
        service.queryBySequence(req, obs);
        return obs.unwrap();
    }

    private QueryEventsResponse invokeBySchema(QueryBySchemaRequest req) {
        CollectingObserver obs = new CollectingObserver();
        service.queryBySchema(req, obs);
        return obs.unwrap();
    }

    private CountResponse invokeCountByEventType(CountByEventTypeRequest req) {
        CountObserver obs = new CountObserver();
        service.countByEventType(req, obs);
        return obs.unwrap();
    }

    private CountResponse invokeCountBySequence(CountBySequenceRequest req) {
        CountObserver obs = new CountObserver();
        service.countBySequence(req, obs);
        return obs.unwrap();
    }

    private CountResponse invokeCountBySchema(CountBySchemaRequest req) {
        CountObserver obs = new CountObserver();
        service.countBySchema(req, obs);
        return obs.unwrap();
    }

    private StatusRuntimeException expectCountError(Runnable r) {
        try {
            r.run();
            throw new AssertionError("expected an error but call completed successfully");
        } catch (AssertionError e) {
            Throwable cause = e.getCause();
            if (cause instanceof StatusRuntimeException sre) {
                return sre;
            }
            throw e;
        }
    }

    private StatusRuntimeException expectError(Runnable r) {
        try {
            r.run();
            throw new AssertionError("expected an error but call completed successfully");
        } catch (AssertionError e) {
            // The CollectingObserver throws this when an error was emitted instead of a value.
            Throwable cause = e.getCause();
            if (cause instanceof StatusRuntimeException sre) {
                return sre;
            }
            throw e;
        }
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        java.util.Arrays.fill(out, b);
        return out;
    }

    /**
     * Captures the first {@code onNext} and any {@code onError} for synchronous-handler tests. The
     * query RPCs are unary and run on the calling thread (no executor), so this is safe.
     */
    private static final class CollectingObserver implements StreamObserver<QueryEventsResponse> {
        final AtomicReference<QueryEventsResponse> value = new AtomicReference<>();
        final AtomicReference<Throwable> err = new AtomicReference<>();

        @Override
        public void onNext(QueryEventsResponse v) {
            value.set(v);
        }

        @Override
        public void onError(Throwable t) {
            err.set(t);
        }

        @Override
        public void onCompleted() {}

        QueryEventsResponse unwrap() {
            if (err.get() != null) {
                AssertionError ae = new AssertionError("RPC emitted error");
                ae.initCause(err.get());
                throw ae;
            }
            if (value.get() == null) {
                throw new AssertionError("RPC produced neither a value nor an error");
            }
            return value.get();
        }
    }

    /** Same shape as {@link CollectingObserver} but for the Count RPCs. */
    private static final class CountObserver implements StreamObserver<CountResponse> {
        final AtomicReference<CountResponse> value = new AtomicReference<>();
        final AtomicReference<Throwable> err = new AtomicReference<>();

        @Override
        public void onNext(CountResponse v) {
            value.set(v);
        }

        @Override
        public void onError(Throwable t) {
            err.set(t);
        }

        @Override
        public void onCompleted() {}

        CountResponse unwrap() {
            if (err.get() != null) {
                AssertionError ae = new AssertionError("Count RPC emitted error");
                ae.initCause(err.get());
                throw ae;
            }
            if (value.get() == null) {
                throw new AssertionError("Count RPC produced neither a value nor an error");
            }
            return value.get();
        }
    }
}
