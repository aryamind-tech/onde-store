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

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import io.onde.proto.query.EventTypeFilter;
import io.onde.proto.query.Filter;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryComposedRequest;
import io.onde.proto.query.QueryEventsResponse;
import io.onde.proto.query.SequenceFilter;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.index.IndexManager;
import io.onde.store.internal.index.RocksDbIndex;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies that {@link BackupQueryServiceImpl} rejects RPCs with {@code UNAVAILABLE} before
 * promotion and routes to the installed {@link OndeQueryServiceImpl} delegate after promotion.
 *
 * <p>Mirrors the {@code BackupNodeServiceImpl} gate semantics (F-STORE-QUERY-1 A4).
 */
class BackupQueryServiceImplTest {

    @TempDir Path tmp;

    @Test
    void composedRejectsWithUnavailableBeforePromotion() {
        AtomicBoolean promoted = new AtomicBoolean(false);
        BackupQueryServiceImpl service = new BackupQueryServiceImpl(promoted);

        Capture cap = new Capture();
        service.queryComposed(
                QueryComposedRequest.newBuilder()
                        .setProducerId("any")
                        .setFirst(
                                Filter.newBuilder()
                                        .setEventType(
                                                EventTypeFilter.newBuilder().setEventType("evt")))
                        .setSecond(
                                Filter.newBuilder()
                                        .setSequence(
                                                SequenceFilter.newBuilder()
                                                        .setFromSeq(0L)
                                                        .setToSeq(100L)))
                        .build(),
                cap);

        assertThat(cap.err.get()).isInstanceOf(StatusRuntimeException.class);
        StatusRuntimeException sre = (StatusRuntimeException) cap.err.get();
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
    }

    @Test
    void rejectsWithUnavailableBeforePromotion() {
        AtomicBoolean promoted = new AtomicBoolean(false);
        BackupQueryServiceImpl service = new BackupQueryServiceImpl(promoted);

        Capture cap = new Capture();
        service.queryByEventType(
                QueryByEventTypeRequest.newBuilder()
                        .setProducerId("any")
                        .setEventType("evt")
                        .build(),
                cap);

        assertThat(cap.err.get()).isInstanceOf(StatusRuntimeException.class);
        StatusRuntimeException sre = (StatusRuntimeException) cap.err.get();
        assertThat(sre.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(sre.getStatus().getDescription()).contains("backup");
    }

    @Test
    void routesToDelegateAfterPromotion() throws IOException {
        // Build a real producer + index + delegate so the post-promotion path actually returns
        // a structured response (not a stubbed value).
        String producerId = "promoted-backup";
        KeyPair kp = new KeyManager().generateKeyPair();
        ProducerContext producer =
                ProducerContext.open(tmp.resolve("data"), producerId, 0, 64L * 1024 * 1024, kp);
        try (RocksDbIndex idx = new RocksDbIndex(tmp.resolve("idx"));
                IndexManager mgr = new IndexManager(idx, 0L, false)) {
            producer.attachIndexManager(mgr);
            mgr.recordPrimaryAppend(repeated((byte) 0x42), "evt", 100L, repeated((byte) 0xAA));

            AtomicBoolean promoted = new AtomicBoolean(false);
            BackupQueryServiceImpl service = new BackupQueryServiceImpl(promoted);
            // Promotion sequence (mirrors operations.md): install delegate THEN flip flag.
            service.installDelegate(new OndeQueryServiceImpl(producer));
            promoted.set(true);

            Capture cap = new Capture();
            service.queryByEventType(
                    QueryByEventTypeRequest.newBuilder()
                            .setProducerId(producerId)
                            .setEventType("evt")
                            .setFromHlc(0L)
                            .setToHlc(1000L)
                            .build(),
                    cap);

            assertThat(cap.err.get()).isNull();
            assertThat(cap.value.get()).isNotNull();
            assertThat(cap.value.get().getEventHashesCount()).isEqualTo(1);
        } finally {
            producer.close();
        }
    }

    private static byte[] repeated(byte b) {
        byte[] out = new byte[32];
        java.util.Arrays.fill(out, b);
        return out;
    }

    private static final class Capture implements StreamObserver<QueryEventsResponse> {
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
    }
}
