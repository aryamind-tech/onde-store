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

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.onde.proto.query.CountByEventTypeRequest;
import io.onde.proto.query.CountBySchemaRequest;
import io.onde.proto.query.CountBySequenceRequest;
import io.onde.proto.query.CountResponse;
import io.onde.proto.query.OndeQueryServiceGrpc;
import io.onde.proto.query.QueryByEventTypeRequest;
import io.onde.proto.query.QueryBySchemaRequest;
import io.onde.proto.query.QueryBySequenceRequest;
import io.onde.proto.query.QueryComposedRequest;
import io.onde.proto.query.QueryEventsResponse;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Backup-side variant of {@link OndeQueryServiceImpl}. Rejects all RPCs with {@code UNAVAILABLE}
 * until the node is promoted to primary; after promotion, delegates to a real
 * {@link OndeQueryServiceImpl}.
 *
 * <p>Mirrors the gating shape of {@link BackupNodeServiceImpl#pull} (F-STORE-QUERY-1 design A4,
 * F3 option γ default). When F-STORE-QUERY-3 graduates to option α (follower-reads), this class
 * is the natural place to relax the gate per RPC.
 */
public final class BackupQueryServiceImpl extends OndeQueryServiceGrpc.OndeQueryServiceImplBase {

    private final AtomicBoolean promoted;
    private volatile OndeQueryServiceImpl delegate;

    public BackupQueryServiceImpl(AtomicBoolean promoted) {
        this.promoted = Objects.requireNonNull(promoted, "promoted");
    }

    /**
     * After promotion the new primary installs its real delegate so subsequent queries route
     * through {@link OndeQueryServiceImpl}. Must be called from the promotion path BEFORE the
     * {@code promoted} flag flips so callers don't race a flipped-but-null delegate.
     */
    public void installDelegate(OndeQueryServiceImpl delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public void queryByEventType(
            QueryByEventTypeRequest request, StreamObserver<QueryEventsResponse> response) {
        if (rejectIfBackup(response)) {
            return;
        }
        delegate.queryByEventType(request, response);
    }

    @Override
    public void queryBySequence(
            QueryBySequenceRequest request, StreamObserver<QueryEventsResponse> response) {
        if (rejectIfBackup(response)) {
            return;
        }
        delegate.queryBySequence(request, response);
    }

    @Override
    public void queryBySchema(
            QueryBySchemaRequest request, StreamObserver<QueryEventsResponse> response) {
        if (rejectIfBackup(response)) {
            return;
        }
        delegate.queryBySchema(request, response);
    }

    @Override
    public void queryComposed(
            QueryComposedRequest request, StreamObserver<QueryEventsResponse> response) {
        if (rejectIfBackup(response)) {
            return;
        }
        delegate.queryComposed(request, response);
    }

    @Override
    public void countByEventType(
            CountByEventTypeRequest request, StreamObserver<CountResponse> response) {
        if (rejectIfBackupCount(response)) return;
        delegate.countByEventType(request, response);
    }

    @Override
    public void countBySequence(
            CountBySequenceRequest request, StreamObserver<CountResponse> response) {
        if (rejectIfBackupCount(response)) return;
        delegate.countBySequence(request, response);
    }

    @Override
    public void countBySchema(
            CountBySchemaRequest request, StreamObserver<CountResponse> response) {
        if (rejectIfBackupCount(response)) return;
        delegate.countBySchema(request, response);
    }

    private boolean rejectIfBackupCount(StreamObserver<CountResponse> response) {
        if (!promoted.get() || delegate == null) {
            response.onError(
                    Status.UNAVAILABLE
                            .withDescription(
                                    "this node is a backup — query the primary "
                                            + "(F-STORE-QUERY-1 A4 — primary-only routing)")
                            .asRuntimeException());
            return true;
        }
        return false;
    }

    private boolean rejectIfBackup(StreamObserver<QueryEventsResponse> response) {
        if (!promoted.get() || delegate == null) {
            response.onError(
                    Status.UNAVAILABLE
                            .withDescription(
                                    "this node is a backup — query the primary "
                                            + "(F-STORE-QUERY-1 A4 — primary-only routing)")
                            .asRuntimeException());
            return true;
        }
        return false;
    }
}
