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
package io.onde.store.query;

import io.onde.store.internal.index.RocksDbIndex;
import java.util.List;
import java.util.Objects;

/**
 * Fluent builder for queries against the embedded query index (D45.4, prompt 09.09). Returns {@link
 * QueryResult} containing primary-event hashes only — caller fetches full events via existing
 * chain-read APIs.
 *
 * <h2>v0.1.0 query primitives</h2>
 *
 * <p>Three filters ship at v0.1.0, each backed by a RocksDB column family (D45.1):
 *
 * <pre>{@code
 * // By event type + time range (cf_type_time)
 * QueryResult r = onde.query(log)
 *     .eventType("payment.processed")
 *     .fromHlc(t1)
 *     .toHlc(t2)
 *     .execute();
 *
 * // By producer sequence range (cf_seq)
 * QueryResult r = onde.query(log)
 *     .fromSeq(s1)
 *     .toSeq(s2)
 *     .execute();
 *
 * // By schema hash + time range (cf_schema)
 * QueryResult r = onde.query(log)
 *     .schemaHash(sh)
 *     .fromHlc(t1)
 *     .toHlc(t2)
 *     .execute();
 * }</pre>
 *
 * <h2>EXTENSIBILITY (D45.4)</h2>
 *
 * <p>The current v0.1.0 surface includes {@code .eventType(String)}, {@code .fromHlc(long)} /
 * {@code .toHlc(long)}, {@code .fromSeq(long)} / {@code .toSeq(long)}, and {@code
 * .schemaHash(byte[])}. Future v0.2.0+ filter methods may be added — for example {@code
 * .producerKeyFingerprint(byte[])}, {@code .correlationId(String)}, or {@code
 * .payloadHash(byte[])}. New filter methods imply new column families; the extension pattern is
 * **additive new builder method + new column family**, not API breakage. Existing callers continue
 * to work without modification when new filters land.
 *
 * <h2>Validation</h2>
 *
 * <p>The builder validates:
 *
 * <ul>
 *   <li>At least one of {@code eventType}, {@code schemaHash}, or {@code fromSeq}/{@code toSeq}
 *       must be set before {@link #execute()}.
 *   <li>Conflicting filters fail at {@link #execute()} — e.g. setting both an {@code eventType} and
 *       a {@code fromSeq} (the underlying CFs cover orthogonal access patterns; combining two would
 *       either require an intersection or pick one arbitrarily).
 *   <li>Inverted ranges ({@code fromHlc &gt; toHlc}, {@code fromSeq &gt; toSeq}) are rejected.
 * </ul>
 *
 * <p>One {@link QueryBuilder} instance corresponds to one {@link #execute()} call. After the first
 * {@code execute}, the builder is consumed — re-using throws.
 */
public final class QueryBuilder {

    private final RocksDbIndex index;

    private String eventType;
    private byte[] schemaHash;
    // HLC defaults to non-negative range — HLC is conceptually a positive timestamp (physical
    // time + logical counter, never below zero in practice). Defaulting to 0 / Long.MAX_VALUE
    // keeps the unsigned-lex byte order aligned with numeric order when the caller omits bounds.
    private long fromHlc = 0L;
    private long toHlc = Long.MAX_VALUE;
    private boolean hlcLowerSet;
    private boolean hlcUpperSet;
    private Long fromSeq;
    private Long toSeq;
    private boolean executed;

    /**
     * Construct a builder against {@code index}. Public-API consumers obtain one via {@code
     * OndeNodeServer.query(...)}; tests can construct directly.
     */
    public QueryBuilder(RocksDbIndex index) {
        this.index = Objects.requireNonNull(index, "index");
    }

    /**
     * Restrict to events of the given domain type. Combine with {@link #fromHlc(long)} / {@link
     * #toHlc(long)} to bound the time range. Backed by {@code cf_type_time}.
     */
    public QueryBuilder eventType(String eventType) {
        Objects.requireNonNull(eventType, "eventType");
        if (eventType.isEmpty()) {
            throw new IllegalArgumentException("eventType must not be empty");
        }
        this.eventType = eventType;
        return this;
    }

    /**
     * Restrict to events with the given 32-byte schema fingerprint. Combine with {@link
     * #fromHlc(long)} / {@link #toHlc(long)}. Backed by {@code cf_schema}.
     */
    public QueryBuilder schemaHash(byte[] schemaHash) {
        Objects.requireNonNull(schemaHash, "schemaHash");
        if (schemaHash.length != 32) {
            throw new IllegalArgumentException(
                    "schemaHash must be 32 bytes, got " + schemaHash.length);
        }
        this.schemaHash = schemaHash.clone();
        return this;
    }

    /** Inclusive HLC lower bound. Default: no lower bound (Long.MIN_VALUE). */
    public QueryBuilder fromHlc(long fromHlc) {
        this.fromHlc = fromHlc;
        this.hlcLowerSet = true;
        return this;
    }

    /** Inclusive HLC upper bound. Default: no upper bound (Long.MAX_VALUE). */
    public QueryBuilder toHlc(long toHlc) {
        this.toHlc = toHlc;
        this.hlcUpperSet = true;
        return this;
    }

    /** Inclusive producer-sequence lower bound. Triggers cf_seq lookup. */
    public QueryBuilder fromSeq(long fromSeq) {
        if (fromSeq < 0) {
            throw new IllegalArgumentException("fromSeq must be non-negative: " + fromSeq);
        }
        this.fromSeq = fromSeq;
        return this;
    }

    /** Inclusive producer-sequence upper bound. Triggers cf_seq lookup. */
    public QueryBuilder toSeq(long toSeq) {
        if (toSeq < 0) {
            throw new IllegalArgumentException("toSeq must be non-negative: " + toSeq);
        }
        this.toSeq = toSeq;
        return this;
    }

    /**
     * Execute the configured query. Validates that exactly one filter primitive is set; throws on
     * conflict, missing filter, or inverted range. The builder is single-use after this call.
     */
    public QueryResult execute() {
        if (executed) {
            throw new IllegalStateException("QueryBuilder is single-use; create a new instance");
        }
        executed = true;

        boolean hasEventType = eventType != null;
        boolean hasSchema = schemaHash != null;
        boolean hasSeq = fromSeq != null || toSeq != null;
        int activeFilters = (hasEventType ? 1 : 0) + (hasSchema ? 1 : 0) + (hasSeq ? 1 : 0);
        if (activeFilters == 0) {
            throw new IllegalArgumentException(
                    "at least one filter must be set (eventType, schemaHash, or seq range)");
        }
        if (activeFilters > 1) {
            throw new IllegalArgumentException(
                    "conflicting filters set; v0.1.0 supports exactly one of:"
                            + " eventType+time, schemaHash+time, or seq range");
        }

        if (hasEventType) {
            return executeByEventType();
        }
        if (hasSchema) {
            return executeBySchema();
        }
        return executeBySeq();
    }

    private QueryResult executeByEventType() {
        long lo = hlcLowerSet ? fromHlc : 0L;
        long hi = hlcUpperSet ? toHlc : Long.MAX_VALUE;
        if (lo > hi) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + lo + " > " + hi);
        }
        List<byte[]> hashes = index.getByEventType(eventType, lo, hi);
        return new QueryResult(hashes, QueryResult.QueryFilter.BY_EVENT_TYPE_AND_TIME);
    }

    private QueryResult executeBySchema() {
        long lo = hlcLowerSet ? fromHlc : 0L;
        long hi = hlcUpperSet ? toHlc : Long.MAX_VALUE;
        if (lo > hi) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + lo + " > " + hi);
        }
        List<byte[]> hashes = index.getBySchema(schemaHash, lo, hi);
        return new QueryResult(hashes, QueryResult.QueryFilter.BY_SCHEMA_AND_TIME);
    }

    private QueryResult executeBySeq() {
        long lo = fromSeq != null ? fromSeq : 0L;
        long hi = toSeq != null ? toSeq : Long.MAX_VALUE;
        if (lo > hi) {
            throw new IllegalArgumentException("fromSeq > toSeq: " + lo + " > " + hi);
        }
        List<byte[]> hashes = index.getBySeq(lo, hi);
        return new QueryResult(hashes, QueryResult.QueryFilter.BY_SEQUENCE_RANGE);
    }
}
