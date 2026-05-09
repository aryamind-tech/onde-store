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

import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

/**
 * Immutable result of a {@link QueryBuilder#execute()} call (D45.4 / D45.7, prompt 09.09). Contains
 * the matching primary-event hashes plus result-set metadata.
 *
 * <p>The query API returns hashes only — never full event bytes. To fetch full events, the caller
 * passes each hash to the existing chain-read APIs (typically {@code ProducerContext.events()}
 * streaming + filter, or the consumer-pull RPC).
 *
 * <h2>Iteration order</h2>
 *
 * <p>Hashes are returned in the order they appear in the underlying RocksDB column family — see
 * {@link QueryBuilder} for per-primitive specifics.
 */
public record QueryResult(List<byte[]> eventHashes, QueryFilter filter)
        implements Iterable<byte[]> {

    public QueryResult {
        Objects.requireNonNull(eventHashes, "eventHashes");
        Objects.requireNonNull(filter, "filter");
        eventHashes = List.copyOf(eventHashes);
    }

    /** Empty result set — convenience for callers that need to short-circuit. */
    public static QueryResult empty(QueryFilter filter) {
        return new QueryResult(Collections.emptyList(), filter);
    }

    /** Number of hashes returned. */
    public int size() {
        return eventHashes.size();
    }

    /** True if no hashes matched. */
    public boolean isEmpty() {
        return eventHashes.isEmpty();
    }

    @Override
    public Iterator<byte[]> iterator() {
        return eventHashes.iterator();
    }

    /**
     * Filter discriminator describing which v0.1.0 primitive produced this result. Future extension
     * primitives (D45.4) add new enum values; consumers MUST handle the {@code default} case to
     * remain forward-compatible.
     */
    public enum QueryFilter {
        /** {@link QueryBuilder#eventType(String)} + {@code fromHlc} / {@code toHlc}. */
        BY_EVENT_TYPE_AND_TIME,
        /** {@link QueryBuilder#fromSeq(long)} / {@code toSeq(long)}. */
        BY_SEQUENCE_RANGE,
        /** {@link QueryBuilder#schemaHash(byte[])} + {@code fromHlc} / {@code toHlc}. */
        BY_SCHEMA_AND_TIME
    }
}
