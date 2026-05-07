/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */

/**
 * Server-side content fetching for by-reference events (PM.01, spec v2.4).
 *
 * <p>Onde Store accepts both inline and by-reference events on the write path (the SDK's {@code
 * .contentRef(...)} builder routes through {@link
 * io.onde.store.producer.ProducerContext#writeRefEvent}). On the read path, customers normally
 * receive events as-is and resolve content themselves via the URIs in their {@code ContentRef}s.
 *
 * <p>{@link io.onde.store.content.EventContentFetcher} is the optional "assisted fetch" surface —
 * the customer hands the store an event hash, and the store resolves+verifies the content on their
 * behalf. This is convenient for thin clients and audit dashboards that don't want to embed the
 * {@code ContentResolver} SPI themselves.
 *
 * <p>The transport binding (gRPC {@code FetchEventContent} RPC, REST {@code GET
 * /events/{id}/content}) is a follow-up that wraps {@code EventContentFetcher} — the service layer
 * here is deliberately transport-agnostic.
 */
package io.onde.store.content;
