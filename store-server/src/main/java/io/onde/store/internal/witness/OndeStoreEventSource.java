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
package io.onde.store.internal.witness;

import io.onde.protocol.event.OndeEvent;
import io.onde.store.producer.ProducerContext;
import io.onde.verify.gen.EventSource;
import io.onde.verify.spec.SchemaRegistry;
import java.security.PublicKey;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Spliterators;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Native Mode {@link EventSource}: bridges Onde Store's runtime ({@link ProducerContext}, the
 * producer's signing key, the schema registry projection) into the storage-agnostic interface that
 * {@link NativeProofGenerator} consumes.
 *
 * <p>The bridge is deliberately thin. Constructing one of these requires the caller to have already
 * opened the {@link ProducerContext} that owns the data and to have already loaded the producer's
 * public key — both expensive resources whose lifecycle is owned by the caller (the CLI subcommand
 * or an integration test). This keeps the witness package free of producer-context setup logic that
 * already lives elsewhere in onde-store.
 *
 * <p>Threading: the underlying {@link ProducerContext#events()} iterator is single-writer-safe;
 * concurrent {@link #events} invocations on the same instance are NOT thread-safe.
 */
public final class OndeStoreEventSource implements EventSource {

    private final ProducerContext context;
    private final PublicKey publicKey;
    private final SchemaRegistry schemaRegistry;

    public OndeStoreEventSource(
            ProducerContext context, PublicKey publicKey, SchemaRegistry schemaRegistry) {
        this.context = Objects.requireNonNull(context, "context");
        this.publicKey = Objects.requireNonNull(publicKey, "publicKey");
        this.schemaRegistry = Objects.requireNonNull(schemaRegistry, "schemaRegistry");
    }

    @Override
    public Stream<OndeEvent> events(String producerId, long fromHlc, long toHlc) {
        Objects.requireNonNull(producerId, "producerId");
        if (fromHlc < 0 || toHlc < 0) {
            throw new IllegalArgumentException("HLC bounds must be non-negative");
        }
        if (fromHlc > toHlc) {
            throw new IllegalArgumentException("fromHlc > toHlc: " + fromHlc + " > " + toHlc);
        }
        if (!producerId.equals(context.producerId())) {
            throw new IllegalArgumentException(
                    "this EventSource owns producer "
                            + context.producerId()
                            + ", not "
                            + producerId);
        }

        Iterator<OndeEvent> raw = context.events();
        return StreamSupport.stream(
                        Spliterators.spliteratorUnknownSize(raw, 0), /* parallel= */ false)
                .filter(e -> e.hlc() >= fromHlc && e.hlc() <= toHlc);
    }

    @Override
    public PublicKey publicKeyFor(String producerId) {
        Objects.requireNonNull(producerId, "producerId");
        if (!producerId.equals(context.producerId())) {
            throw new NoSuchElementException(
                    "this EventSource owns producer "
                            + context.producerId()
                            + ", not "
                            + producerId);
        }
        return publicKey;
    }

    @Override
    public SchemaRegistry schemaRegistry() {
        return schemaRegistry;
    }
}
