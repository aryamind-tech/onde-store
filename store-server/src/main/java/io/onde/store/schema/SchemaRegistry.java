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
package io.onde.store.schema;

import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.schema.SchemaEventCodec;
import io.onde.protocol.schema.SchemaEvolutionException;
import io.onde.protocol.schema.SchemaEvolutionValidator;
import io.onde.protocol.schema.SchemaHandle;
import io.onde.protocol.schema.SchemaProducerId;
import io.onde.protocol.schema.proto.SchemaEvent;
import io.onde.store.internal.schema.SchemaResolver;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.util.Iterator;
import java.util.Objects;
import java.util.Optional;

/**
 * Producer-side schema-registry handle (T26, prompt 04.01). Returned by {@link
 * ProducerContext#schemas()}; combines a publish path (writes to the {@code schemas/<producerId>}
 * sibling chain) with a resolve path (reads from cache + chain via {@link SchemaResolver}).
 *
 * <h2>Publish flow — atomic from the consumer's POV</h2>
 *
 * <ol>
 *   <li>Walk the sibling chain to find the most-recent SchemaEvent (if any).
 *   <li>Validate the proposed proto_bytes is a backward-compatible evolution of the previous
 *       version (via {@link SchemaEvolutionValidator#validate}). Reject on any breaking change —
 *       fail fast at publish, never on decode.
 *   <li>Compute the new schema_hash via {@link SchemaEventCodec#computeSchemaHash}.
 *   <li>Encode the SchemaEvent payload (with {@code "OSP1"} magic).
 *   <li>Append it to the {@code schemas/<producerId>} chain via the sibling {@link
 *       ProducerContext}. The append + CAS provide invariant I2 (no chain break) for the schema
 *       chain — same guarantee data chains have.
 *   <li>Cache the schema bytes in the data chain's {@code cf_schemas} so this producer's own
 *       resolves never need a chain walk.
 *   <li>Mutate the data chain's active schema_hash via {@link
 *       ProducerContext#setActiveSchema(byte[])}. Subsequent {@code writeEvent} calls stamp this
 *       hash into every preimage.
 * </ol>
 *
 * <p>Steps 5–7 are NOT atomic relative to each other — but the only durable side-effect that
 * matters is step 5 (the chain append). If the JVM crashes between 5 and 6/7, the next process
 * start will simply rediscover the cached schema via a chain walk, and the active hash will be
 * re-set on the next publish. The transient inconsistency is benign because data writes have not
 * yet started referencing the new hash.
 *
 * <h2>Resolve flow</h2>
 *
 * <p>Delegated to {@link SchemaResolver} — see that class for the cache + chain-walk semantics.
 */
public final class SchemaRegistry {

    private final ProducerContext dataContext;
    private final ProducerContext schemaChainContext;
    private final SchemaResolver resolver;

    /** Most-recent {@link SchemaHandle} published from this session, if any. */
    private volatile SchemaHandle lastPublished;

    /**
     * Construct a registry bound to a data chain and its schema-registry sibling. Normally the
     * caller does NOT invoke this directly — {@link ProducerContext#schemas()} wires the two
     * together. Exposed so tests (and dual-context production setups) can attach a registry to a
     * pair of contexts they manage themselves.
     */
    public SchemaRegistry(ProducerContext dataContext, ProducerContext schemaChainContext) {
        this.dataContext = Objects.requireNonNull(dataContext, "dataContext");
        this.schemaChainContext = Objects.requireNonNull(schemaChainContext, "schemaChainContext");
        if (!SchemaProducerId.forProducer(dataContext.producerId())
                .equals(schemaChainContext.producerId())) {
            throw new IllegalArgumentException(
                    "schemaChainContext producerId must be "
                            + SchemaProducerId.forProducer(dataContext.producerId())
                            + " but was "
                            + schemaChainContext.producerId());
        }
        this.resolver = new SchemaResolver(dataContext.cas(), schemaChainContext::events);
    }

    /**
     * Publish a schema version. Validates evolution against the previous version on the chain,
     * computes the schema_hash, appends a SchemaEvent to {@code schemas/<producerId>}, caches the
     * bytes, and sets this version as the producer's active schema.
     *
     * @return a {@link SchemaHandle} for the newly-published version. The {@code schemaHash} field
     *     is the canonical identity that consumers will see in the {@code schema_hash} field of
     *     every event written henceforth.
     * @throws SchemaEvolutionException if the proposed schema breaks compatibility with the
     *     previous version on the chain
     */
    public SchemaHandle publish(String name, byte[] protoBytes, long version) throws IOException {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(protoBytes, "protoBytes");
        if (name.isEmpty()) {
            throw new IllegalArgumentException("name must not be empty");
        }
        if (protoBytes.length == 0) {
            throw new IllegalArgumentException("protoBytes must not be empty");
        }
        if (version <= 0) {
            throw new IllegalArgumentException("version must be positive, got " + version);
        }

        Optional<SchemaEvent> previous = findLatestSchemaOnChain();
        byte[] previousVersionHash;
        byte[] previousProtoBytes;
        if (previous.isPresent()) {
            SchemaEvent prev = previous.get();
            if (version <= prev.getVersion()) {
                throw new SchemaEvolutionException(
                        "version must be strictly greater than the previous published version: "
                                + "got "
                                + version
                                + ", previous was "
                                + prev.getVersion());
            }
            previousProtoBytes = prev.getProtoBytes().toByteArray();
            previousVersionHash =
                    SchemaEventCodec.computeSchemaHash(previousProtoBytes, prev.getVersion());
        } else {
            previousProtoBytes = new byte[0];
            previousVersionHash = new byte[0];
        }

        SchemaEvolutionValidator.validate(previousProtoBytes, protoBytes);

        byte[] schemaHash = SchemaEventCodec.computeSchemaHash(protoBytes, version);
        byte[] schemaPayload =
                SchemaEventCodec.encode(name, protoBytes, version, previousVersionHash);

        // 1. Append the schema event to the sibling chain. This is the durable side-effect.
        schemaChainContext.writeEvent(schemaPayload);

        // 2. Cache the bytes in cf_schemas for this producer's own resolves.
        dataContext.cas().putCachedSchema(schemaHash, schemaPayload);

        // 3. Activate the new schema for subsequent data-chain writes.
        dataContext.setActiveSchema(schemaHash);

        SchemaHandle handle = new SchemaHandle(schemaHash, name, version);
        this.lastPublished = handle;
        return handle;
    }

    /** The most-recent handle published from this session, or empty if none yet. */
    public Optional<SchemaHandle> lastPublished() {
        return Optional.ofNullable(lastPublished);
    }

    /** Resolve a schema_hash via the underlying {@link SchemaResolver}. */
    public Optional<SchemaEvent> resolve(byte[] schemaHash) {
        return resolver.resolve(schemaHash);
    }

    /** Decode an event payload as a {@link DynamicMessage} of the named message type. */
    public Optional<DynamicMessage> decode(byte[] schemaHash, byte[] payload, String messageName)
            throws InvalidProtocolBufferException {
        return resolver.decode(schemaHash, payload, messageName);
    }

    /** Underlying resolver — exposed for advanced consumers that want to share its cache. */
    public SchemaResolver resolver() {
        return resolver;
    }

    private Optional<SchemaEvent> findLatestSchemaOnChain() {
        SchemaEvent latest = null;
        for (Iterator<OndeEvent> it = schemaChainContext.events(); it.hasNext(); ) {
            OndeEvent event = it.next();
            byte[] payload = event.payload();
            if (!SchemaEventCodec.isSchemaPayload(payload)) {
                continue;
            }
            Optional<SchemaEvent> parsed = SchemaEventCodec.tryDecode(payload);
            if (parsed.isEmpty()) {
                continue;
            }
            // Iteration is in chain order — the last entry wins. Could fast-path by walking
            // backward, but the chain is small (one entry per schema version) and this keeps
            // the read path simple.
            latest = parsed.get();
        }
        return Optional.ofNullable(latest);
    }
}
