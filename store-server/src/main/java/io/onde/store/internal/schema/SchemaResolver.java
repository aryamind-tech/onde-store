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
package io.onde.store.internal.schema;

import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.schema.SchemaEventCodec;
import io.onde.protocol.schema.proto.SchemaEvent;
import io.onde.store.cas.CasStore;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Read-side schema resolution (T26, prompt 04.01). Given a 32-byte {@code schema_hash} from an
 * incoming event, returns the {@link SchemaEvent} that defines its layout — checking the local
 * RocksDB cache first ({@code cf_schemas}) and falling back to a chain walk of the schema-registry
 * chain when the cache misses.
 *
 * <h2>Cache discipline</h2>
 *
 * <ul>
 *   <li><strong>Cache key</strong>: the 32-byte schema_hash.
 *   <li><strong>Cache value</strong>: the on-the-wire SchemaEvent payload bytes (with {@code
 *       "OSP1"} magic prefix). Storing the prefixed form means a cache hit takes the same {@link
 *       SchemaEventCodec#tryDecode} path as a chain-walk hit, with no special case.
 *   <li><strong>Invalidation</strong>: schemas are content-addressed (the hash IS the SHA-256 of
 *       descriptor + version), so cache entries never need invalidation. Bytes for a given hash are
 *       immutable by construction.
 * </ul>
 *
 * <h2>FileDescriptor decoding</h2>
 *
 * <p>{@link #decode(byte[], byte[], String)} parses the resolved {@code proto_bytes} as a {@link
 * FileDescriptorProto}, builds a {@link FileDescriptor} from it, finds the message type by name,
 * and decodes the event payload as a {@link DynamicMessage}. The intermediate {@link
 * FileDescriptor} build is cached per-hash to avoid re-parsing on every event.
 *
 * <h2>Threading</h2>
 *
 * <p>All public methods are thread-safe. The descriptor cache uses {@link ConcurrentHashMap}; the
 * RocksDB cache is internally thread-safe.
 */
public final class SchemaResolver {

    private final CasStore cache;
    private final Supplier<Iterator<OndeEvent>> schemaChainIterator;

    /** In-memory cache of built FileDescriptors. Avoids reparsing on every event. */
    private final ConcurrentHashMap<EventHash, FileDescriptor> descriptorCache =
            new ConcurrentHashMap<>();

    /**
     * @param cache the consumer's RocksDB-backed cf_schemas store. Hits avoid the chain walk.
     * @param schemaChainIterator factory for an iterator over the schema-registry chain. Called on
     *     every cache miss; the iterator is fully consumed (or short-circuited on first match) and
     *     closed via the iterator contract. Test consumers can supply {@code () ->
     *     producerSchemaChain.events()} to share a chain with a producer; production consumers
     *     supply an iterator backed by the gRPC pull stream.
     */
    public SchemaResolver(CasStore cache, Supplier<Iterator<OndeEvent>> schemaChainIterator) {
        this.cache = Objects.requireNonNull(cache, "cache");
        this.schemaChainIterator =
                Objects.requireNonNull(schemaChainIterator, "schemaChainIterator");
    }

    /**
     * Resolve a schema_hash to its {@link SchemaEvent}. Checks {@code cf_schemas} first; on miss
     * walks the schema chain, populates the cache, and returns the match.
     *
     * @return the resolved {@code SchemaEvent}, or {@link Optional#empty()} if the hash is not
     *     present in either the cache or the chain. Empty often means the consumer is reading
     *     events from a producer whose schemas chain has not been replicated yet — the consumer
     *     should retry once replication catches up.
     */
    public Optional<SchemaEvent> resolve(byte[] schemaHash) {
        Objects.requireNonNull(schemaHash, "schemaHash");
        if (schemaHash.length != EventHash.LENGTH) {
            throw new IllegalArgumentException("schemaHash must be " + EventHash.LENGTH + " bytes");
        }
        if (isAllZero(schemaHash)) {
            // Placeholder hash on pre-schema events — never present on the registry chain.
            return Optional.empty();
        }
        Optional<byte[]> cached = cache.getCachedSchema(schemaHash);
        if (cached.isPresent()) {
            return SchemaEventCodec.tryDecode(cached.get());
        }
        return walkAndCache(schemaHash);
    }

    /**
     * Decode an event payload into a {@link DynamicMessage} using the schema referenced by {@code
     * schemaHash}. The schema must define a message named {@code messageName}.
     *
     * @return the decoded {@code DynamicMessage}, or {@link Optional#empty()} if the schema cannot
     *     be resolved or {@code messageName} is not defined in the descriptor
     * @throws InvalidProtocolBufferException if the payload bytes are not a valid encoding for the
     *     resolved message type
     */
    public Optional<DynamicMessage> decode(byte[] schemaHash, byte[] payload, String messageName)
            throws InvalidProtocolBufferException {
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(messageName, "messageName");
        Optional<FileDescriptor> fd = fileDescriptor(schemaHash);
        if (fd.isEmpty()) {
            return Optional.empty();
        }
        Descriptor messageType = fd.get().findMessageTypeByName(messageName);
        if (messageType == null) {
            return Optional.empty();
        }
        return Optional.of(DynamicMessage.parseFrom(messageType, payload));
    }

    /**
     * Build (or return the cached) {@link FileDescriptor} for a schema_hash. Exposed primarily for
     * advanced introspection (e.g. listing all messages defined in a schema); routine decode paths
     * should call {@link #decode}.
     */
    public Optional<FileDescriptor> fileDescriptor(byte[] schemaHash) {
        EventHash key = new EventHash(schemaHash);
        FileDescriptor cached = descriptorCache.get(key);
        if (cached != null) {
            return Optional.of(cached);
        }
        Optional<SchemaEvent> resolved = resolve(schemaHash);
        if (resolved.isEmpty()) {
            return Optional.empty();
        }
        try {
            FileDescriptorProto fileProto =
                    FileDescriptorProto.parseFrom(resolved.get().getProtoBytes());
            FileDescriptor fd = FileDescriptor.buildFrom(fileProto, new FileDescriptor[0]);
            descriptorCache.put(key, fd);
            return Optional.of(fd);
        } catch (InvalidProtocolBufferException | Descriptors.DescriptorValidationException e) {
            // The schema published on the chain is malformed — should be impossible if it passed
            // SchemaEvolutionValidator at publish time, but a future descriptor with imports
            // beyond this resolver's knowledge could land here. Treat as "no descriptor" rather
            // than propagating; the caller will see Optional.empty().
            return Optional.empty();
        }
    }

    private Optional<SchemaEvent> walkAndCache(byte[] schemaHash) {
        Iterator<OndeEvent> it = schemaChainIterator.get();
        if (it == null) {
            return Optional.empty();
        }
        while (it.hasNext()) {
            OndeEvent event = it.next();
            byte[] payload = event.payload();
            if (!SchemaEventCodec.isSchemaPayload(payload)) {
                // Schema chain entries should all be schema payloads, but be lenient on stray
                // entries — skip rather than throw.
                continue;
            }
            Optional<SchemaEvent> parsed = SchemaEventCodec.tryDecode(payload);
            if (parsed.isEmpty()) {
                continue;
            }
            byte[] candidateHash =
                    SchemaEventCodec.computeSchemaHash(
                            parsed.get().getProtoBytes().toByteArray(), parsed.get().getVersion());
            if (Arrays.equals(candidateHash, schemaHash)) {
                cache.putCachedSchema(schemaHash, payload);
                return parsed;
            }
        }
        return Optional.empty();
    }

    private static boolean isAllZero(byte[] bytes) {
        for (byte b : bytes) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }
}
