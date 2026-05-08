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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Label;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto.Type;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.schema.SchemaEventCodec;
import io.onde.protocol.schema.SchemaEvolutionException;
import io.onde.protocol.schema.SchemaHandle;
import io.onde.protocol.schema.proto.SchemaEvent;
import io.onde.store.cas.CasStore;
import io.onde.store.crypto.KeyManager;
import io.onde.store.internal.schema.SchemaResolver;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Acceptance tests for prompt 04.01 — Schema Registry with Automatic Resolution.
 *
 * <p>Four invariants from the prompt:
 *
 * <ol>
 *   <li>Publish v1, write 100 events — every event carries v1's schema_hash.
 *   <li>Publish v2 (added field), write 100 events — every event carries v2's schema_hash, and the
 *       two schemas have distinct hashes on the chain.
 *   <li>Consumer with only v1 cached receives a v2-stamped event — fetches v2 from the chain,
 *       caches it, and decodes the payload via the resolved FileDescriptor.
 *   <li>A breaking change (removed field) is rejected at publish time with a clear error.
 * </ol>
 */
class SchemaRegistryAcceptanceTest {

    private static final String PRODUCER = "payments";
    private static final int SHARD = 0;
    private static final long SEGMENT_SIZE = 64L * 1024 * 1024;

    @TempDir Path tmp;

    private ProducerContext producer;

    @BeforeEach
    void open() throws IOException {
        KeyPair kp = new KeyManager().generateKeyPair();
        producer = ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp);
    }

    @AfterEach
    void close() throws IOException {
        if (producer != null) {
            producer.close();
        }
    }

    // -------------------------------------------------------------------------
    // (1) publish v1, 100 events all stamped with v1's schema_hash
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("publish v1 + write 100 events: all carry v1's schema_hash")
    void publishV1WriteHundredEvents() throws Exception {
        byte[] v1ProtoBytes = paymentV1().toByteArray();
        SchemaHandle v1 = producer.schemas().publish("payment.processed", v1ProtoBytes, 1L);

        // Sanity: hash is deterministic from (proto_bytes, version).
        assertThat(v1.schemaHash()).isEqualTo(SchemaEventCodec.computeSchemaHash(v1ProtoBytes, 1L));

        // Active hash now points at v1.
        assertThat(producer.activeSchemaHash()).isEqualTo(v1.schemaHash());

        // Pre-schema events (the schema event itself, on the schemas chain) DO NOT count toward
        // the data chain. The data chain has zero events before we start writing.
        for (int i = 0; i < 100; i++) {
            producer.writeEvent(("event-" + i).getBytes());
        }

        List<OndeEvent> dataChain = new ArrayList<>();
        producer.events().forEachRemaining(dataChain::add);
        assertThat(dataChain).hasSize(100);
        for (OndeEvent e : dataChain) {
            assertThat(e.schemaHash()).isEqualTo(v1.schemaHash());
        }

        // The schemas chain has exactly one entry — the v1 SchemaEvent.
        ProducerContext schemas = producer.schemaChain().orElseThrow();
        List<OndeEvent> schemaChain = new ArrayList<>();
        schemas.events().forEachRemaining(schemaChain::add);
        assertThat(schemaChain).hasSize(1);
        assertThat(SchemaEventCodec.isSchemaPayload(schemaChain.get(0).payload())).isTrue();
    }

    // -------------------------------------------------------------------------
    // (2) publish v2 added-field, write 100 more events stamped with v2
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("publish v2 (added field) → next 100 events carry v2's hash; v1 events keep v1's")
    void publishV2WriteHundredEvents() throws Exception {
        byte[] v1ProtoBytes = paymentV1().toByteArray();
        byte[] v2ProtoBytes = paymentV2_AddCurrency().toByteArray();
        SchemaHandle v1 = producer.schemas().publish("payment.processed", v1ProtoBytes, 1L);

        for (int i = 0; i < 100; i++) {
            producer.writeEvent(("v1-event-" + i).getBytes());
        }

        SchemaHandle v2 = producer.schemas().publish("payment.processed", v2ProtoBytes, 2L);
        assertThat(v2.schemaHash()).isNotEqualTo(v1.schemaHash());
        assertThat(producer.activeSchemaHash()).isEqualTo(v2.schemaHash());

        for (int i = 0; i < 100; i++) {
            producer.writeEvent(("v2-event-" + i).getBytes());
        }

        // Walk the chain — first 100 are v1, next 100 are v2.
        List<OndeEvent> dataChain = new ArrayList<>();
        producer.events().forEachRemaining(dataChain::add);
        assertThat(dataChain).hasSize(200);
        for (int i = 0; i < 100; i++) {
            assertThat(dataChain.get(i).schemaHash())
                    .as("event %d should still reference v1", i)
                    .isEqualTo(v1.schemaHash());
        }
        for (int i = 100; i < 200; i++) {
            assertThat(dataChain.get(i).schemaHash())
                    .as("event %d should reference v2", i)
                    .isEqualTo(v2.schemaHash());
        }

        // Schemas chain has exactly two entries; the second's previous_version_hash equals v1's.
        ProducerContext schemas = producer.schemaChain().orElseThrow();
        List<OndeEvent> schemaChainEvents = new ArrayList<>();
        schemas.events().forEachRemaining(schemaChainEvents::add);
        assertThat(schemaChainEvents).hasSize(2);

        SchemaEvent v2Decoded =
                SchemaEventCodec.tryDecode(schemaChainEvents.get(1).payload()).orElseThrow();
        assertThat(v2Decoded.getPreviousVersionHash().toByteArray()).isEqualTo(v1.schemaHash());
        assertThat(v2Decoded.getVersion()).isEqualTo(2L);
    }

    // -------------------------------------------------------------------------
    // (3) consumer with only v1 cached receives v2 event → walks the chain → decodes
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("consumer with only v1 cached receives v2 event: walks chain, caches, decodes")
    void consumerFetchesV2FromChainAndDecodes() throws Exception {
        FileDescriptorProto v1Proto = paymentV1();
        FileDescriptorProto v2Proto = paymentV2_AddCurrency();
        byte[] v1Bytes = v1Proto.toByteArray();
        byte[] v2Bytes = v2Proto.toByteArray();

        SchemaHandle v1 = producer.schemas().publish("payment.processed", v1Bytes, 1L);

        // Encode a v1-shaped DynamicMessage payload, write it as a data event.
        FileDescriptor v1Fd = FileDescriptor.buildFrom(v1Proto, new FileDescriptor[0]);
        Descriptor v1Msg = v1Fd.findMessageTypeByName("PaymentProcessed");
        DynamicMessage v1Payment =
                DynamicMessage.newBuilder(v1Msg)
                        .setField(v1Msg.findFieldByName("payment_id"), "p-1")
                        .setField(v1Msg.findFieldByName("amount_cents"), 1234L)
                        .build();
        producer.writeEvent(v1Payment.toByteArray());

        // Publish v2, write a v2-shaped event.
        SchemaHandle v2 = producer.schemas().publish("payment.processed", v2Bytes, 2L);
        FileDescriptor v2Fd = FileDescriptor.buildFrom(v2Proto, new FileDescriptor[0]);
        Descriptor v2Msg = v2Fd.findMessageTypeByName("PaymentProcessed");
        DynamicMessage v2Payment =
                DynamicMessage.newBuilder(v2Msg)
                        .setField(v2Msg.findFieldByName("payment_id"), "p-2")
                        .setField(v2Msg.findFieldByName("amount_cents"), 5678L)
                        .setField(v2Msg.findFieldByName("currency"), "EUR")
                        .build();
        OndeEvent v2DataEvent = producer.writeEvent(v2Payment.toByteArray());
        assertThat(v2DataEvent.schemaHash()).isEqualTo(v2.schemaHash());

        // -------------------------------------------------------
        // Build a "consumer" — a fresh CasStore that has v1 cached but NOT v2. The chain
        // iterator points at the producer's schemas chain (in production this would be the
        // consumer's locally-replicated copy).
        // -------------------------------------------------------
        try (CasStore consumerCache = new CasStore(tmp.resolve("consumer-cache"))) {
            byte[] v1Payload =
                    SchemaEventCodec.encode("payment.processed", v1Bytes, 1L, new byte[0]);
            consumerCache.putCachedSchema(v1.schemaHash(), v1Payload);

            // Cache is "warm" for v1, "cold" for v2 — exactly the prompt's scenario.
            assertThat(consumerCache.getCachedSchema(v1.schemaHash())).isPresent();
            assertThat(consumerCache.getCachedSchema(v2.schemaHash())).isEmpty();

            ProducerContext schemaChain = producer.schemaChain().orElseThrow();
            SchemaResolver consumerResolver =
                    new SchemaResolver(consumerCache, schemaChain::events);

            // The interesting call: resolve a hash the consumer hasn't seen.
            Optional<SchemaEvent> resolved = consumerResolver.resolve(v2.schemaHash());
            assertThat(resolved).as("consumer must walk the schemas chain and find v2").isPresent();
            assertThat(resolved.get().getVersion()).isEqualTo(2L);
            assertThat(resolved.get().getName()).isEqualTo("payment.processed");

            // After the resolve, v2 must be in cf_schemas — second resolve hits the cache.
            assertThat(consumerCache.getCachedSchema(v2.schemaHash()))
                    .as("resolver must populate the cache so subsequent resolves don't walk")
                    .isPresent();

            // And: the consumer can decode the v2 data event using the freshly-resolved schema.
            Optional<DynamicMessage> decoded =
                    consumerResolver.decode(
                            v2DataEvent.schemaHash(), v2DataEvent.payload(), "PaymentProcessed");
            assertThat(decoded).isPresent();
            DynamicMessage msg = decoded.get();
            assertThat(msg.getField(msg.getDescriptorForType().findFieldByName("payment_id")))
                    .isEqualTo("p-2");
            assertThat(msg.getField(msg.getDescriptorForType().findFieldByName("currency")))
                    .as("the new field added in v2 must be present after the resolver's decode")
                    .isEqualTo("EUR");
        }
    }

    // -------------------------------------------------------------------------
    // (4) breaking change rejected at publish time
    // -------------------------------------------------------------------------

    @Test
    @DisplayName("publishing a schema with a removed field is rejected with a clear error")
    void breakingChangeRejected() throws Exception {
        byte[] v1Bytes = paymentV1().toByteArray();
        producer.schemas().publish("payment.processed", v1Bytes, 1L);

        byte[] vBadBytes = paymentV1_RemoveAmount().toByteArray();
        assertThatThrownBy(() -> producer.schemas().publish("payment.processed", vBadBytes, 2L))
                .isInstanceOf(SchemaEvolutionException.class)
                .hasMessageContainingAll("breaking change", "removed", "amount_cents");

        // The chain must NOT contain the rejected version — the validator runs before the chain
        // append, so a rejected publish leaves the registry untouched.
        ProducerContext schemas = producer.schemaChain().orElseThrow();
        List<OndeEvent> schemaChainEvents = new ArrayList<>();
        schemas.events().forEachRemaining(schemaChainEvents::add);
        assertThat(schemaChainEvents)
                .as("a rejected publish must not append to the schemas chain")
                .hasSize(1);
    }

    @Test
    @DisplayName("publishing v2 with version <= previous version is rejected")
    void monotonicVersionEnforced() throws Exception {
        byte[] v1Bytes = paymentV1().toByteArray();
        byte[] v2Bytes = paymentV2_AddCurrency().toByteArray();
        producer.schemas().publish("payment.processed", v1Bytes, 5L);

        assertThatThrownBy(() -> producer.schemas().publish("payment.processed", v2Bytes, 5L))
                .isInstanceOf(SchemaEvolutionException.class)
                .hasMessageContainingAll("strictly greater", "5");

        assertThatThrownBy(() -> producer.schemas().publish("payment.processed", v2Bytes, 3L))
                .isInstanceOf(SchemaEvolutionException.class);
    }

    // -------------------------------------------------------------------------
    // Fixtures
    // -------------------------------------------------------------------------

    private static FileDescriptorProto paymentV1() {
        return FileDescriptorProto.newBuilder()
                .setName("payment.proto")
                .setSyntax("proto3")
                .setPackage("test.payment")
                .addMessageType(
                        DescriptorProto.newBuilder()
                                .setName("PaymentProcessed")
                                .addField(field("payment_id", 1, Type.TYPE_STRING))
                                .addField(field("amount_cents", 2, Type.TYPE_INT64)))
                .build();
    }

    private static FileDescriptorProto paymentV2_AddCurrency() {
        return FileDescriptorProto.newBuilder()
                .setName("payment.proto")
                .setSyntax("proto3")
                .setPackage("test.payment")
                .addMessageType(
                        DescriptorProto.newBuilder()
                                .setName("PaymentProcessed")
                                .addField(field("payment_id", 1, Type.TYPE_STRING))
                                .addField(field("amount_cents", 2, Type.TYPE_INT64))
                                .addField(field("currency", 3, Type.TYPE_STRING)))
                .build();
    }

    private static FileDescriptorProto paymentV1_RemoveAmount() {
        return FileDescriptorProto.newBuilder()
                .setName("payment.proto")
                .setSyntax("proto3")
                .setPackage("test.payment")
                .addMessageType(
                        DescriptorProto.newBuilder()
                                .setName("PaymentProcessed")
                                .addField(field("payment_id", 1, Type.TYPE_STRING)))
                .build();
    }

    private static FieldDescriptorProto field(String name, int number, Type type) {
        return FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setType(type)
                .setLabel(Label.LABEL_OPTIONAL)
                .build();
    }
}
