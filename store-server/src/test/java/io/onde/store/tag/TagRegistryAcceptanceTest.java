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
package io.onde.store.tag;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.tag.OndeTag;
import io.onde.protocol.tag.TagAlreadyExistsException;
import io.onde.protocol.tag.TagName;
import io.onde.store.crypto.KeyManager;
import io.onde.store.producer.ProducerContext;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Acceptance tests for prompt 04.02 — Semantic Tags for Regulatory Checkpoints.
 *
 * <p>Four invariants from the prompt:
 *
 * <ol>
 *   <li>Create a tag, look it up by name, get the correct target hash.
 *   <li>List all tags for a producer.
 *   <li>A duplicate tag name is rejected.
 *   <li>Invalid tag-name characters are rejected.
 * </ol>
 */
class TagRegistryAcceptanceTest {

    private static final String PRODUCER = "compliance";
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

    @Test
    @DisplayName("create + lookup: round-trip the target hash through the tags chain")
    void createAndLookup() throws Exception {
        OndeEvent target = producer.writeEvent("year-end snapshot".getBytes());
        OndeTag tag =
                producer.tags()
                        .create(
                                "year-end-2025",
                                "payments",
                                target.hash(),
                                "fiscal year-end snapshot");

        assertThat(tag.name()).isEqualTo("year-end-2025");
        assertThat(tag.targetChain()).isEqualTo("payments");
        assertThat(tag.targetHash()).isEqualTo(target.hash());
        assertThat(tag.note()).isEqualTo("fiscal year-end snapshot");
        assertThat(tag.signedBy()).isEqualTo(producer.producerKeyFingerprint());

        Optional<OndeTag> resolved = producer.tags().lookup("year-end-2025");
        assertThat(resolved).isPresent();
        assertThat(resolved.get().targetHash()).isEqualTo(target.hash());
        assertThat(resolved.get()).isEqualTo(tag);
    }

    @Test
    @DisplayName("list returns every tag in chain (insertion) order")
    void listAllTags() throws Exception {
        OndeEvent a = producer.writeEvent("a".getBytes());
        OndeEvent b = producer.writeEvent("b".getBytes());
        OndeEvent c = producer.writeEvent("c".getBytes());

        producer.tags().create("alpha", PRODUCER, a.hash(), null);
        producer.tags().create("bravo", PRODUCER, b.hash(), "second tag");
        producer.tags().create("charlie", PRODUCER, c.hash(), null);

        List<OndeTag> all = producer.tags().list();
        assertThat(all).hasSize(3);
        assertThat(all.get(0).name()).isEqualTo("alpha");
        assertThat(all.get(1).name()).isEqualTo("bravo");
        assertThat(all.get(2).name()).isEqualTo("charlie");
        assertThat(all.get(0).targetHash()).isEqualTo(a.hash());
        assertThat(all.get(1).targetHash()).isEqualTo(b.hash());
        assertThat(all.get(2).targetHash()).isEqualTo(c.hash());
    }

    @Test
    @DisplayName("duplicate tag name is rejected — tags are immutable")
    void duplicateNameRejected() throws Exception {
        OndeEvent target = producer.writeEvent("x".getBytes());
        producer.tags().create("year-end-2025", PRODUCER, target.hash(), null);

        EventHash secondHash = target.hash();
        assertThatThrownBy(
                        () ->
                                producer.tags()
                                        .create(
                                                "year-end-2025",
                                                PRODUCER,
                                                secondHash,
                                                "different note"))
                .isInstanceOf(TagAlreadyExistsException.class)
                .hasMessageContaining("year-end-2025");

        // The tags chain still has exactly one entry — duplicates do not append.
        assertThat(producer.tags().list()).hasSize(1);
    }

    @Test
    @DisplayName("invalid tag-name characters are rejected at create time")
    void invalidNameRejected() throws Exception {
        OndeEvent target = producer.writeEvent("x".getBytes());
        EventHash h = target.hash();
        assertThatThrownBy(() -> producer.tags().create("year end 2025", PRODUCER, h, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> producer.tags().create("year/end", PRODUCER, h, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> producer.tags().create("-year-end", PRODUCER, h, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                producer.tags()
                                        .create(
                                                "a".repeat(TagName.MAX_LENGTH + 1),
                                                PRODUCER,
                                                h,
                                                null))
                .isInstanceOf(IllegalArgumentException.class);

        // None of the rejected attempts appended.
        assertThat(producer.tags().list()).isEmpty();
    }

    @Test
    @DisplayName("lookup returns empty for unknown name; never throws")
    void lookupMissingReturnsEmpty() throws Exception {
        assertThat(producer.tags().lookup("never-created")).isEmpty();
        assertThat(producer.tags().lookup("")).isEmpty();
        assertThat(producer.tags().lookup(null)).isEmpty();
    }

    @Test
    @DisplayName("tags persist across context reopen — they're chain entries, not RAM state")
    void persistAcrossReopen() throws Exception {
        OndeEvent target = producer.writeEvent("pinned".getBytes());
        producer.tags().create("year-end-2025", PRODUCER, target.hash(), "for SOC2");
        producer.close();

        KeyPair kp2 = new KeyManager().generateKeyPair();
        // The reopened context uses a fresh keypair (the test's first KeyPair is GC'd at this
        // point) — but the tags chain on disk still verifies because each chain entry's
        // signature was made with the original key, and we're not appending here.
        ProducerContext reopened =
                ProducerContext.open(tmp.resolve("data"), PRODUCER, SHARD, SEGMENT_SIZE, kp2);
        try {
            Optional<OndeTag> resolved = reopened.tags().lookup("year-end-2025");
            assertThat(resolved).isPresent();
            assertThat(resolved.get().targetHash()).isEqualTo(target.hash());
        } finally {
            reopened.close();
        }
        producer = null; // already closed; prevent @AfterEach double-close
    }
}
