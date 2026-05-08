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
package io.onde.store.producer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.ReplicationException;
import io.onde.store.crypto.KeyManager;
import java.nio.file.Path;
import java.security.KeyPair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Hash-on-receive verification at the {@link ProducerContext#appendReplicatedEvent} layer (prompt
 * 02.10, Gap D). The follower recomputes the SHA-256 preimage and refuses any event whose
 * wire-stamped hash does not match the recompute.
 */
class ProducerContextReplicationHashTest {

    private static final String PRODUCER_ID = "payments";
    private static final int SHARD_ID = 0;
    private static final long SEGMENT_SIZE = 1L << 20;

    @Test
    void replicationAcceptsValidEvent(@TempDir Path tmp) throws Exception {
        KeyPair keyPair = new KeyManager().generateKeyPair();
        Path primaryDir = tmp.resolve("primary");
        Path followerDir = tmp.resolve("follower");

        OndeEvent committed;
        try (ProducerContext primary =
                ProducerContext.open(primaryDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            committed = primary.writeEvent("hello".getBytes());
        }

        try (ProducerContext follower =
                ProducerContext.open(followerDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            // Untouched event with a correct wire hash should replicate cleanly.
            follower.appendReplicatedEvent(committed);
            assertThat(follower.currentHead()).isEqualTo(committed.hash());
        }
    }

    @Test
    void replicationRejectsForgedHash(@TempDir Path tmp) throws Exception {
        KeyPair keyPair = new KeyManager().generateKeyPair();
        Path primaryDir = tmp.resolve("primary");
        Path followerDir = tmp.resolve("follower");

        OndeEvent committed;
        try (ProducerContext primary =
                ProducerContext.open(primaryDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            committed = primary.writeEvent("hello".getBytes());
        }

        // Forge an event whose wire-stamped hash is wrong but parent_hash is valid: a malicious
        // upstream that inherited the chain head but stamped garbage in the hash field.
        byte[] forgedHashBytes = committed.hash().toByteArray().clone();
        forgedHashBytes[0] ^= 0x01;
        OndeEvent forged =
                new OndeEvent(
                        new EventHash(forgedHashBytes),
                        committed.parentHash(),
                        committed.hlc(),
                        committed.schemaHash(),
                        committed.producerKeyFingerprint(),
                        committed.payload(),
                        committed.producerSignature(),
                        committed.intendedAfter());

        try (ProducerContext follower =
                ProducerContext.open(followerDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            assertThatThrownBy(() -> follower.appendReplicatedEvent(forged))
                    .isInstanceOf(ReplicationException.HashMismatch.class)
                    .hasMessageContaining("hash mismatch on replication receive");
            // Follower head must be unchanged — corrupt event must not have been committed.
            assertThat(follower.currentHead()).isEqualTo(EventHash.GENESIS);
        }
    }

    @Test
    void replicationRejectsTamperedPayload(@TempDir Path tmp) throws Exception {
        // Same shape as forged-hash, but here the payload is tampered post-commit. The
        // wire-stamped hash matches the original payload, so the recompute over the tampered
        // payload diverges. This is the "in-flight network corruption" path.
        KeyPair keyPair = new KeyManager().generateKeyPair();
        Path primaryDir = tmp.resolve("primary");
        Path followerDir = tmp.resolve("follower");

        OndeEvent committed;
        try (ProducerContext primary =
                ProducerContext.open(primaryDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            committed = primary.writeEvent("hello".getBytes());
        }

        byte[] tamperedPayload = committed.payload().clone();
        tamperedPayload[0] ^= 0x10;
        OndeEvent tampered =
                new OndeEvent(
                        committed.hash(),
                        committed.parentHash(),
                        committed.hlc(),
                        committed.schemaHash(),
                        committed.producerKeyFingerprint(),
                        tamperedPayload,
                        committed.producerSignature(),
                        committed.intendedAfter());

        try (ProducerContext follower =
                ProducerContext.open(followerDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, keyPair)) {
            assertThatThrownBy(() -> follower.appendReplicatedEvent(tampered))
                    .isInstanceOf(ReplicationException.HashMismatch.class);
        }
    }
}
