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

import io.onde.protocol.chain.HashComputer;
import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.MultiPartyMode;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.producer.ReplicationException;
import io.onde.sdk.EventSigner;
import io.onde.store.crypto.KeyManager;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.spec.ECGenParameterSpec;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Replication round-trip for multi-party events at the {@link ProducerContext} layer (D49 /
 * 09.13). Asserts that {@link ProducerContext#appendReplicatedEvent} dispatches on
 * {@link MultiPartyMode}, recomputes the multi-party preimage, and persists the event via
 * {@code MultiPartyEventCodec} so chain head correctly tracks across single- and multi-party
 * events.
 */
class ProducerContextMultiPartyReplicationTest {

    private static final String PRODUCER_ID = "approvals";
    private static final int SHARD_ID = 0;
    private static final long SEGMENT_SIZE = 1L << 20;

    private static KeyPair freshKp() throws Exception {
        KeyPairGenerator g = KeyPairGenerator.getInstance("EC");
        g.initialize(new ECGenParameterSpec("secp256r1"));
        return g.generateKeyPair();
    }

    @Test
    void multiPartyEventReplicates(@TempDir Path tmp) throws Exception {
        // Primary uses ProducerContext for chain bookkeeping. Multi-party events come from
        // outside the store (built by the SDK), so we hand-build one and append via the
        // replication path on a follower.
        KeyPair primaryKp = freshKp();
        KeyPair coKp1 = freshKp();
        KeyPair coKp2 = freshKp();

        byte[] primaryFp = KeyFingerprint.fingerprint(primaryKp.getPublic());
        byte[] coFp1 = KeyFingerprint.fingerprint(coKp1.getPublic());
        byte[] coFp2 = KeyFingerprint.fingerprint(coKp2.getPublic());

        Path followerDir = tmp.resolve("follower");
        try (ProducerContext follower =
                ProducerContext.open(
                        followerDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, primaryKp)) {

            byte[] schema = new byte[EventHash.LENGTH];
            byte[] payload = "approve-payment-42".getBytes();
            long hlc = 1L;
            List<byte[]> additional = List.of(coFp1, coFp2);

            byte[] preimage =
                    HashComputer.preimageMultiParty(
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            0,
                            payload,
                            List.of());
            EventHash hash =
                    HashComputer.computeHashMultiParty(
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            0,
                            payload,
                            List.of());

            byte[] sigP = new EventSigner(primaryKp.getPrivate()).sign(preimage);
            byte[] sigC1 = new EventSigner(coKp1.getPrivate()).sign(preimage);
            byte[] sigC2 = new EventSigner(coKp2.getPrivate()).sign(preimage);

            OndeEvent ev =
                    new OndeEvent(
                            hash,
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            payload,
                            sigP,
                            List.of(),
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            List.of(sigP, sigC1, sigC2),
                            0);

            follower.appendReplicatedEvent(ev);
            assertThat(follower.currentHead()).isEqualTo(hash);
        }
    }

    @Test
    void multiPartyForgedHashRejected(@TempDir Path tmp) throws Exception {
        KeyPair primaryKp = freshKp();
        KeyPair coKp = freshKp();
        byte[] primaryFp = KeyFingerprint.fingerprint(primaryKp.getPublic());
        byte[] coFp = KeyFingerprint.fingerprint(coKp.getPublic());

        Path followerDir = tmp.resolve("follower-forged");
        try (ProducerContext follower =
                ProducerContext.open(
                        followerDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, primaryKp)) {

            byte[] schema = new byte[EventHash.LENGTH];
            byte[] payload = "x".getBytes();
            long hlc = 1L;
            List<byte[]> additional = List.of(coFp);

            byte[] preimage =
                    HashComputer.preimageMultiParty(
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            0,
                            payload,
                            List.of());
            EventHash hash =
                    HashComputer.computeHashMultiParty(
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            0,
                            payload,
                            List.of());

            byte[] sigP = new EventSigner(primaryKp.getPrivate()).sign(preimage);
            byte[] sigC = new EventSigner(coKp.getPrivate()).sign(preimage);

            // Forge the hash byte
            byte[] forgedBytes = hash.toByteArray().clone();
            forgedBytes[0] ^= 0x01;
            OndeEvent forged =
                    new OndeEvent(
                            new EventHash(forgedBytes),
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            payload,
                            sigP,
                            List.of(),
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            List.of(sigP, sigC),
                            0);
            assertThatThrownBy(() -> follower.appendReplicatedEvent(forged))
                    .isInstanceOf(ReplicationException.HashMismatch.class);
        }
    }

    /** Restart-resume: write a multi-party event, close, reopen, head must persist. */
    @Test
    void chainHeadPersistsAcrossRestart(@TempDir Path tmp) throws Exception {
        KeyPair primaryKp = new KeyManager().generateKeyPair();
        KeyPair coKp = freshKp();
        byte[] primaryFp = KeyFingerprint.fingerprint(primaryKp.getPublic());
        byte[] coFp = KeyFingerprint.fingerprint(coKp.getPublic());

        Path followerDir = tmp.resolve("follower-restart");
        EventHash committed;

        try (ProducerContext follower =
                ProducerContext.open(
                        followerDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, primaryKp)) {
            byte[] schema = new byte[EventHash.LENGTH];
            byte[] payload = "y".getBytes();
            long hlc = 99L;
            List<byte[]> additional = List.of(coFp);
            byte[] preimage =
                    HashComputer.preimageMultiParty(
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            0,
                            payload,
                            List.of());
            committed =
                    HashComputer.computeHashMultiParty(
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            0,
                            payload,
                            List.of());
            byte[] sigP = new EventSigner(primaryKp.getPrivate()).sign(preimage);
            byte[] sigC = new EventSigner(coKp.getPrivate()).sign(preimage);
            OndeEvent ev =
                    new OndeEvent(
                            committed,
                            EventHash.GENESIS,
                            hlc,
                            schema,
                            primaryFp,
                            payload,
                            sigP,
                            List.of(),
                            MultiPartyMode.REQUIRED_ALL,
                            additional,
                            List.of(sigP, sigC),
                            0);
            follower.appendReplicatedEvent(ev);
            assertThat(follower.currentHead()).isEqualTo(committed);
        }

        // Reopen — head must reload to the multi-party event's hash.
        try (ProducerContext reopened =
                ProducerContext.open(
                        followerDir, PRODUCER_ID, SHARD_ID, SEGMENT_SIZE, primaryKp)) {
            assertThat(reopened.currentHead())
                    .as("chain head must persist across restart for multi-party events")
                    .isEqualTo(committed);
        }
    }
}
