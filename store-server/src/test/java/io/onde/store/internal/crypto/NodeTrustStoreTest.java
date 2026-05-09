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
package io.onde.store.internal.crypto;

import static org.assertj.core.api.Assertions.assertThat;

import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.NodeTrustCodec;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.store.crypto.KeyManager;
import java.io.IOException;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NodeTrustStoreTest {

    @Test
    void emptyOnFirstStart(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            assertThat(store.size()).isZero();
            assertThat(store.listAll()).isEmpty();
            assertThat(log.head()).isEqualTo(EventHash.GENESIS);
        }
    }

    @Test
    void recordEstablishedInsertsActiveEntryAndAppendsToLog(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate peerCert = freshCert(tmp.resolve("peer"), "node-b", "cluster-east");
            NodeTrustStore.TrustEntry entry =
                    store.recordEstablished("node-b", peerCert, "TrustOnFirstConnectPolicy");

            assertThat(entry.nodeId()).isEqualTo("node-b");
            assertThat(entry.status()).isEqualTo(NodeTrustStore.Status.ACTIVE);
            assertThat(entry.establishedVia()).isEqualTo("TrustOnFirstConnectPolicy");
            assertThat(store.size()).isEqualTo(1);
            assertThat(store.lookupByCertHash(NodeCertManager.computeCertHash(peerCert)))
                    .isPresent();

            // Log was extended with one event referencing the same cert hash.
            List<OndeEvent> events = log.replay();
            assertThat(events).hasSize(1);
            assertThat(events.get(0).schemaHash())
                    .isEqualTo(LifecycleSchemaHashes.NODE_TRUST_ESTABLISHED);
        }
    }

    @Test
    void revocationFlipsEntryStatus(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate peerCert = freshCert(tmp.resolve("peer"), "node-b", "cluster-east");
            store.recordEstablished("node-b", peerCert, "p");

            byte[] hash = NodeCertManager.computeCertHash(peerCert);
            NodeTrustStore.TrustEntry revoked =
                    store.recordRevoked("node-b", hash, NodeTrustCodec.REASON_COMPROMISE);

            assertThat(revoked.status()).isEqualTo(NodeTrustStore.Status.REVOKED);
            assertThat(revoked.revokeReason()).isEqualTo("compromise");
            assertThat(store.lookupActive(peerCert, Instant.now())).isEmpty();
            assertThat(store.lookupByCertHash(hash)).isPresent();
        }
    }

    @Test
    void doubleRevokeIsIdempotent(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate peerCert = freshCert(tmp.resolve("peer"), "n", "c");
            store.recordEstablished("n", peerCert, "p");
            byte[] hash = NodeCertManager.computeCertHash(peerCert);

            store.recordRevoked("n", hash, NodeTrustCodec.REASON_COMPROMISE);
            int sizeAfterFirst = log.replay().size();
            // Second revoke is a no-op — the chain doesn't grow.
            store.recordRevoked("n", hash, NodeTrustCodec.REASON_COMPROMISE);
            assertThat(log.replay()).hasSize(sizeAfterFirst);
        }
    }

    @Test
    void rotationInsertsNewActiveEntryAndKeepsOld(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate oldCert = freshCert(tmp.resolve("old"), "n", "c");
            X509Certificate newCert = freshCert(tmp.resolve("new"), "n", "c");
            store.recordEstablished("n", oldCert, "p");

            store.recordRotated("n", oldCert, newCert, /* retire HLC */ Long.MAX_VALUE);
            assertThat(store.size()).isEqualTo(2);
            // Both entries are ACTIVE — old retires later via explicit revoke.
            assertThat(store.lookupActive(oldCert, Instant.now())).isPresent();
            assertThat(store.lookupActive(newCert, Instant.now())).isPresent();
        }
    }

    @Test
    void persistsAcrossRestart(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        X509Certificate peerCert = freshCert(tmp.resolve("peer"), "n", "c");
        byte[] hash = NodeCertManager.computeCertHash(peerCert);

        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore.build(log).recordEstablished("n", peerCert, "p");
        }
        try (NodeTrustLog reopened = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(reopened);
            assertThat(store.lookupByCertHash(hash)).isPresent();
            assertThat(store.size()).isEqualTo(1);
            // Chain head matches the last event's hash.
            assertThat(reopened.head()).isNotEqualTo(EventHash.GENESIS);
        }
    }

    @Test
    void autoRevokeExpiredEmitsRevokeEventsAndFiltersLookup(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate shortLived =
                    freshCertShortValidity(tmp.resolve("short"), "n", "c", Duration.ofMinutes(2));
            store.recordEstablished("n", shortLived, "p");

            // notAfter ~ now + 2 min. 'now' set well past notAfter triggers auto-revoke.
            Instant farFuture = shortLived.getNotAfter().toInstant().plus(Duration.ofMinutes(1));
            int revoked = store.autoRevokeExpired(farFuture);
            assertThat(revoked).isEqualTo(1);

            NodeTrustStore.TrustEntry entry =
                    store.lookupByCertHash(NodeCertManager.computeCertHash(shortLived))
                            .orElseThrow();
            assertThat(entry.status()).isEqualTo(NodeTrustStore.Status.REVOKED);
            assertThat(entry.revokeReason()).isEqualTo("expired");

            // lookupActive returns empty for expired entries even before auto-revoke ran (D46.6
            // defense-in-depth).
            assertThat(store.lookupActive(shortLived, farFuture)).isEmpty();
        }
    }

    @Test
    void lookupActiveFiltersExpiredCertEvenWithoutAutoRevoke(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate cert =
                    freshCertShortValidity(tmp.resolve("c"), "n", "c", Duration.ofMinutes(1));
            store.recordEstablished("n", cert, "p");

            // Without calling autoRevokeExpired, lookupActive at a notAfter+1 min still filters.
            Instant past = cert.getNotAfter().toInstant().plus(Duration.ofMinutes(1));
            assertThat(store.lookupActive(cert, past)).isEmpty();
            // But still present in lookupByCertHash (status ACTIVE — not yet revoked on chain).
            assertThat(
                            store.lookupByCertHash(NodeCertManager.computeCertHash(cert))
                                    .orElseThrow()
                                    .status())
                    .isEqualTo(NodeTrustStore.Status.ACTIVE);
        }
    }

    @Test
    void listAllOrderedByEstablishedHlc(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate first = freshCert(tmp.resolve("1"), "a", "c");
            X509Certificate second = freshCert(tmp.resolve("2"), "b", "c");
            X509Certificate third = freshCert(tmp.resolve("3"), "c", "c");
            store.recordEstablished("a", first, "p");
            store.recordEstablished("b", second, "p");
            store.recordEstablished("c", third, "p");

            List<NodeTrustStore.TrustEntry> all = store.listAll();
            assertThat(all).hasSize(3);
            assertThat(all.get(0).establishedHlc())
                    .isLessThanOrEqualTo(all.get(1).establishedHlc());
            assertThat(all.get(1).establishedHlc())
                    .isLessThanOrEqualTo(all.get(2).establishedHlc());
        }
    }

    @Test
    void chainParentLinkagePreserved(@TempDir Path tmp) throws Exception {
        NodeIdentity identity = freshIdentity(tmp);
        try (NodeTrustLog log = NodeTrustLog.open(tmp, identity, new HybridLogicalClock())) {
            NodeTrustStore store = NodeTrustStore.build(log);
            X509Certificate a = freshCert(tmp.resolve("a"), "a", "c");
            X509Certificate b = freshCert(tmp.resolve("b"), "b", "c");
            store.recordEstablished("a", a, "p");
            store.recordEstablished("b", b, "p");
            byte[] hashA = NodeCertManager.computeCertHash(a);
            store.recordRevoked("a", hashA, NodeTrustCodec.REASON_COMPROMISE);

            List<OndeEvent> events = log.replay();
            assertThat(events).hasSize(3);
            // Each event's parent_hash is the prior event's hash.
            assertThat(events.get(0).parentHash()).isEqualTo(EventHash.GENESIS);
            assertThat(events.get(1).parentHash()).isEqualTo(events.get(0).hash());
            assertThat(events.get(2).parentHash()).isEqualTo(events.get(1).hash());
        }
    }

    // ---------- helpers ----------

    private static NodeIdentity freshIdentity(Path tmp) throws IOException {
        // Reuse NodeIdentity.fromKeyPair to bypass passphrase/file persistence.
        KeyPair kp = new KeyManager().generateKeyPair();
        return NodeIdentity.fromKeyPair(kp);
    }

    private static X509Certificate freshCert(Path dir, String nodeId, String clusterId)
            throws IOException {
        return NodeCertManager.loadOrCreate(dir, nodeId, clusterId).certificate();
    }

    private static X509Certificate freshCertShortValidity(
            Path dir, String nodeId, String clusterId, Duration validity) throws IOException {
        return NodeCertManager.loadOrCreate(dir, nodeId, clusterId, validity).certificate();
    }
}
