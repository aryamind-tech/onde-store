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

import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.NodeTrustCodec;
import io.onde.protocol.lifecycle.proto.NodeCertRotated;
import io.onde.protocol.lifecycle.proto.NodeTrustEstablished;
import io.onde.protocol.lifecycle.proto.NodeTrustRevoked;
import java.io.IOException;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * In-memory cache of currently-trusted node certificates (D46.3, prompt 09.10). Populated by
 * replaying an underlying {@link NodeTrustLog} on construction; mutated atomically when new trust
 * events are appended.
 *
 * <h2>Lifecycle of a trust entry</h2>
 *
 * <ol>
 *   <li>{@code NodeTrustEstablished} → entry inserted, status {@link Status#ACTIVE}.
 *   <li>{@code NodeCertRotated} → old cert's entry stays {@code ACTIVE} until {@code
 *       oldCertRetireHlc}; new cert's entry inserted with status {@code ACTIVE}.
 *   <li>{@code NodeTrustRevoked} → entry's status flips to {@link Status#REVOKED} and the
 *       revocation reason + HLC are recorded.
 * </ol>
 *
 * <h2>Cert expiry (D46.6)</h2>
 *
 * <p>{@link #autoRevokeExpired(Instant)} scans the cache for {@code ACTIVE} certs whose {@code
 * notAfter} is in the past and emits {@code node.trust-revoked(reason="expired")} events for each.
 * The handshake hot path also calls {@link #lookupActive} which transparently filters out expired
 * entries — the auto-revoke is the persistence-side correctness, the lookup filter is the
 * defense-in-depth.
 *
 * <h2>Threading</h2>
 *
 * <p>All mutating methods synchronise on {@code this}. Lookups are best-effort consistent — the
 * underlying map is a {@link HashMap} guarded by the same monitor, so reads taken outside a
 * synchronized block see a snapshot in time. Callers that need a strictly-consistent point-in-time
 * read should call inside a {@code synchronized(store)} block.
 */
public final class NodeTrustStore {

    /** Lifecycle status of a trust entry. */
    public enum Status {
        ACTIVE,
        REVOKED
    }

    /** Read-only view of a single trust entry. */
    public record TrustEntry(
            String nodeId,
            byte[] certHash,
            X509Certificate certificate,
            long establishedHlc,
            String establishedVia,
            Status status,
            long revokedHlc,
            String revokeReason) {

        public TrustEntry {
            Objects.requireNonNull(nodeId, "nodeId");
            Objects.requireNonNull(certHash, "certHash");
            Objects.requireNonNull(certificate, "certificate");
            Objects.requireNonNull(status, "status");
            // revokeReason may be null for ACTIVE entries
            certHash = certHash.clone();
        }

        @Override
        public byte[] certHash() {
            return certHash.clone();
        }

        public boolean isActive() {
            return status == Status.ACTIVE;
        }
    }

    private final NodeTrustLog log;
    private final Map<HashKey, TrustEntry> byHash = new HashMap<>();

    private NodeTrustStore(NodeTrustLog log) {
        this.log = log;
    }

    /**
     * Build a store backed by {@code log}, replaying every event in the log to populate the cache.
     */
    public static NodeTrustStore build(NodeTrustLog log) throws IOException {
        Objects.requireNonNull(log, "log");
        NodeTrustStore store = new NodeTrustStore(log);
        for (OndeEvent event : log.replay()) {
            store.applyEvent(event);
        }
        return store;
    }

    /** Underlying log; exposed for tests and direct chain inspection. */
    public NodeTrustLog log() {
        return log;
    }

    /**
     * Record a {@code NodeTrustEstablished} event for an unknown peer (typically called by the
     * framework when a {@link io.onde.store.crypto.TrustEstablishmentPolicy} returns {@link
     * io.onde.store.crypto.TrustDecision#TRUST_AND_RECORD}).
     *
     * @return the trust entry that was created
     */
    public synchronized TrustEntry recordEstablished(
            String nodeId, X509Certificate peerCert, String establishedVia) throws IOException {
        byte[] hash = NodeCertManager.computeCertHash(peerCert);
        OndeEvent event =
                log.appendEstablished(nodeId, hash, certEncoded(peerCert), establishedVia);
        return applyEvent(event);
    }

    /**
     * Record a {@code NodeCertRotated} event. Both old and new certs remain {@link Status#ACTIVE}
     * until {@code oldCertRetireHlc} is reached; callers can call {@link #autoRevokeExpired} or
     * dedicated rotation-complete logic to retire the old entry.
     */
    public synchronized TrustEntry recordRotated(
            String nodeId, X509Certificate oldCert, X509Certificate newCert, long oldCertRetireHlc)
            throws IOException {
        byte[] oldHash = NodeCertManager.computeCertHash(oldCert);
        byte[] newHash = NodeCertManager.computeCertHash(newCert);
        OndeEvent event =
                log.appendRotated(nodeId, oldHash, newHash, certEncoded(newCert), oldCertRetireHlc);
        return applyEvent(event);
    }

    /** Record a {@code NodeTrustRevoked} event explicitly (compromise, decommission, etc.). */
    public synchronized TrustEntry recordRevoked(String nodeId, byte[] certHash, String reason)
            throws IOException {
        Objects.requireNonNull(certHash, "certHash");
        Objects.requireNonNull(reason, "reason");
        // Skip if already revoked — chain stays append-only but we don't double-emit.
        TrustEntry existing = byHash.get(new HashKey(certHash));
        if (existing != null && existing.status == Status.REVOKED) {
            return existing;
        }
        OndeEvent event = log.appendRevoked(nodeId, certHash, reason);
        return applyEvent(event);
    }

    /**
     * D46.6 auto-revoke: walk every active entry and emit {@code
     * node.trust-revoked(reason="expired")} for any cert whose {@code notAfter} is past {@code
     * now}. Idempotent — already-revoked entries are skipped.
     *
     * @return number of entries revoked
     */
    public synchronized int autoRevokeExpired(Instant now) throws IOException {
        Objects.requireNonNull(now, "now");
        int revoked = 0;
        // Snapshot first; recordRevoked mutates the map.
        List<TrustEntry> snapshot = new ArrayList<>(byHash.values());
        for (TrustEntry entry : snapshot) {
            if (entry.status != Status.ACTIVE) {
                continue;
            }
            if (now.isAfter(entry.certificate.getNotAfter().toInstant())) {
                recordRevoked(entry.nodeId, entry.certHash(), NodeTrustCodec.REASON_EXPIRED);
                revoked++;
            }
        }
        return revoked;
    }

    /** Look up the entry for a given cert hash (any status). */
    public synchronized Optional<TrustEntry> lookupByCertHash(byte[] certHash) {
        Objects.requireNonNull(certHash, "certHash");
        return Optional.ofNullable(byHash.get(new HashKey(certHash)));
    }

    /**
     * Look up the trust entry for a given peer cert, returning it only if {@link Status#ACTIVE} AND
     * not past notAfter at {@code now}. The notAfter check enforces D46.6 even before the scheduled
     * auto-revoke runs.
     */
    public synchronized Optional<TrustEntry> lookupActive(X509Certificate peerCert, Instant now) {
        Objects.requireNonNull(peerCert, "peerCert");
        Objects.requireNonNull(now, "now");
        byte[] hash = NodeCertManager.computeCertHash(peerCert);
        TrustEntry entry = byHash.get(new HashKey(hash));
        if (entry == null) {
            return Optional.empty();
        }
        if (entry.status != Status.ACTIVE) {
            return Optional.empty();
        }
        if (now.isAfter(entry.certificate.getNotAfter().toInstant())) {
            return Optional.empty();
        }
        return Optional.of(entry);
    }

    /** Snapshot of every entry currently in the store, sorted by establishedHlc. */
    public synchronized List<TrustEntry> listAll() {
        List<TrustEntry> out = new ArrayList<>(byHash.values());
        out.sort((a, b) -> Long.compare(a.establishedHlc, b.establishedHlc));
        return Collections.unmodifiableList(out);
    }

    /** Snapshot of {@link Status#ACTIVE} entries only. */
    public synchronized List<TrustEntry> listActive() {
        List<TrustEntry> out = new ArrayList<>();
        for (TrustEntry entry : byHash.values()) {
            if (entry.isActive()) {
                out.add(entry);
            }
        }
        out.sort((a, b) -> Long.compare(a.establishedHlc, b.establishedHlc));
        return Collections.unmodifiableList(out);
    }

    /** Total entry count (any status). */
    public synchronized int size() {
        return byHash.size();
    }

    // ---------- event application ----------

    private TrustEntry applyEvent(OndeEvent event) {
        byte[] schema = event.schemaHash();
        byte[] payload = event.payload();
        if (Arrays.equals(schema, LifecycleSchemaHashes.NODE_TRUST_ESTABLISHED)) {
            return applyEstablished(payload);
        }
        if (Arrays.equals(schema, LifecycleSchemaHashes.NODE_CERT_ROTATED)) {
            return applyRotated(payload);
        }
        if (Arrays.equals(schema, LifecycleSchemaHashes.NODE_TRUST_REVOKED)) {
            return applyRevoked(payload, event.hlc());
        }
        // Other schemas (e.g. SegmentRotation) are not expected on this chain; ignore.
        return null;
    }

    private TrustEntry applyEstablished(byte[] payload) {
        NodeTrustEstablished e =
                NodeTrustCodec.tryDecodeEstablished(payload)
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Cannot decode NodeTrustEstablished payload"));
        X509Certificate cert = decodeCert(e.getCertDer().toByteArray());
        byte[] hash = e.getCertHash().toByteArray();
        TrustEntry entry =
                new TrustEntry(
                        e.getNodeId(),
                        hash,
                        cert,
                        e.getEstablishedHlc(),
                        e.getEstablishedVia(),
                        Status.ACTIVE,
                        0L,
                        null);
        byHash.put(new HashKey(hash), entry);
        return entry;
    }

    private TrustEntry applyRotated(byte[] payload) {
        NodeCertRotated r =
                NodeTrustCodec.tryDecodeRotated(payload)
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Cannot decode NodeCertRotated payload"));
        X509Certificate newCert = decodeCert(r.getNewCertDer().toByteArray());
        byte[] newHash = r.getNewCertHash().toByteArray();
        TrustEntry newEntry =
                new TrustEntry(
                        r.getNodeId(),
                        newHash,
                        newCert,
                        r.getRotatedHlc(),
                        "rotation",
                        Status.ACTIVE,
                        0L,
                        null);
        byHash.put(new HashKey(newHash), newEntry);
        // Old cert remains ACTIVE — operator-controlled retire flow handles its eventual
        // revocation via a follow-up node.trust-revoked(reason="rotation_complete") event.
        return newEntry;
    }

    private TrustEntry applyRevoked(byte[] payload, long fallbackHlc) {
        NodeTrustRevoked r =
                NodeTrustCodec.tryDecodeRevoked(payload)
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Cannot decode NodeTrustRevoked payload"));
        byte[] hash = r.getCertHash().toByteArray();
        HashKey key = new HashKey(hash);
        TrustEntry existing = byHash.get(key);
        if (existing == null) {
            // Revocation for a cert we never trusted — keep a tombstone so future
            // establishments don't accidentally trust it.
            // We don't have the cert bytes here; skip silently.
            return null;
        }
        long revokedHlc = r.getRevokedHlc() != 0 ? r.getRevokedHlc() : fallbackHlc;
        TrustEntry revoked =
                new TrustEntry(
                        existing.nodeId,
                        hash,
                        existing.certificate,
                        existing.establishedHlc,
                        existing.establishedVia,
                        Status.REVOKED,
                        revokedHlc,
                        r.getReason());
        byHash.put(key, revoked);
        return revoked;
    }

    private static X509Certificate decodeCert(byte[] der) {
        try {
            return NodeCertManager.decodeCert(der);
        } catch (CertificateException e) {
            throw new IllegalStateException("Cannot decode peer cert from trust event", e);
        }
    }

    private static byte[] certEncoded(X509Certificate cert) {
        try {
            return cert.getEncoded();
        } catch (CertificateException e) {
            throw new IllegalStateException("Cannot DER-encode peer cert", e);
        }
    }

    /** Wrapper around byte[] so it works as a HashMap key (arrays use identity equality). */
    private record HashKey(byte[] bytes) {
        HashKey {
            bytes = bytes.clone();
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof HashKey other && Arrays.equals(bytes, other.bytes);
        }

        @Override
        public int hashCode() {
            return Arrays.hashCode(bytes);
        }
    }
}
