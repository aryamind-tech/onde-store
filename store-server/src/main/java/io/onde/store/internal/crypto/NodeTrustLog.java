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

import io.onde.protocol.chain.HashComputer;
import io.onde.protocol.codec.OndeEventCodec;
import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.protocol.event.EventHash;
import io.onde.protocol.event.OndeEvent;
import io.onde.protocol.lifecycle.LifecycleSchemaHashes;
import io.onde.protocol.lifecycle.NodeTrustCodec;
import io.onde.protocol.time.HybridLogicalClock;
import io.onde.sdk.EventSigner;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.PublicKey;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Append-only signed log for cluster node-trust events (D46.3, prompt 09.10). Stored at {@code
 * {dataDir}/node-trust/log.dat} as a sequence of {@code uint32-BE length || OndeEvent bytes}
 * records.
 *
 * <p>Each event:
 *
 * <ul>
 *   <li>carries one of the three node-trust lifecycle payloads (D46.3) — {@code
 *       NodeTrustEstablished}, {@code NodeCertRotated}, {@code NodeTrustRevoked}
 *   <li>chain-links to the previous event's hash via {@code parent_hash}
 *   <li>is signed by the local node's signing key (the {@link NodeIdentity} keypair, distinct from
 *       the X.509 cert keypair governed by {@link NodeCertManager})
 * </ul>
 *
 * <p>Replay walks the file in order and yields every event for {@link NodeTrustStore} to consume,
 * rebuilding the in-memory trust set deterministically.
 *
 * <h2>v0.1.0 simplifications</h2>
 *
 * <p>The log is local-only: cluster-wide replication of node-trust events lands with the cluster
 * join CLI command (Phase 8, D46.4). For now, each node maintains its own log; the operator
 * bootstraps trust on a new node by pointing it at an existing node and replaying that node's log
 * (CLI surface in Phase 8). Within a single node, the log is the single source of truth — restart
 * recovery is mechanical replay.
 *
 * <p>The log is NOT a {@link io.onde.store.producer.ProducerContext} — primary-chain machinery
 * (Chronicle Queue segments, RocksDB CAS, multi-backup replication) is unnecessarily heavyweight
 * for the trust log. A flat, length-prefixed file with chain-linked OndeEvents is sufficient;
 * tamper detection comes from the chain hash, signature verification from the producer-key
 * fingerprint embedded in each event.
 *
 * <h2>Threading</h2>
 *
 * <p>Single-writer assumed: only the framework's cluster-join / cert-rotation / revocation code
 * paths call {@link #append}. Callers must serialise concurrent appends externally (typically the
 * {@link NodeTrustStore} owns this log and serialises through its own monitor).
 */
public final class NodeTrustLog implements AutoCloseable {

    private static final String LOG_FILE_NAME = "log.dat";

    private final Path logPath;
    private final FileChannel channel;
    private final EventSigner signer;
    private final byte[] producerKeyFingerprint;
    private final HybridLogicalClock clock;
    private EventHash head;

    private NodeTrustLog(
            Path logPath,
            FileChannel channel,
            EventSigner signer,
            byte[] producerKeyFingerprint,
            HybridLogicalClock clock,
            EventHash head) {
        this.logPath = logPath;
        this.channel = channel;
        this.signer = signer;
        this.producerKeyFingerprint = producerKeyFingerprint;
        this.clock = clock;
        this.head = head;
    }

    /**
     * Open or create the trust log under {@code dataDir}, recovering the chain head by replaying
     * existing events. Uses the supplied {@link NodeIdentity} for signing and fingerprint
     * derivation (the same per-node identity that signs primary chain events).
     */
    public static NodeTrustLog open(Path dataDir, NodeIdentity identity, HybridLogicalClock clock)
            throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(clock, "clock");
        Path dir = dataDir.resolve("node-trust");
        Files.createDirectories(dir);
        Path logPath = dir.resolve(LOG_FILE_NAME);

        FileChannel channel =
                FileChannel.open(
                        logPath,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE);
        // Seek to end so subsequent writes append.
        channel.position(channel.size());

        EventHash recoveredHead = recoverHead(logPath);

        return new NodeTrustLog(
                logPath,
                channel,
                identity.newSigner(),
                identity.fingerprint(),
                clock,
                recoveredHead);
    }

    /**
     * Test seam: open against an explicit signer / fingerprint pair without instantiating a {@link
     * NodeIdentity} (used by tests that craft mock identities).
     */
    public static NodeTrustLog openWithSigner(
            Path dataDir, EventSigner signer, PublicKey publicKey, HybridLogicalClock clock)
            throws IOException {
        Objects.requireNonNull(publicKey, "publicKey");
        Path dir = dataDir.resolve("node-trust");
        Files.createDirectories(dir);
        Path logPath = dir.resolve(LOG_FILE_NAME);
        FileChannel channel =
                FileChannel.open(
                        logPath,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.READ,
                        StandardOpenOption.WRITE);
        channel.position(channel.size());
        EventHash recovered = recoverHead(logPath);
        return new NodeTrustLog(
                logPath, channel, signer, KeyFingerprint.fingerprint(publicKey), clock, recovered);
    }

    /** Path of the persistent log file. */
    public Path logPath() {
        return logPath;
    }

    /** Current chain head (last appended event's hash, or {@link EventHash#GENESIS} if empty). */
    public EventHash head() {
        return head;
    }

    /** Append a {@code NodeTrustEstablished} event and return it. */
    public synchronized OndeEvent appendEstablished(
            String nodeId, byte[] peerCertHash, byte[] peerCertDer, String establishedVia)
            throws IOException {
        long hlc = clock.now();
        byte[] payload =
                NodeTrustCodec.encodeEstablished(
                        nodeId, peerCertHash, peerCertDer, hlc, establishedVia);
        return appendInternal(LifecycleSchemaHashes.NODE_TRUST_ESTABLISHED, payload, hlc);
    }

    /** Append a {@code NodeCertRotated} event and return it. */
    public synchronized OndeEvent appendRotated(
            String nodeId,
            byte[] oldCertHash,
            byte[] newCertHash,
            byte[] newCertDer,
            long oldCertRetireHlc)
            throws IOException {
        long hlc = clock.now();
        byte[] payload =
                NodeTrustCodec.encodeRotated(
                        nodeId, oldCertHash, newCertHash, newCertDer, hlc, oldCertRetireHlc);
        return appendInternal(LifecycleSchemaHashes.NODE_CERT_ROTATED, payload, hlc);
    }

    /** Append a {@code NodeTrustRevoked} event and return it. */
    public synchronized OndeEvent appendRevoked(String nodeId, byte[] certHash, String reason)
            throws IOException {
        long hlc = clock.now();
        byte[] payload = NodeTrustCodec.encodeRevoked(nodeId, certHash, reason, hlc);
        return appendInternal(LifecycleSchemaHashes.NODE_TRUST_REVOKED, payload, hlc);
    }

    private OndeEvent appendInternal(byte[] schemaHash, byte[] payload, long hlc)
            throws IOException {
        EventHash parent = head;
        byte[] preimage =
                HashComputer.preimage(
                        parent, hlc, schemaHash, producerKeyFingerprint, payload, List.of());
        EventHash newHash =
                HashComputer.computeHash(
                        parent, hlc, schemaHash, producerKeyFingerprint, payload, List.of());
        byte[] signature = signer.sign(preimage);
        OndeEvent event =
                new OndeEvent(
                        newHash,
                        parent,
                        hlc,
                        schemaHash,
                        producerKeyFingerprint,
                        payload,
                        signature,
                        List.of());
        byte[] encoded = OndeEventCodec.encode(event);
        ByteBuffer header = ByteBuffer.allocate(4).putInt(encoded.length).flip();
        ByteBuffer body = ByteBuffer.wrap(encoded);
        while (header.hasRemaining()) {
            channel.write(header);
        }
        while (body.hasRemaining()) {
            channel.write(body);
        }
        channel.force(false);
        head = newHash;
        return event;
    }

    /** Walk every event in chain order. */
    public synchronized List<OndeEvent> replay() throws IOException {
        List<OndeEvent> all = new ArrayList<>();
        try (InputStream in = Files.newInputStream(logPath)) {
            DataInputStream din = new DataInputStream(in);
            while (true) {
                int len;
                try {
                    len = din.readInt();
                } catch (EOFException eof) {
                    break;
                }
                if (len <= 0) {
                    throw new IOException("Corrupt trust log: non-positive record length " + len);
                }
                byte[] body = new byte[len];
                din.readFully(body);
                all.add(OndeEventCodec.decode(body));
            }
        }
        return all;
    }

    private static EventHash recoverHead(Path logPath) throws IOException {
        EventHash recovered = EventHash.GENESIS;
        try (InputStream in = Files.newInputStream(logPath)) {
            DataInputStream din = new DataInputStream(in);
            while (true) {
                int len;
                try {
                    len = din.readInt();
                } catch (EOFException eof) {
                    break;
                }
                if (len <= 0) {
                    throw new IOException("Corrupt trust log: non-positive record length " + len);
                }
                byte[] body = new byte[len];
                din.readFully(body);
                OndeEvent event = OndeEventCodec.decode(body);
                recovered = event.hash();
            }
        }
        return recovered;
    }

    /** Encode a single record as it would be written to the log — exposed for chain replication. */
    public static byte[] encodeRecord(OndeEvent event) {
        byte[] body = OndeEventCodec.encode(event);
        ByteArrayOutputStream out = new ByteArrayOutputStream(body.length + 4);
        out.write((body.length >>> 24) & 0xFF);
        out.write((body.length >>> 16) & 0xFF);
        out.write((body.length >>> 8) & 0xFF);
        out.write(body.length & 0xFF);
        out.write(body, 0, body.length);
        return out.toByteArray();
    }

    /** Inject a pre-built event from an external source (e.g. a peer's log). Updates head. */
    public synchronized void appendExternal(OndeEvent event) throws IOException {
        Objects.requireNonNull(event, "event");
        if (!event.parentHash().equals(head)) {
            throw new IOException(
                    "Cannot append external event: parent="
                            + event.parentHash().toHex()
                            + " does not match current head="
                            + head.toHex());
        }
        byte[] encoded = OndeEventCodec.encode(event);
        ByteBuffer header = ByteBuffer.allocate(4).putInt(encoded.length).flip();
        ByteBuffer body = ByteBuffer.wrap(encoded);
        while (header.hasRemaining()) {
            channel.write(header);
        }
        while (body.hasRemaining()) {
            channel.write(body);
        }
        channel.force(false);
        head = event.hash();
    }

    @Override
    public synchronized void close() throws IOException {
        channel.close();
    }
}
