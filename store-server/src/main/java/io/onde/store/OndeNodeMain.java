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
package io.onde.store;

import io.onde.store.crypto.PassphraseProvider;
import io.onde.store.internal.crypto.NodeIdentity;
import io.onde.store.producer.ProducerContext;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.Objects;

/**
 * Entry point for {@code onde start} on a single-node deployment.
 *
 * <p>CLI flags (long form, {@code --key=value} or {@code --key value}):
 *
 * <ul>
 *   <li>{@code --port=7000} — TCP port; defaults to 7000
 *   <li>{@code --data-dir=/var/onde} — segment + CAS root; required
 *   <li>{@code --node-id=node-0} — heartbeat / replication identity
 *   <li>{@code --producer-id=default} — single-producer name for now
 *   <li>{@code --shard-id=0}
 *   <li>{@code --key-file=$HOME/.onde/node.key} — encrypted PKCS#8 PEM, generated if missing
 *   <li>{@code --tls=false} — accept plaintext (dev only); production should pass {@code true}
 * </ul>
 *
 * <p>Registers a JVM shutdown hook so SIGTERM (or Ctrl-C) drains the server within {@link
 * OndeNodeServer#DEFAULT_SHUTDOWN_TIMEOUT} and flushes the producer before exit.
 */
public final class OndeNodeMain {

    private OndeNodeMain() {}

    public static void main(String[] args) throws Exception {
        Args parsed = Args.parse(args);

        NodeIdentity identity =
                NodeIdentity.loadOrCreate(parsed.keyFile, PassphraseProvider::resolve);
        KeyPair keyPair = new KeyPair(identity.publicKey(), identity.privateKey());

        OndeNodeServerConfig config =
                OndeNodeServerConfig.builder()
                        .port(parsed.port)
                        .dataDir(parsed.dataDir)
                        .nodeId(parsed.nodeId)
                        .producerId(parsed.producerId)
                        .shardId(parsed.shardId)
                        .segmentSize(ProducerContext.DEFAULT_SEGMENT_SIZE)
                        .keyPair(keyPair)
                        .tlsEnabled(parsed.tls)
                        .build();

        OndeNodeServer server = OndeNodeServer.start(config);

        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    try {
                                        server.shutdownGracefully(Duration.ofSeconds(5));
                                    } catch (Exception e) {
                                        // best-effort shutdown — JVM is exiting either way
                                    }
                                },
                                "onde-shutdown"));

        System.out.printf(
                "[onde] node %s listening on :%d (data=%s, producer=%s/%d)%n",
                parsed.nodeId, server.port(), parsed.dataDir, parsed.producerId, parsed.shardId);
        server.awaitTermination();
    }

    /** Tiny CLI parser — supports {@code --key=value} and {@code --key value}. */
    record Args(
            int port,
            Path dataDir,
            String nodeId,
            String producerId,
            int shardId,
            Path keyFile,
            boolean tls) {

        static Args parse(String[] argv) {
            int port = 7000;
            Path dataDir = null;
            String nodeId = "node-0";
            String producerId = "default";
            int shardId = 0;
            Path keyFile = NodeIdentity.DEFAULT_KEY_PATH;
            boolean tls = false;

            for (int i = 0; i < argv.length; i++) {
                String arg = argv[i];
                int eq = arg.indexOf('=');
                String key = eq >= 0 ? arg.substring(0, eq) : arg;
                String value =
                        eq >= 0 ? arg.substring(eq + 1) : (i + 1 < argv.length ? argv[++i] : "");
                switch (key) {
                    case "--port" -> port = Integer.parseInt(value);
                    case "--data-dir" -> dataDir = Path.of(value);
                    case "--node-id" -> nodeId = value;
                    case "--producer-id" -> producerId = value;
                    case "--shard-id" -> shardId = Integer.parseInt(value);
                    case "--key-file" -> keyFile = Path.of(value);
                    case "--tls" -> tls = Boolean.parseBoolean(value);
                    default -> throw new IllegalArgumentException("unknown flag: " + arg);
                }
            }
            Objects.requireNonNull(dataDir, "--data-dir is required");
            return new Args(port, dataDir, nodeId, producerId, shardId, keyFile, tls);
        }
    }
}
