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
import io.onde.store.license.LicenseKey;
import io.onde.store.license.LicenseVerificationException;
import io.onde.store.license.LicenseVerifier;
import io.onde.store.producer.ProducerContext;
import io.onde.store.telemetry.StoreTelemetryConfig;
import io.onde.store.telemetry.TelemetryReporter;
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
 *   <li>{@code --pkcs11-library=/usr/lib/libCryptoki2_64.so} — opt into PKCS#11 hardware-backed
 *       signing (D52, prompt 09.16). Mutually exclusive with on-disk PEM; when set, the node loads
 *       its identity from the HSM and the {@code --key-file} flag is ignored.
 *   <li>{@code --pkcs11-slot=0} — slot id within the PKCS#11 library (default 0)
 *   <li>{@code --pkcs11-alias=onde-node-key} — required when {@code --pkcs11-library} is set; names
 *       the {@code CKA_LABEL} of the private key on the token
 *   <li>{@code --pkcs11-pin-env=ONDE_PKCS11_PIN} — env var holding the user PIN; the PIN is NEVER
 *       accepted on the command line
 * </ul>
 *
 * <p>Registers a JVM shutdown hook so SIGTERM (or Ctrl-C) drains the server within {@link
 * OndeNodeServer#DEFAULT_SHUTDOWN_TIMEOUT} and flushes the producer before exit.
 */
public final class OndeNodeMain {

    /** Env var name for the commercial license key (08.01 Phase 3). */
    public static final String LICENSE_ENV_VAR = "STORE_LICENSE_KEY";

    /** CLI flag prefix for the commercial license key (08.01 Phase 3). */
    public static final String LICENSE_FLAG = "--license-key=";

    private OndeNodeMain() {}

    public static void main(String[] args) throws Exception {
        // 08.01 Phase 3 — license key is consumed before any pipeline wiring
        // so an invalid key fails fast (exit 2) before opening sockets, gRPC
        // ports, or RocksDB column families. The CLI flag wins over the env
        // var. Kept consistent with witness-server (07.02 Phase 4).
        String licenseKeyArg = null;
        java.util.List<String> remaining = new java.util.ArrayList<>(args.length);
        for (String arg : args) {
            if (arg.startsWith(LICENSE_FLAG)) {
                licenseKeyArg = arg.substring(LICENSE_FLAG.length());
            } else {
                remaining.add(arg);
            }
        }
        String licenseKey = licenseKeyArg != null ? licenseKeyArg : System.getenv(LICENSE_ENV_VAR);
        try {
            verifyLicense(licenseKey, LicenseVerifier.fromBundledKey());
        } catch (LicenseVerificationException e) {
            System.err.println("FATAL: " + e.getMessage());
            System.exit(2);
            return;
        }

        // 08.01 Phase 6 — instantiate the telemetry reporter so the wire
        // path is exercised at startup. No outbound call here; the reporter
        // refuses to send when telemetry is disabled (default). Real
        // operator opt-in arrives via the store.yaml loader landing in
        // 08.02; for v0.1.0 the runtime always boots with telemetry off.
        TelemetryReporter telemetry = new TelemetryReporter(StoreTelemetryConfig.disabled());
        if (telemetry.isEnabled()) {
            System.out.println("[telemetry] enabled: endpoint=" + telemetry.endpoint());
        } else {
            System.out.println(
                    "[telemetry] disabled (opt-in via store.yaml, see 08.02 deploy guide).");
        }

        Args parsed = Args.parse(remaining.toArray(new String[0]));

        NodeIdentity identity;
        if (parsed.pkcs11Library != null) {
            identity =
                    NodeIdentity.loadFromPkcs11(
                            parsed.pkcs11Library,
                            parsed.pkcs11Slot,
                            () -> resolvePkcs11Pin(parsed.pkcs11PinEnv),
                            parsed.pkcs11Alias);
        } else {
            identity = NodeIdentity.loadOrCreate(parsed.keyFile, PassphraseProvider::resolve);
        }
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

    /**
     * Verify the supplied license key and emit a startup log line carrying customer + tier +
     * expiry. Visible for tests; called from {@link #main(String[])} before any pipeline wiring so
     * that an invalid license fails fast before opening sockets (08.01 Phase 3).
     */
    static LicenseKey verifyLicense(String licenseKey, LicenseVerifier verifier) {
        LicenseKey decoded = verifier.verify(licenseKey);
        System.out.println(
                "[license] verified: customer="
                        + decoded.customerId()
                        + ", tier="
                        + decoded.tier()
                        + ", expires_at="
                        + decoded.expiresAt());
        return decoded;
    }

    /**
     * Resolve the PKCS#11 user PIN from the env var named on the command line. We deliberately
     * never accept the PIN inline (no {@code --pkcs11-pin=}) so it cannot end up in shell history
     * or process-listing tools.
     */
    private static char[] resolvePkcs11Pin(String envVarName) {
        String pin = System.getenv(envVarName);
        if (pin == null || pin.isEmpty()) {
            throw new IllegalStateException(
                    "--pkcs11-pin-env="
                            + envVarName
                            + " is unset or empty — populate the env var before launching"
                            + " (e.g. `export "
                            + envVarName
                            + "=...`)");
        }
        return pin.toCharArray();
    }

    /**
     * Tiny CLI parser — supports {@code --key=value} and {@code --key value}.
     *
     * <p>D52 / 09.16: when {@code --pkcs11-library} is supplied, the node loads its identity from a
     * PKCS#11 token instead of the on-disk PEM. The PKCS#11 flags are mutually exclusive with
     * {@code --key-file}: if both appear, the PKCS#11 path wins (it is the more secure default for
     * production). The user PIN is sourced from {@code --pkcs11-pin-env} (env var name) so secrets
     * never appear in the command line.
     */
    record Args(
            int port,
            Path dataDir,
            String nodeId,
            String producerId,
            int shardId,
            Path keyFile,
            boolean tls,
            Path pkcs11Library,
            int pkcs11Slot,
            String pkcs11Alias,
            String pkcs11PinEnv) {

        static Args parse(String[] argv) {
            int port = 7000;
            Path dataDir = null;
            String nodeId = "node-0";
            String producerId = "default";
            int shardId = 0;
            Path keyFile = NodeIdentity.DEFAULT_KEY_PATH;
            boolean tls = false;
            Path pkcs11Library = null;
            int pkcs11Slot = 0;
            String pkcs11Alias = null;
            String pkcs11PinEnv = "ONDE_PKCS11_PIN";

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
                    case "--pkcs11-library" -> pkcs11Library = Path.of(value);
                    case "--pkcs11-slot" -> pkcs11Slot = Integer.parseInt(value);
                    case "--pkcs11-alias" -> pkcs11Alias = value;
                    case "--pkcs11-pin-env" -> pkcs11PinEnv = value;
                    default -> throw new IllegalArgumentException("unknown flag: " + arg);
                }
            }
            Objects.requireNonNull(dataDir, "--data-dir is required");
            if (pkcs11Library != null && pkcs11Alias == null) {
                throw new IllegalArgumentException(
                        "--pkcs11-library requires --pkcs11-alias to identify the key");
            }
            return new Args(
                    port,
                    dataDir,
                    nodeId,
                    producerId,
                    shardId,
                    keyFile,
                    tls,
                    pkcs11Library,
                    pkcs11Slot,
                    pkcs11Alias,
                    pkcs11PinEnv);
        }
    }
}
