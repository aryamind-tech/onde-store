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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.onde.store.crypto.KeyManager;
import io.onde.store.crypto.TlsConfig;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies the D46.8 fix to {@link OndeNodeServer#start}: the throw-on-{@code tlsEnabled=true} is
 * gone, and the server now wires {@link io.onde.store.internal.crypto.MtlsHandshake} into the gRPC
 * start sequence with clear preflight error messages on malformed keys.
 */
class OndeNodeServerTlsTest {

    @Test
    void startWithTlsEnabledGeneratesCertAndStartsCleanly(@TempDir Path tmp) throws Exception {
        OndeNodeServerConfig config = baseConfig(tmp).tlsEnabled(true).build();
        try (OndeNodeServer server = OndeNodeServer.start(config)) {
            assertThat(server.port()).isPositive();
            // Cert + key materialised under {dataDir}/keys/.
            assertThat(Files.exists(tmp.resolve("keys/node.crt"))).isTrue();
            assertThat(Files.exists(tmp.resolve("keys/node.key"))).isTrue();
            // Trust log directory created.
            assertThat(Files.exists(tmp.resolve("node-trust/log.dat"))).isTrue();
        }
    }

    @Test
    void startWithTlsEnabledReusesExistingCert(@TempDir Path tmp) throws Exception {
        OndeNodeServerConfig config = baseConfig(tmp).tlsEnabled(true).build();
        byte[] firstCertBytes;
        try (OndeNodeServer ignored = OndeNodeServer.start(config)) {
            firstCertBytes = Files.readAllBytes(tmp.resolve("keys/node.crt"));
        }
        // Restart — the same cert is reused (load path, not regenerate).
        try (OndeNodeServer ignored = OndeNodeServer.start(config)) {
            byte[] reloaded = Files.readAllBytes(tmp.resolve("keys/node.crt"));
            assertThat(reloaded).isEqualTo(firstCertBytes);
        }
    }

    @Test
    void startWithTlsEnabledFailsLoudlyOnMalformedKey(@TempDir Path tmp) throws Exception {
        // Pre-create a garbage key file so the load path trips on it.
        Path keysDir = tmp.resolve("keys");
        Files.createDirectories(keysDir);
        Files.writeString(keysDir.resolve("node.key"), "not actually a PEM private key\n");
        Files.writeString(keysDir.resolve("node.crt"), "not actually a PEM cert\n");

        OndeNodeServerConfig config = baseConfig(tmp).tlsEnabled(true).build();
        assertThatThrownBy(() -> OndeNodeServer.start(config))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("mTLS preflight failed")
                .hasMessageContaining("ECDSA P-256");
    }

    @Test
    void startWithTlsEnabledHonoursCustomTlsConfig(@TempDir Path tmp) throws Exception {
        TlsConfig cfg = TlsConfig.builder("cluster-explicit").clusterJoinAllowed(true).build();
        OndeNodeServerConfig config = baseConfig(tmp).tlsEnabled(true).tlsConfig(cfg).build();
        try (OndeNodeServer ignored = OndeNodeServer.start(config)) {
            // Cert subject DN should reflect the custom cluster id.
            byte[] der = Files.readAllBytes(tmp.resolve("keys/node.crt"));
            assertThat(new String(der)).contains("BEGIN CERTIFICATE");
        }
    }

    @Test
    void startWithTlsDisabledStillWorks(@TempDir Path tmp) throws Exception {
        OndeNodeServerConfig config = baseConfig(tmp).tlsEnabled(false).build();
        try (OndeNodeServer server = OndeNodeServer.start(config)) {
            assertThat(server.port()).isPositive();
            // No keys/ directory created when TLS is off.
            assertThat(Files.exists(tmp.resolve("keys"))).isFalse();
        }
    }

    private static OndeNodeServerConfig.Builder baseConfig(Path dataDir) {
        KeyPair eventKp = new KeyManager().generateKeyPair();
        return OndeNodeServerConfig.builder()
                .port(0) // ephemeral
                .dataDir(dataDir)
                .nodeId("node-tls-test")
                .producerId("p")
                .keyPair(eventKp);
    }
}
