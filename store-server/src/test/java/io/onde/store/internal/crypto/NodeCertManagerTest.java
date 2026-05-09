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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class NodeCertManagerTest {

    @Test
    void generatesSelfSignedEcdsaCertWithExpectedFields(@TempDir Path tmp) throws Exception {
        NodeCertManager mgr = NodeCertManager.loadOrCreate(tmp, "node-1", "cluster-east");

        X509Certificate cert = mgr.certificate();
        assertThat(cert.getPublicKey().getAlgorithm()).isEqualTo("EC");
        assertThat(cert.getSigAlgName()).isEqualToIgnoringCase("SHA256withECDSA");

        // Subject DN includes CN/O/OU per D46.1.
        String subject = cert.getSubjectX500Principal().getName();
        assertThat(subject).contains("CN=node-1");
        assertThat(subject).contains("O=Onde");
        assertThat(subject).contains("OU=cluster-east");

        // Self-signed: issuer == subject.
        assertThat(cert.getIssuerX500Principal()).isEqualTo(cert.getSubjectX500Principal());

        // Validity in expected ballpark (~1 year default).
        long lifetime =
                cert.getNotAfter().toInstant().toEpochMilli()
                        - cert.getNotBefore().toInstant().toEpochMilli();
        assertThat(lifetime)
                .isBetween(Duration.ofDays(360).toMillis(), Duration.ofDays(370).toMillis());

        // Key usage and EKU per D46.1.
        boolean[] keyUsage = cert.getKeyUsage();
        assertThat(keyUsage[0]).as("digitalSignature").isTrue();
        assertThat(keyUsage[2]).as("keyEncipherment").isTrue();
        assertThat(cert.getExtendedKeyUsage())
                .containsExactlyInAnyOrder("1.3.6.1.5.5.7.3.1", "1.3.6.1.5.5.7.3.2");

        // certHash is 32 bytes and matches recompute.
        byte[] hash = mgr.certHash();
        assertThat(hash).hasSize(32);
        assertThat(hash).isEqualTo(NodeCertManager.computeCertHash(cert));

        // Persisted files exist.
        assertThat(Files.exists(mgr.certPath())).isTrue();
        assertThat(Files.exists(mgr.keyPath())).isTrue();
    }

    @Test
    void persistedKeyHasOwnerOnlyPermissions(@TempDir Path tmp) throws Exception {
        NodeCertManager mgr = NodeCertManager.loadOrCreate(tmp, "n", "c");
        try {
            Set<PosixFilePermission> perms = Files.getPosixFilePermissions(mgr.keyPath());
            assertThat(perms)
                    .containsExactlyInAnyOrder(
                            PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);
        } catch (UnsupportedOperationException e) {
            // POSIX not supported on this filesystem (Windows): test is a no-op there.
        }
    }

    @Test
    void roundTripPersistAndLoad(@TempDir Path tmp) throws Exception {
        NodeCertManager first = NodeCertManager.loadOrCreate(tmp, "node-x", "cluster-a");
        byte[] firstHash = first.certHash();

        NodeCertManager second = NodeCertManager.loadOrCreate(tmp, "node-x", "cluster-a");
        // Same disk artefacts → same cert returned (load path, not regenerate).
        assertThat(second.certHash()).isEqualTo(firstHash);
        assertThat(second.certificate().getEncoded()).isEqualTo(first.certificate().getEncoded());
        // Private keys also match.
        assertThat(second.privateKey().getEncoded()).isEqualTo(first.privateKey().getEncoded());
    }

    @Test
    void generateForcesFreshKeyEvenIfFilesExist(@TempDir Path tmp) throws Exception {
        NodeCertManager first = NodeCertManager.loadOrCreate(tmp, "n", "c");
        // generate() unconditionally writes a fresh keypair + cert, overwriting on disk.
        NodeCertManager second = NodeCertManager.generate(tmp, "n", "c", Duration.ofDays(30));
        assertThat(second.certHash()).isNotEqualTo(first.certHash());

        // After generate(), loadOrCreate sees the new cert.
        NodeCertManager third = NodeCertManager.loadOrCreate(tmp, "n", "c");
        assertThat(third.certHash()).isEqualTo(second.certHash());
    }

    @Test
    void shortValidityRespected(@TempDir Path tmp) throws Exception {
        NodeCertManager mgr = NodeCertManager.loadOrCreate(tmp, "n", "c", Duration.ofMinutes(5));
        long lifetime =
                mgr.certificate().getNotAfter().toInstant().toEpochMilli()
                        - mgr.certificate().getNotBefore().toInstant().toEpochMilli();
        // ~5 minutes plus the 1-minute back-skew.
        assertThat(lifetime)
                .isBetween(Duration.ofMinutes(5).toMillis(), Duration.ofMinutes(8).toMillis());
    }

    @Test
    void rejectsZeroOrNegativeValidity(@TempDir Path tmp) {
        assertThatThrownBy(() -> NodeCertManager.loadOrCreate(tmp, "n", "c", Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("validity");
        assertThatThrownBy(
                        () -> NodeCertManager.loadOrCreate(tmp, "n", "c", Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void isValidAtChecksValidityWindow(@TempDir Path tmp) throws Exception {
        NodeCertManager mgr = NodeCertManager.loadOrCreate(tmp, "n", "c", Duration.ofMinutes(10));
        Instant now = Instant.now();
        assertThat(mgr.isValidAt(now)).isTrue();
        assertThat(mgr.isValidAt(now.plus(Duration.ofDays(365)))).isFalse();
        assertThat(mgr.isValidAt(now.minus(Duration.ofDays(365)))).isFalse();
    }

    @Test
    void decodeCertRoundTrips(@TempDir Path tmp) throws Exception {
        NodeCertManager mgr = NodeCertManager.loadOrCreate(tmp, "n", "c");
        byte[] der = mgr.certificate().getEncoded();
        X509Certificate decoded = NodeCertManager.decodeCert(der);
        assertThat(decoded.getEncoded()).isEqualTo(der);
        assertThat(NodeCertManager.computeCertHash(decoded)).isEqualTo(mgr.certHash());
    }
}
