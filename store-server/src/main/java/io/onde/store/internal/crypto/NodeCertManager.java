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

import io.onde.store.crypto.KeyManager;
import java.io.IOException;
import java.io.StringWriter;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.GeneralName;
import org.bouncycastle.asn1.x509.GeneralNames;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.asn1.x509.KeyUsage;
import org.bouncycastle.cert.X509v3CertificateBuilder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.OperatorCreationException;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;

/**
 * Manages a node's TLS X.509 certificate lifecycle (D46.1, prompt 09.10): generates a self-signed
 * ECDSA P-256 certificate with subject {@code CN={nodeId}, O=Onde, OU={clusterId}}, configurable
 * validity period (default 1 year), Subject Alternative Names (hostname + IP), and key usage
 * extensions for both serverAuth and clientAuth (mTLS requires both).
 *
 * <p>The cert and its private key are persisted as PEM files in {@code {dataDir}/keys/}:
 *
 * <ul>
 *   <li>{@code node.crt} — X.509 certificate, world-readable
 *   <li>{@code node.key} — unencrypted PKCS#8 private key, file mode {@code 0600}
 * </ul>
 *
 * <p>The unencrypted key on disk is intentional: the node is the sole consumer of its own private
 * key for TLS handshake; encrypting it would require a passphrase at every restart, which conflicts
 * with operator expectations for unattended cluster boot. The 0600 permission bit is the boundary —
 * the data directory is expected to be on local-only disk with restricted access.
 *
 * <p>This class is independent of {@link NodeIdentity} (event signing). The two share an algorithm
 * (ECDSA P-256) but separate keypairs by design: TLS endpoint authentication and event signing have
 * different rotation cadences (event keys are governed by §3.3 + key-compromise events; TLS keys
 * are governed by D46.5 cert rotation).
 */
public final class NodeCertManager {

    /** Subject DN organisation field. Constant per D46.1. */
    public static final String SUBJECT_ORGANISATION = "Onde";

    /** Default cert validity period — 365 days from generation per D46.1. */
    public static final Duration DEFAULT_VALIDITY = Duration.ofDays(365);

    private static final String CERT_FILE_NAME = "node.crt";
    private static final String KEY_FILE_NAME = "node.key";
    private static final String SIGNATURE_ALGORITHM = "SHA256withECDSA";

    private final X509Certificate certificate;
    private final PrivateKey privateKey;
    private final byte[] certHash;
    private final Path certPath;
    private final Path keyPath;

    private NodeCertManager(
            X509Certificate certificate,
            PrivateKey privateKey,
            byte[] certHash,
            Path certPath,
            Path keyPath) {
        this.certificate = certificate;
        this.privateKey = privateKey;
        this.certHash = certHash;
        this.certPath = certPath;
        this.keyPath = keyPath;
    }

    /**
     * Load the cert + key from {@code {dataDir}/keys/}, generating a fresh self-signed cert if
     * either file is missing. Generation uses the default validity (365 days) and the local
     * machine's hostname + IP for the Subject Alternative Names.
     */
    public static NodeCertManager loadOrCreate(Path dataDir, String nodeId, String clusterId)
            throws IOException {
        return loadOrCreate(dataDir, nodeId, clusterId, DEFAULT_VALIDITY);
    }

    /** Validity-overridable variant for tests that need short-lived certs. */
    public static NodeCertManager loadOrCreate(
            Path dataDir, String nodeId, String clusterId, Duration validity) throws IOException {
        Objects.requireNonNull(dataDir, "dataDir");
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(clusterId, "clusterId");
        Objects.requireNonNull(validity, "validity");
        if (validity.isNegative() || validity.isZero()) {
            throw new IllegalArgumentException("validity must be positive: " + validity);
        }

        Path keysDir = dataDir.resolve("keys");
        Files.createDirectories(keysDir);
        Path certPath = keysDir.resolve(CERT_FILE_NAME);
        Path keyPath = keysDir.resolve(KEY_FILE_NAME);

        if (Files.exists(certPath) && Files.exists(keyPath)) {
            return load(certPath, keyPath);
        }
        return generateAndPersist(certPath, keyPath, nodeId, clusterId, validity);
    }

    /**
     * Generate, persist and return a fresh self-signed cert. Public for explicit-rotation paths.
     */
    public static NodeCertManager generate(
            Path dataDir, String nodeId, String clusterId, Duration validity) throws IOException {
        Path keysDir = dataDir.resolve("keys");
        Files.createDirectories(keysDir);
        Path certPath = keysDir.resolve(CERT_FILE_NAME);
        Path keyPath = keysDir.resolve(KEY_FILE_NAME);
        return generateAndPersist(certPath, keyPath, nodeId, clusterId, validity);
    }

    private static NodeCertManager generateAndPersist(
            Path certPath, Path keyPath, String nodeId, String clusterId, Duration validity)
            throws IOException {
        KeyPair keyPair = new KeyManager().generateKeyPair();
        X509Certificate cert = buildSelfSignedCertificate(keyPair, nodeId, clusterId, validity);
        writeCertPem(certPath, cert);
        writeKeyPem(keyPath, keyPair.getPrivate());
        byte[] hash = sha256(certEncoded(cert));
        return new NodeCertManager(cert, keyPair.getPrivate(), hash, certPath, keyPath);
    }

    private static NodeCertManager load(Path certPath, Path keyPath) throws IOException {
        X509Certificate cert = readCertPem(certPath);
        PrivateKey key = readKeyPem(keyPath);
        byte[] hash = sha256(certEncoded(cert));
        return new NodeCertManager(cert, key, hash, certPath, keyPath);
    }

    /** The X.509 certificate this node presents to peers. */
    public X509Certificate certificate() {
        return certificate;
    }

    /** Private key matching {@link #certificate()}. */
    public PrivateKey privateKey() {
        return privateKey;
    }

    /** SHA-256 of the cert's DER bytes — primary identity discriminator in the trust store. */
    public byte[] certHash() {
        return certHash.clone();
    }

    /** Path of the persisted cert PEM. */
    public Path certPath() {
        return certPath;
    }

    /** Path of the persisted private-key PEM. */
    public Path keyPath() {
        return keyPath;
    }

    /** True iff {@code now} is within the cert's notBefore/notAfter window. */
    public boolean isValidAt(Instant now) {
        Date d = Date.from(now);
        return !d.before(certificate.getNotBefore()) && !d.after(certificate.getNotAfter());
    }

    // ---------- X.509 building ----------

    private static X509Certificate buildSelfSignedCertificate(
            KeyPair keyPair, String nodeId, String clusterId, Duration validity) {
        Instant now = Instant.now();
        Date notBefore = Date.from(now.minus(Duration.ofMinutes(1))); // small back-skew
        Date notAfter = Date.from(now.plus(validity));

        X500Name subject =
                new X500Name(
                        "CN="
                                + escapeDn(nodeId)
                                + ", O="
                                + SUBJECT_ORGANISATION
                                + ", OU="
                                + escapeDn(clusterId));
        BigInteger serial =
                BigInteger.valueOf(now.toEpochMilli())
                        .shiftLeft(20)
                        .or(BigInteger.valueOf(System.nanoTime() & 0xFFFFFL));

        X509v3CertificateBuilder builder =
                new JcaX509v3CertificateBuilder(
                        subject, serial, notBefore, notAfter, subject, keyPair.getPublic());

        try {
            builder.addExtension(
                    Extension.keyUsage,
                    true,
                    new KeyUsage(KeyUsage.digitalSignature | KeyUsage.keyEncipherment));
            builder.addExtension(
                    Extension.extendedKeyUsage,
                    false,
                    new ExtendedKeyUsage(
                            new KeyPurposeId[] {
                                KeyPurposeId.id_kp_serverAuth, KeyPurposeId.id_kp_clientAuth
                            }));
            // Subject Alternative Name: hostname + IP. Best-effort — fall back gracefully if
            // either cannot be determined (e.g. ephemeral test container without DNS).
            GeneralNames sans = subjectAltNames(nodeId);
            if (sans != null) {
                builder.addExtension(Extension.subjectAlternativeName, false, sans);
            }

            ContentSigner signer =
                    new JcaContentSignerBuilder(SIGNATURE_ALGORITHM)
                            .setProvider(
                                    org.bouncycastle.jce.provider.BouncyCastleProvider
                                            .PROVIDER_NAME)
                            .build(keyPair.getPrivate());
            return new JcaX509CertificateConverter()
                    .setProvider(org.bouncycastle.jce.provider.BouncyCastleProvider.PROVIDER_NAME)
                    .getCertificate(builder.build(signer));
        } catch (OperatorCreationException | java.security.cert.CertificateException e) {
            throw new IllegalStateException("Failed to build self-signed cert", e);
        } catch (java.io.IOException e) {
            // BC's addExtension can throw IOException for ASN.1 encoding; rethrow as runtime
            // since the inputs here are framework-controlled.
            throw new IllegalStateException("ASN.1 encoding failed building cert", e);
        }
    }

    private static GeneralNames subjectAltNames(String nodeId) {
        try {
            InetAddress local = InetAddress.getLocalHost();
            GeneralName host = new GeneralName(GeneralName.dNSName, local.getHostName());
            GeneralName ip = new GeneralName(GeneralName.iPAddress, local.getHostAddress());
            // node_id is also encoded as a DNSName so peers can match the SAN against the
            // logical identity, even if reverse-DNS doesn't return the expected hostname.
            GeneralName nodeIdSan = new GeneralName(GeneralName.dNSName, nodeId);
            return new GeneralNames(new GeneralName[] {host, ip, nodeIdSan});
        } catch (UnknownHostException e) {
            return null;
        }
    }

    private static String escapeDn(String value) {
        // Minimal RFC-4514 escaping for DN attribute values. We don't allow control chars; the
        // rest are rare in practice but escape defensively.
        StringBuilder sb = new StringBuilder(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == ',' || c == '+' || c == '"' || c == '\\' || c == '<' || c == '>' || c == ';') {
                sb.append('\\').append(c);
            } else if (c == ' ' && (i == 0 || i == value.length() - 1)) {
                sb.append('\\').append(' ');
            } else if (c == '#' && i == 0) {
                sb.append('\\').append('#');
            } else {
                sb.append(c);
            }
        }
        return sb.toString();
    }

    // ---------- PEM I/O ----------

    private static void writeCertPem(Path certPath, X509Certificate cert) throws IOException {
        StringWriter out = new StringWriter();
        try (JcaPEMWriter pem = new JcaPEMWriter(out)) {
            pem.writeObject(cert);
        }
        Files.writeString(certPath, out.toString(), StandardCharsets.US_ASCII);
    }

    private static void writeKeyPem(Path keyPath, PrivateKey key) throws IOException {
        StringWriter out = new StringWriter();
        try (JcaPEMWriter pem = new JcaPEMWriter(out)) {
            pem.writeObject(key);
        }
        Files.writeString(keyPath, out.toString(), StandardCharsets.US_ASCII);
        try {
            Set<PosixFilePermission> perms =
                    EnumSet.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);
            Files.setPosixFilePermissions(keyPath, perms);
        } catch (UnsupportedOperationException ignored) {
            // POSIX permissions not supported on this filesystem (e.g. Windows); the caller
            // is expected to enforce file ACLs out of band.
        }
    }

    private static X509Certificate readCertPem(Path certPath) throws IOException {
        try (PEMParser pem =
                new PEMParser(Files.newBufferedReader(certPath, StandardCharsets.US_ASCII))) {
            Object obj = pem.readObject();
            if (obj == null) {
                throw new IOException("Empty PEM in " + certPath);
            }
            if (obj instanceof org.bouncycastle.cert.X509CertificateHolder holder) {
                return new JcaX509CertificateConverter()
                        .setProvider(
                                org.bouncycastle.jce.provider.BouncyCastleProvider.PROVIDER_NAME)
                        .getCertificate(holder);
            }
            throw new IOException(
                    "Unexpected PEM object in " + certPath + ": " + obj.getClass().getName());
        } catch (CertificateException e) {
            throw new IOException("Cannot decode certificate in " + certPath, e);
        }
    }

    private static PrivateKey readKeyPem(Path keyPath) throws IOException {
        try (PEMParser pem =
                new PEMParser(Files.newBufferedReader(keyPath, StandardCharsets.US_ASCII))) {
            Object obj = pem.readObject();
            if (obj == null) {
                throw new IOException("Empty PEM in " + keyPath);
            }
            // BC writes EC private keys as PEMKeyPair or PrivateKeyInfo depending on the writer
            // path. Handle both.
            PrivateKeyInfo info;
            if (obj instanceof PrivateKeyInfo p) {
                info = p;
            } else if (obj instanceof org.bouncycastle.openssl.PEMKeyPair kp) {
                info = kp.getPrivateKeyInfo();
            } else {
                throw new IOException(
                        "Unexpected PEM object in " + keyPath + ": " + obj.getClass().getName());
            }
            try {
                KeyFactory factory =
                        KeyFactory.getInstance(
                                "EC",
                                org.bouncycastle.jce.provider.BouncyCastleProvider.PROVIDER_NAME);
                return factory.generatePrivate(new PKCS8EncodedKeySpec(info.getEncoded()));
            } catch (GeneralSecurityException e) {
                throw new IOException("Cannot decode EC private key in " + keyPath, e);
            }
        }
    }

    // ---------- helpers ----------

    private static byte[] certEncoded(X509Certificate cert) {
        try {
            return cert.getEncoded();
        } catch (CertificateException e) {
            throw new IllegalStateException("Cert DER encoding failed", e);
        }
    }

    /** Compute the SHA-256 of the given cert's DER bytes (32 raw bytes). */
    public static byte[] computeCertHash(X509Certificate cert) {
        return sha256(certEncoded(cert));
    }

    /** Decode an X.509 certificate from its DER bytes. */
    public static X509Certificate decodeCert(byte[] der) throws CertificateException {
        CertificateFactory factory = CertificateFactory.getInstance("X.509");
        return (X509Certificate) factory.generateCertificate(new java.io.ByteArrayInputStream(der));
    }

    private static byte[] sha256(byte[] input) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(input);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
