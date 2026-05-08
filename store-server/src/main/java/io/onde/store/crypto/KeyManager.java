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
package io.onde.store.crypto;

import java.io.IOException;
import java.io.Reader;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Security;
import java.security.spec.ECGenParameterSpec;
import java.util.Objects;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.PKCS8Generator;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.openssl.jcajce.JcaPKCS8Generator;
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8DecryptorProviderBuilder;
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8EncryptorBuilder;
import org.bouncycastle.operator.InputDecryptorProvider;
import org.bouncycastle.operator.OperatorCreationException;
import org.bouncycastle.operator.OutputEncryptor;
import org.bouncycastle.pkcs.PKCS8EncryptedPrivateKeyInfo;
import org.bouncycastle.pkcs.PKCSException;
import org.bouncycastle.util.io.pem.PemWriter;

/**
 * Manages ECDSA P-256 key pair lifecycle for Onde producers and nodes (T28 Security Model). Private
 * keys are persisted as encrypted PKCS#8 PEM (AES-256-CBC); public keys as plain {@code
 * SubjectPublicKeyInfo} PEM.
 *
 * <p>This class is stateless and thread-safe. The first invocation registers the BouncyCastle
 * provider; subsequent invocations reuse it.
 *
 * <p><strong>This file must not contain any logging.</strong> Per the project security policy, no
 * statement in this package may emit private key bytes, passphrase characters, or even the lengths
 * of either. Errors carry only file paths and algorithm metadata.
 */
public final class KeyManager {

    /** Curve name registered as {@code "secp256r1"} (== NIST P-256). */
    public static final String CURVE_NAME = "secp256r1";

    static final String EC_ALGORITHM = "EC";
    static final String BC_PROVIDER = BouncyCastleProvider.PROVIDER_NAME;

    static {
        if (Security.getProvider(BC_PROVIDER) == null) {
            Security.addProvider(new BouncyCastleProvider());
        }
    }

    /** Generate a fresh ECDSA P-256 key pair. */
    public KeyPair generateKeyPair() {
        try {
            KeyPairGenerator gen = KeyPairGenerator.getInstance(EC_ALGORITHM, BC_PROVIDER);
            gen.initialize(new ECGenParameterSpec(CURVE_NAME), SecureRandom.getInstanceStrong());
            return gen.generateKeyPair();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot generate ECDSA " + CURVE_NAME + " key pair", e);
        }
    }

    /**
     * Persist {@code key} to {@code file} as a passphrase-encrypted PKCS#8 PEM document
     * (AES-256-CBC).
     */
    public void savePrivateKey(Path file, PrivateKey key, char[] passphrase) throws IOException {
        Objects.requireNonNull(file, "file");
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(passphrase, "passphrase");
        if (passphrase.length == 0) {
            throw new IllegalArgumentException("passphrase must not be empty");
        }
        try {
            OutputEncryptor encryptor =
                    new JceOpenSSLPKCS8EncryptorBuilder(PKCS8Generator.AES_256_CBC)
                            .setProvider(BC_PROVIDER)
                            .setRandom(SecureRandom.getInstanceStrong())
                            .setPassword(passphrase)
                            .build();
            JcaPKCS8Generator gen = new JcaPKCS8Generator(key, encryptor);
            try (Writer w = Files.newBufferedWriter(file, StandardCharsets.UTF_8);
                    PemWriter pw = new PemWriter(w)) {
                pw.writeObject(gen.generate());
            }
        } catch (OperatorCreationException | GeneralSecurityException e) {
            throw new IOException("Failed to encrypt private key for " + file, e);
        }
    }

    /**
     * Load a passphrase-encrypted PKCS#8 PEM private key from {@code file}.
     *
     * @throws WrongPassphraseException if {@code passphrase} fails to decrypt the envelope
     * @throws IOException for any other read or parse failure
     */
    public PrivateKey loadPrivateKey(Path file, char[] passphrase) throws IOException {
        Objects.requireNonNull(file, "file");
        Objects.requireNonNull(passphrase, "passphrase");
        try (Reader r = Files.newBufferedReader(file, StandardCharsets.UTF_8);
                PEMParser parser = new PEMParser(r)) {
            Object obj = parser.readObject();
            if (obj == null) {
                throw new IOException("Empty PEM file: " + file);
            }
            if (!(obj instanceof PKCS8EncryptedPrivateKeyInfo encrypted)) {
                throw new IOException(
                        "Not an encrypted PKCS#8 private key (got "
                                + obj.getClass().getSimpleName()
                                + ") at "
                                + file);
            }
            try {
                InputDecryptorProvider decryptor =
                        new JceOpenSSLPKCS8DecryptorProviderBuilder()
                                .setProvider(BC_PROVIDER)
                                .build(passphrase);
                PrivateKeyInfo info = encrypted.decryptPrivateKeyInfo(decryptor);
                return new JcaPEMKeyConverter().setProvider(BC_PROVIDER).getPrivateKey(info);
            } catch (PKCSException e) {
                // BouncyCastle reports both bad-passphrase and corruption
                // through PKCSException. Treat as wrong passphrase — the
                // alternative is to expose internal exception text that
                // can confuse operators. Either way we never echo the
                // attempted passphrase.
                throw new WrongPassphraseException(file);
            } catch (OperatorCreationException e) {
                throw new IOException("Failed to build PKCS#8 decryptor for " + file, e);
            }
        }
    }

    /** Persist {@code key} as a {@code SubjectPublicKeyInfo} PEM document. */
    public void savePublicKey(Path file, PublicKey key) throws IOException {
        Objects.requireNonNull(file, "file");
        Objects.requireNonNull(key, "key");
        try (Writer w = Files.newBufferedWriter(file, StandardCharsets.UTF_8);
                JcaPEMWriter pw = new JcaPEMWriter(w)) {
            pw.writeObject(key);
        }
    }

    /** Load a {@code SubjectPublicKeyInfo} PEM document. */
    public PublicKey loadPublicKey(Path file) throws IOException {
        Objects.requireNonNull(file, "file");
        try (Reader r = Files.newBufferedReader(file, StandardCharsets.UTF_8);
                PEMParser parser = new PEMParser(r)) {
            Object obj = parser.readObject();
            if (obj == null) {
                throw new IOException("Empty PEM file: " + file);
            }
            if (!(obj instanceof SubjectPublicKeyInfo info)) {
                throw new IOException(
                        "Not a SubjectPublicKeyInfo PEM (got "
                                + obj.getClass().getSimpleName()
                                + ") at "
                                + file);
            }
            return new JcaPEMKeyConverter().setProvider(BC_PROVIDER).getPublicKey(info);
        }
    }
}
