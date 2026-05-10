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

import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.sdk.EventSigner;
import io.onde.sdk.pkcs11.Pkcs11EventSigner;
import io.onde.sdk.pkcs11.Pkcs11Exception;
import io.onde.store.crypto.KeyManager;
import io.onde.verify.crypto.SignatureVerifier;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Arrays;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Per-node ECDSA P-256 identity (T28). Loaded once at process startup from a configurable file path
 * — typically {@code ~/.onde/node.key} for the encrypted private key plus {@code
 * ~/.onde/node.key.pub} for the public key — and used to build {@link EventSigner} and {@link
 * SignatureVerifier} for every event the node produces or consumes.
 *
 * <p>Instances are immutable; the framework holds one per process. There is no static singleton
 * field — wiring is the caller's responsibility so tests can construct identities freely without
 * process-global state.
 */
public final class NodeIdentity {

    private static final String PUBLIC_KEY_SUFFIX = ".pub";

    /** Default key path: {@code $HOME/.onde/node.key}. */
    public static final Path DEFAULT_KEY_PATH =
            Path.of(System.getProperty("user.home"), ".onde", "node.key");

    private final KeyPair keyPair;
    private final byte[] fingerprint;
    private final String shortFingerprint;

    private NodeIdentity(KeyPair keyPair) {
        this.keyPair = keyPair;
        this.fingerprint = KeyFingerprint.fingerprint(keyPair.getPublic());
        this.shortFingerprint = KeyFingerprint.toHex(fingerprint);
    }

    /**
     * Load the identity from {@code keyFile}. If neither {@code keyFile} nor its sibling {@code
     * .pub} exists, a fresh keypair is generated and persisted.
     *
     * @param keyFile path to the encrypted PKCS#8 PEM private key. The public key is read from /
     *     written to {@code keyFile + ".pub"}.
     * @param passphraseSupplier called at most once — only when the private key actually needs
     *     encrypting (load existing or save newly-generated)
     */
    public static NodeIdentity loadOrCreate(Path keyFile, Supplier<char[]> passphraseSupplier)
            throws IOException {
        Objects.requireNonNull(keyFile, "keyFile");
        Objects.requireNonNull(passphraseSupplier, "passphraseSupplier");
        Path publicKeyFile = publicKeyFileFor(keyFile);
        KeyManager manager = new KeyManager();
        if (Files.exists(keyFile) && Files.exists(publicKeyFile)) {
            char[] passphrase = passphraseSupplier.get();
            try {
                PrivateKey privateKey = manager.loadPrivateKey(keyFile, passphrase);
                PublicKey publicKey = manager.loadPublicKey(publicKeyFile);
                return new NodeIdentity(new KeyPair(publicKey, privateKey));
            } finally {
                Arrays.fill(passphrase, '\0');
            }
        }
        Path parent = keyFile.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        KeyPair generated = manager.generateKeyPair();
        char[] passphrase = passphraseSupplier.get();
        try {
            manager.savePrivateKey(keyFile, generated.getPrivate(), passphrase);
            manager.savePublicKey(publicKeyFile, generated.getPublic());
        } finally {
            Arrays.fill(passphrase, '\0');
        }
        return new NodeIdentity(generated);
    }

    /** Test seam — wrap a pre-generated key pair without touching disk. */
    public static NodeIdentity fromKeyPair(KeyPair keyPair) {
        Objects.requireNonNull(keyPair, "keyPair");
        return new NodeIdentity(keyPair);
    }

    /**
     * Load the node's identity from a PKCS#11 hardware token (D52, prompt 09.16). The private
     * scalar never leaves the HSM; this method returns a {@link NodeIdentity} whose {@link
     * #privateKey()} is a SunPKCS11 handle and whose {@link #publicKey()} is the corresponding JCA
     * {@link PublicKey} extracted from the token's certificate.
     *
     * @param libraryPath absolute path to the vendor PKCS#11 library
     * @param slotId numeric slot id within the library
     * @param pinSupplier called once to obtain the user PIN; the returned char[] is consumed and
     *     zeroised by this method (and again by the SDK layer)
     * @param keyAlias {@code CKA_LABEL} of the private-key object on the token
     * @return identity bound to the HSM-backed key
     * @throws ConfigException if the library is missing, the alias does not resolve, or the token
     *     does not store a public key alongside the private key
     */
    public static NodeIdentity loadFromPkcs11(
            Path libraryPath, int slotId, Supplier<char[]> pinSupplier, String keyAlias) {
        Objects.requireNonNull(libraryPath, "libraryPath");
        Objects.requireNonNull(pinSupplier, "pinSupplier");
        Objects.requireNonNull(keyAlias, "keyAlias");
        char[] pin = pinSupplier.get();
        try {
            Pkcs11EventSigner signer =
                    Pkcs11EventSigner.forSlot(libraryPath, slotId, pin, keyAlias);
            PrivateKey priv = signer.privateKey();
            PublicKey pub = signer.publicKey();
            if (pub == null) {
                throw new IllegalStateException(
                        "PKCS#11 alias '"
                                + keyAlias
                                + "' on slot "
                                + slotId
                                + " has no associated public key — the token must store a"
                                + " certificate (created automatically by `onde key gen --pkcs11`)"
                                + " so the node can publish its verifying key");
            }
            return new NodeIdentity(new KeyPair(pub, priv));
        } catch (Pkcs11Exception e) {
            throw new IllegalStateException(
                    "Failed to load PKCS#11 node identity for alias '"
                            + keyAlias
                            + "' on slot "
                            + slotId,
                    e);
        } finally {
            Arrays.fill(pin, '\0');
        }
    }

    public PublicKey publicKey() {
        return keyPair.getPublic();
    }

    public PrivateKey privateKey() {
        return keyPair.getPrivate();
    }

    /** Defensive copy — the returned array is owned by the caller. */
    public byte[] fingerprint() {
        return fingerprint.clone();
    }

    /** {@value KeyFingerprint#SHORT_HEX_LENGTH}-character display form of the fingerprint. */
    public String shortFingerprint() {
        return shortFingerprint;
    }

    public EventSigner newSigner() {
        return new EventSigner(keyPair.getPrivate());
    }

    public SignatureVerifier newVerifier() {
        return new SignatureVerifier(keyPair.getPublic());
    }

    private static Path publicKeyFileFor(Path keyFile) {
        return keyFile.resolveSibling(keyFile.getFileName().toString() + PUBLIC_KEY_SUFFIX);
    }
}
