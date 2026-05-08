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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.onde.protocol.crypto.KeyFingerprint;
import io.onde.sdk.EventSigner;
import io.onde.store.internal.crypto.NodeIdentity;
import io.onde.verify.crypto.SignatureVerifier;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CryptoTest {

    private final KeyManager manager = new KeyManager();

    @Test
    void generatesP256KeyPair() {
        KeyPair kp = manager.generateKeyPair();
        assertEquals("EC", kp.getPublic().getAlgorithm());
        assertEquals("EC", kp.getPrivate().getAlgorithm());
        // The X.509 SubjectPublicKeyInfo for a P-256 key is 91 bytes.
        assertEquals(91, kp.getPublic().getEncoded().length);
    }

    @Test
    void signAndVerifyRoundTrip() {
        KeyPair kp = manager.generateKeyPair();
        EventSigner signer = new EventSigner(kp.getPrivate());
        SignatureVerifier verifier = new SignatureVerifier(kp.getPublic());
        byte[] preimage = "the quick brown fox jumps over the lazy dog".getBytes();
        byte[] sig = signer.sign(preimage);
        assertNotNull(sig);
        assertTrue(sig.length > 0);
        assertTrue(verifier.verify(preimage, sig));
    }

    @Test
    void modifiedPreimageFailsVerification() {
        KeyPair kp = manager.generateKeyPair();
        EventSigner signer = new EventSigner(kp.getPrivate());
        SignatureVerifier verifier = new SignatureVerifier(kp.getPublic());
        byte[] preimage = "payment.processed:txn-12345".getBytes();
        byte[] sig = signer.sign(preimage);
        // Flip a single bit somewhere in the middle.
        byte[] tampered = preimage.clone();
        tampered[5] ^= 0x10;
        assertFalse(verifier.verify(tampered, sig));
        // Sanity: the original still verifies.
        assertTrue(verifier.verify(preimage, sig));
    }

    @Test
    void signedByKeyAFailsUnderKeyB() {
        KeyPair a = manager.generateKeyPair();
        KeyPair b = manager.generateKeyPair();
        EventSigner signerA = new EventSigner(a.getPrivate());
        SignatureVerifier verifierB = new SignatureVerifier(b.getPublic());
        byte[] preimage = "cross-key check".getBytes();
        byte[] sig = signerA.sign(preimage);
        assertFalse(verifierB.verify(preimage, sig));
        // And: A's verifier still accepts.
        assertTrue(new SignatureVerifier(a.getPublic()).verify(preimage, sig));
    }

    @Test
    void encryptedPrivateKeyRoundTripPreservesSigningCapability(@TempDir Path tmp)
            throws IOException {
        KeyPair original = manager.generateKeyPair();
        Path keyFile = tmp.resolve("priv.pem");
        Path pubFile = tmp.resolve("pub.pem");
        char[] passphrase = "correct horse battery staple".toCharArray();
        manager.savePrivateKey(keyFile, original.getPrivate(), passphrase);
        manager.savePublicKey(pubFile, original.getPublic());

        // The encrypted PEM must look like a PKCS#8 envelope and must not
        // contain the passphrase.
        String pem = Files.readString(keyFile);
        assertTrue(
                pem.contains("BEGIN ENCRYPTED PRIVATE KEY"),
                "expected encrypted PKCS#8 PEM header, got: " + pem.lines().findFirst().orElse(""));
        assertFalse(pem.contains("correct horse"), "passphrase leaked into PEM");
        // The bytes of the plaintext private key must NOT be present in
        // the encrypted file.
        byte[] plainEnc = original.getPrivate().getEncoded();
        assertFalse(
                pem.contains(java.util.Base64.getEncoder().encodeToString(plainEnc)),
                "plaintext private key bytes leaked into encrypted PEM");

        PrivateKey loaded = manager.loadPrivateKey(keyFile, passphrase);
        PublicKey loadedPub = manager.loadPublicKey(pubFile);
        assertArrayEquals(original.getPrivate().getEncoded(), loaded.getEncoded());
        assertArrayEquals(original.getPublic().getEncoded(), loadedPub.getEncoded());

        // Sign with the original private key; verify with the loaded
        // public key — and vice versa — to confirm both halves survived.
        byte[] preimage = "after round-trip".getBytes();
        byte[] sigOriginal = new EventSigner(original.getPrivate()).sign(preimage);
        assertTrue(new SignatureVerifier(loadedPub).verify(preimage, sigOriginal));

        byte[] sigLoaded = new EventSigner(loaded).sign(preimage);
        assertTrue(new SignatureVerifier(original.getPublic()).verify(preimage, sigLoaded));
    }

    @Test
    void wrongPassphraseThrowsClearException(@TempDir Path tmp) throws IOException {
        KeyPair kp = manager.generateKeyPair();
        Path keyFile = tmp.resolve("k.pem");
        char[] correct = "alpha-bravo-charlie".toCharArray();
        char[] wrong = "delta-echo-foxtrot".toCharArray();
        manager.savePrivateKey(keyFile, kp.getPrivate(), correct);

        WrongPassphraseException ex =
                assertThrows(
                        WrongPassphraseException.class,
                        () -> manager.loadPrivateKey(keyFile, wrong));

        // Information disclosure — message must not echo either the
        // attempted or the correct passphrase, and must not contain
        // BouncyCastle internal exception text that hints at one or the
        // other.
        String msg = ex.getMessage();
        assertFalse(msg.contains("alpha-bravo-charlie"), "leaked correct passphrase");
        assertFalse(msg.contains("delta-echo-foxtrot"), "leaked attempted passphrase");
        assertTrue(
                msg.toLowerCase().contains("passphrase"),
                "message should mention 'passphrase'; got: " + msg);

        // After the failure the file must still load with the right
        // passphrase — the bad attempt should not have mutated state.
        PrivateKey loaded = manager.loadPrivateKey(keyFile, correct);
        assertArrayEquals(kp.getPrivate().getEncoded(), loaded.getEncoded());
    }

    @Test
    void emptyPassphraseRejectedOnSave(@TempDir Path tmp) {
        KeyPair kp = manager.generateKeyPair();
        Path keyFile = tmp.resolve("empty.pem");
        assertThrows(
                IllegalArgumentException.class,
                () -> manager.savePrivateKey(keyFile, kp.getPrivate(), new char[0]));
    }

    @Test
    void keyFingerprintIsDeterministicAndDistinct() {
        KeyPair a = manager.generateKeyPair();
        KeyPair b = manager.generateKeyPair();
        byte[] fpA1 = KeyFingerprint.fingerprint(a.getPublic());
        byte[] fpA2 = KeyFingerprint.fingerprint(a.getPublic());
        byte[] fpB = KeyFingerprint.fingerprint(b.getPublic());
        assertEquals(32, fpA1.length);
        assertArrayEquals(fpA1, fpA2);
        assertFalse(java.util.Arrays.equals(fpA1, fpB));

        String shortA = KeyFingerprint.toHex(fpA1);
        assertEquals(KeyFingerprint.SHORT_HEX_LENGTH, shortA.length());
        assertEquals(shortA, KeyFingerprint.shortHex(a.getPublic()));
        assertNotEquals(shortA, KeyFingerprint.toHex(fpB));
    }

    @Test
    void verifierTreatsMalformedSignatureAsFalseNotException() {
        KeyPair kp = manager.generateKeyPair();
        SignatureVerifier verifier = new SignatureVerifier(kp.getPublic());
        // Random bytes aren't valid DER ECDSA — must NOT throw.
        assertFalse(verifier.verify("hello".getBytes(), new byte[] {0x00, 0x01, 0x02}));
        assertFalse(verifier.verify("hello".getBytes(), new byte[0]));
    }

    @Test
    void nodeIdentityLoadOrCreatePersistsAndReloads(@TempDir Path tmp) throws IOException {
        Path keyFile = tmp.resolve("node.key");
        char[] pass = "node-secret".toCharArray();
        NodeIdentity first = NodeIdentity.loadOrCreate(keyFile, pass::clone);
        assertTrue(Files.exists(keyFile));
        assertTrue(Files.exists(tmp.resolve("node.key.pub")));
        String fingerprint = first.shortFingerprint();
        // Reload — must be the same identity, same fingerprint.
        NodeIdentity reloaded = NodeIdentity.loadOrCreate(keyFile, pass::clone);
        assertEquals(fingerprint, reloaded.shortFingerprint());
        assertArrayEquals(first.fingerprint(), reloaded.fingerprint());
        // And it can sign / verify.
        byte[] preimage = "from reloaded identity".getBytes();
        byte[] sig = reloaded.newSigner().sign(preimage);
        assertTrue(first.newVerifier().verify(preimage, sig));
    }
}
