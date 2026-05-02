/*
 * Copyright (c) 2026 The Onde Authors.
 * Licensed under the Business Source License 1.1.
 */
package io.onde.store.crypto;

import java.security.GeneralSecurityException;
import java.security.PrivateKey;
import java.security.Signature;
import java.util.Objects;

/**
 * Signs an event preimage with the producer's ECDSA P-256 private key. The underlying JCA algorithm
 * is {@code SHA256withECDSA}, so the bytes passed to {@link #sign(byte[])} are the preimage itself
 * — the SHA-256 step happens inside the {@link Signature} object. The returned signature is
 * DER-encoded per RFC 5480 / RFC 3279, ready to be stored on {@link
 * io.onde.protocol.event.OndeEvent#producerSignature()}.
 *
 * <p>Stateless and thread-safe at construction; concurrent {@link #sign} calls each get their own
 * {@link Signature} instance.
 */
public final class EventSigner {

    private static final String SIG_ALGORITHM = "SHA256withECDSA";

    private final PrivateKey privateKey;

    public EventSigner(PrivateKey privateKey) {
        this.privateKey = Objects.requireNonNull(privateKey, "privateKey");
    }

    /**
     * Compute a DER-encoded ECDSA signature over {@code SHA-256(hashPreimage)}.
     *
     * <p>The preimage is the same byte sequence consumed by {@code
     * io.onde.protocol.chain.HashComputer} when it derives the event's own hash. Signing the
     * preimage rather than the post-SHA hash means a verifier that recomputes the preimage gets
     * full coverage of every field in one operation.
     */
    public byte[] sign(byte[] hashPreimage) {
        Objects.requireNonNull(hashPreimage, "hashPreimage");
        try {
            Signature signature = Signature.getInstance(SIG_ALGORITHM, KeyManager.BC_PROVIDER);
            signature.initSign(privateKey);
            signature.update(hashPreimage);
            return signature.sign();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("ECDSA sign failed", e);
        }
    }
}
