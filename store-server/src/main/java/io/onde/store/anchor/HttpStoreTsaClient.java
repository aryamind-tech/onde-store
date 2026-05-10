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
package io.onde.store.anchor;

import io.onde.store.anchor.StoreTimeAnchoringConfig.TsaEndpoint;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URL;
import java.security.SecureRandom;

/**
 * Store-side JDK-only HTTP client implementing the {@link StoreTsaClient} SPI for RFC 3161
 * trusted-timestamp authorities (D50.7, prompt 09.07.1.2). Mirrors {@code
 * io.onde.witness.core.anchor.HttpTsaClient} byte-for-byte; the duplication is deliberate because
 * {@code onde-store} does not depend on {@code onde-witness}. Both clients build the same {@code
 * TimeStampReq} and parse the same {@code TimeStampResp} response shape per RFC 3161 §3.4.
 *
 * <p>The TSA POST is a standard HTTP exchange:
 *
 * <pre>
 * POST {endpoint.url}                Content-Type: application/timestamp-query
 *                                     Body: DER-encoded TimeStampReq
 * 200 OK                              Content-Type: application/timestamp-reply
 *                                     Body: DER-encoded TimeStampResp
 * </pre>
 *
 * <p>The response contains a {@code TimeStampToken} (CMS SignedData) that the verifier can parse.
 * This client extracts the {@code timeStampToken} field per RFC 3161 §3.4 — it is the SECOND
 * element of the outer SEQUENCE in the response, after the {@code PKIStatusInfo}.
 *
 * <p>Out of scope for v0.1.0: client cert auth, OCSP stapling, retry logic. A failed TSA request
 * surfaces as {@link StoreTsaClient.TsaClientException} so the {@link StoreTimeAnchorScheduler} can
 * log and skip to the next configured endpoint per D50.3.
 */
public final class HttpStoreTsaClient implements StoreTsaClient {

    private static final byte[] SHA256_OID =
            new byte[] {0x06, 0x09, 0x60, (byte) 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x02, 0x01};

    private final int connectTimeoutMs;
    private final int readTimeoutMs;
    private final SecureRandom rng;

    public HttpStoreTsaClient() {
        this(10_000, 15_000);
    }

    public HttpStoreTsaClient(int connectTimeoutMs, int readTimeoutMs) {
        this.connectTimeoutMs = connectTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
        this.rng = new SecureRandom();
    }

    @Override
    public byte[] requestToken(TsaEndpoint endpoint, byte[] sha256ChainHead)
            throws TsaClientException {
        if (sha256ChainHead == null || sha256ChainHead.length != 32) {
            throw new TsaClientException(
                    "sha256ChainHead must be 32 bytes; got "
                            + (sha256ChainHead == null ? -1 : sha256ChainHead.length));
        }
        try {
            byte[] requestBody = buildTimeStampReq(sha256ChainHead);
            byte[] responseBody = post(endpoint, requestBody);
            return extractTimeStampToken(responseBody);
        } catch (IOException e) {
            throw new TsaClientException(
                    "TSA request to " + endpoint.url() + " failed: " + e.getMessage(), e);
        }
    }

    private byte[] post(TsaEndpoint endpoint, byte[] body) throws IOException {
        URL url = URI.create(endpoint.url()).toURL();
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod("POST");
        conn.setRequestProperty("Content-Type", "application/timestamp-query");
        conn.setRequestProperty("Accept", "application/timestamp-reply");
        conn.setConnectTimeout(connectTimeoutMs);
        conn.setReadTimeout(readTimeoutMs);
        conn.setDoOutput(true);
        try (OutputStream out = conn.getOutputStream()) {
            out.write(body);
        }
        int code = conn.getResponseCode();
        if (code / 100 != 2) {
            throw new IOException("TSA returned HTTP " + code);
        }
        try (InputStream in = conn.getInputStream();
                ByteArrayOutputStream sink = new ByteArrayOutputStream()) {
            byte[] buf = new byte[4096];
            int n;
            while ((n = in.read(buf)) >= 0) {
                sink.write(buf, 0, n);
            }
            return sink.toByteArray();
        }
    }

    private byte[] buildTimeStampReq(byte[] sha256Digest) {
        byte[] hashAlg = derSequence(SHA256_OID);
        byte[] hashedMessage = derOctetString(sha256Digest);
        byte[] messageImprint = derSequence(concat(hashAlg, hashedMessage));
        byte[] version = new byte[] {0x02, 0x01, 0x01};
        byte[] nonceBytes = new byte[8];
        rng.nextBytes(nonceBytes);
        nonceBytes[0] &= 0x7F;
        if (nonceBytes[0] == 0) nonceBytes[0] = 0x01;
        byte[] nonce = derInteger(new BigInteger(1, nonceBytes));
        byte[] certReq = new byte[] {0x01, 0x01, (byte) 0xFF};
        return derSequence(concat(version, messageImprint, nonce, certReq));
    }

    private byte[] extractTimeStampToken(byte[] responseBody) throws IOException {
        DerCursor cursor = new DerCursor(responseBody);
        cursor.expectSequence();
        cursor.skipElement();
        if (cursor.eof()) {
            throw new IOException("TSA response missing timeStampToken");
        }
        return cursor.takeElement();
    }

    // ---------------- minimal DER helpers ----------------

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) total += p.length;
        byte[] out = new byte[total];
        int pos = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, pos, p.length);
            pos += p.length;
        }
        return out;
    }

    private static byte[] derSequence(byte[] contents) {
        return derTagged(0x30, contents);
    }

    private static byte[] derOctetString(byte[] contents) {
        return derTagged(0x04, contents);
    }

    private static byte[] derInteger(BigInteger value) {
        byte[] mag = value.toByteArray();
        return derTagged(0x02, mag);
    }

    private static byte[] derTagged(int tag, byte[] contents) {
        byte[] lenBytes = derLength(contents.length);
        byte[] out = new byte[1 + lenBytes.length + contents.length];
        out[0] = (byte) tag;
        System.arraycopy(lenBytes, 0, out, 1, lenBytes.length);
        System.arraycopy(contents, 0, out, 1 + lenBytes.length, contents.length);
        return out;
    }

    private static byte[] derLength(int len) {
        if (len < 0x80) return new byte[] {(byte) len};
        if (len < 0x100) return new byte[] {(byte) 0x81, (byte) len};
        if (len < 0x10000) return new byte[] {(byte) 0x82, (byte) (len >>> 8), (byte) len};
        if (len < 0x1000000) {
            return new byte[] {(byte) 0x83, (byte) (len >>> 16), (byte) (len >>> 8), (byte) len};
        }
        return new byte[] {
            (byte) 0x84, (byte) (len >>> 24), (byte) (len >>> 16), (byte) (len >>> 8), (byte) len
        };
    }

    /** Tiny stateful DER reader used to peel the outer SEQUENCE off the TSA response. */
    private static final class DerCursor {
        private final byte[] data;
        private int pos;
        private int end;

        DerCursor(byte[] data) {
            this.data = data;
            this.pos = 0;
            this.end = data.length;
        }

        boolean eof() {
            return pos >= end;
        }

        void expectSequence() throws IOException {
            int tag = readByte();
            if (tag != 0x30) {
                throw new IOException(
                        "expected SEQUENCE tag 0x30, got " + Integer.toHexString(tag));
            }
            int len = readLength();
            if (pos + len > data.length) {
                throw new IOException("SEQUENCE extends past response body");
            }
            this.end = pos + len;
        }

        void skipElement() throws IOException {
            int tag = readByte();
            int len = readLength();
            if (pos + len > end) {
                throw new IOException("element extends past parent SEQUENCE");
            }
            pos += len;
            if (tag == 0) throw new IOException("unexpected tag 0");
        }

        byte[] takeElement() throws IOException {
            int tagPos = pos;
            int tag = readByte();
            int len = readLength();
            int contentEnd = pos + len;
            if (contentEnd > end) {
                throw new IOException("element extends past parent SEQUENCE");
            }
            byte[] out = new byte[contentEnd - tagPos];
            System.arraycopy(data, tagPos, out, 0, out.length);
            pos = contentEnd;
            if (tag == 0) throw new IOException("unexpected tag 0");
            return out;
        }

        private int readByte() throws IOException {
            if (pos >= data.length) throw new IOException("unexpected end of DER stream");
            return data[pos++] & 0xFF;
        }

        private int readLength() throws IOException {
            int first = readByte();
            if ((first & 0x80) == 0) return first;
            int n = first & 0x7F;
            if (n == 0 || n > 4) {
                throw new IOException("unsupported DER length encoding: " + n + " octets");
            }
            int len = 0;
            for (int i = 0; i < n; i++) {
                len = (len << 8) | readByte();
            }
            return len;
        }
    }
}
