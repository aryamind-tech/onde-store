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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.concurrent.atomic.AtomicInteger;
import org.bouncycastle.asn1.ASN1ObjectIdentifier;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.asn1.x509.ExtendedKeyUsage;
import org.bouncycastle.asn1.x509.Extension;
import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.cert.X509CertificateHolder;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509ExtensionUtils;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.cms.jcajce.JcaSignerInfoGeneratorBuilder;
import org.bouncycastle.operator.ContentSigner;
import org.bouncycastle.operator.DigestCalculatorProvider;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.bouncycastle.operator.jcajce.JcaDigestCalculatorProviderBuilder;
import org.bouncycastle.tsp.TSPAlgorithms;
import org.bouncycastle.tsp.TimeStampRequest;
import org.bouncycastle.tsp.TimeStampResponse;
import org.bouncycastle.tsp.TimeStampResponseGenerator;
import org.bouncycastle.tsp.TimeStampTokenGenerator;

/**
 * In-process RFC 3161 TSA over plain HTTP — used by the Store integration tests to exercise the
 * full {@link HttpStoreTsaClient} → real-HTTP → BC-TSP token-generation → response-parse → emitter
 * → producer-chain path WITHOUT touching the public internet.
 *
 * <p>Mirrors the recipe in {@code onde-verify}'s {@code TestTsa} but wraps it in a JDK {@code
 * com.sun.net.httpserver.HttpServer} so the production HTTP client (which only knows how to POST
 * to a real URL) can exercise its own DER encode/decode path. Tests never call real DigiCert /
 * FreeTSA endpoints.
 */
final class MockTsaServer implements AutoCloseable {

    private final HttpServer httpServer;
    private final int port;
    private final TimeStampTokenGenerator generator;
    private final Instant fixedGenTime;
    private final AtomicInteger requestCount = new AtomicInteger();

    private MockTsaServer(
            HttpServer httpServer,
            int port,
            TimeStampTokenGenerator generator,
            Instant fixedGenTime) {
        this.httpServer = httpServer;
        this.port = port;
        this.generator = generator;
        this.fixedGenTime = fixedGenTime;
    }

    static MockTsaServer start() throws Exception {
        return start(Instant.parse("2026-05-10T12:00:00Z"));
    }

    static MockTsaServer start(Instant fixedGenTime) throws Exception {
        // Generate a fresh self-signed RSA TSA cert each test — same recipe as onde-verify TestTsa.
        KeyPairGenerator kpg = KeyPairGenerator.getInstance("RSA");
        kpg.initialize(2048);
        KeyPair kp = kpg.generateKeyPair();
        X500Name subject = new X500Name("CN=MockTSA Store, O=Onde Test");
        Instant notBefore = fixedGenTime.minus(Duration.ofDays(30));
        Instant notAfter = fixedGenTime.plus(Duration.ofDays(365));
        BigInteger serial = BigInteger.valueOf(System.nanoTime());
        var certBuilder =
                new JcaX509v3CertificateBuilder(
                        subject,
                        serial,
                        Date.from(notBefore),
                        Date.from(notAfter),
                        subject,
                        kp.getPublic());
        JcaX509ExtensionUtils extUtils = new JcaX509ExtensionUtils();
        certBuilder.addExtension(
                Extension.subjectKeyIdentifier,
                false,
                extUtils.createSubjectKeyIdentifier(kp.getPublic()));
        certBuilder.addExtension(
                Extension.extendedKeyUsage,
                true,
                new ExtendedKeyUsage(KeyPurposeId.id_kp_timeStamping));
        ContentSigner signer = new JcaContentSignerBuilder("SHA256withRSA").build(kp.getPrivate());
        X509CertificateHolder holder = certBuilder.build(signer);
        X509Certificate cert = new JcaX509CertificateConverter().getCertificate(holder);

        DigestCalculatorProvider digCalcProv = new JcaDigestCalculatorProviderBuilder().build();
        TimeStampTokenGenerator gen =
                new TimeStampTokenGenerator(
                        new JcaSignerInfoGeneratorBuilder(digCalcProv).build(signer, holder),
                        digCalcProv.get(
                                new org.bouncycastle.asn1.x509.AlgorithmIdentifier(
                                        TSPAlgorithms.SHA256)),
                        new ASN1ObjectIdentifier("1.2.3.4.5"));
        gen.addCertificates(
                new org.bouncycastle.util.CollectionStore<>(java.util.List.of(holder)));

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        MockTsaServer mock = new MockTsaServer(server, server.getAddress().getPort(), gen, fixedGenTime);
        server.createContext("/tsr", new TsrHandler(mock));
        server.start();
        // touch the cert so a future test that wants to assert chain-of-trust can pull it.
        mock.cert = cert;
        return mock;
    }

    /** URL operators can hand to {@link HttpStoreTsaClient}. */
    String url() {
        return "http://127.0.0.1:" + port + "/tsr";
    }

    int requestCount() {
        return requestCount.get();
    }

    private X509Certificate cert;

    X509Certificate cert() {
        return cert;
    }

    @Override
    public void close() {
        httpServer.stop(0);
    }

    private static final class TsrHandler implements HttpHandler {
        private final MockTsaServer mock;

        TsrHandler(MockTsaServer mock) {
            this.mock = mock;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            mock.requestCount.incrementAndGet();
            byte[] reqBody = exchange.getRequestBody().readAllBytes();
            try {
                TimeStampRequest req = new TimeStampRequest(reqBody);
                TimeStampResponseGenerator respGen =
                        new TimeStampResponseGenerator(mock.generator, TSPAlgorithms.ALLOWED);
                TimeStampResponse resp =
                        respGen.generate(
                                req, BigInteger.valueOf(7777L), Date.from(mock.fixedGenTime));
                byte[] respBytes = resp.getEncoded();
                exchange.getResponseHeaders().add("Content-Type", "application/timestamp-reply");
                exchange.sendResponseHeaders(200, respBytes.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(respBytes);
                }
            } catch (Exception e) {
                byte[] msg = ("TSA error: " + e.getMessage()).getBytes();
                exchange.sendResponseHeaders(500, msg.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(msg);
                }
            } finally {
                exchange.close();
            }
        }
    }
}
