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
package io.onde.store.internal.migration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.onde.store.coordination.CoordinationStore;
import io.onde.store.internal.OndeNodeServiceImpl;
import io.onde.store.producer.ProducerContext;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * LAUNCH.07 Gap 1.1 — verifies that {@link MigrationOrchestrator#openChannel(String)} honours the
 * {@code migrationSslContext} constructor parameter. Mirrors the LAUNCH.06 Item 1 idiom ({@code
 * MultiBackupReplicationManagerSslContextTest}); the migration path closes the same
 * plaintext-fallback gap as the replication path, since migration carries full segment payloads to
 * the target node.
 *
 * <p>Three assertions:
 *
 * <ol>
 *   <li><b>mTLS-enabled config</b> — the orchestrator built with a non-null {@link SslContext}
 *       round-trips the same reference into the {@code migrationSslContext} field; {@link
 *       MigrationOrchestrator#openChannel(String)} produces a non-null channel and does NOT fire
 *       the plaintext stderr notice.
 *   <li><b>Plaintext fallback fires the once-per-process stderr notice</b> — when no sslContext is
 *       provided, opening the first channel emits the {@code [mtls] migration channel opened in
 *       PLAINTEXT} notice exactly once even across multiple {@code openChannel} calls.
 *   <li><b>Malformed endpoint string is rejected</b> — {@code openChannel} guards the {@code
 *       host:port} contract; missing colon or non-numeric port surfaces a {@code MigrationFailure}
 *       rather than a misleading downstream gRPC error.
 * </ol>
 */
final class MigrationOrchestratorSslContextTest {

    @BeforeEach
    @AfterEach
    void resetNoticeFlag() throws Exception {
        // Reset before AND after every test so a prior integration test that already
        // fired the notice does not pollute mTlsEnabledConfigProducesSslChannel.
        Field fired = MigrationOrchestrator.class.getDeclaredField("PLAINTEXT_NOTICE_FIRED");
        fired.setAccessible(true);
        ((AtomicBoolean) fired.get(null)).set(false);
    }

    private MigrationOrchestrator buildOrchestrator(SslContext sslContext) {
        return new MigrationOrchestrator(
                mock(CoordinationStore.class),
                mock(OndeNodeServiceImpl.class),
                mock(ProducerContext.class),
                mock(MigrationRegistry.class),
                "node-test",
                0,
                sslContext);
    }

    @Test
    @DisplayName("non-null sslContext round-trips into the field; openChannel does not warn")
    void mTlsEnabledConfigProducesSslChannel() throws Exception {
        SslContext clientCtx = GrpcSslContexts.configure(SslContextBuilder.forClient()).build();
        MigrationOrchestrator orch = buildOrchestrator(clientCtx);

        Field f = MigrationOrchestrator.class.getDeclaredField("migrationSslContext");
        f.setAccessible(true);
        assertThat(f.get(orch))
                .as("migrationSslContext field must be the SslContext the constructor received")
                .isSameAs(clientCtx);

        ManagedChannel ch = orch.openChannel("127.0.0.1:0");
        try {
            assertThat(ch).as("openChannel must produce a non-null channel").isNotNull();
            Field fired = MigrationOrchestrator.class.getDeclaredField("PLAINTEXT_NOTICE_FIRED");
            fired.setAccessible(true);
            AtomicBoolean flag = (AtomicBoolean) fired.get(null);
            assertThat(flag.get())
                    .as("mTLS-enabled openChannel MUST NOT trip the plaintext-fallback notice")
                    .isFalse();
        } finally {
            ch.shutdownNow();
        }
    }

    @Test
    @DisplayName("null sslContext fires the stderr plaintext notice exactly once")
    void plaintextConfigEmitsStderrNoticeOnce() {
        MigrationOrchestrator orch = buildOrchestrator(null);

        PrintStream originalErr = System.err;
        ByteArrayOutputStream capturedErr = new ByteArrayOutputStream();
        System.setErr(new PrintStream(capturedErr));
        try {
            ManagedChannel first = orch.openChannel("127.0.0.1:0");
            ManagedChannel second = orch.openChannel("127.0.0.1:0");
            first.shutdownNow();
            second.shutdownNow();
        } finally {
            System.setErr(originalErr);
        }

        String stderr = capturedErr.toString(StandardCharsets.UTF_8);
        assertThat(stderr)
                .as("stderr must mention the [mtls] migration plaintext fallback notice")
                .contains("[mtls] migration channel opened in PLAINTEXT");
        long occurrences = stderr.lines().filter(line -> line.contains("[mtls] migration")).count();
        assertThat(occurrences)
                .as("notice must fire exactly once per process despite multiple channel opens")
                .isEqualTo(1L);
    }

    @Test
    @DisplayName("malformed endpoint surfaces MigrationFailure rather than a gRPC error")
    void malformedEndpointFailsFast() {
        MigrationOrchestrator orch = buildOrchestrator(null);

        // Missing colon
        assertThatThrownBy(() -> orch.openChannel("not-a-valid-endpoint"))
                .isInstanceOf(MigrationOrchestrator.MigrationFailure.class)
                .hasMessageContaining("invalid target endpoint");

        // Non-numeric port
        assertThatThrownBy(() -> orch.openChannel("host:not-a-number"))
                .isInstanceOf(MigrationOrchestrator.MigrationFailure.class)
                .hasMessageContaining("invalid target endpoint port");
    }
}
