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
package io.onde.store.telemetry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link TelemetryReporter} (08.01 Phase 6). Verifies the wire path is exercised
 * when telemetry is enabled but no real outbound call escapes the test JVM (the JDK {@link
 * HttpClient} is mocked).
 */
class TelemetryReporterTest {

    private final TelemetrySnapshot snapshot =
            new TelemetrySnapshot(
                    UUID.fromString("00000000-0000-4000-8000-000000000001"),
                    "0.1.0",
                    3,
                    TelemetrySnapshot.bucketFor(150_000L),
                    true,
                    0L);

    @Test
    void disabledByDefaultDoesNotInvokeHttpClient() throws Exception {
        HttpClient httpClient = mock(HttpClient.class);
        TelemetryReporter reporter =
                new TelemetryReporter(
                        false,
                        URI.create(StoreTelemetryConfig.DEFAULT_ENDPOINT),
                        httpClient,
                        Duration.ofSeconds(1));

        boolean sent = reporter.report(snapshot);

        assertThat(sent).isFalse();
        assertThat(reporter.isEnabled()).isFalse();
        verify(httpClient, never()).send(any(), any());
        // Bucket boundary: 150 000 events lands in the 1e5-1e6 bracket.
        assertThat(snapshot.eventVolumeBucket()).isEqualTo("1e5-1e6");
    }

    @Test
    void enabledReporterPostsJsonToConfiguredEndpoint() throws Exception {
        @SuppressWarnings("unchecked")
        HttpResponse<Void> resp = mock(HttpResponse.class);
        doReturn(202).when(resp).statusCode();
        HttpClient httpClient = mock(HttpClient.class);
        // doReturn bypasses Mockito's strict generic checking on
        // HttpClient.send(HttpRequest, BodyHandler<T>) — the erased return
        // is HttpResponse<Object>, which when().thenReturn() refuses.
        doReturn(resp).when(httpClient).send(any(HttpRequest.class), any());

        URI endpoint = URI.create("https://telemetry.example.invalid/v1/store");
        TelemetryReporter reporter =
                new TelemetryReporter(true, endpoint, httpClient, Duration.ofSeconds(1));

        boolean sent = reporter.report(snapshot);

        assertThat(sent).isTrue();
        assertThat(reporter.isEnabled()).isTrue();
        assertThat(reporter.endpoint()).isEqualTo(endpoint);
        verify(httpClient, times(1)).send(any(HttpRequest.class), any());

        // Sanity-check the JSON shape — payload is metadata only, never event data.
        String json = snapshot.toJson();
        assertThat(json).contains("\"cluster_id\":\"00000000-0000-4000-8000-000000000001\"");
        assertThat(json).contains("\"version\":\"0.1.0\"");
        assertThat(json).contains("\"node_count\":3");
        assertThat(json).contains("\"event_volume_bucket\":\"1e5-1e6\"");
        assertThat(json).contains("\"replication_healthy\":true");
        assertThat(json).contains("\"error_count\":0");
    }

    @Test
    void defaultDisabledConfigBindsExpectedEndpoint() {
        StoreTelemetryConfig disabled = StoreTelemetryConfig.disabled();
        TelemetryReporter reporter = new TelemetryReporter(disabled);

        assertThat(disabled.enabled()).isFalse();
        assertThat(disabled.endpoint()).isEqualTo("https://telemetry.aryamind.ma/v1/store");
        assertThat(reporter.isEnabled()).isFalse();
        assertThat(reporter.endpoint())
                .isEqualTo(URI.create("https://telemetry.aryamind.ma/v1/store"));
    }
}
