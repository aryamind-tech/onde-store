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
package io.onde.store.segment;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.OptionsBuilder;

/**
 * Append throughput for {@link OndeSegment} in FSYNC_OS mode (no per-write fsync — the OS flushes
 * pages on its own schedule). Acceptance target from the spec: > 100,000 events/sec on a local SSD.
 *
 * <p>Run from the {@code onde-core} module:
 *
 * <pre>
 *   mvn -pl onde-core test-compile
 *   mvn -pl onde-core dependency:build-classpath -q \
 *       -Dmdep.outputFile=/tmp/cp.txt
 *   java -cp "$(cat /tmp/cp.txt):onde-core/target/classes:onde-core/target/test-classes" \
 *       io.onde.store.segment.OndeSegmentBenchmark
 * </pre>
 */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@Warmup(iterations = 2, time = 2)
@Measurement(iterations = 3, time = 3)
@Fork(1)
@State(Scope.Thread)
public class OndeSegmentBenchmark {

    @Param({"128", "1024", "4096"})
    public int payloadSize;

    private Path dir;
    private Path file;
    private OndeSegment segment;
    private byte[] payload;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        dir = Files.createTempDirectory("onde-bench");
        file = dir.resolve("bench.ondelog");
        segment = open();
        payload = new byte[payloadSize];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() throws IOException {
        segment.close();
        Files.deleteIfExists(file);
        Files.deleteIfExists(dir);
    }

    @Benchmark
    public long appendFsyncOs() throws IOException {
        try {
            return segment.append(payload);
        } catch (SegmentFullException full) {
            rotate();
            return segment.append(payload);
        }
    }

    private void rotate() throws IOException {
        segment.close();
        Files.deleteIfExists(file);
        segment = open();
    }

    private OndeSegment open() throws IOException {
        // Cap below Integer.MAX_VALUE to stay within the addressable range
        // of a single MappedByteBuffer.
        return new OndeSegment(file, Integer.MAX_VALUE - 4096);
    }

    public static void main(String[] args) throws RunnerException {
        new Runner(new OptionsBuilder().include(OndeSegmentBenchmark.class.getSimpleName()).build())
                .run();
    }
}
