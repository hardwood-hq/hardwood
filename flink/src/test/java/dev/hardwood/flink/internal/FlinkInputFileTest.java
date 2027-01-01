/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.FileSystemSafetyNet;
import org.apache.flink.core.fs.LimitedConnectionsFileSystem;
import org.apache.flink.core.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import dev.hardwood.flink.StreamOnlyFileSystem;
import dev.hardwood.flink.StreamOnlyFileSystem.Limits;
import dev.hardwood.flink.StreamOnlyFileSystem.Streams;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FlinkInputFileTest {

    private static final File FIXTURE = new File("../core/src/test/resources/bloom_filter_multi_rg_test.parquet")
            .getAbsoluteFile();

    @Test
    void readsRangesConcurrently() throws Exception {
        readsRangesConcurrently(path());
    }

    @ParameterizedTest
    @EnumSource(Streams.class)
    void readsRangesConcurrentlyThroughEachKindOfStream(Streams streams) throws Exception {
        readsRangesConcurrently(StreamOnlyFileSystem.of(path(), streams));
    }

    /// The ranges of one file must not compete for the streams: with `fs.<scheme>.limit.timeout`
    /// set, one waiting for the others would fail.
    @ParameterizedTest
    @CsvSource({ "0, 1", "0, 2", "1, 0", "2, 0", "1, 2" })
    void readsRangesConcurrentlyUnderALimitOfOpenStreams(int total, int input) throws Exception {
        readsRangesConcurrently(StreamOnlyFileSystem.of(path(), new Limits(total, 0, input, 1, 0)));
    }

    @Test
    void holdsNoStreamBetweenRangesUnderALimitOfOpenStreams() throws Exception {
        assertThat(openStreamsAfterARange(StreamOnlyFileSystem.of(path(), new Limits(0, 0, 3, 10_000, 0)))).isZero();
    }

    /// As on a thread of a Flink task, where the safety net wraps the file system and its streams.
    @Test
    void holdsNoStreamBetweenRangesUnderALimitBeneathTheSafetyNet() throws Exception {
        FileSystemSafetyNet.initializeSafetyNetForThread();
        try {
            assertThat(openStreamsAfterARange(StreamOnlyFileSystem.of(path(), new Limits(0, 0, 4, 10_000, 0)))).isZero();
        }
        finally {
            FileSystemSafetyNet.closeSafetyNetAndGuardedResourcesForThread();
        }
    }

    @Test
    void keepsAStreamForLaterRangesUnderALimitOfOutputStreamsOnly() throws Exception {
        assertThat(openStreamsAfterARange(StreamOnlyFileSystem.of(path(), new Limits(0, 1, 0, 10_000, 0)))).isEqualTo(1);
    }

    /// Flink closes idle streams then, which a later range would fail on.
    @Test
    void holdsNoStreamBetweenRangesWhereFlinkClosesIdleStreams() throws Exception {
        assertThat(openStreamsAfterARange(StreamOnlyFileSystem.of(path(), new Limits(0, 1, 0, 10_000, 10_000)))).isZero();
    }

    /// A range too long for an array fails to allocate on any heap.
    @Test
    void closesTheStreamOfARangeThatFailsToAllocate() throws Exception {
        Path path = StreamOnlyFileSystem.of(path(), new Limits(0, 0, 5, 10_000, 0));
        try (FlinkInputFile file = open(path, Integer.MAX_VALUE)) {
            assertThatThrownBy(() -> file.readRange(0, Integer.MAX_VALUE)).isInstanceOf(OutOfMemoryError.class);
        }
        assertThat(openStreams(path)).isZero();
    }

    private static int openStreamsAfterARange(Path path) throws Exception {
        try (FlinkInputFile file = open(path, FIXTURE.length())) {
            file.readRange(0, 4);
            return openStreams(path);
        }
    }

    private static int openStreams(Path path) throws Exception {
        return ((LimitedConnectionsFileSystem) FileSystem.getUnguardedFileSystem(path.toUri())).getNumberOfOpenInputStreams();
    }

    private static void readsRangesConcurrently(Path path) throws Exception {
        byte[] content = Files.readAllBytes(FIXTURE.toPath());
        try (FlinkInputFile file = open(path, content.length)) {
            assertThat(file.length()).isEqualTo(content.length);
            try (ExecutorService threads = Executors.newFixedThreadPool(8)) {
                List<Future<?>> reads = new ArrayList<>();
                for (int t = 0; t < 8; t++) {
                    long seed = t;
                    reads.add(threads.submit(() -> {
                        Random random = new Random(seed);
                        for (int i = 0; i < 200; i++) {
                            int offset = random.nextInt(content.length);
                            int length = random.nextInt(content.length - offset + 1);
                            ByteBuffer range = file.readRange(offset, length);
                            assertThat(range.remaining()).isEqualTo(length);
                            byte[] bytes = new byte[length];
                            range.get(bytes);
                            assertThat(bytes).isEqualTo(Arrays.copyOfRange(content, offset, offset + length));
                        }
                        return null;
                    }));
                }
                for (Future<?> read : reads) {
                    read.get();
                }
            }
        }
    }

    @Test
    void rejectsRangesOutsideTheFile() throws Exception {
        try (FlinkInputFile file = open(100)) {
            assertThatThrownBy(() -> file.readRange(90, 11))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("Range [90, 90 + 11) outside " + path() + " of length 100");
        }
    }

    @Test
    void refusesReadsBeforeOpen() {
        FlinkInputFile file = new FlinkInputFile(path(), 100, 0);
        assertThatThrownBy(() -> file.readRange(0, 1))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(path() + " is not open");
    }

    @Test
    void identifiesContentBySizeAndModificationTime() {
        assertThat(new FlinkInputFile(path(), 100, 42).identity()).contains("100@42");
    }

    private static FlinkInputFile open(long length) throws Exception {
        return open(path(), length);
    }

    private static FlinkInputFile open(Path path, long length) throws Exception {
        FlinkInputFile file = new FlinkInputFile(path, length, 0);
        file.open();
        return file;
    }

    private static Path path() {
        return new Path(FIXTURE.toURI());
    }
}
