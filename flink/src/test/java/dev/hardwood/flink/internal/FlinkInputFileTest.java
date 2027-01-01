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

import org.apache.flink.core.fs.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import dev.hardwood.flink.StreamOnlyFileSystem;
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
