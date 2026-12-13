/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.compression;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.CompressionCodec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DecompressorFactoryCacheTest {

    @Test
    void cachesStatelessDecompressorsPerCodec() {
        DecompressorFactory factory = new DecompressorFactory(null);
        for (CompressionCodec codec : CompressionCodec.values()) {
            if (codec == CompressionCodec.LZO) {
                assertThatThrownBy(() -> factory.getDecompressor(codec))
                        .isInstanceOf(UnsupportedOperationException.class);
                continue;
            }
            Decompressor first = factory.getDecompressor(codec);
            Decompressor second = factory.getDecompressor(codec);
            assertThat(second).as("cached instance for %s", codec).isSameAs(first);
        }
    }

    @Test
    void lazySupplierInvokedOnlyForGzipAndCached() {
        AtomicInteger calls = new AtomicInteger();
        DecompressorFactory factory = DecompressorFactory.lazy(() -> {
            calls.incrementAndGet();
            return null;
        });

        factory.getDecompressor(CompressionCodec.LZ4_RAW);
        factory.getDecompressor(CompressionCodec.ZSTD);
        assertThat(calls.get()).isZero();

        Decompressor g1 = factory.getDecompressor(CompressionCodec.GZIP);
        Decompressor g2 = factory.getDecompressor(CompressionCodec.GZIP);
        assertThat(g2).isSameAs(g1);
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void concurrentLookupsReturnSameInstance() throws Exception {
        DecompressorFactory factory = new DecompressorFactory(null);
        ExecutorService exec = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Decompressor>> tasks = new ArrayList<>();
            for (int i = 0; i < 32; i++) {
                tasks.add(() -> factory.getDecompressor(CompressionCodec.LZ4_RAW));
            }
            List<Future<Decompressor>> futures = exec.invokeAll(tasks);
            Decompressor expected = futures.get(0).get();
            for (Future<Decompressor> f : futures) {
                assertThat(f.get()).isSameAs(expected);
            }
        }
        finally {
            exec.shutdownNow();
        }
    }
}
