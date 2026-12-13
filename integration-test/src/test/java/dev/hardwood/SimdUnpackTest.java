/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.DeltaBinaryPackedDecoder;
import dev.hardwood.internal.encoding.DeltaBinaryPackedEncoder;
import dev.hardwood.internal.encoding.RleBitPackingHybridDecoder;
import dev.hardwood.internal.encoding.RleBitPackingHybridEncoder;
import dev.hardwood.internal.encoding.simd.VectorSupport;

import static org.assertj.core.api.Assertions.assertThat;

/// Decodes bit-packed streams through the packaged JAR. On Java 22 and later with the Vector API
/// module added, as in this module's default test run, the JAR selects the vector kernels
/// (`VectorOperations`), which the core module's unit tests, run from its class directory, never
/// reach; the runs without the module and on Java 21 decode through the scalar extractors. Reads
/// and skips run in uneven steps, so that calls start and end inside groups of eight and the
/// kernel hands over to the scalar extractors mid stream, at every bit width.
class SimdUnpackTest {

    /// Values read, or skipped where negative, in turn until the stream ends.
    private static final int[] STEPS = { 3, 8, -5, 64, 1, 13, -16, 200, 7, -1, 129, 9 };
    private static final int VALUES = 3000;

    @Test
    void selectsVectorKernelsWhereTheModuleIsAdded() {
        boolean moduleAdded = Runtime.version().feature() >= 22
                && ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent();
        assertThat(VectorSupport.isAvailable()).as("Vector API implementation selected from the JAR").isEqualTo(moduleAdded);
    }

    static IntStream widths() {
        return IntStream.rangeClosed(1, 32);
    }

    /// The RLE/bit-packing hybrid's bit-packed runs, which unpack through the kernel inside
    /// `decodeBitPacked`.
    @ParameterizedTest
    @MethodSource("widths")
    void decodesBitPackedRunsInUnevenSteps(int width) {
        Random random = new Random(width);
        int[] values = new int[VALUES];
        long mask = (1L << width) - 1;
        for (int i = 0; i < VALUES; i++) {
            values[i] = (int) (random.nextLong() & mask);
        }
        RleBitPackingHybridEncoder encoder = new RleBitPackingHybridEncoder(width);
        encoder.writeInts(values, 0, VALUES);
        RleBitPackingHybridDecoder decoder = new RleBitPackingHybridDecoder(encoder.toByteArray(), width);

        int[] read = new int[VALUES];
        int at = 0;
        for (int s = 0; at < VALUES; s++) {
            int step = STEPS[s % STEPS.length];
            int n = Math.min(Math.abs(step), VALUES - at);
            if (step < 0) {
                decoder.skip(n);
                System.arraycopy(values, at, read, at, n);
            }
            else {
                decoder.readInts(read, at, n);
            }
            at += n;
        }
        assertThat(read).as("width %d", width).isEqualTo(values);
    }

    /// `DELTA_BINARY_PACKED` blocks whose residuals take `width` bits, which unpack through the
    /// kernel inside `RleBitPackingHybridDecoder.unpackGroups`.
    @ParameterizedTest
    @MethodSource("widths")
    void decodesDeltaBlocksInUnevenSteps(int width) {
        Random random = new Random(width);
        int[] values = new int[VALUES];
        long mask = (1L << width) - 1;
        int value = random.nextInt();
        for (int i = 0; i < VALUES; i++) {
            value += (int) (random.nextLong() & mask);
            values[i] = value;
        }
        ByteArrayBuilder out = new ByteArrayBuilder();
        new DeltaBinaryPackedEncoder().encodeInts(values, 0, VALUES, out);
        byte[] page = Arrays.copyOf(out.array(), out.length());
        DeltaBinaryPackedDecoder decoder = new DeltaBinaryPackedDecoder(page, 0, page.length);

        int[] read = new int[VALUES];
        int at = 0;
        for (int s = 0; at < VALUES; s++) {
            int step = STEPS[s % STEPS.length];
            int n = Math.min(Math.abs(step), VALUES - at);
            if (step < 0) {
                decoder.skip(n);
                System.arraycopy(values, at, read, at, n);
            }
            else {
                decoder.readInts(read, at, n);
            }
            at += n;
        }
        assertThat(read).as("width %d", width).isEqualTo(values);
    }
}
