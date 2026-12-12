/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import dev.hardwood.internal.encoding.AlpDecoder;
import dev.hardwood.internal.encoding.AlpEncoder;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.RleBitPackingHybridDecoder;
import dev.hardwood.internal.encoding.RleBitPackingHybridEncoder;
import dev.hardwood.metadata.PhysicalType;

/// Measures ALP decode throughput for DOUBLE and FLOAT pages, by the bit width of the vectors'
/// deltas.
///
/// Each invocation decodes one page as the reader does: [AlpDecoder#validated], then one
/// `readDoubles` or `readFloats` call for the whole page. The values are two-decimal numbers
/// whose encoded integers span exactly `bitWidth` bits in every vector, with no exceptions, so
/// the decoder's time goes to unpacking the deltas and converting them back.
///
/// `rleBitPackedInts` unpacks the same number of values at the same width through
/// [RleBitPackingHybridDecoder], which unpacks in bulk. It is the reference point for how fast
/// unpacking that many values of that width can go; the ratio between it and `doubles` or
/// `floats` is the time the decoder spends beyond unpacking.
///
/// Run with:
/// ```shell
/// java -jar benchmarks.jar AlpDecodeBenchmark
/// ```
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(value = 2, jvmArgs = { "-Xms512m", "-Xmx512m" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class AlpDecodeBenchmark {

    /// Values decoded per invocation, i.e. the size of one decoded page.
    private static final int SIZE = 4096;

    /// ALP's vector size, as Hardwood's and parquet-java's writers use it.
    private static final int VECTOR_SIZE = 1024;

    /// The page layout, from the ALP specification: a 7-byte page header, a 4-byte offset per
    /// vector, then the vectors, each starting with its exponent, factor and a 2-byte exception
    /// count, followed by a frame of reference as wide as a value and a 1-byte bit width.
    private static final int PAGE_HEADER_SIZE = 7;
    private static final int OFFSET_SIZE = 4;
    private static final int EXCEPTION_COUNT_AT = 2;
    private static final int ALP_INFO_SIZE = 4;

    /// The powers of ten ALP scales by, as literals: the format forbids computing them.
    private static final double[] POW10 = {
            1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
            1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18 };
    private static final double[] NEG_POW10 = {
            1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9,
            1e-10, 1e-11, 1e-12, 1e-13, 1e-14, 1e-15, 1e-16, 1e-17, 1e-18 };
    private static final float[] FLOAT_POW10 = {
            1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f, 1e6f, 1e7f, 1e8f, 1e9f, 1e10f };
    private static final float[] FLOAT_NEG_POW10 = {
            1e0f, 1e-1f, 1e-2f, 1e-3f, 1e-4f, 1e-5f, 1e-6f, 1e-7f, 1e-8f, 1e-9f, 1e-10f };

    private static final VarHandle INT_LE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle SHORT_LE = MethodHandles.byteArrayViewVarHandle(short[].class,
            ByteOrder.LITTLE_ENDIAN);

    @State(Scope.Benchmark)
    public static class Doubles {

        /// 40 is past the 32 bits a FLOAT page's deltas take at most, so only DOUBLE pages have it.
        @Param({ "5", "12", "21", "28", "40" })
        int bitWidth;

        byte[] page;
        final double[] output = new double[SIZE];

        @Setup
        public void setUp() {
            long[] encoded = encodedValues(bitWidth, AlpDecodeBenchmark::doubleRoundTrips);
            double[] values = new double[SIZE];
            for (int i = 0; i < SIZE; i++) {
                values[i] = encoded[i] * 1e-2;
            }
            AlpEncoder encoder = new AlpEncoder(Double.BYTES);
            encoder.prepareDoubles(values, SIZE);
            ByteArrayBuilder out = new ByteArrayBuilder();
            encoder.encodeDoubles(values, 0, SIZE, out);
            page = Arrays.copyOf(out.array(), out.length());

            requireLayout(page, Double.BYTES, bitWidth);
            decodeDoubles(this);
            if (!Arrays.equals(values, output)) {
                throw new IllegalStateException("ALP DOUBLE page of width " + bitWidth + " did not decode to its input");
            }
        }
    }

    @State(Scope.Benchmark)
    public static class Floats {

        /// A FLOAT represents every integer only up to its 24-bit significand.
        @Param({ "5", "12", "21" })
        int bitWidth;

        byte[] page;
        final float[] output = new float[SIZE];

        @Setup
        public void setUp() {
            long[] encoded = encodedValues(bitWidth, AlpDecodeBenchmark::floatRoundTrips);
            float[] values = new float[SIZE];
            for (int i = 0; i < SIZE; i++) {
                values[i] = encoded[i] * 1e-2f;
            }
            AlpEncoder encoder = new AlpEncoder(Float.BYTES);
            encoder.prepareFloats(values, SIZE);
            ByteArrayBuilder out = new ByteArrayBuilder();
            encoder.encodeFloats(values, 0, SIZE, out);
            page = Arrays.copyOf(out.array(), out.length());

            requireLayout(page, Float.BYTES, bitWidth);
            decodeFloats(this);
            if (!Arrays.equals(values, output)) {
                throw new IllegalStateException("ALP FLOAT page of width " + bitWidth + " did not decode to its input");
            }
        }
    }

    @State(Scope.Benchmark)
    public static class BitPacked {

        @Param({ "5", "12", "21", "28" })
        int bitWidth;

        byte[] data;
        final int[] output = new int[SIZE];

        @Setup
        public void setUp() {
            Random random = new Random(42);
            RleBitPackingHybridEncoder encoder = new RleBitPackingHybridEncoder(bitWidth);
            for (int i = 0; i < SIZE; i++) {
                encoder.writeInt(random.nextInt(1 << bitWidth));
            }
            data = encoder.toByteArray();

            // The reference is only a fair yardstick if the encoder chose bit-packed runs; an
            // all-RLE stream would decode far less data than it appears to
            int bitPackedBytes = (SIZE * bitWidth + 7) / 8;
            if (data.length < bitPackedBytes / 2) {
                throw new IllegalStateException("RLE reference collapsed to run-length runs: "
                        + data.length + " bytes for " + SIZE + " values of " + bitWidth + " bits");
            }
        }
    }

    @Benchmark
    public double[] doubles(Doubles state) {
        return decodeDoubles(state);
    }

    @Benchmark
    public float[] floats(Floats state) {
        return decodeFloats(state);
    }

    @Benchmark
    public int[] rleBitPackedInts(BitPacked state) {
        RleBitPackingHybridDecoder decoder = new RleBitPackingHybridDecoder(state.data, state.bitWidth);
        decoder.readInts(state.output, 0, SIZE);
        return state.output;
    }

    private static double[] decodeDoubles(Doubles state) {
        AlpDecoder decoder = AlpDecoder.validated(state.page, 0, state.page.length, SIZE, PhysicalType.DOUBLE);
        decoder.readDoubles(state.output, 0, SIZE);
        return state.output;
    }

    private static float[] decodeFloats(Floats state) {
        AlpDecoder decoder = AlpDecoder.validated(state.page, 0, state.page.length, SIZE, PhysicalType.FLOAT);
        decoder.readFloats(state.output, 0, SIZE);
        return state.output;
    }

    /// Integers for two-decimal values, `bitWidth` bits apart at most. Each vector holds both ends
    /// of the range, so its frame of reference is `0` and its deltas take exactly `bitWidth` bits;
    /// the rest are drawn at random, so no two neighbours are alike. Only integers `exact` accepts
    /// are kept, so that whichever exponent and factor the encoder picks, no value is an exception.
    private static long[] encodedValues(int bitWidth, LongPredicate exact) {
        Random random = new Random(42);
        long top = (1L << bitWidth) - 1;
        while (!exact.test(top)) {
            top--;
        }
        long[] encoded = new long[SIZE];
        for (int i = 0; i < SIZE; i++) {
            long value = switch (i % VECTOR_SIZE) {
                case 0 -> 0;
                case 1 -> top;
                default -> -1;
            };
            while (value < 0) {
                long drawn = random.nextLong(top + 1);
                value = exact.test(drawn) ? drawn : -1;
            }
            encoded[i] = value;
        }
        return encoded;
    }

    /// Whether `k * 1e-2` round-trips through every exponent and factor that scale by `100`, as
    /// ALP encodes (`rint(value * 10^e * 10^-f)`) and decodes (`k * 10^f * 10^-e`) it.
    private static boolean doubleRoundTrips(long k) {
        double value = k * 1e-2;
        for (int exponent = 2; exponent < POW10.length; exponent++) {
            int factor = exponent - 2;
            long encoded = (long) Math.rint(value * POW10[exponent] * NEG_POW10[factor]);
            if (encoded != k || encoded * POW10[factor] * NEG_POW10[exponent] != value) {
                return false;
            }
        }
        return true;
    }

    /// The FLOAT form of [#doubleRoundTrips], over the exponents a FLOAT vector may use.
    private static boolean floatRoundTrips(long k) {
        float value = k * 1e-2f;
        for (int exponent = 2; exponent < FLOAT_POW10.length; exponent++) {
            int factor = exponent - 2;
            long encoded = (long) Math.rint(value * FLOAT_POW10[exponent] * FLOAT_NEG_POW10[factor]);
            if (encoded != k || encoded * FLOAT_POW10[factor] * FLOAT_NEG_POW10[exponent] != value) {
                return false;
            }
        }
        return true;
    }

    /// Checks that the encoder wrote every vector at `bitWidth` and without an exception, so that
    /// a change in its choice of exponent and factor cannot quietly change what is measured.
    private static void requireLayout(byte[] page, int valueWidth, int bitWidth) {
        int vectors = SIZE / VECTOR_SIZE;
        for (int vector = 0; vector < vectors; vector++) {
            int start = PAGE_HEADER_SIZE
                    + (int) INT_LE.get(page, PAGE_HEADER_SIZE + vector * OFFSET_SIZE);
            int exceptions = (short) SHORT_LE.get(page, start + EXCEPTION_COUNT_AT) & 0xFFFF;
            int width = page[start + ALP_INFO_SIZE + valueWidth] & 0xFF;
            if (width != bitWidth || exceptions != 0) {
                throw new IllegalStateException("ALP vector " + vector + " of a " + valueWidth
                        + "-byte page was written at " + width + " bits with " + exceptions
                        + " exceptions, expected " + bitWidth + " bits and none");
            }
        }
    }
}
