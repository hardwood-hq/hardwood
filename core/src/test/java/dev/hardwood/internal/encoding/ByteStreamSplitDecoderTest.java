/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;

/// Every type's bulk decode, for runs from every start value of pages of up to 19 values: through
/// the groups of eight and the values left over after them. The streams sit at an offset and end
/// with the array, so a read outside them fails.
class ByteStreamSplitDecoderTest {

    private static final int OFFSET = 3;
    private static final int DEST_POS = 2;

    static Stream<Arguments> runs() {
        Stream.Builder<Arguments> runs = Stream.builder();
        for (int count = 0; count <= 19; count++) {
            for (int start = 0; start <= count; start += Math.max(1, count / 3)) {
                runs.add(Arguments.of(count, start));
            }
        }
        return runs.build();
    }

    @ParameterizedTest(name = "{0} values from {1}")
    @MethodSource("runs")
    void decodesInts(int count, int start) {
        int[] values = new int[count];
        for (int i = 0; i < count; i++) {
            values[i] = (int) bits(i);
        }
        byte[] data = new byte[OFFSET + count * Integer.BYTES];
        System.arraycopy(EncodedValues.byteStreamSplitInts(values, 0, count), 0, data, OFFSET, count * Integer.BYTES);

        int[] out = new int[DEST_POS + count];
        ByteStreamSplitDecoder.decodeInts(data, OFFSET + start, count, out, DEST_POS, count - start);

        assertThat(Arrays.copyOfRange(out, DEST_POS, DEST_POS + count - start))
                .isEqualTo(Arrays.copyOfRange(values, start, count));
    }

    @ParameterizedTest(name = "{0} values from {1}")
    @MethodSource("runs")
    void decodesFloats(int count, int start) {
        float[] values = new float[count];
        for (int i = 0; i < count; i++) {
            values[i] = Float.intBitsToFloat((int) bits(i) & 0xBFFFFFFF);
        }
        byte[] data = new byte[OFFSET + count * Float.BYTES];
        System.arraycopy(EncodedValues.byteStreamSplitFloats(values, 0, count), 0, data, OFFSET, count * Float.BYTES);

        float[] out = new float[DEST_POS + count];
        ByteStreamSplitDecoder.decodeFloats(data, OFFSET + start, count, out, DEST_POS, count - start);

        assertThat(Arrays.copyOfRange(out, DEST_POS, DEST_POS + count - start))
                .isEqualTo(Arrays.copyOfRange(values, start, count));
    }

    @ParameterizedTest(name = "{0} values from {1}")
    @MethodSource("runs")
    void decodesLongs(int count, int start) {
        long[] values = new long[count];
        for (int i = 0; i < count; i++) {
            values[i] = bits(i);
        }
        byte[] data = new byte[OFFSET + count * Long.BYTES];
        System.arraycopy(EncodedValues.byteStreamSplitLongs(values, 0, count), 0, data, OFFSET, count * Long.BYTES);

        long[] out = new long[DEST_POS + count];
        ByteStreamSplitDecoder.decodeLongs(data, OFFSET + start, count, out, DEST_POS, count - start);

        assertThat(Arrays.copyOfRange(out, DEST_POS, DEST_POS + count - start))
                .isEqualTo(Arrays.copyOfRange(values, start, count));
    }

    @ParameterizedTest(name = "{0} values from {1}")
    @MethodSource("runs")
    void decodesDoubles(int count, int start) {
        double[] values = new double[count];
        for (int i = 0; i < count; i++) {
            values[i] = Double.longBitsToDouble(bits(i) & 0xBFFFFFFFFFFFFFFFL);
        }
        byte[] data = new byte[OFFSET + count * Double.BYTES];
        System.arraycopy(EncodedValues.byteStreamSplitDoubles(values, 0, count), 0, data, OFFSET, count * Double.BYTES);

        double[] out = new double[DEST_POS + count];
        ByteStreamSplitDecoder.decodeDoubles(data, OFFSET + start, count, out, DEST_POS, count - start);

        assertThat(Arrays.copyOfRange(out, DEST_POS, DEST_POS + count - start))
                .isEqualTo(Arrays.copyOfRange(values, start, count));
    }

    /// Widths below eight streams, of whole groups of eight and with streams left over after them.
    static Stream<Arguments> fixedWidthRuns() {
        return IntStream.of(1, 3, 8, 12, 16, 17)
                .boxed()
                .flatMap(width -> runs().map(run -> Arguments.of(run.get()[0], run.get()[1], width)));
    }

    @ParameterizedTest(name = "{0} values from {1}, {2} bytes wide")
    @MethodSource("fixedWidthRuns")
    void decodesFixedWidth(int count, int start, int width) {
        byte[] plain = new byte[count * width];
        for (int i = 0; i < plain.length; i++) {
            plain[i] = (byte) (i * 29 + 7);
        }
        byte[] data = new byte[OFFSET + plain.length];
        System.arraycopy(EncodedValues.byteStreamSplit(plain, 0, count, width), 0, data, OFFSET, plain.length);

        byte[] out = new byte[DEST_POS + plain.length];
        ByteStreamSplitDecoder.decodeFixed(data, OFFSET + start, count, width, count - start, out, DEST_POS);

        assertThat(Arrays.copyOfRange(out, DEST_POS, DEST_POS + (count - start) * width))
                .isEqualTo(Arrays.copyOfRange(plain, start * width, plain.length));
    }

    /// Eight distinct bytes for value `i`, distinct from every other value's, so that a byte taken
    /// from the wrong stream or the wrong value changes the result. A floating-point caller clears its
    /// exponent's top bit so that no value is a `NaN`, which would compare by its payload.
    private static long bits(int i) {
        long bits = 0;
        for (int b = 0; b < Long.BYTES; b++) {
            bits |= ((i * Long.BYTES + b) * 29L + 7 & 0xFF) << (Byte.SIZE * b);
        }
        return bits;
    }
}
