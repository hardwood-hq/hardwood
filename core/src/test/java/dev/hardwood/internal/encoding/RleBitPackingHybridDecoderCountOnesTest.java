/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/// [RleBitPackingHybridDecoder#countOnes] against the values the stream was written from.
class RleBitPackingHybridDecoderCountOnesTest {

    private static final int OFFSET = 3;

    /// Few zeros give RLE runs between bit-packed ones, an even mix bit-packed runs only.
    @ParameterizedTest
    @ValueSource(doubles = { 0, 0.001, 0.05, 0.5, 0.95, 1 })
    void countsTheOnesOfEveryPrefix(double zeros) {
        Random random = new Random(42);
        int[] values = random.doubles(1500).mapToInt(d -> d < zeros ? 0 : 1).toArray();
        byte[] stream = encode(values);
        int ones = 0;
        for (int count = 0; count <= values.length; count++) {
            assertThat(decoder(stream, stream.length).countOnes(count)).as("first %s", count).isEqualTo(ones);
            if (count < values.length) {
                ones += values[count];
            }
        }
    }

    /// As decoding the values reports it.
    @Test
    void reportsAStreamCutShort() {
        int[] values = new Random(42).ints(1000, 0, 2).toArray();
        byte[] stream = encode(values);

        int[] decoded = new int[values.length];
        for (int length : new int[] { stream.length - 1, stream.length / 2, 1, 0 }) {
            String reported = catchThrowableOfType(ParquetReadException.class,
                    () -> decoder(stream, length).readInts(decoded, 0, values.length)).getMessage();
            assertThatThrownBy(() -> decoder(stream, length).countOnes(values.length))
                    .as("%s of %s bytes", length, stream.length)
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage(reported);
        }
    }

    @Test
    void refusesAnotherBitWidth() {
        assertThatThrownBy(() -> new RleBitPackingHybridDecoder(new byte[8], 2).countOnes(1))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Counts ones at bit width 1, not 2");
    }

    private static byte[] encode(int[] values) {
        RleBitPackingHybridEncoder encoder = new RleBitPackingHybridEncoder(1);
        encoder.writeInts(values, 0, values.length);
        return encoder.toByteArray();
    }

    /// Over the stream at an offset, with set bits around it that must not be counted.
    private static RleBitPackingHybridDecoder decoder(byte[] stream, int length) {
        byte[] data = new byte[OFFSET + stream.length + 9];
        Arrays.fill(data, (byte) 0xFF);
        System.arraycopy(stream, 0, data, OFFSET, stream.length);
        return new RleBitPackingHybridDecoder(data, OFFSET, length, 1);
    }
}
