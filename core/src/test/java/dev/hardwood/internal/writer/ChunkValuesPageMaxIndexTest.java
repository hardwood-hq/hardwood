/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.nio.charset.StandardCharsets;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A dictionary page's largest index comes back with the bounds a value-by-value scan takes
/// ([PageBounds#dictionaryMaxIndex]), and sizes the page's bit width: one too small loses values,
/// one too large widens every index of the page.
class ChunkValuesPageMaxIndexTest {

    private static final int COUNT = 500;
    private static final int DISTINCT = 97;

    /// Sources whose value `i` is entry `i % 97` of the dictionary, so a page's largest index
    /// follows from the range of its values.
    static Stream<Arguments> sources() {
        int[] ints = new int[COUNT];
        long[] longs = new long[COUNT];
        float[] floats = new float[COUNT];
        double[] doubles = new double[COUNT];
        byte[][] strings = new byte[COUNT][];
        byte[][] fixed = new byte[COUNT][];
        for (int i = 0; i < COUNT; i++) {
            int key = i % DISTINCT;
            ints[i] = 1_000 - key;
            longs[i] = 1_000L - key;
            floats[i] = key == 5 ? Float.NaN : 1_000f - key;
            doubles[i] = key == 5 ? Double.NaN : 1_000d - key;
            strings[i] = ("value-" + key).getBytes(StandardCharsets.UTF_8);
            fixed[i] = new byte[] { 1, 2, 3, (byte) key };
        }
        return Stream.of(
                Arguments.of(PhysicalType.INT32, new IntArrayColumnSource(ints)),
                Arguments.of(PhysicalType.INT64, new LongArrayColumnSource(longs)),
                Arguments.of(PhysicalType.FLOAT, new FloatArrayColumnSource(floats)),
                Arguments.of(PhysicalType.DOUBLE, new DoubleArrayColumnSource(doubles)),
                Arguments.of(PhysicalType.BYTE_ARRAY, new BinaryArrayColumnSource(strings)),
                Arguments.of(PhysicalType.FIXED_LEN_BYTE_ARRAY, new BinaryArrayColumnSource(fixed)));
    }

    @ParameterizedTest
    @MethodSource("sources")
    void takesAPagesLargestIndexWithItsBounds(PhysicalType type, ColumnSource source) {
        ChunkValues values = encoder(type);
        values.reset(source);
        int[] indices = new int[COUNT];
        values.internRun(0, COUNT, indices, 0);

        assertThat(maxIndex(values, indices, 0, 1)).isEqualTo(0);
        assertThat(maxIndex(values, indices, 0, 10)).isEqualTo(9);
        // The largest index in the page's last value, then in its first.
        assertThat(maxIndex(values, indices, 63, 20)).isEqualTo(82);
        assertThat(maxIndex(values, indices, 96, 5)).isEqualTo(96);
        // A page that wraps around the dictionary, and a smaller one after it.
        assertThat(maxIndex(values, indices, 90, 20)).isEqualTo(96);
        assertThat(maxIndex(values, indices, 100, 5)).isEqualTo(7);
        assertThat(maxIndex(values, indices, COUNT, 0)).isEqualTo(0);
    }

    @ParameterizedTest
    @MethodSource("sources")
    void aPageOfStoredValuesHasNoLargestIndex(PhysicalType type, ColumnSource source) {
        ChunkValues values = encoder(type);
        values.reset(source);
        values.storeRun(0, COUNT);

        PageBounds bounds = values.pageStatistics(null, 0, COUNT, 0);

        assertThatThrownBy(bounds::dictionaryMaxIndex)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("The page's bounds were not taken through its indices");
    }

    @ParameterizedTest
    @EnumSource(value = PhysicalType.class, names = { "INT32", "INT64", "FLOAT", "DOUBLE", "BOOLEAN" })
    void onlyABinaryColumnTakesItsBoundsEntryByEntry(PhysicalType type) {
        ChunkValues values = encoder(type);

        assertThatThrownBy(() -> values.dictionaryPageStatistics(new int[1], new int[1], 1, 1, 0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Only a BYTE_ARRAY or FIXED_LEN_BYTE_ARRAY column takes its bounds entry by entry");
    }

    @ParameterizedTest
    @MethodSource("sources")
    void onlyANumericColumnAlwaysScansADictionaryPageByValue(PhysicalType type, ColumnSource source) {
        boolean numeric = type != PhysicalType.BYTE_ARRAY && type != PhysicalType.FIXED_LEN_BYTE_ARRAY;

        assertThat(encoder(type).scansDictionaryPagesByValue()).isEqualTo(numeric);
    }

    private static int maxIndex(ChunkValues values, int[] indices, int valueFrom, int valueCount) {
        return values.pageStatistics(indices, valueFrom, valueCount, 0).dictionaryMaxIndex();
    }

    private static ChunkValues encoder(PhysicalType type) {
        FileSchema.Builder schema = FileSchema.builder("m");
        if (type == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            schema.primitive("v", type, RepetitionType.REQUIRED, col -> col.typeLength(4));
        }
        else {
            schema.primitive("v", type, RepetitionType.REQUIRED);
        }
        ColumnSchema column = schema.build().getColumn(0);
        return ChunkValues.forColumn(column, ColumnEncoding.AUTO, 64, 1024);
    }
}
