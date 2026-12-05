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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A numeric dictionary page's largest index comes out of the pass that takes its bounds
/// ([ChunkValues#pageMaxIndex]), and sizes the page's bit width: one too small loses values, one
/// too large widens every index of the page.
class ChunkValuesPageMaxIndexTest {

    private static final int COUNT = 500;
    private static final int DISTINCT = 97;

    /// Sources whose value `i` is entry `i % 97` of the dictionary, so a page's largest index
    /// follows from the range of its values.
    static Stream<Arguments> numericSources() {
        int[] ints = new int[COUNT];
        long[] longs = new long[COUNT];
        float[] floats = new float[COUNT];
        double[] doubles = new double[COUNT];
        for (int i = 0; i < COUNT; i++) {
            int key = i % DISTINCT;
            ints[i] = 1_000 - key;
            longs[i] = 1_000L - key;
            floats[i] = key == 5 ? Float.NaN : 1_000f - key;
            doubles[i] = key == 5 ? Double.NaN : 1_000d - key;
        }
        return Stream.of(
                Arguments.of(PhysicalType.INT32, new IntArrayColumnSource(ints)),
                Arguments.of(PhysicalType.INT64, new LongArrayColumnSource(longs)),
                Arguments.of(PhysicalType.FLOAT, new FloatArrayColumnSource(floats)),
                Arguments.of(PhysicalType.DOUBLE, new DoubleArrayColumnSource(doubles)));
    }

    @ParameterizedTest
    @MethodSource("numericSources")
    void takesAPagesLargestIndexWithItsBounds(PhysicalType type, ColumnSource source) {
        ChunkValues values = encoder(type);
        values.reset(source);
        int[] indices = new int[COUNT];
        values.internRun(0, COUNT, indices, 0);
        assertThat(values.takesPageMaxIndex()).isTrue();

        assertThat(maxIndex(values, indices, 0, 1)).isEqualTo(0);
        assertThat(maxIndex(values, indices, 0, 10)).isEqualTo(9);
        // The largest index in the page's first value, then in its last.
        assertThat(maxIndex(values, indices, 63, 20)).isEqualTo(82);
        assertThat(maxIndex(values, indices, 44, 20)).isEqualTo(63);
        // A page that wraps around the dictionary, and a smaller one after it.
        assertThat(maxIndex(values, indices, 90, 20)).isEqualTo(96);
        assertThat(maxIndex(values, indices, 100, 5)).isEqualTo(7);
        assertThat(maxIndex(values, indices, COUNT, 0)).isEqualTo(0);
    }

    @Test
    void aBinaryColumnTakesNoLargestIndexWithItsBounds() {
        ChunkValues values = encoder(PhysicalType.BYTE_ARRAY);
        values.reset(new BinaryArrayColumnSource(new byte[][] { "a".getBytes(StandardCharsets.UTF_8) }));

        assertThat(values.takesPageMaxIndex()).isFalse();
        assertThatThrownBy(values::pageMaxIndex)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Only a numeric column takes a page's largest index with its bounds");
    }

    @ParameterizedTest
    @MethodSource("numericSources")
    void aNumericColumnTakesNoBoundsEntryByEntry(PhysicalType type, ColumnSource source) {
        ChunkValues values = encoder(type);
        values.reset(source);

        assertThatThrownBy(() -> values.dictionaryPageStatistics(new int[1], new int[1], 1, 1, 0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Only a binary column takes its bounds entry by entry");
    }

    private static int maxIndex(ChunkValues values, int[] indices, int valueFrom, int valueCount) {
        PageBounds bounds = values.pageStatistics(indices, valueFrom, valueCount, 0);
        assertThat(bounds.valueCount()).isEqualTo(valueCount);
        return values.pageMaxIndex();
    }

    private static ChunkValues encoder(PhysicalType type) {
        ColumnSchema column = FileSchema.builder("m")
                .primitive("v", type, RepetitionType.REQUIRED)
                .build()
                .getColumn(0);
        return ChunkValues.forColumn(column, ColumnEncoding.AUTO, 64, 1024);
    }
}
