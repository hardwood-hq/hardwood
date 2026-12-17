/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.PlainEncoder;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A chunk recovered at flush interns its stored values again ([ChunkValues#reinternStored]),
/// and one the exact comparison then rejects resolves them back out
/// ([ChunkValues#storeDictionaryValue]). Both must preserve every value and its order, and the
/// dictionary must count distinct values as interning on arrival does: by raw bit pattern for
/// floating point, by content for binary.
class ChunkValuesReinternTest {

    private static final int COUNT = 5_000;
    /// Below every window's capacity, so the first read fills the window up to the bound end.
    private static final int BOUND = 100;

    static Stream<Arguments> sources() {
        int[] ints = new int[COUNT];
        long[] longs = new long[COUNT];
        float[] floats = new float[COUNT];
        double[] doubles = new double[COUNT];
        byte[][] strings = new byte[COUNT][];
        byte[][] fixed = new byte[COUNT][];
        for (int i = 0; i < COUNT; i++) {
            int key = i % 97;
            ints[i] = key * 3 - 100;
            longs[i] = key * 1_000_003L;
            // 0.0 and -0.0, and two NaN payloads, are distinct entries.
            floats[i] = switch (key) {
                case 0 -> 0.0f;
                case 1 -> -0.0f;
                case 2 -> Float.NaN;
                case 3 -> Float.intBitsToFloat(0x7fc00001);
                default -> key * 0.25f;
            };
            doubles[i] = switch (key) {
                case 0 -> 0.0;
                case 1 -> -0.0;
                case 2 -> Double.NaN;
                case 3 -> Double.longBitsToDouble(0x7ff8000000000001L);
                default -> key * 0.5;
            };
            strings[i] = ("value-" + key).getBytes(StandardCharsets.UTF_8);
            fixed[i] = new byte[] { 1, 2, (byte) key, (byte) (key >> 8) };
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
    void reinternThenResolveKeepsEveryValueInOrder(PhysicalType type, ColumnSource source) {
        ChunkValues values = encoder(type);
        values.reset(source, source.size());
        values.storeRun(0, COUNT);
        byte[] plain = plain(values, COUNT);

        int[] indices = new int[COUNT];
        values.reinternStored(indices);
        assertThat(values.dictionarySize()).isEqualTo(97);

        // Rejected at flush: resolved back into the store, as giveUpDictionary does. Every value
        // comes back where it was only if each index names the entry its value was interned as.
        for (int i = 0; i < COUNT; i++) {
            values.storeDictionaryValue(indices[i]);
        }
        values.dropDictionary();
        assertThat(plain(values, COUNT)).isEqualTo(plain);
    }

    /// The numeric sources, which lead [#sources]: the types that intern a run a window at a time.
    static Stream<Arguments> numericSources() {
        return sources().limit(4);
    }

    @ParameterizedTest
    @MethodSource("numericSources")
    void rejectsARunPastTheEndOfItsSource(PhysicalType type, ColumnSource source) {
        ChunkValues values = encoder(type);
        values.reset(source, source.size());

        assertThatThrownBy(() -> values.internRun(COUNT - 10, 11, new int[11], 0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Run [4990, 5001) passes the bound end 5000");
    }

    /// Every physical type: [#sources] and a `BOOLEAN` one.
    static Stream<Arguments> everySource() {
        boolean[] booleans = new boolean[COUNT];
        for (int i = 0; i < COUNT; i++) {
            booleans[i] = i % 3 == 0;
        }
        return Stream.concat(sources(),
                Stream.of(Arguments.of(PhysicalType.BOOLEAN, new BooleanArrayColumnSource(booleans))));
    }

    /// A slice binds the source with its own end, below the source's size: the values below it
    /// read as an unbounded read gives them, and a read at it fails rather than returning what
    /// the window held from before.
    @ParameterizedTest
    @MethodSource("everySource")
    void readsBelowTheBoundEndAndRejectsAReadAtIt(PhysicalType type, ColumnSource source) {
        ChunkValues bound = encoder(type);
        bound.reset(source, BOUND);
        ChunkValues whole = encoder(type);
        whole.reset(source, source.size());
        for (int i = 0; i < BOUND; i++) {
            bound.store(i);
            whole.store(i);
        }
        assertThat(plain(bound, BOUND)).isEqualTo(plain(whole, BOUND));

        assertThatThrownBy(() -> bound.store(BOUND))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Value 100 passes the bound end 100");
    }

    private static byte[] plain(ChunkValues values, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        values.encodeInto(out, PlainEncoder.INSTANCE, 0, count);
        return Arrays.copyOf(out.array(), out.length());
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
