/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.lang.reflect.Array;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.internal.encoding.ByteStreamSplitEncoder;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;

import static org.assertj.core.api.Assertions.assertThat;

/// A fill of a page with nulls writes each null's slot, whatever the array held there, and touches
/// no element outside the slots it writes: [NumericPageValues#copy(int, Object, int, int, int)]
/// writes zero, [BinaryPageValues#copyPlain(int, int, int[], int[], int[], int, PlainBytes, int)]
/// an empty view into buffer `0`. The arrays are filled with a value no fill writes first, as a
/// recycled batch array holds an earlier batch's values, and the rows are written to a range with
/// elements before it, and after it or none, as the last range of a batch is written. A numeric
/// page is read in one fill, and in two that split it mid-page; its values are `PLAIN` or
/// dictionary ids, whose long pages hold runs of one id, bit-packed ids and more ids than a
/// cursor decodes at once.
class PageValuesNullSlotsTest {

    private static final int BEFORE = 3;
    private static final int WIDTH = 3;
    private static final int UNWRITTEN = -7;

    /// Definition levels, the column's maximum and the level from which a row takes a slot.
    private record Levels(String name, int[] levels, int maxDefinitionLevel, int slotLevel) {

        @Override
        public String toString() {
            return name;
        }
    }

    private static final List<Levels> LEVELS = List.of(
            new Levels("flat", new int[]{ 1, 0, 0, 1, 1, 0, 1, 0 }, 1, 0),
            new Levels("flat, all null", new int[]{ 0, 0, 0 }, 1, 0),
            new Levels("flat, all present", new int[]{ 1, 1, 1, 1 }, 1, 0),
            new Levels("slotless rows first and last", new int[]{ 0, 2, 2, 1, 0, 2, 1, 1, 2, 0, 0 }, 2, 1),
            new Levels("slotless rows, every slot present", new int[]{ 0, 2, 2, 0, 2, 0 }, 2, 1),
            new Levels("slotless rows only", new int[]{ 0, 0 }, 2, 1),
            new Levels("flat, long", longLevels(7000, 1), 1, 0),
            new Levels("slotless rows, long", longLevels(7001, 2), 2, 1));

    /// `n` levels up to `maxLevel` in a pattern that repeats every seven rows, and for a maximum of
    /// `2` ends on a row without a slot.
    private static int[] longLevels(int n, int maxLevel) {
        int[] levels = new int[n];
        for (int i = 0; i < n; i++) {
            int step = i % 7;
            levels[i] = step == 1 || step == 4 ? maxLevel - 1 : step == 5 && maxLevel == 2 ? 0 : maxLevel;
        }
        if (maxLevel == 2) {
            levels[n - 1] = 0;
        }
        return levels;
    }

    /// How a page stores its values: `PLAIN`, or as ids into a dictionary (`RLE` for booleans).
    private enum Values {
        PLAIN,
        IDS
    }

    static Stream<Arguments> cases() {
        List<Arguments> cases = new ArrayList<>();
        for (PhysicalType type : List.of(PhysicalType.BOOLEAN, PhysicalType.INT32, PhysicalType.INT64,
                PhysicalType.FLOAT, PhysicalType.DOUBLE)) {
            for (Values encoding : Values.values()) {
                for (Levels levels : LEVELS) {
                    for (boolean split : List.of(false, true)) {
                        cases.add(Arguments.of(type, encoding, levels, split, 3));
                        cases.add(Arguments.of(type, encoding, levels, split, 0));
                    }
                }
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "{0} {1} {2}, split {3}, {4} elements after")
    @MethodSource("cases")
    void writesZeroToNullSlotsAndNothingOutsideTheSlots(PhysicalType type, Values encoding, Levels levels,
                                                         boolean split, int after) {
        int[] definition = levels.levels();
        int present = 0;
        int slots = 0;
        for (int level : definition) {
            present += level == levels.maxDefinitionLevel() ? 1 : 0;
            slots += level >= levels.slotLevel() ? 1 : 0;
        }
        NumericPageValues values = encoding == Values.PLAIN
                ? plainValues(type, definition, levels.maxDefinitionLevel(), present)
                : idValues(type, definition, levels.maxDefinitionLevel(), present);

        Object out = filled(type, BEFORE + slots + after);
        int first = split ? definition.length / 2 : definition.length;
        int written = values.copy(0, out, BEFORE, first, levels.slotLevel());
        written += values.copy(first, out, BEFORE + written, definition.length - first, levels.slotLevel());

        Object expected = filled(type, BEFORE + slots + after);
        int dest = BEFORE;
        int value = 0;
        for (int level : definition) {
            if (level == levels.maxDefinitionLevel()) {
                Array.set(expected, dest++, encoding == Values.PLAIN
                        ? valueOf(type, value++)
                        : entryOf(type, id(type, value++)));
            }
            else if (level >= levels.slotLevel()) {
                Array.set(expected, dest++, zeroOf(type));
            }
        }
        assertThat(written).isEqualTo(slots);
        assertThat(out).isEqualTo(expected);
    }

    static Stream<Arguments> binaryCases() {
        List<Arguments> cases = new ArrayList<>();
        for (Encoding encoding : List.of(Encoding.PLAIN, Encoding.BYTE_STREAM_SPLIT)) {
            for (Levels levels : LEVELS) {
                cases.add(Arguments.of(encoding, levels, 3));
                cases.add(Arguments.of(encoding, levels, 0));
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "FIXED_LEN_BYTE_ARRAY {0} {1}, {2} elements after")
    @MethodSource("binaryCases")
    void writesEmptyViewsToNullSlotsAndNothingOutsideTheSlots(Encoding encoding, Levels levels, int after) {
        int[] definition = levels.levels();
        int present = 0;
        int slots = 0;
        for (int level : definition) {
            present += level == levels.maxDefinitionLevel() ? 1 : 0;
            slots += level >= levels.slotLevel() ? 1 : 0;
        }
        byte[] plain = new byte[present * WIDTH];
        for (int i = 0; i < plain.length; i++) {
            plain[i] = (byte) (i * 29 + 7);
        }
        BinaryPageValues values = encoding == Encoding.PLAIN
                ? BinaryPageValues.plain(PhysicalType.FIXED_LEN_BYTE_ARRAY, WIDTH, definition,
                        levels.maxDefinitionLevel(), definition.length, NumericPageValues.countNonNull(definition, levels.maxDefinitionLevel(), definition.length), plain, 0, plain.length,
                        new PageDecoder.LevelScratch())
                : byteStreamSplit(plain, present, definition, levels.maxDefinitionLevel());

        int length = BEFORE + slots + after;
        int[] starts = filled(length);
        int[] ends = filled(length);
        int[] bufferIds = filled(length);
        BinaryBatchValues out = new BinaryBatchValues(length);
        int written = values.copyPlain(0, definition.length, starts, ends, bufferIds, BEFORE,
                new PlainBytes(out, values.bytes(0, definition.length)), levels.slotLevel());

        assertThat(written).isEqualTo(slots);
        int slot = BEFORE;
        int value = 0;
        for (int level : definition) {
            if (level == levels.maxDefinitionLevel()) {
                byte[] buffer = out.buffers()[bufferIds[slot]];
                assertThat(Arrays.copyOfRange(buffer, starts[slot], ends[slot])).as("slot %d", slot)
                        .isEqualTo(Arrays.copyOfRange(plain, value * WIDTH, (value + 1) * WIDTH));
                slot++;
                value++;
            }
            else if (level >= levels.slotLevel()) {
                assertThat(new int[]{ bufferIds[slot], starts[slot], ends[slot] }).as("slot %d", slot)
                        .containsExactly(0, 0, 0);
                slot++;
            }
        }
        for (int i = 0; i < length; i++) {
            if (i < BEFORE || i >= BEFORE + slots) {
                assertThat(new int[]{ bufferIds[i], starts[i], ends[i] }).as("element %d", i)
                        .containsExactly(UNWRITTEN, UNWRITTEN, UNWRITTEN);
            }
        }
    }

    private static NumericPageValues plainValues(PhysicalType type, int[] definition, int maxDefinitionLevel,
                                              int present) {
        byte[] data = plain(type, present);
        return NumericPageValues.plain(type, definition, maxDefinitionLevel, definition.length, NumericPageValues.countNonNull(definition, maxDefinitionLevel, definition.length), data, 0, data.length);
    }

    /// A page whose `present` values are ids [#id] into a dictionary of [#ENTRIES] entries, each
    /// [#entryOf], or for booleans `RLE` bits.
    private static NumericPageValues idValues(PhysicalType type, int[] definition, int maxDefinitionLevel,
                                           int present) {
        int[] ids = new int[present];
        for (int i = 0; i < present; i++) {
            ids[i] = id(type, i);
        }
        if (type == PhysicalType.BOOLEAN) {
            byte[] section = DataPages.dictionaryIds(1, ids);
            return NumericPageValues.rleBooleans(definition.length, definition, maxDefinitionLevel, NumericPageValues.countNonNull(definition, maxDefinitionLevel, definition.length), section, 1,
                    section.length);
        }
        byte[] section = DataPages.dictionaryIds(3, ids);
        return NumericPageValues.dictionary(type, definition.length, definition, maxDefinitionLevel, NumericPageValues.countNonNull(definition, maxDefinitionLevel, definition.length), section, 0,
                section.length, dictionary(type));
    }

    private static final int ENTRIES = 5;

    /// The id of a page's `i`th non-null value: one id for the first 1,500, a run, then ids that
    /// change from value to value, bit-packed.
    private static int id(PhysicalType type, int i) {
        int entries = type == PhysicalType.BOOLEAN ? 2 : ENTRIES;
        return i < 1500 ? 1 : (i * 3 + 1) % entries;
    }

    /// Entry `id` of the dictionary of `type`: `id` itself for booleans, `valueOf(type, id)` else.
    private static Object entryOf(PhysicalType type, int id) {
        return type == PhysicalType.BOOLEAN ? id == 1 : valueOf(type, id);
    }

    private static Dictionary dictionary(PhysicalType type) {
        return switch (type) {
            case INT32 -> new Dictionary.IntDictionary(new int[]{ 10, 11, 12, 13, 14 });
            case INT64 -> new Dictionary.LongDictionary(new long[]{ 1_000_000_000_000L, 1_000_000_000_001L,
                    1_000_000_000_002L, 1_000_000_000_003L, 1_000_000_000_004L });
            case FLOAT -> new Dictionary.FloatDictionary(new float[]{ 1.5f, 2.5f, 3.5f, 4.5f, 5.5f });
            case DOUBLE -> new Dictionary.DoubleDictionary(new double[]{ 2.5, 3.5, 4.5, 5.5, 6.5 });
            default -> throw new IllegalArgumentException(type.name());
        };
    }

    private static BinaryPageValues byteStreamSplit(byte[] plain, int present, int[] definition,
                                                    int maxDefinitionLevel) {
        byte[] split = ByteStreamSplitEncoder.encode(plain, 0, present, WIDTH);
        return BinaryPageValues.byteStreamSplit(WIDTH, definition, maxDefinitionLevel, definition.length, NumericPageValues.countNonNull(definition, maxDefinitionLevel, definition.length), split, 0,
                split.length, new PageDecoder.LevelScratch());
    }

    private static int[] filled(int length) {
        int[] array = new int[length];
        Arrays.fill(array, UNWRITTEN);
        return array;
    }

    /// The `n` values `valueOf(type, 0)` to `valueOf(type, n - 1)`, `PLAIN`-encoded.
    private static byte[] plain(PhysicalType type, int n) {
        if (type == PhysicalType.BOOLEAN) {
            byte[] bits = new byte[(n + 7) / 8];
            for (int i = 0; i < n; i++) {
                if ((Boolean) valueOf(type, i)) {
                    bits[i >>> 3] |= (byte) (1 << (i & 7));
                }
            }
            return bits;
        }
        int width = type == PhysicalType.INT32 || type == PhysicalType.FLOAT ? 4 : 8;
        ByteBuffer bytes = ByteBuffer.allocate(n * width).order(ByteOrder.LITTLE_ENDIAN);
        for (int i = 0; i < n; i++) {
            switch (type) {
                case INT32 -> bytes.putInt((Integer) valueOf(type, i));
                case INT64 -> bytes.putLong((Long) valueOf(type, i));
                case FLOAT -> bytes.putFloat((Float) valueOf(type, i));
                case DOUBLE -> bytes.putDouble((Double) valueOf(type, i));
                default -> throw new IllegalArgumentException(type.name());
            }
        }
        return bytes.array();
    }

    /// The page's `i`th non-null value: never zero (`false`) for a number, so that a value in a
    /// null's slot is told apart from the zero written there.
    private static Object valueOf(PhysicalType type, int i) {
        return switch (type) {
            case BOOLEAN -> i % 2 == 0;
            case INT32 -> 10 + i;
            case INT64 -> 1_000_000_000_000L + i;
            case FLOAT -> 1.5f + i;
            case DOUBLE -> 2.5 + i;
            default -> throw new IllegalArgumentException(type.name());
        };
    }

    private static Object zeroOf(PhysicalType type) {
        return switch (type) {
            case BOOLEAN -> false;
            case INT32 -> 0;
            case INT64 -> 0L;
            case FLOAT -> 0f;
            case DOUBLE -> 0d;
            default -> throw new IllegalArgumentException(type.name());
        };
    }

    /// An array of `type` of `length` elements, each `-7`, which no copy writes, or `true`.
    private static Object filled(PhysicalType type, int length) {
        return switch (type) {
            case BOOLEAN -> {
                boolean[] array = new boolean[length];
                Arrays.fill(array, true);
                yield array;
            }
            case INT32 -> {
                int[] array = new int[length];
                Arrays.fill(array, UNWRITTEN);
                yield array;
            }
            case INT64 -> {
                long[] array = new long[length];
                Arrays.fill(array, -7L);
                yield array;
            }
            case FLOAT -> {
                float[] array = new float[length];
                Arrays.fill(array, -7f);
                yield array;
            }
            case DOUBLE -> {
                double[] array = new double[length];
                Arrays.fill(array, -7d);
                yield array;
            }
            default -> throw new IllegalArgumentException(type.name());
        };
    }
}
