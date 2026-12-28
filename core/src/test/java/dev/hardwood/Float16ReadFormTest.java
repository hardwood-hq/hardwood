/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFloatList;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// Row and column reads hold a `FLOAT16` column widened to floats. Every accessor of either reads
/// what the file stores, as a float or as its stored bytes, in every encoding the format defines over
/// `FIXED_LEN_BYTE_ARRAY`, flat and in a list, `NaN` payloads and signed zeros included.
@Isolated("sets system properties that every read takes its limits from")
class Float16ReadFormTest {

    /// Half bit patterns: zeros of both signs, normal and subnormal values, the extremes, the
    /// infinities and `NaN`s with differing payloads and signs.
    private static final short[] HALVES = {
            0x0000, (short) 0x8000, 0x3C00, (short) 0xBE00, 0x7BFF, 0x0001, (short) 0x83FF,
            0x7C00, (short) 0xFC00, 0x7E00, 0x7C01, (short) 0xFE7F, 0x7FFF
    };

    /// [#HALVES] without the signalling `NaN`s, which the writer's float setters do not keep.
    private static final short[] WRITABLE_HALVES = {
            0x0000, (short) 0x8000, 0x3C00, (short) 0xBE00, 0x7BFF, 0x0001, (short) 0x83FF,
            0x7C00, (short) 0xFC00, 0x7E00, (short) 0xFE7F
    };

    private static final int ROWS = 300;

    /// The index of `h` in the files [#flatFile] writes, for the accessors by index.
    private static final int H = 1;

    private static final List<ColumnEncoding> ENCODINGS = List.of(ColumnEncoding.PLAIN, ColumnEncoding.AUTO,
            ColumnEncoding.BYTE_STREAM_SPLIT, ColumnEncoding.DELTA_BYTE_ARRAY);

    static Stream<Arguments> encodings() {
        return ENCODINGS.stream().map(Arguments::of);
    }

    /// Every encoding, read by the flat row reader and, with a list column beside the `FLOAT16`
    /// one, by the nested row reader.
    static Stream<Arguments> encodingsAndReaders() {
        return ENCODINGS.stream().flatMap(e -> Stream.of(Arguments.of(e, false), Arguments.of(e, true)));
    }

    @ParameterizedTest
    @MethodSource("encodingsAndReaders")
    void rowReaderReadsTopLevelValuesAsStored(ColumnEncoding encoding, boolean nested) throws Exception {
        InputFile file = flatFile(encoding, nested);
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             RowReader rows = reader.rowReader()) {
            int row = 0;
            while (rows.hasNext()) {
                rows.next();
                if (isNull(row)) {
                    assertThat(rows.isNull("h")).isTrue();
                    assertThat(rows.getValue("h")).isNull();
                    assertThat(rows.getRawValue("h")).isNull();
                    assertThat(rows.getBinary("h")).isNull();
                    assertThat(rows.getBinary(H)).isNull();
                }
                else {
                    short half = half(row);
                    assertThat(Float.floatToRawIntBits(rows.getFloat("h"))).as("row %d", row)
                            .isEqualTo(widened(half));
                    assertThat(Float.floatToRawIntBits((Float) rows.getValue("h"))).as("row %d", row)
                            .isEqualTo(widened(half));
                    assertThat((byte[]) rows.getRawValue("h")).as("row %d", row).containsExactly(bytes(half));
                    assertThat(rows.getBinary("h")).as("row %d", row).containsExactly(bytes(half));
                    assertThat(Float.floatToRawIntBits(rows.getFloat(H))).as("row %d", row).isEqualTo(widened(half));
                    assertThat(Float.floatToRawIntBits((Float) rows.getValue(H))).as("row %d", row)
                            .isEqualTo(widened(half));
                    assertThat((byte[]) rows.getRawValue(H)).as("row %d", row).containsExactly(bytes(half));
                    assertThat(rows.getBinary(H)).as("row %d", row).containsExactly(bytes(half));
                }
                row++;
            }
            assertThat(row).isEqualTo(ROWS);
        }
    }

    @ParameterizedTest
    @MethodSource("encodings")
    void columnReaderReadsFloatsAndStoredBytes(ColumnEncoding encoding) throws Exception {
        InputFile file = flatFile(encoding, false);
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             ColumnReader column = reader.columnReader("h")) {
            int row = 0;
            while (column.nextBatch()) {
                float[] floats = column.getFloats();
                BinaryValues values = column.getBinaryValues();
                byte[][] binaries = column.getBinaries();
                assertThat(column.getDictionaryIds()).isNull();
                assertThat(column.getBinaryDictionary()).isNull();
                for (int i = 0; i < column.getValueCount(); i++, row++) {
                    if (isNull(row)) {
                        assertThat(column.getLeafValidity().isNull(i)).isTrue();
                        assertThat(values.length(i)).isZero();
                        assertThat(binaries[i]).isNull();
                        continue;
                    }
                    assertThat(Float.floatToRawIntBits(floats[i])).as("row %d", row).isEqualTo(widened(half(row)));
                    byte[] stored = new byte[values.end(i) - values.start(i)];
                    System.arraycopy(values.buffer(i), values.start(i), stored, 0, stored.length);
                    assertThat(stored).as("row %d", row).containsExactly(bytes(half(row)));
                    assertThat(binaries[i]).as("row %d", row).containsExactly(bytes(half(row)));
                }
            }
            assertThat(row).isEqualTo(ROWS);
        }
    }

    /// List elements read through a column reader, of lists of any length and of four elements
    /// each, which the fixed-size-list fast path reads, compared with the regular path.
    @ParameterizedTest
    @MethodSource("encodings")
    void columnReaderReadsListElementsAsFloats(ColumnEncoding encoding) throws Exception {
        assertColumnListsAsFloats(listFile(encoding, false), false);
        InputFile fixed = listFile(encoding, true);
        assertColumnListsAsFloats(fixed, true);
        FixedListFastPathOff.run(() -> assertColumnListsAsFloats(fixed, true));
    }

    private static void assertColumnListsAsFloats(InputFile file, boolean fixedLength) throws Exception {
        List<Integer> expected = new ArrayList<>();
        for (int row = 0; row < ROWS; row++) {
            for (short half : listOf(row, fixedLength)) {
                expected.add(widened(half));
            }
        }
        List<Integer> read = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             ColumnReader column = reader.columnReader("l.list.element")) {
            while (column.nextBatch()) {
                for (float value : column.getFloats()) {
                    read.add(Float.floatToRawIntBits(value));
                }
            }
        }
        assertThat(read).isEqualTo(expected);
    }

    @ParameterizedTest
    @MethodSource("encodings")
    void rowReaderReadsListElementsAsStored(ColumnEncoding encoding) throws Exception {
        assertListsAsStored(listFile(encoding, false), false);
    }

    /// Lists of four elements each, which the fixed-size-list fast path reads, compared with the
    /// regular path on the same file.
    @ParameterizedTest
    @MethodSource("encodings")
    void rowReaderReadsFixedLengthListsAsStored(ColumnEncoding encoding) throws Exception {
        InputFile file = listFile(encoding, true);
        assertListsAsStored(file, true);
        FixedListFastPathOff.run(() -> assertListsAsStored(file, true));
    }

    private static void assertListsAsStored(InputFile file, boolean fixedLength) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             RowReader rows = reader.rowReader()) {
            int row = 0;
            while (rows.hasNext()) {
                rows.next();
                List<Short> expected = listOf(row, fixedLength);
                PqFloatList floats = rows.getList("l").floats();
                PqList list = rows.getList("l");
                assertThat(floats.size()).isEqualTo(expected.size());
                for (int i = 0; i < expected.size(); i++) {
                    int expectedBits = widened(expected.get(i));
                    assertThat(Float.floatToRawIntBits(floats.get(i))).as("row %d element %d", row, i)
                            .isEqualTo(expectedBits);
                    assertThat(Float.floatToRawIntBits((Float) list.get(i))).as("row %d element %d", row, i)
                            .isEqualTo(expectedBits);
                    assertThat((byte[]) list.getRaw(i)).as("row %d element %d", row, i)
                            .containsExactly(bytes(expected.get(i)));
                }
                float[] array = floats.toArray();
                for (int i = 0; i < expected.size(); i++) {
                    assertThat(Float.floatToRawIntBits(array[i]))
                            .isEqualTo(widened(expected.get(i)));
                }
                row++;
            }
            assertThat(row).isEqualTo(ROWS);
        }
    }

    @ParameterizedTest
    @MethodSource("encodingsAndReaders")
    void rowReaderFiltersOnStoredBytesAndOnFloats(ColumnEncoding encoding, boolean nested) throws Exception {
        InputFile file = flatFile(encoding, nested);
        short nanWithPayload = 0x7C01;
        assertThat(filteredRows(file, FilterPredicate.eq("h", bytes(nanWithPayload))))
                .isEqualTo(rowsHolding(nanWithPayload));
        assertThat(filteredRows(file, FilterPredicate.eq("h", 1.0f)))
                .isEqualTo(rowsHolding((short) 0x3C00));
        assertThat(filteredRows(file, FilterPredicate.and(FilterPredicate.eq("h", bytes((short) 0xBE00)),
                FilterPredicate.eq("id", 3)))).isEqualTo(List.of(3));
    }

    @Test
    void rowReaderReadsDictionaryItPrunedBy() throws Exception {
        // AUTO dictionary-encodes the column. A byte literal on a dictionary-encoded chunk is answered
        // from its dictionary, which the read then decodes the chunk's pages through.
        InputFile file = flatFile(ColumnEncoding.AUTO, false);
        short max = 0x7BFF;
        assertThat(filteredRows(file, FilterPredicate.in("h", bytes(max), bytes((short) 0x0001))))
                .isEqualTo(merge(rowsHolding(max), rowsHolding((short) 0x0001)));
    }

    /// A `FLOAT16` struct field read as bytes, as a float and generically, by the flat row reader
    /// (a struct alone) and the nested one (beside a map), and, in the latter, a `FLOAT16` map key
    /// and value looked up and read by their stored bytes, as floats and generically.
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void rowReaderReadsMapEntriesAndStructFieldsAsStored(boolean withMap) throws Exception {
        InputFile file = mapAndStructFile(withMap);
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             RowReader rows = reader.rowReader()) {
            int row = 0;
            while (rows.hasNext()) {
                rows.next();
                short key = WRITABLE_HALVES[row % WRITABLE_HALVES.length];
                if (withMap) {
                    PqMap map = rows.getMap("m");
                    assertThat(map.containsKey(bytes(key))).as("row %d", row).isTrue();
                    assertThat(map.getValue(bytes(key))).as("row %d", row).isEqualTo(row);
                    assertThat(map.getRawValue(bytes(key))).as("row %d", row).isEqualTo(row);
                    assertThat(map.containsKey(new byte[] { 0x55, 0x55 })).as("row %d", row).isFalse();
                    PqMap.Entry entry = map.getEntries().getFirst();
                    assertThat(entry.getBinaryKey()).as("row %d", row).containsExactly(bytes(key));
                    assertThat(Float.floatToRawIntBits((Float) entry.getKey())).as("row %d", row)
                            .isEqualTo(widened(key));
                    assertThat((byte[]) entry.getRawKey()).as("row %d", row).containsExactly(bytes(key));

                    PqMap.Entry valueEntry = rows.getMap("v").getEntries().getFirst();
                    assertThat(Float.floatToRawIntBits(valueEntry.getFloatValue())).as("row %d", row)
                            .isEqualTo(widened(key));
                    assertThat(Float.floatToRawIntBits((Float) valueEntry.getValue())).as("row %d", row)
                            .isEqualTo(widened(key));
                    assertThat((byte[]) valueEntry.getRawValue()).as("row %d", row).containsExactly(bytes(key));
                }

                PqStruct struct = rows.getStruct("s");
                assertThat(struct.getBinary("h")).as("row %d", row).containsExactly(bytes(key));
                assertThat((byte[]) struct.getRawValue("h")).as("row %d", row).containsExactly(bytes(key));
                assertThat(Float.floatToRawIntBits(struct.getFloat("h"))).as("row %d", row).isEqualTo(widened(key));
                assertThat(Float.floatToRawIntBits((Float) struct.getValue("h"))).as("row %d", row)
                        .isEqualTo(widened(key));
                row++;
            }
            assertThat(row).isEqualTo(WRITABLE_HALVES.length * 3);
        }
    }

    // ==================== Helpers ====================

    private static boolean isNull(int row) {
        return row % 7 == 6;
    }

    private static short half(int row) {
        return HALVES[row % HALVES.length];
    }

    /// The bits of the float `half` stands for: a `NaN` with its sign and payload at the top of the
    /// float's significand, any other value as [Float#float16ToFloat] widens it.
    private static int widened(short half) {
        if ((half & 0x7C00) == 0x7C00 && (half & 0x03FF) != 0) {
            return (half & 0x8000) << 16 | 0x7F80_0000 | (half & 0x03FF) << 13;
        }
        return Float.floatToRawIntBits(Float.float16ToFloat(half));
    }

    private static byte[] bytes(short half) {
        return new byte[] { (byte) half, (byte) (half >> 8) };
    }

    /// The elements of row `row`'s list: four where `fixedLength`, otherwise none for every fifth
    /// row and up to four for the others.
    private static List<Short> listOf(int row, boolean fixedLength) {
        List<Short> elements = new ArrayList<>();
        for (int i = 0; i < (fixedLength ? 4 : row % 5); i++) {
            elements.add(HALVES[(row + 3 * i) % HALVES.length]);
        }
        return elements;
    }

    private static List<Integer> rowsHolding(short half) {
        List<Integer> rows = new ArrayList<>();
        for (int row = 0; row < ROWS; row++) {
            if (!isNull(row) && half(row) == half) {
                rows.add(row);
            }
        }
        return rows;
    }

    private static List<Integer> merge(List<Integer> a, List<Integer> b) {
        List<Integer> rows = new ArrayList<>(a);
        rows.addAll(b);
        rows.sort(null);
        return rows;
    }

    private static List<Integer> filteredRows(InputFile file, FilterPredicate filter) throws Exception {
        List<Integer> ids = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             RowReader rows = reader.buildRowReader().filter(filter).build()) {
            while (rows.hasNext()) {
                rows.next();
                ids.add(rows.getInt("id"));
            }
        }
        return ids;
    }

    private static WriterConfig config(ColumnEncoding encoding, String column) {
        return WriterConfig.builder()
                .compression(Compression.uncompressed())
                .columnEncoding(column, encoding)
                .pageTargetRows(40)
                .rowGroupTargetRows(120)
                .build();
    }

    /// `id` and the `FLOAT16` column `h`, and where `withList` a list column `tags` beside them,
    /// which makes the row reader the nested one.
    private static InputFile flatFile(ColumnEncoding encoding, boolean withList) throws Exception {
        FileSchema.Builder builder = FileSchema.builder("t")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("h", LogicalType.float16(), RepetitionType.OPTIONAL);
        if (withList) {
            builder.list("tags", RepetitionType.REQUIRED,
                    element -> element.primitive(PhysicalType.INT32, RepetitionType.REQUIRED));
        }
        FileSchema schema = builder.build();
        int[] tagOffsets = new int[ROWS + 1];
        int[] tags = new int[ROWS];
        int[] ids = new int[ROWS];
        byte[][] halves = new byte[ROWS][];
        boolean[] nulls = new boolean[ROWS];
        for (int row = 0; row < ROWS; row++) {
            ids[row] = row;
            nulls[row] = isNull(row);
            halves[row] = nulls[row] ? null : bytes(half(row));
            tags[row] = row;
            tagOffsets[row + 1] = row + 1;
        }
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config(encoding, "h"))) {
            writer.columnWriter().writeBatch(batch -> {
                batch.ints("id", ids).fixed("h", halves, nulls);
                if (withList) {
                    batch.list("tags", tagOffsets).ints("tags.list.element", tags);
                }
            });
        }
        return InputFile.of(out.buffer());
    }

    private static InputFile listFile(ColumnEncoding encoding, boolean fixedLength) throws Exception {
        FileSchema schema = FileSchema.builder("t")
                .list("l", RepetitionType.REQUIRED,
                        element -> element.primitive(LogicalType.float16(), RepetitionType.REQUIRED))
                .build();
        int[] offsets = new int[ROWS + 1];
        List<byte[]> elements = new ArrayList<>();
        for (int row = 0; row < ROWS; row++) {
            for (short half : listOf(row, fixedLength)) {
                elements.add(bytes(half));
            }
            offsets[row + 1] = elements.size();
        }
        byte[][] leaf = elements.toArray(new byte[0][]);
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema,
                config(encoding, "l.list.element"))) {
            writer.columnWriter().writeBatch(batch -> batch.list("l", offsets).fixed("l.list.element", leaf));
        }
        return InputFile.of(out.buffer());
    }

    /// Three rows per key of [#WRITABLE_HALVES]: a struct `s` whose field `h` holds the key, and
    /// where `withMap` a map `m` holding it, mapped to the row's index, and a map `v` mapping the
    /// row's index to it.
    private static InputFile mapAndStructFile(boolean withMap) throws Exception {
        FileSchema.Builder builder = FileSchema.builder("t");
        if (withMap) {
            builder.map("m", RepetitionType.REQUIRED,
                            key -> key.primitive(LogicalType.float16()),
                            value -> value.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                    .map("v", RepetitionType.REQUIRED,
                            key -> key.primitive(PhysicalType.INT32),
                            value -> value.primitive(LogicalType.float16(), RepetitionType.REQUIRED));
        }
        FileSchema schema = builder.struct("s", RepetitionType.REQUIRED,
                        struct -> struct.primitive("h", LogicalType.float16(), RepetitionType.REQUIRED))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            for (int row = 0; row < WRITABLE_HALVES.length * 3; row++) {
                int index = row;
                float value = Float.float16ToFloat(WRITABLE_HALVES[row % WRITABLE_HALVES.length]);
                writer.rowWriter().writeRow(r -> {
                    if (withMap) {
                        r.setMap("m", m -> m.addFloatKey(value).setIntValue(index))
                                .setMap("v", m -> m.addIntKey(index).setFloatValue(value));
                    }
                    r.setStruct("s", s -> s.setFloat("h", value));
                });
            }
        }
        return InputFile.of(out.buffer());
    }
}
