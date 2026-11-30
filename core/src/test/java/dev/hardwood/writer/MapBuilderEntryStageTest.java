/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [MapBuilder]'s staged entries: an `addXKey` call followed by exactly one value call, the key
/// and value resolved by position.
class MapBuilderEntryStageTest {

    private static final String FAILED = "A previous write failed; the writer accepts no more data";

    /// A map per scalar type, keyed and valued by that type, and maps of group values.
    private static final FileSchema EVERY_TYPE = FileSchema.builder("schema")
            .map("i32", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.INT32),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .map("i64", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.INT64),
                    v -> v.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))
            .map("f32", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.FLOAT),
                    v -> v.primitive(PhysicalType.FLOAT, RepetitionType.OPTIONAL))
            .map("f64", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.DOUBLE),
                    v -> v.primitive(PhysicalType.DOUBLE, RepetitionType.OPTIONAL))
            .map("bool", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.BOOLEAN),
                    v -> v.primitive(PhysicalType.BOOLEAN, RepetitionType.OPTIONAL))
            .map("text", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.primitive(LogicalType.string(), RepetitionType.OPTIONAL))
            .map("bin", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.BYTE_ARRAY),
                    v -> v.primitive(PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL))
            .map("day", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.date()),
                    v -> v.primitive(LogicalType.date(), RepetitionType.OPTIONAL))
            .map("clock", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.time(true, TimeUnit.MILLIS)),
                    v -> v.primitive(LogicalType.time(true, TimeUnit.MILLIS), RepetitionType.OPTIONAL))
            .map("moment", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.timestamp(true, TimeUnit.MICROS)),
                    v -> v.primitive(LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.OPTIONAL))
            .map("wall", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.timestamp(false, TimeUnit.NANOS)),
                    v -> v.primitive(LogicalType.timestamp(false, TimeUnit.NANOS), RepetitionType.OPTIONAL))
            .map("amount", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.decimal(18, 2)),
                    v -> v.primitive(LogicalType.decimal(18, 2), RepetitionType.OPTIONAL))
            .map("id", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.uuid()),
                    v -> v.primitive(LogicalType.uuid(), RepetitionType.OPTIONAL))
            .map("span", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.interval()),
                    v -> v.primitive(LogicalType.interval(), RepetitionType.OPTIONAL))
            .map("doc", RepetitionType.OPTIONAL, k -> k.file(),
                    v -> v.file(RepetitionType.OPTIONAL))
            .map("point", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.struct(RepetitionType.OPTIONAL, p -> p
                            .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)))
            .map("path", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.list(RepetitionType.OPTIONAL,
                            e -> e.primitive(PhysicalType.INT64, RepetitionType.REQUIRED)))
            .map("nested", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.map(RepetitionType.OPTIONAL, kk -> kk.primitive(LogicalType.string()),
                            vv -> vv.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
            .build();

    private static final UUID ID = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
    private static final PqFile DOC = PqFile.external("s3://bucket/a.bin", 4L, 16L);

    /// Every key and value type written through its typed setters reads back as written, a null
    /// value included.
    @Test
    void everyKeyAndValueTypeRoundTrips() throws IOException {
        byte[] file = write(EVERY_TYPE, MapBuilderEntryStageTest::typedRecord);

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(entries(rows.getMap("i32"))).containsExactly(List.of(1, 10), listOf(2, null));
            assertThat(entries(rows.getMap("i64"))).containsExactly(List.of(1L, 10L), listOf(2L, null));
            assertThat(entries(rows.getMap("f32"))).containsExactly(List.of(1.5f, 2.5f));
            assertThat(entries(rows.getMap("f64"))).containsExactly(List.of(1.5d, 2.5d));
            assertThat(entries(rows.getMap("bool"))).containsExactly(List.of(true, false));
            assertThat(entries(rows.getMap("text"))).containsExactly(List.of("k", "v"), listOf("n", null));
            assertThat(new String((byte[]) rows.getMap("bin").getEntries().get(0).getKey(), StandardCharsets.UTF_8))
                    .isEqualTo("k");
            assertThat(new String(rows.getMap("bin").getEntries().get(0).getBinaryValue(), StandardCharsets.UTF_8))
                    .isEqualTo("v");
            assertThat(entries(rows.getMap("day"))).containsExactly(
                    List.of(LocalDate.of(2026, 1, 1), LocalDate.of(2026, 1, 2)));
            assertThat(entries(rows.getMap("clock"))).containsExactly(
                    List.of(LocalTime.of(1, 2, 3), LocalTime.of(4, 5, 6)));
            assertThat(entries(rows.getMap("moment"))).containsExactly(
                    List.of(Instant.ofEpochSecond(1), Instant.ofEpochSecond(2)));
            assertThat(entries(rows.getMap("wall"))).containsExactly(
                    List.of(LocalDateTime.of(2026, 1, 1, 0, 0), LocalDateTime.of(2026, 1, 2, 0, 0)));
            assertThat(entries(rows.getMap("amount"))).containsExactly(
                    List.of(new BigDecimal("1.25"), new BigDecimal("2.50")));
            assertThat(entries(rows.getMap("id"))).containsExactly(List.of(ID, ID));
            assertThat(entries(rows.getMap("span"))).containsExactly(
                    List.of(PqInterval.of(1, 2, 3), PqInterval.of(4, 5, 6)));
            PqMap.Entry doc = rows.getMap("doc").getEntries().get(0);
            assertThat(doc.getKey()).isEqualTo(DOC);
            assertThat(doc.getFileValue()).isEqualTo(DOC);
            assertThat(rows.getMap("doc").getEntries().get(1).isValueNull()).isTrue();

            PqMap.Entry point = rows.getMap("point").getEntries().get(0);
            assertThat(point.getStructValue().getInt("x")).isEqualTo(7);
            PqList path = rows.getMap("path").getEntries().get(0).getListValue();
            assertThat(path.values()).containsExactly(1L, 2L);
            PqMap nested = rows.getMap("nested").getEntries().get(0).getMapValue();
            assertThat(entries(nested)).containsExactly(List.of("a", 1), listOf("b", null));
        }
    }

    /// `addKey` and `setValue` take what `PqMap.Entry` returns for every type, so copying each
    /// entry through them reproduces the file written through the typed setters.
    @Test
    void copyingEveryEntryThroughTheGenericFormsWritesTheSameFile() throws IOException {
        byte[] original = write(EVERY_TYPE, MapBuilderEntryStageTest::typedRecord);

        byte[] copy;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(original)));
                RowReader in = reader.rowReader()) {
            in.next();
            copy = write(EVERY_TYPE, out -> {
                for (int i = 0; i < in.getFieldCount(); i++) {
                    PqMap source = in.getMap(i);
                    out.setMap(i, m -> {
                        for (PqMap.Entry entry : source.getEntries()) {
                            m.addKey(entry.getKey()).setValue(entry.getValue());
                        }
                    });
                }
            });
        }

        assertThat(copy).isEqualTo(original);
    }

    /// Copying a whole map through `setValue` writes the same file as the typed setters do.
    @Test
    void copyingWholeMapsThroughSetValueWritesTheSameFile() throws IOException {
        byte[] original = write(EVERY_TYPE, MapBuilderEntryStageTest::typedRecord);

        byte[] copy;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(original)));
                RowReader in = reader.rowReader()) {
            in.next();
            copy = write(EVERY_TYPE, out -> {
                for (int i = 0; i < in.getFieldCount(); i++) {
                    out.setValue(i, in.getValue(i));
                }
            });
        }

        assertThat(copy).isEqualTo(original);
    }

    @Test
    void genericFormsRejectAValueOfAnotherType() throws IOException {
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> m.addKey("one")),
                IllegalArgumentException.class,
                "Field i32.key_value.key is INT32 and takes a Integer; it was given a String");
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> m.addKey(1).setValue(1L)),
                IllegalArgumentException.class,
                "Field i32.key_value.value is INT32 and takes a Integer; it was given a Long");
    }

    @Test
    void aSetterThatDoesNotFitTheKeyOrValueTypeFailsTheWriter() throws IOException {
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> m.addStringKey("one")),
                IllegalArgumentException.class,
                "Field i32.key_value.key is INT32; addStringKey requires a BYTE_ARRAY column annotated STRING, ENUM or JSON; "
                        + "an unannotated column takes setBinary");
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> m.addStructKey(k -> { })),
                IllegalArgumentException.class,
                "Field i32.key_value.key is a INT32 leaf field; addStructKey applies to a struct group");
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("point", m -> m.addStringKey("k").setIntValue(1)),
                IllegalArgumentException.class,
                "Field point.key_value.value is a struct group; setIntValue applies to a leaf field");
    }

    // ==================== Schema shapes ====================

    /// A key-only map completes an entry with its key, and refuses a value.
    @Test
    void aKeyOnlyMapTakesKeysAlone() throws IOException {
        FileSchema schema = FileSchema.fromSchemaElements(List.of(
                SchemaElements.root("schema", 1),
                SchemaElements.group("props", RepetitionType.OPTIONAL, 1, LogicalType.map()),
                SchemaElements.group("key_value", RepetitionType.REPEATED, 1),
                SchemaElements.primitive("key", PhysicalType.INT32, RepetitionType.REQUIRED)));

        byte[] file = write(schema, row -> row.setMap("props", m -> {
            m.addIntKey(1);
            m.addKey(2);
        }));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getMap("props").getEntries()).extracting(PqMap.Entry::getKey).containsExactly(1, 2);
        }

        assertFailsWriter(schema, row -> row.setMap("props", m -> m.addIntKey(1).setIntValue(10)),
                IllegalArgumentException.class,
                "Map props declares no value; setIntValue does not apply, an entry is complete with its key");
    }

    /// The key and value are resolved by position, so field names other than `key` and `value`
    /// make no difference to the caller.
    @Test
    void keyAndValueAreResolvedByPositionWhateverTheirNames() throws IOException {
        FileSchema schema = FileSchema.fromSchemaElements(List.of(
                SchemaElements.root("schema", 1),
                SchemaElements.group("props", RepetitionType.OPTIONAL, 1, LogicalType.map()),
                SchemaElements.group("entries", RepetitionType.REPEATED, 2),
                SchemaElements.primitive("k", PhysicalType.INT32, RepetitionType.REQUIRED),
                SchemaElements.primitive("v", PhysicalType.INT64, RepetitionType.OPTIONAL)));

        byte[] file = write(schema, row -> row.setMap("props", m -> m
                .addIntKey(1).setLongValue(10L)
                .addIntKey(2).setNullValue()));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(entries(rows.getMap("props"))).containsExactly(List.of(1, 10L), listOf(2, null));
        }
    }

    // ==================== Out-of-order calls ====================

    @Test
    void aKeyWhileTheValueOfThePreviousIsPendingFailsTheWriter() throws IOException {
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> {
            m.addIntKey(1);
            m.addIntKey(2);
        }), IllegalStateException.class, "The previous key of map i32 has no value; every addXKey call takes "
                + "exactly one value call, setNullValue for a null");
    }

    @Test
    void aKeyWithoutAValueAtTheEndOfTheFillerFailsTheWriter() throws IOException {
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> m.addIntKey(1)),
                IllegalStateException.class, "The last key of map i32 has no value; every addXKey call takes "
                        + "exactly one value call, setNullValue for a null");
    }

    @Test
    void aSecondValueForOneKeyFailsTheWriter() throws IOException {
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> {
            MapBuilder.ValueStage stage = m.addIntKey(1);
            stage.setIntValue(10);
            stage.setNullValue();
        }), IllegalStateException.class,
                "No key of map i32 awaits a value; setNullValue must follow exactly one addXKey call");
    }

    /// The stage is the map builder itself, so a value call made on a stage from an entry that
    /// is complete, ahead of any key, has no key to complete.
    @Test
    void aValueWithoutAKeyFailsTheWriter() throws IOException {
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("i32", m -> ((MapBuilder.ValueStage) m).setIntValue(1)),
                IllegalStateException.class,
                "No key of map i32 awaits a value; setIntValue must follow exactly one addXKey call");
    }

    @Test
    void reenteringTheMapFromAKeyFillerFailsTheWriter() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .map("by_point", RepetitionType.OPTIONAL,
                        k -> k.struct(p -> p.primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .build();

        assertFailsWriter(schema, row -> row.setMap("by_point", m -> m
                .addStructKey(k -> m.addStructKey(inner -> { }))
                .setNullValue()), IllegalStateException.class,
                "Map by_point cannot take an entry from within the filler of one of its keys or values");
    }

    @Test
    void reenteringTheMapFromAValueFillerFailsTheWriter() throws IOException {
        assertFailsWriter(EVERY_TYPE, row -> row.setMap("point", m -> m
                .addStringKey("k").setStructValue(v -> m.addStringKey("other").setNullValue())),
                IllegalStateException.class,
                "Map point cannot take an entry from within the filler of one of its keys or values");
    }

    // ==================== Rejection and rollback ====================

    /// A value the column rejects is a rejection of the record, which `tryWriteRow` returns.
    /// Rolling it back between key and value leaves no entry pending, so the next record starts
    /// its map afresh.
    @Test
    void aRejectedValueAfterItsKeyRollsBackTheEntry() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .map("props", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.INT32),
                        v -> v.primitive(LogicalType.intType(8, true), RepetitionType.REQUIRED))
                .build();

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setMap("props", m -> m
                    .addIntKey(1).setIntValue(1)
                    .addIntKey(2).setIntValue(300))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> assertThat(rejected.message())
                            .isEqualTo("Field props.key_value.value: 300 is out of range for a INT_8 column"));
            assertThat(rows.tryWriteRow(row -> row.setMap("props", m -> m.addIntKey(3).setNullValue())))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> assertThat(rejected.message())
                            .isEqualTo("Field props.key_value.value is REQUIRED; it must be set to a non-null "
                                    + "value in every record"));
            rows.writeRow(row -> row.setMap("props", m -> m.addIntKey(4).setIntValue(40)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(entries(rows.getMap("props"))).containsExactly(List.of(4, (byte) 40));
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @Test
    void aNullKeyIsARejectionOfTheRecord() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, EVERY_TYPE)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setMap("text", m -> m.addStringKey(null))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> assertThat(rejected.message())
                            .isEqualTo("Field text.key_value.key is REQUIRED; it must be set to a non-null "
                                    + "value in every record"));
            assertThat(rows.tryWriteRow(row -> row.setMap("doc", m -> m.addFileKey(null))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> assertThat(rejected.message())
                            .isEqualTo("Field doc.key_value.key is REQUIRED; it must be set to a non-null "
                                    + "value in every record"));
        }
    }

    /// A map builder retained from one record and used in the next, outside the map's scope,
    /// throws rather than appending to the later record's map.
    @Test
    void aBuilderRetainedAcrossRecordsThrows() throws IOException {
        AtomicReference<MapBuilder> retained = new AtomicReference<>();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), EVERY_TYPE)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setMap("i32", m -> {
                retained.set(m);
                m.addIntKey(1).setIntValue(10);
            }));
            assertThatThrownBy(() -> rows.writeRow(row -> retained.get().addIntKey(2)))
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage("This builder's scope has ended; a builder is only valid inside the lambda it "
                            + "was passed to");
        }
    }

    // ==================== Helpers ====================

    private static void typedRecord(StructBuilder row) {
        row.setMap("i32", m -> m.addIntKey(1).setIntValue(10).addIntKey(2).setNullValue())
                .setMap("i64", m -> m.addLongKey(1L).setLongValue(10L).addLongKey(2L).setNullValue())
                .setMap("f32", m -> m.addFloatKey(1.5f).setFloatValue(2.5f))
                .setMap("f64", m -> m.addDoubleKey(1.5d).setDoubleValue(2.5d))
                .setMap("bool", m -> m.addBooleanKey(true).setBooleanValue(false))
                .setMap("text", m -> m.addStringKey("k").setStringValue("v").addStringKey("n").setStringValue(null))
                .setMap("bin", m -> m.addBinaryKey(bytes("k")).setBinaryValue(bytes("v")))
                .setMap("day", m -> m.addDateKey(LocalDate.of(2026, 1, 1)).setDateValue(LocalDate.of(2026, 1, 2)))
                .setMap("clock", m -> m.addTimeKey(LocalTime.of(1, 2, 3)).setTimeValue(LocalTime.of(4, 5, 6)))
                .setMap("moment", m -> m.addTimestampKey(Instant.ofEpochSecond(1))
                        .setTimestampValue(Instant.ofEpochSecond(2)))
                .setMap("wall", m -> m.addLocalTimestampKey(LocalDateTime.of(2026, 1, 1, 0, 0))
                        .setLocalTimestampValue(LocalDateTime.of(2026, 1, 2, 0, 0)))
                .setMap("amount", m -> m.addDecimalKey(new BigDecimal("1.25"))
                        .setDecimalValue(new BigDecimal("2.5")))
                .setMap("id", m -> m.addUuidKey(ID).setUuidValue(ID))
                .setMap("span", m -> m.addIntervalKey(PqInterval.of(1, 2, 3))
                        .setIntervalValue(PqInterval.of(4, 5, 6)))
                .setMap("doc", m -> m.addFileKey(DOC).setFileValue(DOC)
                        .addFileKey(PqFile.inline(new byte[] { 1 })).setFileValue(null))
                .setMap("point", m -> m.addStringKey("p").setStructValue(p -> p.setInt("x", 7)))
                .setMap("path", m -> m.addStringKey("p").setListValue(l -> l.addLongs(1L, 2L)))
                .setMap("nested", m -> m.addStringKey("p").setMapValue(inner -> inner
                        .addStringKey("a").setIntValue(1)
                        .addStringKey("b").setNullValue()));
    }

    private static byte[] write(FileSchema schema, Consumer<StructBuilder> record) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(record);
        }
        byte[] bytes = new byte[out.buffer().remaining()];
        out.buffer().get(bytes);
        return bytes;
    }

    /// Asserts that `record` fails the writer with `type` and `message`, so the next record is
    /// refused.
    private static void assertFailsWriter(FileSchema schema, Consumer<StructBuilder> record,
                                          Class<? extends RuntimeException> type, String message)
            throws IOException {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            RowWriter rows = writer.rowWriter();
            assertThatThrownBy(() -> rows.tryWriteRow(record))
                    .isExactlyInstanceOf(type)
                    .hasMessage(message);
            assertThatThrownBy(() -> rows.writeRow(row -> { }))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(FAILED);
        }
    }

    private static List<List<Object>> entries(PqMap map) {
        List<List<Object>> entries = new ArrayList<>();
        for (PqMap.Entry entry : map.getEntries()) {
            entries.add(listOf(entry.getKey(), entry.getValue()));
        }
        return entries;
    }

    private static List<Object> listOf(Object key, Object value) {
        List<Object> pair = new ArrayList<>(2);
        pair.add(key);
        pair.add(value);
        return pair;
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
