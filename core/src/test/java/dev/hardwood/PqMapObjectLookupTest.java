/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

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
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.MapBuilder;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

/// `PqMap`'s lookups by `Object` key, and `getEntry`, for every key type the writer supports,
/// on maps the row writer writes.
class PqMapObjectLookupTest {

    /// A map keyed by `key` holding `first` → 1 and `second` → 2, in which `absent` is no key.
    record KeyCase(String name, Consumer<FileSchema.KeyBuilder> key, Object first, Object second, Object absent) {

        @Override
        public String toString() {
            return name;
        }
    }

    static Stream<KeyCase> keyCases() {
        return Stream.of(
                new KeyCase("BOOLEAN", k -> k.primitive(PhysicalType.BOOLEAN), false, true, null),
                new KeyCase("INT32", k -> k.primitive(PhysicalType.INT32), 1, 2, 3),
                new KeyCase("INT64", k -> k.primitive(PhysicalType.INT64), 1L, 2L, 3L),
                new KeyCase("FLOAT", k -> k.primitive(PhysicalType.FLOAT), 1.5f, 2.5f, 3.5f),
                new KeyCase("DOUBLE", k -> k.primitive(PhysicalType.DOUBLE), 1.5d, 2.5d, 3.5d),
                new KeyCase("INT(8)", k -> k.primitive(LogicalType.intType(8, true)), (byte) 1, (byte) 2, (byte) 3),
                new KeyCase("INT(16)", k -> k.primitive(LogicalType.intType(16, true)), (short) 1, (short) 2,
                        (short) 3),
                new KeyCase("INT(64)", k -> k.primitive(LogicalType.intType(64, true)), 1L, 2L, 3L),
                new KeyCase("STRING", k -> k.primitive(LogicalType.string()), "a", "b", "c"),
                new KeyCase("ENUM", k -> k.primitive(LogicalType.enumType()), "RED", "GREEN", "BLUE"),
                new KeyCase("JSON", k -> k.primitive(LogicalType.json()), "{\"a\":1}", "{\"b\":2}", "{\"c\":3}"),
                new KeyCase("BYTE_ARRAY", k -> k.primitive(PhysicalType.BYTE_ARRAY), bytes("a"), bytes("bb"),
                        bytes("a\0")),
                new KeyCase("FIXED_LEN_BYTE_ARRAY", k -> k.primitive(PhysicalType.FIXED_LEN_BYTE_ARRAY,
                        c -> c.typeLength(2)), bytes("ab"), bytes("cd"), bytes("ef")),
                new KeyCase("DATE", k -> k.primitive(LogicalType.date()), LocalDate.of(2026, 1, 1),
                        LocalDate.of(2026, 1, 2), LocalDate.of(2026, 1, 3)),
                new KeyCase("TIME", k -> k.primitive(LogicalType.time(true, TimeUnit.MICROS)), LocalTime.of(1, 0),
                        LocalTime.of(2, 0), LocalTime.of(3, 0)),
                new KeyCase("TIME on INT32", k -> k.primitive(LogicalType.time(true, TimeUnit.MILLIS)),
                        LocalTime.of(1, 0, 0, 5_000_000), LocalTime.of(2, 0), LocalTime.of(3, 0)),
                new KeyCase("TIME(NANOS)", k -> k.primitive(LogicalType.time(true, TimeUnit.NANOS)),
                        LocalTime.of(1, 0, 0, 1), LocalTime.of(2, 0), LocalTime.of(3, 0)),
                new KeyCase("TIMESTAMP(NANOS)", k -> k.primitive(LogicalType.timestamp(true, TimeUnit.NANOS)),
                        Instant.parse("1969-12-31T23:59:59.999999999Z"), Instant.parse("2026-01-02T00:00:00Z"),
                        Instant.parse("2026-01-03T00:00:00Z")),
                new KeyCase("TIMESTAMP", k -> k.primitive(LogicalType.timestamp(true, TimeUnit.MICROS)),
                        Instant.parse("2026-01-01T00:00:00Z"), Instant.parse("2026-01-02T00:00:00Z"),
                        Instant.parse("2026-01-03T00:00:00Z")),
                new KeyCase("local TIMESTAMP", k -> k.primitive(LogicalType.timestamp(false, TimeUnit.MILLIS)),
                        LocalDateTime.of(2026, 1, 1, 0, 0), LocalDateTime.of(2026, 1, 2, 0, 0),
                        LocalDateTime.of(2026, 1, 3, 0, 0)),
                new KeyCase("DECIMAL on INT32", k -> k.primitive(LogicalType.decimal(9, 2)), new BigDecimal("1.25"),
                        new BigDecimal("2.50"), new BigDecimal("3.75")),
                new KeyCase("DECIMAL on FIXED_LEN_BYTE_ARRAY", k -> k.primitive(LogicalType.decimal(30, 2)),
                        new BigDecimal("1.25"), new BigDecimal("2.50"), new BigDecimal("3.75")),
                new KeyCase("UUID", k -> k.primitive(LogicalType.uuid()), new UUID(1, 2), new UUID(3, 4),
                        new UUID(5, 6)),
                new KeyCase("INTERVAL", k -> k.primitive(LogicalType.interval()), new PqInterval(1, 2, 3),
                        new PqInterval(4, 5, 6), new PqInterval(7, 8, 9)),
                new KeyCase("FLOAT16", k -> k.primitive(LogicalType.float16()), 1.5f, 2.5f, 3.5f));
    }

    @ParameterizedTest
    @MethodSource("keyCases")
    void looksUpEveryPrimitiveKeyType(KeyCase keyCase) throws IOException {
        PqMap map = readMap(keyCase.key(), m -> m
                .addKey(keyCase.first()).setIntValue(1)
                .addKey(keyCase.second()).setIntValue(2));

        assertThat(map.containsKey(keyCase.first())).isTrue();
        assertThat(map.getValue(keyCase.second())).isEqualTo(2);
        assertThat(map.getRawValue(keyCase.first())).isEqualTo(1);
        assertThat(map.getEntry(keyCase.second()).getIntValue()).isEqualTo(2);
        if (keyCase.absent() != null) {
            assertThat(map.containsKey(keyCase.absent())).isFalse();
            assertThat(map.getValue(keyCase.absent())).isNull();
            assertThat(map.getEntry(keyCase.absent())).isNull();
        }
    }

    @Test
    void aBoxedIntegerOrLongLooksUpAsThePrimitiveOverloadDoes() throws IOException {
        // A DATE key is an INT32, which the int overload reads as its days since the epoch
        PqMap dates = readMap(k -> k.primitive(LogicalType.date()), m -> m
                .addDateKey(LocalDate.ofEpochDay(10)).setIntValue(1));
        assertThat(dates.containsKey(Integer.valueOf(10))).isEqualTo(dates.containsKey(10)).isTrue();
        assertThat(dates.getValue(Integer.valueOf(10))).isEqualTo(dates.getValue(10)).isEqualTo(1);
        assertThat(dates.getEntry(Integer.valueOf(11))).isNull();

        PqMap longs = readMap(k -> k.primitive(PhysicalType.INT64), m -> m.addLongKey(7L).setIntValue(1));
        assertThat(longs.getRawValue(Long.valueOf(7))).isEqualTo(longs.getRawValue(7L)).isEqualTo(1);

        String mismatch = "[<memory>] The key of map 'm' is INT64, which cannot be read as an int; read it with getLongKey";
        assertThatIllegalArgumentException().isThrownBy(() -> longs.containsKey(7)).withMessage(mismatch);
        assertThatIllegalArgumentException().isThrownBy(() -> longs.containsKey(Integer.valueOf(7)))
                .withMessage(mismatch);
    }

    @Test
    void aBoxedShortByteOrCharacterLooksUpAsTheIntOverloadDoes() throws IOException {
        PqMap ints = readMap(k -> k.primitive(PhysicalType.INT32), m -> m
                .addIntKey(5).setIntValue(1)
                .addIntKey('A').setIntValue(2));
        assertThat(ints.getValue(Short.valueOf((short) 5))).isEqualTo(1);
        assertThat(ints.getValue(Byte.valueOf((byte) 5))).isEqualTo(1);
        assertThat(ints.getValue(Character.valueOf('A'))).isEqualTo(2);
        assertThat(ints.containsKey(Short.valueOf((short) 6))).isFalse();
    }

    @Test
    void floatingPointKeysMatchAsEqualsDoes() throws IOException {
        PqMap doubles = readMap(k -> k.primitive(PhysicalType.DOUBLE), m -> m
                .addKey(Double.NaN).setIntValue(1)
                .addKey(0.0d).setIntValue(2));
        assertThat(doubles.getValue(Double.NaN)).isEqualTo(1);
        assertThat(doubles.getValue(0.0d)).isEqualTo(2);
        assertThat(doubles.containsKey(-0.0d)).isFalse();

        PqMap floats = readMap(k -> k.primitive(PhysicalType.FLOAT), m -> m
                .addKey(Float.NaN).setIntValue(1)
                .addKey(-0.0f).setIntValue(2));
        assertThat(floats.getValue(Float.NaN)).isEqualTo(1);
        assertThat(floats.getValue(-0.0f)).isEqualTo(2);
        assertThat(floats.containsKey(0.0f)).isFalse();
    }

    @Test
    void aKeyTheColumnCannotHoldIsAbsent() throws IOException {
        PqMap timestamps = readMap(k -> k.primitive(LogicalType.timestamp(true, TimeUnit.MICROS)), m -> m
                .addKey(Instant.parse("2026-01-01T00:00:00.000001Z")).setIntValue(1));
        assertThat(timestamps.containsKey(Instant.parse("2026-01-01T00:00:00.000001001Z"))).isFalse();
        assertThat(timestamps.containsKey(Instant.MAX)).isFalse();

        PqMap times = readMap(k -> k.primitive(LogicalType.time(true, TimeUnit.MILLIS)), m -> m
                .addKey(LocalTime.of(1, 0)).setIntValue(1));
        assertThat(times.getEntry(LocalTime.of(1, 0, 0, 1))).isNull();

        PqMap dates = readMap(k -> k.primitive(LogicalType.date()), m -> m
                .addKey(LocalDate.of(2026, 1, 1)).setIntValue(1));
        assertThat(dates.getValue(LocalDate.MAX)).isNull();
    }

    @Test
    void aKeyTheColumnCannotHoldIsAbsentOnTheDecodingScanToo() throws IOException {
        Instant at = Instant.parse("2026-01-01T00:00:00.000001Z");
        PqMap fixedTimestamps = readMap(k -> k.primitive(LogicalType.timestamp(true, TimeUnit.MICROS),
                c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY)), m -> m.addKey(at).setIntValue(1));
        assertThat(fixedTimestamps.getValue(at)).isEqualTo(1);
        assertThat(fixedTimestamps.containsKey(at.plusNanos(1))).isFalse();

        PqMap decimals = readMap(k -> k.primitive(LogicalType.decimal(30, 2)), m -> m
                .addDecimalKey(new BigDecimal("1.25")).setIntValue(1));
        assertThat(decimals.containsKey(new BigDecimal("1.251"))).isFalse();

        PqMap fixed = readMap(k -> k.primitive(PhysicalType.FIXED_LEN_BYTE_ARRAY, c -> c.typeLength(2)), m -> m
                .addKey(bytes("ab")).setIntValue(1));
        assertThat(fixed.containsKey(bytes("a"))).isFalse();
        assertThat(fixed.containsKey(bytes("abc"))).isFalse();

        PqMap halves = readMap(k -> k.primitive(LogicalType.float16()), m -> m
                .addKey(Float.NaN).setIntValue(1)
                .addKey(-0.0f).setIntValue(2)
                .addKey(0.5f).setIntValue(3));
        assertThat(halves.getValue(Float.NaN)).isEqualTo(1);
        assertThat(halves.getValue(-0.0f)).isEqualTo(2);
        assertThat(halves.containsKey(0.0f)).isFalse();
        assertThat(halves.getValue(0.5f)).isEqualTo(3);
        // 0.1 has no half: the nearest half is another value
        assertThat(halves.containsKey(0.1f)).isFalse();
        assertThat(halves.containsKey(new byte[1])).isFalse();
    }

    @Test
    void aStringWithoutAUtf8EncodingIsAbsent() throws IOException {
        PqMap map = readMap(k -> k.primitive(LogicalType.string()), m -> m.addKey("?").setIntValue(1));
        assertThat(map.getValue("?")).isEqualTo(1);
        assertThat(map.containsKey("\uD800")).isFalse();
        assertThat(map.getEntry("\uDC00")).isNull();
    }

    @Test
    void anInt96KeyLooksUpByItsInstantAndByItsStoredBytes() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(
                InputFile.of(Paths.get("src/test/resources/int96_map_key_test.parquet")));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap map = rows.getMap("by_at");
            assertThat(map.getValue(Instant.parse("2026-03-05T09:30:00.123456Z"))).isEqualTo(1);
            assertThat(map.containsKey(Instant.parse("2026-03-05T09:30:00.123457Z"))).isFalse();

            byte[] stored = (byte[]) map.getEntries().get(1).getRawKey();
            assertThat(map.getValue(stored)).isEqualTo(2);
            assertThat(map.containsKey(new byte[12])).isFalse();
            assertThat(map.containsKey(Arrays.copyOf(stored, 11))).isFalse();
            // getBinaryKey reads the stored bytes, as getBinary and the byte[] lookup do
            assertThat(map.getEntries().get(1).getBinaryKey()).isEqualTo(stored);
        }
    }

    @Test
    void theEndsOfANanosTimestampKeyAreHeld() throws IOException {
        Instant first = Instant.ofEpochSecond(0, Long.MIN_VALUE);
        Instant last = Instant.ofEpochSecond(0, Long.MAX_VALUE);
        PqMap map = readMap(k -> k.primitive(LogicalType.timestamp(true, TimeUnit.NANOS)), m -> m
                .addKey(first).setIntValue(1)
                .addKey(last).setIntValue(2));
        assertThat(map.getValue(first)).isEqualTo(1);
        assertThat(map.getValue(last)).isEqualTo(2);
        assertThat(map.containsKey(first.minusNanos(1))).isFalse();
        assertThat(map.containsKey(last.plusNanos(1))).isFalse();

        PqMap local = readMap(k -> k.primitive(LogicalType.timestamp(false, TimeUnit.NANOS)), m -> m
                .addKey(LocalDateTime.ofInstant(first, ZoneOffset.UTC)).setIntValue(1));
        assertThat(local.getValue(LocalDateTime.ofInstant(first, ZoneOffset.UTC))).isEqualTo(1);
        assertThat(local.containsKey(LocalDateTime.ofInstant(first.minusNanos(1), ZoneOffset.UTC))).isFalse();
    }

    @Test
    void aDecimalMatchesByNumericValue() throws IOException {
        PqMap map = readMap(k -> k.primitive(LogicalType.decimal(9, 2)), m -> m
                .addDecimalKey(new BigDecimal("1.50")).setIntValue(1));
        assertThat(map.getValue(new BigDecimal("1.5"))).isEqualTo(1);
        assertThat(map.getValue(new BigDecimal("1.500"))).isEqualTo(1);
        assertThat(map.containsKey(new BigDecimal("1.51"))).isFalse();
    }

    @Test
    void theLastOfDuplicateKeysWins() throws IOException {
        LocalDate day = LocalDate.of(2026, 12, 16);
        PqMap map = readMap(k -> k.primitive(LogicalType.date()), m -> m
                .addDateKey(day).setIntValue(1)
                .addDateKey(day).setIntValue(2));
        assertThat(map.getValue(day)).isEqualTo(2);
        assertThat(map.getEntry(day).getIntValue()).isEqualTo(2);
    }

    @Test
    void getEntryTellsAnAbsentKeyFromANullValue() throws IOException {
        PqMap map = readMap(k -> k.primitive(LogicalType.string()), m -> m
                .addStringKey("present").setNullValue());
        assertThat(map.getValue("present")).isNull();
        assertThat(map.getValue("absent")).isNull();
        assertThat(map.getEntry("present").isValueNull()).isTrue();
        assertThat(map.getEntry("absent")).isNull();
    }

    @Test
    void aLookupOfAnotherTypeFails() throws IOException {
        PqMap dates = readMap(k -> k.primitive(LogicalType.date()), m -> m
                .addDateKey(LocalDate.of(2026, 1, 1)).setIntValue(1));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> dates.containsKey(Instant.parse("2026-01-01T00:00:00Z")))
                .withMessage("[<memory>] The key of map 'm' is INT32 annotated DATE, which a lookup takes as LocalDate;"
                        + " it was given a value of type Instant");

        PqMap ints = readMap(k -> k.primitive(PhysicalType.INT32), m -> m.addIntKey(1).setIntValue(1));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> ints.getValue(1.0d))
                .withMessage("[<memory>] The key of map 'm' is INT32, which a lookup takes as Integer;"
                        + " it was given a value of type Double");
    }

    @Test
    void aNullLookupFails() throws IOException {
        PqMap map = readMap(k -> k.primitive(LogicalType.string()), m -> m.addStringKey("a").setIntValue(1));
        assertThatNullPointerException().isThrownBy(() -> map.containsKey(null))
                .withMessage("key must not be null");
        assertThatNullPointerException().isThrownBy(() -> map.getEntry(null))
                .withMessage("key must not be null");
    }

    // ==================== Group keys ====================

    private static final FileSchema GROUP_KEYS = FileSchema.builder("schema")
            .map("by_point", RepetitionType.OPTIONAL,
                    k -> k.struct(p -> p
                            .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)
                            .primitive("y", LogicalType.string(), RepetitionType.OPTIONAL)),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .map("by_path", RepetitionType.OPTIONAL,
                    k -> k.list(e -> e.primitive(PhysicalType.INT64, RepetitionType.REQUIRED)),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .map("by_vector", RepetitionType.OPTIONAL,
                    k -> k.finiteVector(2, e -> e.primitive(PhysicalType.FLOAT)),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .map("by_tags", RepetitionType.OPTIONAL,
                    k -> k.map(kk -> kk.primitive(LogicalType.string()),
                            kv -> kv.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .map("by_file", RepetitionType.OPTIONAL,
                    k -> k.file(),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .struct("swapped", RepetitionType.OPTIONAL, s -> s
                    .primitive("y", LogicalType.string(), RepetitionType.OPTIONAL)
                    .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED))
            .list("ints", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
            .build();

    @Test
    void looksUpGroupKeysReadFromAnotherRow() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, GROUP_KEYS)) {
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> m
                            .addStructKey(p -> p.setInt("x", 1).setString("y", "a")).setIntValue(1)
                            .addStructKey(p -> p.setInt("x", 2)).setIntValue(2))
                    .setMap("by_path", m -> m
                            .addListKey(l -> l.addLong(1L).addLong(2L)).setIntValue(1)
                            .addListKey(l -> { }).setIntValue(2))
                    .setMap("by_vector", m -> m
                            .addListKey(l -> l.addFloats(1f, 2f)).setIntValue(1)
                            .addListKey(l -> l.addFloats(3f, 0.5f)).setIntValue(2))
                    .setMap("by_tags", m -> m
                            .addMapKey(tags -> tags
                                    .addStringKey("a").setIntValue(1)
                                    .addStringKey("b").setNullValue()).setIntValue(1)
                            .addMapKey(tags -> { }).setIntValue(2))
                    .setMap("by_file", m -> m
                            .addFileKey(PqFile.external("s3://bucket/a.bin", 4L, 16L)).setIntValue(1)
                            .addFileKey(PqFile.inline(new byte[] { 1, 2 })).setIntValue(2)));
            // The same keys, then keys that differ from them in one field, element or entry
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> m
                            .addStructKey(p -> p.setInt("x", 1).setString("y", "a")).setIntValue(0)
                            .addStructKey(p -> p.setInt("x", 2)).setIntValue(0)
                            .addStructKey(p -> p.setInt("x", 1).setString("y", "b")).setIntValue(0)
                            .addStructKey(p -> p.setInt("x", 2).setString("y", "a")).setIntValue(0))
                    .setMap("by_path", m -> m
                            .addListKey(l -> l.addLong(1L).addLong(2L)).setIntValue(0)
                            .addListKey(l -> { }).setIntValue(0)
                            .addListKey(l -> l.addLong(1L)).setIntValue(0)
                            .addListKey(l -> l.addLong(2L).addLong(1L)).setIntValue(0))
                    .setMap("by_vector", m -> m
                            .addListKey(l -> l.addFloats(1f, 2f)).setIntValue(0)
                            .addListKey(l -> l.addFloats(3f, 0.5f)).setIntValue(0)
                            .addListKey(l -> l.addFloats(1f, 3f)).setIntValue(0)
                            .addListKey(l -> l.addFloats(-0f, 0f)).setIntValue(0))
                    .setMap("by_tags", m -> m
                            .addMapKey(tags -> tags
                                    .addStringKey("a").setIntValue(1)
                                    .addStringKey("b").setNullValue()).setIntValue(0)
                            .addMapKey(tags -> { }).setIntValue(0)
                            .addMapKey(tags -> tags
                                    .addStringKey("a").setIntValue(1)
                                    .addStringKey("b").setIntValue(2)).setIntValue(0)
                            .addMapKey(tags -> tags
                                    .addStringKey("b").setNullValue()
                                    .addStringKey("a").setIntValue(1)).setIntValue(0))
                    .setMap("by_file", m -> m
                            .addFileKey(PqFile.external("s3://bucket/a.bin", 4L, 16L)).setIntValue(0)
                            .addFileKey(PqFile.inline(new byte[] { 1, 2 })).setIntValue(0)
                            .addFileKey(PqFile.external("s3://bucket/a.bin", 4L, 17L)).setIntValue(0)
                            .addFileKey(PqFile.inline(new byte[] { 1, 3 })).setIntValue(0)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap[] looked = new PqMap[5];
            String[] names = { "by_point", "by_path", "by_vector", "by_tags", "by_file" };
            for (int c = 0; c < names.length; c++) {
                looked[c] = rows.getMap(names[c]);
            }
            rows.next();
            for (int c = 0; c < names.length; c++) {
                PqMap probes = rows.getMap(names[c]);
                assertThat(looked[c].getValue(probes.getEntries().get(0).getKey())).as(names[c]).isEqualTo(1);
                assertThat(looked[c].getValue(probes.getEntries().get(1).getKey())).as(names[c]).isEqualTo(2);
                assertThat(looked[c].containsKey(probes.getEntries().get(2).getKey())).as(names[c]).isFalse();
                assertThat(looked[c].getEntry(probes.getEntries().get(3).getKey())).as(names[c]).isNull();
            }
            // A FILE key takes a reference of any implementation
            assertThat(looked[4].getValue(PqFile.inline(new byte[] { 1, 2 }))).isEqualTo(2);
        }
    }

    @Test
    void aGroupOfAnotherShapeFails() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, GROUP_KEYS)) {
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> m.addStructKey(p -> p.setInt("x", 1)).setIntValue(1))
                    .setMap("by_path", m -> m.addListKey(l -> l.addLong(1L)).setIntValue(1))
                    .setStruct("swapped", s -> s.setString("y", "a").setInt("x", 1))
                    .setList("ints", l -> l.addInt(1)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqMap byPoint = rows.getMap("by_point");
            PqMap byPath = rows.getMap("by_path");
            PqStruct swapped = rows.getStruct("swapped");
            PqList ints = rows.getList("ints");

            assertThatIllegalArgumentException()
                    .isThrownBy(() -> byPoint.containsKey(swapped))
                    .withMessage("[<memory>] The key of map 'by_point' is read as a struct of fields [x, y];"
                            + " a lookup was given a PqStruct of fields [y, x]");
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> byPoint.containsKey(ints))
                    .withMessage("[<memory>] The key of map 'by_point' is a struct, which a lookup takes as PqStruct;"
                            + " it was given a value of type PqList");
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> byPath.getValue(ints))
                    .withMessage("[<memory>] The key of map 'by_path' at element is INT64, which a lookup takes as Long;"
                            + " it was given a value of type Integer");
        }
    }

    @Test
    void aStructKeyTakesItsFieldsInTheProjectionsOrder() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, GROUP_KEYS)) {
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> m
                            .addStructKey(p -> p.setInt("x", 1).setString("y", "a")).setIntValue(1)
                            .addStructKey(p -> p.setInt("x", 2).setString("y", "b")).setIntValue(2)));
            writer.rowWriter().writeRow(row -> row
                    .setMap("by_point", m -> m
                            .addStructKey(p -> p.setInt("x", 2).setString("y", "a")).setIntValue(0)));
        }

        PqStruct unprojected;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            unprojected = (PqStruct) rows.getMap("by_point").getEntries().get(0).getKey();
        }

        // y before x: the key reads as {y, x}, and an argument takes that order
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.buildRowReader().projection(ColumnProjection.columns(
                     "by_point.key_value.key.y", "by_point.key_value.key.x")).build()) {
            rows.next();
            PqMap looked = rows.getMap("by_point");
            assertThat(looked.containsKey(looked.getEntries().get(1).getKey())).isTrue();
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> looked.containsKey(unprojected))
                    .withMessage("[<memory>] The key of map 'by_point' is read as a struct of fields [y, x];"
                            + " a lookup was given a PqStruct of fields [x, y]");
            rows.next();
            // {y=a, x=2} matches neither {y=a, x=1} nor {y=b, x=2}
            assertThat(looked.containsKey(rows.getMap("by_point").getEntries().get(0).getKey())).isFalse();
        }
    }

    // ==================== Helpers ====================

    /// The map column `m`, keyed by `key` with an optional `INT32` value, of a one-row file
    /// whose map `entries` fills.
    private static PqMap readMap(Consumer<FileSchema.KeyBuilder> key, Consumer<MapBuilder> entries)
            throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .map("m", RepetitionType.OPTIONAL, key,
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row.setMap("m", entries));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            return rows.getMap("m");
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
