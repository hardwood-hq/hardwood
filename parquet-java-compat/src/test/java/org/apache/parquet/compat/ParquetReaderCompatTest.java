/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package org.apache.parquet.compat;

import java.io.File;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.GroupReadSupport;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.OriginalType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.apache.parquet.filter2.predicate.FilterApi.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Tests for parquet-java API compatibility.
class ParquetReaderCompatTest {

    private static final Path PREDICATE_SINGLE = new Path("../core/src/test/resources/predicate/predicate_single.parquet");

    @Test
    void testBasicReading() throws Exception {
        Path path = new Path("../core/src/test/resources/plain_uncompressed.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            List<Group> records = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                records.add(record);
            }

            assertThat(records).hasSize(3);

            // Check first record: id=1, value=100
            Group first = records.get(0);
            assertThat(first.getLong("id", 0)).isEqualTo(1L);
            assertThat(first.getLong("value", 0)).isEqualTo(100L);

            // Check second record: id=2, value=200
            Group second = records.get(1);
            assertThat(second.getLong("id", 0)).isEqualTo(2L);
            assertThat(second.getLong("value", 0)).isEqualTo(200L);

            // Check repetition count for non-repeated fields
            assertThat(first.getFieldRepetitionCount("id")).isEqualTo(1);
            assertThat(first.getFieldRepetitionCount("value")).isEqualTo(1);
        }
    }

    @Test
    void testSchemaAccess() throws Exception {
        Path path = new Path("../core/src/test/resources/plain_uncompressed.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            Group record = reader.read();
            assertThat(record).isNotNull();

            // Access schema
            GroupType schema = record.getType();
            assertThat(schema).isInstanceOf(MessageType.class);
            assertThat(schema.getFieldCount()).isEqualTo(2);

            // Check field types
            Type idField = schema.getType("id");
            assertThat(idField.isPrimitive()).isTrue();
            assertThat(idField.asPrimitiveType().getPrimitiveTypeName())
                    .isEqualTo(PrimitiveType.PrimitiveTypeName.INT64);

            Type valueField = schema.getType(1);
            assertThat(valueField.getName()).isEqualTo("value");
        }
    }

    /// A `TIMESTAMP` over `FIXED_LEN_BYTE_ARRAY(12)` has no `OriginalType`, whose timestamp members
    /// annotate an `INT64` only, and reads as its twelve stored bytes.
    @Test
    void testFixedTwelveByteTimestampReadsAsItsBytes() throws Exception {
        Path path = new Path("../core/src/test/resources/flba12_timestamp_test.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            reader.read();
            Group record = reader.read();

            Type utcNs = record.getType().getType("utc_ns");
            assertThat(utcNs.asPrimitiveType().getPrimitiveTypeName())
                    .isEqualTo(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY);
            assertThat(utcNs.asPrimitiveType().getOriginalType()).isNull();
            byte[] minusOne = new byte[12];
            Arrays.fill(minusOne, (byte) 0xFF);
            assertThat(record.getBinary("utc_ns", 0).getBytes()).isEqualTo(minusOne);
        }
    }

    /// A `FIXED_LEN_BYTE_ARRAY` column reports the width it declares, and a column of any other
    /// physical type reports none, as parquet-java does.
    @Test
    void testFixedLenByteArrayReportsItsWidth() throws Exception {
        assertThat(typeLength("flba12_timestamp_test.parquet", "utc_ns")).isEqualTo(12);
        assertThat(typeLength("compat_flba_4.parquet", "v")).isEqualTo(4);
        assertThat(typeLength("plain_uncompressed.parquet", "id")).isZero();
    }

    private static int typeLength(String file, String column) throws Exception {
        Path path = new Path("../core/src/test/resources/" + file);
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            return reader.read().getType().getType(column).asPrimitiveType().getTypeLength();
        }
    }

    /// A nanosecond `TIME` or `TIMESTAMP` has no `OriginalType`, since no converted type carries
    /// nanoseconds, and an `INTERVAL` column has `INTERVAL`, as parquet-java reports for both.
    @Test
    void testOriginalTypeOfNanosecondTimesAndInterval(@TempDir File dir) throws Exception {
        File file = new File(dir, "nanos_interval.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("time_ns", LogicalType.time(false, LogicalType.TimeUnit.NANOS), RepetitionType.OPTIONAL)
                .primitive("ts_ns", LogicalType.timestamp(true, LogicalType.TimeUnit.NANOS), RepetitionType.OPTIONAL)
                .primitive("span", LogicalType.interval(), RepetitionType.OPTIONAL,
                        col -> col.typeLength(12))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file.toPath()), schema)) {
            writer.rowWriter().writeRow(row -> row.setNull("time_ns").setNull("ts_ns").setNull("span"));
        }

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(file.getPath()))
                .build()) {
            GroupType type = reader.read().getType();

            assertThat(type.getType("time_ns").asPrimitiveType().getOriginalType()).isNull();
            assertThat(type.getType("ts_ns").asPrimitiveType().getOriginalType()).isNull();
            assertThat(type.getType("span").asPrimitiveType().getOriginalType()).isEqualTo(OriginalType.INTERVAL);
        }
    }

    /// A `LIST` or `MAP` group annotated by its logical type alone, with no converted type, has the
    /// `OriginalType` of that logical type, as parquet-java reports.
    @Test
    void testOriginalTypeOfGroupsAnnotatedByLogicalTypeOnly() throws Exception {
        assertThat(firstRowType("../core/src/test/resources/list_annotation_modern_only_test.parquet")
                .getType("tags").asGroupType().getOriginalType()).isEqualTo(OriginalType.LIST);
        assertThat(firstRowType("../core/src/test/resources/map_annotation_modern_only_test.parquet")
                .getType("attrs").asGroupType().getOriginalType()).isEqualTo(OriginalType.MAP);
    }

    private static GroupType firstRowType(String file) throws Exception {
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(file)).build()) {
            return reader.read().getType();
        }
    }

    @Test
    void testNestedStruct() throws Exception {
        Path path = new Path("../core/src/test/resources/nested_struct_test.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            Group record = reader.read();
            assertThat(record).isNotNull();

            // Read top-level field (schema: id INT32, address struct)
            assertThat(record.getInteger("id", 0)).isEqualTo(1);

            // Read nested group
            Group address = record.getGroup("address", 0);
            assertThat(address).isNotNull();
            assertThat(address.getString("street", 0)).isEqualTo("123 Main St");
            assertThat(address.getString("city", 0)).isEqualTo("New York");
            assertThat(address.getInteger("zip", 0)).isEqualTo(10001);
        }
    }

    @Test
    void testRepeatedFields() throws Exception {
        Path path = new Path("../core/src/test/resources/list_basic_test.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            Group record = reader.read();
            assertThat(record).isNotNull();

            // Schema: id INT32, tags list<string>, scores list<int>
            assertThat(record.getInteger("id", 0)).isEqualTo(1);

            // Check repetition count for tags (list with 3 elements: "a", "b", "c")
            int tagCount = record.getFieldRepetitionCount("tags");
            assertThat(tagCount).isEqualTo(1); // The list itself is present once

            // Check repetition count for scores (list with 3 elements: 10, 20, 30)
            int scoreCount = record.getFieldRepetitionCount("scores");
            assertThat(scoreCount).isEqualTo(1); // The list itself is present once
        }
    }

    @Test
    void testStringPath() throws Exception {
        // Test using string path via Path constructor
        Path path = new Path("../core/src/test/resources/plain_uncompressed.parquet");
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            Group record = reader.read();
            assertThat(record).isNotNull();
            assertThat(record.getLong("id", 0)).isEqualTo(1L);
        }
    }

    @Test
    void testNullHandling() throws Exception {
        // Schema: id INT64, name STRING (optional, with nulls)
        Path path = new Path("../core/src/test/resources/plain_uncompressed_with_nulls.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            List<Group> records = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                records.add(record);
            }

            assertThat(records).hasSize(3);

            // Check that we can handle null values
            // The repetition count should be 0 for null optional fields, 1 otherwise
            for (Group r : records) {
                int count = r.getFieldRepetitionCount("name");
                assertThat(count).isIn(0, 1);
            }
        }
    }

    @Test
    void testBinaryField() throws Exception {
        Path path = new Path("../core/src/test/resources/plain_uncompressed.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            // Just verify we can read without errors
            Group record = reader.read();
            assertThat(record).isNotNull();
        }
    }

    @Test
    void testMultipleRowGroups() throws Exception {
        // plain_uncompressed.parquet has 3 rows which should be readable
        Path path = new Path("../core/src/test/resources/plain_uncompressed.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
            int count = 0;
            while (reader.read() != null) {
                count++;
            }
            assertThat(count).isEqualTo(3);
        }
    }

    @Test
    void testBuilderWithConfiguration() throws Exception {
        // Test that withConf() doesn't break anything
        Path path = new Path("../core/src/test/resources/plain_uncompressed.parquet");
        org.apache.hadoop.conf.Configuration conf = new org.apache.hadoop.conf.Configuration();
        conf.set("some.property", "value");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withConf(conf)
                .build()) {
            Group record = reader.read();
            assertThat(record).isNotNull();
        }
    }

    @Test
    void testFilterPushdown() throws Exception {
        // filter_pushdown_int.parquet has 3 row groups: id 1-100, 101-200, 201-300
        Path path = new Path("../core/src/test/resources/filter_pushdown_int.parquet");

        // Filter: id > 200 → should only return rows from RG2 (100 rows)
        FilterPredicate pred = gt(longColumn("id"), 200L);

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build()) {
            List<Group> records = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                records.add(record);
            }
            assertThat(records).hasSize(100);
            // All returned rows should have id > 200
            for (Group r : records) {
                assertThat(r.getLong("id", 0)).isGreaterThan(200L);
            }
        }
    }

    /// A `DECIMAL` column orders by the value its bytes stand for, not by the bytes, and
    /// parquet-java compares a `binaryColumn` literal against it through
    /// `BINARY_AS_SIGNED_INTEGER`. The shim converts the literal to the `BigDecimal` it encodes,
    /// so the same filter answers the same way here.
    @Test
    void testFilterPushdownBinaryLiteralOnDecimalColumn() throws Exception {
        // compat_decimal_10_2.parquet: id 1 -> 123.45, id 2 -> 678.90, as DECIMAL(10, 2)
        // in a FIXED_LEN_BYTE_ARRAY(5). 123.45 is unscaled 12345 -> 00 00 00 30 39.
        Path path = new Path("../core/src/test/resources/compat_decimal_10_2.parquet");
        Binary oneTwoThreeFortyFive = Binary.fromConstantByteArray(
                new byte[] { 0x00, 0x00, 0x00, 0x30, 0x39 });

        FilterPredicate pred = eq(binaryColumn("amount"), oneTwoThreeFortyFive);

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build()) {
            List<Group> records = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                records.add(record);
            }
            assertThat(records).hasSize(1);
            assertThat(records.get(0).getLong("id", 0)).isEqualTo(1L);
        }
    }

    /// The ordering is the column's own: `678.90` is unscaled `67890`, which is greater than
    /// `12345` as a number and also byte-wise at this fixed width — the point is that the row
    /// comes back at all, since the literal reaches a `DECIMAL` column.
    @Test
    void testFilterPushdownBinaryRangeOnDecimalColumn() throws Exception {
        Path path = new Path("../core/src/test/resources/compat_decimal_10_2.parquet");
        Binary oneTwoThreeFortyFive = Binary.fromConstantByteArray(
                new byte[] { 0x00, 0x00, 0x00, 0x30, 0x39 });

        FilterPredicate pred = gt(binaryColumn("amount"), oneTwoThreeFortyFive);

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build()) {
            List<Group> records = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                records.add(record);
            }
            assertThat(records).hasSize(1);
            assertThat(records.get(0).getLong("id", 0)).isEqualTo(2L);
        }
    }

    /// parquet-java compares a `binaryColumn` literal on a `FLOAT16` column as the half its two
    /// little-endian bytes encode, so an ordered filter converts to the `float` predicate.
    @Test
    void testFilterPushdownBinaryRangeOnFloat16Column() throws Exception {
        // f16 holds (row - 200) / 4, with nulls, NaNs and infinities; 6.25 is the half 0x4640.
        Path path = new Path("../core/src/test/resources/predicate/predicate_single.parquet");
        Binary sixAndAQuarter = Binary.fromConstantByteArray(new byte[] { 0x40, 0x46 });

        FilterPredicate pred = lt(binaryColumn("f16"), sixAndAQuarter);

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build()) {
            List<Long> rows = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                rows.add(record.getLong("__row__", 0));
            }
            assertThat(rows).hasSize(217).allMatch(row -> row < 225);
        }
    }

    /// parquet-java reads a `binaryColumn` literal on a fixed-width `DECIMAL` as the number it
    /// encodes, whatever its length, so a literal narrower or wider than the column still finds
    /// the rows holding that number, including in a row group other than the first.
    @Test
    void testFilterPushdownBinaryLiteralOfAnotherWidthOnDecimalColumn() throws Exception {
        // dec_flba holds (row - 200) * 1.25 as DECIMAL(20, 2) in a FIXED_LEN_BYTE_ARRAY(9), 100 rows
        // per row group, null where row % 37 == 5.
        Path path = new Path("../core/src/test/resources/predicate/predicate_multi.parquet");
        // 62.50 is unscaled 6250, 18 6A in its fewest bytes.
        Binary narrow = Binary.fromConstantByteArray(new byte[] { 0x18, 0x6A });
        // -1.25 is unscaled -125, sign-extended to ten bytes.
        byte[] wideBytes = new byte[10];
        Arrays.fill(wideBytes, (byte) 0xFF);
        wideBytes[9] = (byte) 0x83;
        Binary wide = Binary.fromConstantByteArray(wideBytes);
        // -1.25 in its fewest bytes.
        Binary narrowNegative = Binary.fromConstantByteArray(new byte[] { (byte) 0xFF, (byte) 0x83 });

        assertThat(rows(path, eq(binaryColumn("dec_flba"), narrow), "__row__")).containsExactly(250L);
        assertThat(rows(path, eq(binaryColumn("dec_flba"), wide), "__row__")).containsExactly(199L);
        // Rows 0 to 198, less the six nulls among them.
        assertThat(rows(path, lt(binaryColumn("dec_flba"), narrowNegative), "__row__"))
                .hasSize(193)
                .allMatch(row -> row < 199);
    }

    /// A `DECIMAL` over `BYTE_ARRAY` stores each number in its fewest bytes. parquet-java compares
    /// a `binaryColumn` literal against it as the number, so a padded encoding matches the
    /// minimal one stored, and an ordered filter orders by value: `3.00` is `01 2C`, which sorts
    /// below `7F` byte-wise and above it as a number.
    @Test
    void testFilterPushdownBinaryLiteralOnByteArrayDecimalColumn(@TempDir File dir) throws Exception {
        File file = new File(dir, "byte_array_decimal.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("amount", LogicalType.decimal(18, 2), RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.BYTE_ARRAY))
                .build();
        BigDecimal[] amounts = { new BigDecimal("1.27"), new BigDecimal("3.00"), new BigDecimal("-1.00") };
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file.toPath()), schema)) {
            for (int i = 0; i < amounts.length; i++) {
                long id = i;
                BigDecimal amount = amounts[i];
                writer.rowWriter().writeRow(row -> row.setLong("id", id).setDecimal("amount", amount));
            }
        }
        Path path = new Path(file.getPath());

        assertThat(rows(path, eq(binaryColumn("amount"), Binary.fromConstantByteArray(new byte[] { 0x00, 0x00, 0x7F })),
                "id")).containsExactly(0L);
        assertThat(rows(path, gt(binaryColumn("amount"), Binary.fromConstantByteArray(new byte[] { 0x7F })), "id"))
                .containsExactly(1L);
        assertThat(rows(path, lt(binaryColumn("amount"), Binary.fromConstantByteArray(new byte[0])), "id"))
                .containsExactly(2L);
    }

    /// A `binaryColumn` literal the shim does not convert reaches the reader as a `byte[]`
    /// literal, which refuses a `FLOAT16` literal of another width than two bytes.
    @Test
    void testFilterPushdownBinaryLiteralOfAnotherWidthOnFloat16ColumnThrows() {
        Path path = new Path("../core/src/test/resources/predicate/predicate_single.parquet");
        FilterPredicate pred = eq(binaryColumn("f16"), Binary.fromConstantByteArray(new byte[] { 0x40, 0x46, 0x00 }));

        assertThatThrownBy(() -> ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column 'f16' is a FLOAT16, whose literal is 2 bytes, not 3");
    }

    /// A `binaryColumn` literal on a `TIMESTAMP` over `FIXED_LEN_BYTE_ARRAY(12)` reaches the reader
    /// as the stored bytes: equality finds the row storing them, and an ordered filter is refused,
    /// since the values do not order as their bytes.
    @Test
    void testFilterPushdownBinaryLiteralOnFixedTwelveByteTimestampColumn() throws Exception {
        // Row 3 of ts12_ns holds the nanosecond before the epoch, a count of -1.
        Path path = new Path("../core/src/test/resources/predicate/predicate_ts12_single.parquet");
        byte[] minusOne = new byte[12];
        Arrays.fill(minusOne, (byte) 0xFF);
        Binary beforeEpoch = Binary.fromConstantByteArray(minusOne);

        assertThat(rows(path, eq(binaryColumn("ts12_ns"), beforeEpoch), "__row__")).containsExactly(3L);

        FilterPredicate ordered = lt(binaryColumn("ts12_ns"), beforeEpoch);
        assertThatThrownBy(() -> ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(ordered))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column 'ts12_ns' is annotated TIMESTAMP(NANOS, UTC), whose values do not order as "
                        + "their stored bytes; a byte[] literal takes eq, notEq and in there, and an ordered "
                        + "predicate takes an Instant");
    }

    /// parquet-java spells a null test as a comparison with a null literal. The shim takes no null
    /// literal: `isNull` / `isNotNull` on Hardwood's `FilterPredicate` express it.
    @Test
    void testFilterPushdownNullLiteralThrows() {
        Path path = new Path("../core/src/test/resources/filter_pushdown_int.parquet");
        FilterPredicate pred = eq(longColumn("id"), null);

        assertThatThrownBy(() -> ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Null filter values are not supported for column: id");
    }

    @Test
    void testFilterPushdownBinaryLiteralOnUnknownColumnThrows() {
        Path path = new Path("../core/src/test/resources/predicate/predicate_single.parquet");
        FilterPredicate pred = eq(binaryColumn("no_such_column"), Binary.fromConstantByteArray(new byte[] { 0x01 }));

        assertThatThrownBy(() -> ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column 'no_such_column' not found in schema");
    }

    // predicate_single.parquet: one row group of 400 rows, `__row__` = r; every value column is null
    // where r % 37 == 5, eleven rows.

    @Test
    void testFilterPushdownInOnIntColumn() throws Exception {
        // i32 = (r - 200) * 2
        assertThat(rows(PREDICATE_SINGLE, in(intColumn("i32"), Set.of(0, 10, 20)), "__row__"))
                .containsExactly(200L, 205L, 210L);
    }

    @Test
    void testFilterPushdownInOnLongColumn() throws Exception {
        // i64 = (r - 200) * 2 * 10^10
        assertThat(rows(PREDICATE_SINGLE, in(longColumn("i64"), Set.of(0L, 200_000_000_000L)), "__row__"))
                .containsExactly(200L, 210L);
    }

    @Test
    void testFilterPushdownInOnDoubleColumn() throws Exception {
        // f64 = (r - 200) * 0.5 outside a few rows holding NaN, -0.0 and infinities
        assertThat(rows(PREDICATE_SINGLE, in(doubleColumn("f64"), Set.of(1.0, 2.5)), "__row__"))
                .containsExactly(202L, 205L);
    }

    @Test
    void testFilterPushdownInOnFloatColumn() throws Exception {
        // f32 = f64
        assertThat(rows(PREDICATE_SINGLE, in(floatColumn("f32"), Set.of(1.0f, 2.5f)), "__row__"))
                .containsExactly(202L, 205L);
    }

    @Test
    void testFilterPushdownInOnStringColumn() throws Exception {
        // str = "k" + r, zero-padded to four digits
        assertThat(rows(PREDICATE_SINGLE,
                in(binaryColumn("str"), Set.of(Binary.fromString("k0007"), Binary.fromString("k0300"))), "__row__"))
                .containsExactly(7L, 300L);
    }

    /// Each `Binary` in the set converts by the column's type, as a comparison literal does: on a
    /// `DECIMAL` column it is the number it encodes, whatever its width.
    @Test
    void testFilterPushdownInOnDecimalColumn() throws Exception {
        // dec_flba = (r - 200) * 1.25 as DECIMAL(20, 2) in a FIXED_LEN_BYTE_ARRAY(9).
        // 62.50 is unscaled 6250, 18 6A; -1.25 is unscaled -125, FF 83.
        Set<Binary> values = Set.of(
                Binary.fromConstantByteArray(new byte[] { 0x18, 0x6A }),
                Binary.fromConstantByteArray(new byte[] { (byte) 0xFF, (byte) 0x83 }));

        assertThat(rows(PREDICATE_SINGLE, in(binaryColumn("dec_flba"), values), "__row__"))
                .containsExactly(199L, 250L);
    }

    /// On a `FLOAT16` column a two-byte `Binary` is the half it encodes; a value of another width
    /// reaches the reader as bytes, which refuses it.
    @Test
    void testFilterPushdownInOnFloat16Column() throws Exception {
        // f16 = (r - 200) * 0.25; 0.5 is the half 0x3800, 6.25 the half 0x4640.
        Binary half = Binary.fromConstantByteArray(new byte[] { 0x00, 0x38 });
        Binary sixAndAQuarter = Binary.fromConstantByteArray(new byte[] { 0x40, 0x46 });

        assertThat(rows(PREDICATE_SINGLE, in(binaryColumn("f16"), Set.of(half, sixAndAQuarter)), "__row__"))
                .containsExactly(202L, 225L);

        FilterPredicate mixed = in(binaryColumn("f16"),
                Set.of(half, Binary.fromConstantByteArray(new byte[] { 0x40, 0x46, 0x00 })));
        assertThatThrownBy(() -> ParquetReader.builder(new GroupReadSupport(), PREDICATE_SINGLE)
                .withFilter(FilterCompat.get(mixed))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column 'f16' is a FLOAT16, whose literal is 2 bytes, not 3");
    }

    /// A null row is in no set, and is not outside one either: `notIn` returns the non-null rows
    /// holding none of the values.
    @Test
    void testFilterPushdownNotInSkipsNullRows() throws Exception {
        List<Long> rows = rows(PREDICATE_SINGLE, notIn(intColumn("i32"), Set.of(0, 10)), "__row__");

        assertThat(rows).hasSize(400 - 11 - 2)
                .doesNotContain(5L, 42L, 200L, 205L);
    }

    @Test
    void testFilterPushdownNotInOnDecimalColumn() throws Exception {
        Set<Binary> values = Set.of(Binary.fromConstantByteArray(new byte[] { 0x18, 0x6A }));

        assertThat(rows(PREDICATE_SINGLE, notIn(binaryColumn("dec_flba"), values), "__row__"))
                .hasSize(400 - 11 - 1)
                .doesNotContain(5L, 250L);
    }

    /// Each `notIn` excludes the null rows and the two rows its values select.
    @Test
    void testFilterPushdownNotInOnEachColumnType() throws Exception {
        assertThat(rows(PREDICATE_SINGLE, notIn(longColumn("i64"), Set.of(0L, 200_000_000_000L)), "__row__"))
                .hasSize(400 - 11 - 2)
                .doesNotContain(5L, 200L, 210L);
        assertThat(rows(PREDICATE_SINGLE, notIn(floatColumn("f32"), Set.of(1.0f, 2.5f)), "__row__"))
                .hasSize(400 - 11 - 2)
                .doesNotContain(5L, 202L, 205L);
        assertThat(rows(PREDICATE_SINGLE, notIn(doubleColumn("f64"), Set.of(1.0, 2.5)), "__row__"))
                .hasSize(400 - 11 - 2)
                .doesNotContain(5L, 202L, 205L);
        assertThat(rows(PREDICATE_SINGLE,
                notIn(binaryColumn("str"), Set.of(Binary.fromString("k0007"), Binary.fromString("k0300"))), "__row__"))
                .hasSize(400 - 11 - 2)
                .doesNotContain(5L, 7L, 300L);
        Set<Binary> halves = Set.of(Binary.fromConstantByteArray(new byte[] { 0x00, 0x38 }),
                Binary.fromConstantByteArray(new byte[] { 0x40, 0x46 }));
        assertThat(rows(PREDICATE_SINGLE, notIn(binaryColumn("f16"), halves), "__row__"))
                .hasSize(400 - 11 - 2)
                .doesNotContain(5L, 202L, 225L);
    }

    /// bool = r >= 250.
    @Test
    void testFilterPushdownInOnBooleanColumn() throws Exception {
        assertThat(rows(PREDICATE_SINGLE, in(booleanColumn("bool"), Set.of(true)), "__row__"))
                .hasSize(150 - 4)
                .allMatch(row -> row >= 250);
        assertThat(rows(PREDICATE_SINGLE, in(booleanColumn("bool"), Set.of(true, false)), "__row__"))
                .hasSize(400 - 11);
        assertThat(rows(PREDICATE_SINGLE, notIn(booleanColumn("bool"), Set.of(true)), "__row__"))
                .hasSize(250 - 7)
                .allMatch(row -> row < 250);
        assertThat(rows(PREDICATE_SINGLE, notIn(booleanColumn("bool"), Set.of(true, false)), "__row__"))
                .isEmpty();
    }

    @Test
    void testFilterPushdownNullInSetThrows() {
        Set<Integer> values = new HashSet<>(Arrays.asList(0, null));
        FilterPredicate pred = in(intColumn("i32"), values);

        assertThatThrownBy(() -> ParquetReader.builder(new GroupReadSupport(), PREDICATE_SINGLE)
                .withFilter(FilterCompat.get(pred))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Null filter values are not supported for column: i32");
    }

    /// As in parquet-java, an empty set is refused where the predicate is built.
    @Test
    void testFilterPushdownEmptySetThrows() {
        assertThatThrownBy(() -> in(intColumn("i32"), Set.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("values in SetColumnFilterPredicate shouldn't be empty!");
        assertThatThrownBy(() -> notIn(intColumn("i32"), Set.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("values in SetColumnFilterPredicate shouldn't be empty!");
    }

    /// The values of `idColumn` in the rows `pred` selects, in file order.
    private static List<Long> rows(Path path, FilterPredicate pred, String idColumn) throws Exception {
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build()) {
            List<Long> rows = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                rows.add(record.getLong(idColumn, 0));
            }
            return rows;
        }
    }

    @Test
    void testFilterPushdownCompound() throws Exception {
        // Filter: id >= 101 AND id <= 200 → should only return RG1 (100 rows)
        Path path = new Path("../core/src/test/resources/filter_pushdown_int.parquet");

        FilterPredicate pred = and(
                gtEq(longColumn("id"), 101L),
                ltEq(longColumn("id"), 200L));

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.get(pred))
                .build()) {
            List<Group> records = new ArrayList<>();
            Group record;
            while ((record = reader.read()) != null) {
                records.add(record);
            }
            assertThat(records).hasSize(100);
            for (Group r : records) {
                long id = r.getLong("id", 0);
                assertThat(id).isBetween(101L, 200L);
            }
        }
    }

    @Test
    void testFilterNoOp() throws Exception {
        // NOOP filter should return all rows
        Path path = new Path("../core/src/test/resources/filter_pushdown_int.parquet");

        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
                .withFilter(FilterCompat.NOOP)
                .build()) {
            int count = 0;
            while (reader.read() != null) {
                count++;
            }
            assertThat(count).isEqualTo(300);
        }
    }

    @Test
    void testSimpleGroupAllPrimitivesNullsAndSnapshotRetention(@TempDir File dir) throws Exception {
        File file = new File(dir, "all_primitives_snapshot.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("i32", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("i64", PhysicalType.INT64, RepetitionType.OPTIONAL)
                .primitive("f32", PhysicalType.FLOAT, RepetitionType.OPTIONAL)
                .primitive("f64", PhysicalType.DOUBLE, RepetitionType.OPTIONAL)
                .primitive("flag", PhysicalType.BOOLEAN, RepetitionType.OPTIONAL)
                .primitive("txt", LogicalType.string(), RepetitionType.OPTIONAL)
                .primitive("bin", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file.toPath()), schema)) {
            writer.rowWriter().writeRow(row -> row
                    .setInt("i32", Integer.MIN_VALUE)
                    .setLong("i64", Long.MAX_VALUE)
                    .setFloat("f32", -0.0f)
                    .setDouble("f64", Double.NaN)
                    .setBoolean("flag", true)
                    .setString("txt", "hello-utf8")
                    .setBinary("bin", new byte[] { 1, 2, 3 }));
            writer.rowWriter().writeRow(row -> row
                    .setNull("i32")
                    .setNull("i64")
                    .setNull("f32")
                    .setNull("f64")
                    .setNull("flag")
                    .setNull("txt")
                    .setNull("bin"));
            writer.rowWriter().writeRow(row -> row
                    .setInt("i32", 42_000)
                    .setLong("i64", -9_876_543_210L)
                    .setFloat("f32", Float.MAX_VALUE)
                    .setDouble("f64", -123.456)
                    .setBoolean("flag", false)
                    .setString("txt", "row-3")
                    .setBinary("bin", new byte[] { 9, 8 }));
        }

        List<Group> snapshots = new ArrayList<>();
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), new Path(file.getPath()))
                .build()) {
            Group g;
            while ((g = reader.read()) != null) {
                snapshots.add(g);
            }
        }

        // Verify snapshots remain valid after reader is closed
        assertThat(snapshots).hasSize(3);

        Group r0 = snapshots.get(0);
        assertThat(r0.getInteger(0, 0)).isEqualTo(Integer.MIN_VALUE);
        assertThat(r0.getLong(1, 0)).isEqualTo(Long.MAX_VALUE);
        assertThat(Float.floatToRawIntBits(r0.getFloat(2, 0))).isEqualTo(Float.floatToRawIntBits(-0.0f));
        assertThat(r0.getDouble(3, 0)).isNaN();
        assertThat(r0.getBoolean(4, 0)).isTrue();
        assertThat(r0.getString(5, 0)).isEqualTo("hello-utf8");
        assertThat(r0.getBinary(6, 0).getBytes()).containsExactly(1, 2, 3);
        for (int i = 0; i < 7; i++) {
            assertThat(r0.getFieldRepetitionCount(i)).isEqualTo(1);
        }

        Group r1 = snapshots.get(1);
        for (int i = 0; i < 7; i++) {
            assertThat(r1.getFieldRepetitionCount(i)).isZero();
        }
        assertThat(r1.getInteger(0, 0)).isZero();
        assertThat(r1.getLong(1, 0)).isZero();
        assertThat(r1.getFloat(2, 0)).isZero();
        assertThat(r1.getDouble(3, 0)).isZero();
        assertThat(r1.getBoolean(4, 0)).isFalse();
        assertThat(r1.getString(5, 0)).isNull();
        assertThat(r1.getBinary(6, 0)).isNull();

        Group r2 = snapshots.get(2);
        assertThat(r2.getInteger("i32", 0)).isEqualTo(42_000);
        assertThat(r2.getLong("i64", 0)).isEqualTo(-9_876_543_210L);
        assertThat(r2.getFloat("f32", 0)).isEqualTo(Float.MAX_VALUE);
        assertThat(r2.getDouble("f64", 0)).isEqualTo(-123.456);
        assertThat(r2.getBoolean("flag", 0)).isFalse();
        assertThat(r2.getString("txt", 0)).isEqualTo("row-3");
        assertThat(r2.getBinary("bin", 0).getBytes()).containsExactly(9, 8);

        // Non-repeated index != 0 and wrong-type getter checks
        assertThatThrownBy(() -> r0.getInteger(0, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> r1.getInteger(0, 1)).isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> r0.getInteger(1, 0)).isInstanceOf(ClassCastException.class);
        assertThatThrownBy(() -> r0.getLong(0, 0)).isInstanceOf(ClassCastException.class);
    }
}
