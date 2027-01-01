/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.formats.parquet.ParquetColumnarRowInputFormat;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.InputFile;
import dev.hardwood.reader.ParquetFileReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;

/// Reads each Parquet fixture of the core module through Flink's `parquet` format and through
/// [HardwoodParquetInputFormat], over the fields of the types both read, and compares the rows:
/// once as one split with the default batch size, and as three splits with batches of three
/// rows, read as a local file and through Flink's file system ([StreamOnlyFileSystem]). Where
/// Flink's `parquet` fails on a fixture, its fields are compared one at a time, and the rows of
/// a field Flink fails on are counted.
class DifferentialTest {

    private static final Path FIXTURES = Path.of("../core/src/test/resources");

    /// Stands for the file in a message of the Flink format, which names it by its whole path.
    private static final String FILE = "[file] ";

    /// Fixtures Hardwood refuses, with its message.
    private static final Map<String, String> REFUSALS = Map.ofEntries(
            Map.entry("compat_chunk_path_swapped.parquet",
                    "[compat_chunk_path_swapped.parquet] Row group 0 lists column 'b' where the schema declares 'a'"),
            Map.entry("dict_misplaced_page_offset.parquet",
                    "[dict_misplaced_page_offset.parquet: row group 0, column 'label'] Failed to compute the fetch plan: "
                    + "Malformed Parquet metadata: OffsetIndex page 0 starts at offset 60, before its column chunk starts at offset 61"),
            Map.entry("duplicate_top_level_columns.parquet",
                    FILE + "Field name 'id' is ambiguous: more than one field of schema has it"),
            Map.entry("duplicate_top_level_structs.parquet",
                    FILE + "Field name 't' is ambiguous: more than one field of schema has it"),
            Map.entry("finite_vector_empty.parquet",
                    "[finite_vector_empty.parquet: row group 0, column 'vector.list.element', page 0] "
                    + "A FINITE_VECTOR(2) value holds 0 elements; every non-null vector holds exactly 2"),
            Map.entry("finite_vector_in_struct_wrong_length.parquet",
                    "[finite_vector_in_struct_wrong_length.parquet: row group 0, column 's.v.list.element', page 0] "
                    + "A FINITE_VECTOR(2) value holds 1 elements; every non-null vector holds exactly 2"),
            Map.entry("finite_vector_nested_empty.parquet",
                    "[finite_vector_nested_empty.parquet: row group 0, column 'pairs.list.element.list.element', page 0] "
                    + "A FINITE_VECTOR(2) value holds 0 elements; every non-null vector holds exactly 2"),
            Map.entry("finite_vector_nested_wrong_length.parquet",
                    "[finite_vector_nested_wrong_length.parquet: row group 0, column 'pairs.list.element.list.element', page 0] "
                    + "A FINITE_VECTOR(2) value holds 3 elements; every non-null vector holds exactly 2"),
            Map.entry("finite_vector_spanning_pages_wrong_length.parquet",
                    "[finite_vector_spanning_pages_wrong_length.parquet: row group 0, column 'vector.list.element', page 5] "
                    + "A FINITE_VECTOR(5) value holds 6 elements; every non-null vector holds exactly 5"),
            Map.entry("finite_vector_uniform_wrong_length.parquet",
                    "[finite_vector_uniform_wrong_length.parquet: row group 0, column 'vector.list.element', page 0] "
                    + "A FINITE_VECTOR(3) value holds 2 elements; every non-null vector holds exactly 3"),
            Map.entry("finite_vector_wrong_length.parquet",
                    "[finite_vector_wrong_length.parquet: row group 0, column 'vector.list.element', page 0] "
                    + "A FINITE_VECTOR(3) value holds 2 elements; every non-null vector holds exactly 3"),
            Map.entry("flba12_timestamp_test.parquet",
                    FILE + "Column utc_ns of type FIXED_LEN_BYTE_ARRAY (TIMESTAMP(NANOS, UTC)) cannot be read as Flink type TIMESTAMP_LTZ(9)"),
            Map.entry("fuzz_nested_column_short_before_a_failing_scan.parquet",
                    "[fuzz_nested_column_short_before_a_failing_scan.parquet: row group 0, column 'bss_i32.list.element', page 12] "
                    + "Invalid column chunk: the column holds 149 of the 150 rows the read takes from its row group"),
            Map.entry("int_past_annotation.parquet",
                    FILE + "Value -1000 of column i8 is out of the range of Flink type TINYINT"),
            Map.entry("list_siblings_disagree.parquet",
                    FILE + "Columns 'pairs.list.element.x' and 'pairs.list.element.y' "
                    + "disagree on the structure of 'pairs'"),
            Map.entry("lzo_codec.parquet",
                    "[lzo_codec.parquet: row group 0, column 'name', page 0] LZO compression is not supported"),
            Map.entry("map_siblings_disagree.parquet",
                    FILE + "Columns 'm.key_value.key' and 'm.key_value.value' "
                    + "disagree on the structure of 'm'"),
            Map.entry("snappy_understated_page_size.parquet",
                    "[snappy_understated_page_size.parquet: row group 0, column 'id', page 0] Snappy decompression size mismatch: expected 80000, got 160000"),
            Map.entry("undecodable_nested_values.parquet",
                    FILE + "Value 300 of column s.i8 is out of the range of Flink type TINYINT"),
            Map.entry("undecodable_values.parquet",
                    FILE + "Value 300 of column i8 is out of the range of Flink type TINYINT"));

    /// Fixtures Flink's `parquet` reads differently, with the rows to compare with instead, as
    /// the fixture's generator documents them and PyArrow reads them: Flink's `parquet` reads a
    /// repeated field outside a `LIST` or `MAP` group as an empty list, or as null where the
    /// list is empty.
    private static final Map<String, List<String>> FLINK_DIFFERS = Map.of(
            "annotated_repeated_group_test.parquet", List.of(
                    "([(1, x), (2, y)], [(1, x), (2, y)], [(1, x), (2, y)], [(1, x), (2, y)], [(1, x), (2, y)], [(1, x), (2, y)], ([(4)]))",
                    "([], [], [], [], [], [], null)",
                    "([(3, null)], [(3, null)], [(3, null)], [(3, null)], [(3, null)], [(3, null)], ([]))"),
            "repeated_legacy_map_test.parquet", List.of(
                    "(1, [{a=1, b=2}, {c=3}], [{a=1, b=2}, {c=3}])",
                    "(2, [], [])"),
            "repeated_variant_group_plain_test.parquet", List.of("(1, [(010000, 0c2a), (010000, 0c07)])"),
            "unannotated_repeated_nested_test.parquet", List.of(
                    "([([1, 2]), ([])], [([3])])",
                    "([], null)"),
            "unannotated_repeated_primitive_test.parquet", List.of("([42, 7])"));

    static Stream<String> fixtures() throws IOException {
        return Files.list(FIXTURES)
                .map(p -> p.getFileName().toString())
                .filter(name -> name.endsWith(".parquet"))
                .sorted();
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("fixtures")
    void readsLikeFlinkParquet(String name) throws Exception {
        Path file = FIXTURES.resolve(name);
        RowType rowType;
        long rowCount;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            rowType = FlinkColumns.of(reader.getFileSchema());
            rowCount = reader.getFileMetaData().numRows();
        }
        catch (Exception e) {
            abort("Hardwood does not open the fixture: " + e);
            return;
        }
        if (rowType == null) {
            abort("No field of a type both formats read");
        }
        List<FileSourceSplit> wholeFile = Rows.splits(file.toFile(), 1);
        if (REFUSALS.containsKey(name)) {
            HardwoodParquetInputFormat hardwood = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).build();
            assertThatThrownBy(() -> Rows.read(hardwood, rowType, wholeFile)).hasMessage(REFUSALS.get(name).replace(FILE, "[" + wholeFile.get(0).path() + "] "));
            return;
        }
        if (FLINK_DIFFERS.containsKey(name)) {
            assertReadsAs(file, rowType, FLINK_DIFFERS.get(name));
            return;
        }
        List<String> expected = flinkRows(rowType, wholeFile);
        if (expected != null) {
            assertReadsAs(file, rowType, expected);
            return;
        }
        // Flink's parquet fails on a field: compare each field it reads, and count the rows of the others.
        for (RowType.RowField field : rowType.getFields()) {
            RowType single = new RowType(List.of(field));
            List<String> fieldRows = flinkRows(single, wholeFile);
            if (fieldRows != null) {
                assertReadsAs(file, single, fieldRows);
            }
            else {
                HardwoodParquetInputFormat hardwood = HardwoodParquetInputFormat.builder(single, InternalTypeInfo.of(single)).build();
                assertThat(Rows.read(hardwood, single, wholeFile)).as(field.getName()).hasSize(Math.toIntExact(rowCount));
            }
        }
    }

    /// Reads `file` as `rowType` through [HardwoodParquetInputFormat] as one split, and as three
    /// splits of three-row batches, local and through a Flink file system, comparing with `expected`.
    private static void assertReadsAs(Path file, RowType rowType, List<String> expected) throws IOException {
        HardwoodParquetInputFormat hardwood = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).build();
        Rows.assertSameRows(Rows.read(hardwood, rowType, Rows.splits(file.toFile(), 1)), expected);
        HardwoodParquetInputFormat smallBatches = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .batchSize(3)
                .build();
        Rows.assertSameRows(Rows.read(smallBatches, rowType, Rows.splits(file.toFile(), 3)), expected);
        Rows.assertSameRows(Rows.read(smallBatches, rowType, Rows.streamOnlySplits(file.toFile(), 3)), expected);
    }

    /// The rows Flink's `parquet` reads from `splits` as `rowType`, or `null` if it fails.
    private static List<String> flinkRows(RowType rowType, List<FileSourceSplit> splits) {
        try {
            return Rows.read(flinkParquet(rowType), rowType, splits);
        }
        catch (Exception e) {
            return null;
        }
    }

    /// Flink's `parquet` format reading `rowType`, with its default options.
    static ParquetColumnarRowInputFormat<FileSourceSplit> flinkParquet(RowType rowType) {
        return new ParquetColumnarRowInputFormat<>(new Configuration(), rowType, InternalTypeInfo.of(rowType), 2048, false, true);
    }
}
