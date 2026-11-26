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
/// rows, read as a local file and through Flink's file system ([StreamOnlyFileSystem]).
class DifferentialTest {

    private static final Path FIXTURES = Path.of("../core/src/test/resources");

    /// Fixtures Hardwood refuses, with its message.
    private static final Map<String, String> REFUSALS = Map.of(
            "compat_chunk_path_swapped.parquet",
            "[compat_chunk_path_swapped.parquet] Row group 0 lists column 'b' where the schema declares 'a'",
            "dict_misplaced_page_offset.parquet",
            "[dict_misplaced_page_offset.parquet: row group 0, column 'label'] Failed to compute the fetch plan: "
                    + "Malformed Parquet metadata: OffsetIndex page 0 starts at offset 60, before its column chunk starts at offset 61",
            "duplicate_top_level_columns.parquet",
            "Field name 'id' is ambiguous: more than one field of schema has it",
            "duplicate_top_level_structs.parquet",
            "Field name 't' is ambiguous: more than one field of schema has it",
            "flba12_timestamp_test.parquet",
            "Column utc_ns of type FIXED_LEN_BYTE_ARRAY (TIMESTAMP(NANOS, UTC)) cannot be read as Flink type TIMESTAMP_LTZ(9)",
            "fuzz_nested_column_short_before_a_failing_scan.parquet",
            "[fuzz_nested_column_short_before_a_failing_scan.parquet: row group 1, column 'bss_f32.list.element', page 3] "
                    + "PageHeader is missing required fields: type, uncompressed_page_size, compressed_page_size",
            "lzo_codec.parquet",
            "[lzo_codec.parquet: row group 0, column 'name', page 0] LZO compression is not supported",
            "snappy_understated_page_size.parquet",
            "[snappy_understated_page_size.parquet: row group 0, column 'id', page 0] Snappy decompression size mismatch: expected 80000, got 160000");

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
        HardwoodParquetInputFormat hardwood = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).build();
        if (REFUSALS.containsKey(name)) {
            assertThatThrownBy(() -> Rows.read(hardwood, rowType, wholeFile)).hasMessage(REFUSALS.get(name));
            return;
        }
        List<String> expected;
        try {
            expected = Rows.read(flinkParquet(rowType), rowType, wholeFile);
        }
        catch (Exception e) {
            // Without a reference, the rows Hardwood reads can only be counted.
            assertThat(Rows.read(hardwood, rowType, wholeFile)).hasSize(Math.toIntExact(rowCount));
            return;
        }
        assertSameRows(Rows.read(hardwood, rowType, wholeFile), expected);

        HardwoodParquetInputFormat smallBatches = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .batchSize(3)
                .build();
        assertSameRows(Rows.read(smallBatches, rowType, Rows.splits(file.toFile(), 3)), expected);
        assertSameRows(Rows.read(smallBatches, rowType, Rows.streamOnlySplits(file.toFile(), 3)), expected);
    }

    /// Compares row by row, reporting the first row that differs.
    private static void assertSameRows(List<String> actual, List<String> expected) {
        for (int i = 0; i < Math.min(actual.size(), expected.size()); i++) {
            assertThat(actual.get(i)).as("row %d", i).isEqualTo(expected.get(i));
        }
        assertThat(actual.size()).as("row count").isEqualTo(expected.size());
    }

    private static ParquetColumnarRowInputFormat<FileSourceSplit> flinkParquet(RowType rowType) {
        return new ParquetColumnarRowInputFormat<>(new Configuration(), rowType, InternalTypeInfo.of(rowType), 2048, false, true);
    }
}
