/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Tests for [ColumnReaders] and cross-file column-oriented prefetching.
class ColumnReadersTest {

    @Test
    void testReadSingleFile() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id", "value"))) {

            ColumnReader idReader = columns.getColumnReader("id");
            ColumnReader valueReader = columns.getColumnReader("value");

            assertThat(columns.nextBatch()).isTrue();
            assertThat(idReader.getRecordCount()).isEqualTo(3);
            assertThat(valueReader.getRecordCount()).isEqualTo(3);

            long[] ids = idReader.getLongs();
            assertThat(ids[0]).isEqualTo(1L);
            assertThat(ids[1]).isEqualTo(2L);
            assertThat(ids[2]).isEqualTo(3L);

            long[] values = valueReader.getLongs();
            assertThat(values[0]).isEqualTo(100L);
            assertThat(values[1]).isEqualTo(200L);
            assertThat(values[2]).isEqualTo(300L);

            assertThat(columns.nextBatch()).isFalse();
        }
    }

    @Test
    void testReadMultipleIdenticalFiles() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");
        List<Path> files = List.of(filePath, filePath, filePath);

        long idSum = 0;
        long valueSum = 0;
        long rowCount = 0;

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id", "value"))) {

            ColumnReader idReader = columns.getColumnReader("id");
            ColumnReader valueReader = columns.getColumnReader("value");

            while (columns.nextBatch()) {
                int count = idReader.getRecordCount();
                long[] ids = idReader.getLongs();
                long[] values = valueReader.getLongs();

                for (int i = 0; i < count; i++) {
                    idSum += ids[i];
                    valueSum += values[i];
                }
                rowCount += count;
            }
        }

        // 3 rows x 3 files = 9 rows
        assertThat(rowCount).isEqualTo(9);
        // id sum = (1+2+3) * 3 = 18
        assertThat(idSum).isEqualTo(18L);
        // value sum = (100+200+300) * 3 = 1800
        assertThat(valueSum).isEqualTo(1800L);
    }

    @Test
    void testGetColumnReaderByIndex() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id", "value"))) {

            assertThat(columns.getColumnReader(0).getColumnSchema().name()).isEqualTo("id");
            assertThat(columns.getColumnReader(1).getColumnSchema().name()).isEqualTo("value");
        }
    }

    @Test
    void testSmallBatchSize() throws Exception {
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("id", "value"))
                     .batchSize(50)
                     .build()) {

            int totalRows = 0;
            int batches = 0;
            while (columns.nextBatch()) {
                int count = columns.getRecordCount();
                assertThat(count).isLessThanOrEqualTo(50);
                totalRows += count;
                batches++;
            }
            assertThat(totalRows).isEqualTo(300);
            assertThat(batches).isEqualTo(6); // 300 / 50
        }
    }

    @Test
    void testBatchSizeRejectsNonPositive() throws Exception {
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)))) {

            assertThatThrownBy(() -> parquet.buildColumnReaders(ColumnProjection.columns("id", "value")).batchSize(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("batchSize must be positive: 0");
            assertThatThrownBy(() -> parquet.buildColumnReaders(ColumnProjection.columns("id", "value")).batchSize(-1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("batchSize must be positive: -1");
        }
    }

    @Test
    void testUnknownColumnNameThrows() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            assertThatThrownBy(() -> columns.getColumnReader("nonexistent"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[plain_uncompressed.parquet] Field 'nonexistent' not in projection");
        }
    }

    @Test
    void testNullColumnNameThrows() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            assertThatThrownBy(() -> columns.getColumnReader(null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("columnName must not be null");
            assertThatThrownBy(() -> parquet.buildColumnReader(null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("columnName must not be null");
        }
    }

    @Test
    void testReadFileWithNulls() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed_with_nulls.parquet");
        List<Path> files = List.of(filePath);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id", "name"))) {

            ColumnReader idReader = columns.getColumnReader("id");
            ColumnReader nameReader = columns.getColumnReader("name");

            assertThat(columns.nextBatch()).isTrue();

            // id column — required, no nulls
            assertThat(idReader.getRecordCount()).isEqualTo(3);
            assertThat(idReader.getLeafValidity().hasNulls()).isFalse();

            // name column — optional, row 1 is null
            assertThat(nameReader.getRecordCount()).isEqualTo(3);
            Validity validity = nameReader.getLeafValidity();
            assertThat(validity.hasNulls()).isTrue();
            assertThat(validity.isNotNull(0)).isTrue();
            assertThat(validity.isNull(1)).isTrue();
            assertThat(validity.isNotNull(2)).isTrue();

            String[] names = nameReader.getStrings();
            assertThat(names[0]).isEqualTo("alice");
            assertThat(names[1]).isNull();
            assertThat(names[2]).isEqualTo("charlie");

            assertThat(columns.nextBatch()).isFalse();
        }
    }

    @Test
    void testMultipleFilesPreservesDataIntegrity() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");
        List<Path> files = List.of(filePath, filePath);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id", "value"))) {

            ColumnReader idReader = columns.getColumnReader("id");
            ColumnReader valueReader = columns.getColumnReader("value");

            long runningSum = 0;
            int rowCount = 0;

            while (columns.nextBatch()) {
                int count = idReader.getRecordCount();
                long[] ids = idReader.getLongs();
                long[] values = valueReader.getLongs();

                for (int i = 0; i < count; i++) {
                    // Verify the relationship holds (value = id * 100 in this test file)
                    assertThat(values[i]).isEqualTo(ids[i] * 100);
                    runningSum += values[i];
                }
                rowCount += count;
            }

            assertThat(rowCount).isEqualTo(6);
            // Sum should be (100 + 200 + 300) * 2 = 1200
            assertThat(runningSum).isEqualTo(1200L);
        }
    }

    @Test
    void testRowCountMatchesSingleFileReading() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");
        List<Path> files = List.of(filePath, filePath);

        // Count rows using ColumnReaders
        long multiFileCount = 0;
        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {
            ColumnReader reader = columns.getColumnReader("id");
            while (columns.nextBatch()) {
                multiFileCount += reader.getRecordCount();
            }
        }

        // Count rows using individual single-file ColumnReaders
        long singleFileCount = 0;
        try (Hardwood hardwood = Hardwood.create()) {
            for (Path file : files) {
                try (ParquetFileReader fileReader = hardwood.open(InputFile.of(file));
                     ColumnReader reader = fileReader.columnReader("id")) {
                    while (reader.nextBatch()) {
                        singleFileCount += reader.getRecordCount();
                    }
                }
            }
        }

        assertThat(multiFileCount).isEqualTo(singleFileCount);
    }

    @Test
    void testMultipleTypedColumns() throws Exception {
        Path filePath = Paths.get("src/test/resources/primitive_types_test.parquet");
        List<Path> files = List.of(filePath, filePath);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("int_col", "long_col", "float_col", "double_col", "bool_col", "string_col"))) {

            ColumnReader intReader = columns.getColumnReader("int_col");
            ColumnReader longReader = columns.getColumnReader("long_col");
            ColumnReader floatReader = columns.getColumnReader("float_col");
            ColumnReader doubleReader = columns.getColumnReader("double_col");
            ColumnReader boolReader = columns.getColumnReader("bool_col");
            ColumnReader stringReader = columns.getColumnReader("string_col");

            long intSum = 0;
            long longSum = 0;
            double floatSum = 0;
            double doubleSum = 0;
            int trueCount = 0;
            int rowCount = 0;

            while (columns.nextBatch()) {

                int count = intReader.getRecordCount();
                int[] ints = intReader.getInts();
                long[] longs = longReader.getLongs();
                float[] floats = floatReader.getFloats();
                double[] doubles = doubleReader.getDoubles();
                boolean[] bools = boolReader.getBooleans();

                for (int i = 0; i < count; i++) {
                    intSum += ints[i];
                    longSum += longs[i];
                    floatSum += floats[i];
                    doubleSum += doubles[i];
                    if (bools[i]) trueCount++;
                }
                rowCount += count;
            }

            // 3 rows x 2 files = 6 rows
            assertThat(rowCount).isEqualTo(6);
            // int_col: (1+2+3) * 2 = 12
            assertThat(intSum).isEqualTo(12);
            // long_col: (100+200+300) * 2 = 1200
            assertThat(longSum).isEqualTo(1200L);
            // float_col: (1.5+2.5+3.5) * 2 = 15.0
            assertThat(floatSum).isCloseTo(15.0, org.assertj.core.data.Offset.offset(0.01));
            // double_col: (10.5+20.5+30.5) * 2 = 123.0
            assertThat(doubleSum).isCloseTo(123.0, org.assertj.core.data.Offset.offset(0.001));
            // bool_col: (true, false, true) * 2 = 4 trues
            assertThat(trueCount).isEqualTo(4);
        }
    }

    @Test
    void testTypedArraysAreSizedToRecordCount() throws Exception {
        Path filePath = Paths.get("src/test/resources/primitive_types_test.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns(
                     "int_col", "long_col", "float_col", "double_col", "bool_col", "string_col"))) {

            ColumnReader intReader = columns.getColumnReader("int_col");
            ColumnReader longReader = columns.getColumnReader("long_col");
            ColumnReader floatReader = columns.getColumnReader("float_col");
            ColumnReader doubleReader = columns.getColumnReader("double_col");
            ColumnReader boolReader = columns.getColumnReader("bool_col");
            ColumnReader stringReader = columns.getColumnReader("string_col");

            assertThat(columns.nextBatch()).isTrue();

            int count = intReader.getRecordCount();
            assertThat(count).isEqualTo(3);

            assertThat(intReader.getInts()).hasSize(count);
            assertThat(longReader.getLongs()).hasSize(count);
            assertThat(floatReader.getFloats()).hasSize(count);
            assertThat(doubleReader.getDoubles()).hasSize(count);
            assertThat(boolReader.getBooleans()).hasSize(count);

            assertThat(stringReader.getBinaries().length).isEqualTo(count);

            assertThat(intReader.getInts()).containsExactly(1, 2, 3);
            assertThat(doubleReader.getDoubles()).containsExactly(10.5, 20.5, 30.5);
        }
    }

    @Test
    void testNullsAcrossFileBoundary() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed_with_nulls.parquet");
        List<Path> files = List.of(filePath, filePath);

        int nullCount = 0;
        int rowCount = 0;

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("name"))) {

            ColumnReader nameReader = columns.getColumnReader("name");

            while (columns.nextBatch()) {
                int count = nameReader.getRecordCount();
                Validity validity = nameReader.getLeafValidity();

                for (int i = 0; i < count; i++) {
                    if (validity.isNull(i)) {
                        nullCount++;
                    }
                }
                rowCount += count;
            }
        }

        // 3 rows x 2 files = 6 rows, 1 null per file = 2 nulls
        assertThat(rowCount).isEqualTo(6);
        assertThat(nullCount).isEqualTo(2);
    }

    @Test
    void testSingleColumnSubset() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");
        List<Path> files = List.of(filePath, filePath, filePath);

        long idSum = 0;
        long rowCount = 0;

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            ColumnReader idReader = columns.getColumnReader("id");

            while (columns.nextBatch()) {
                int count = idReader.getRecordCount();
                long[] ids = idReader.getLongs();
                for (int i = 0; i < count; i++) {
                    idSum += ids[i];
                }
                rowCount += count;
            }
        }

        // 3 rows x 3 files = 9 rows
        assertThat(rowCount).isEqualTo(9);
        // (1+2+3) * 3 = 18
        assertThat(idSum).isEqualTo(18L);
    }

    @Test
    void testLayerCountIsZeroForFlat() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            ColumnReader reader = columns.getColumnReader("id");
            assertThat(reader.getLayerCount()).isEqualTo(0);
        }
    }

    /// `primitive_lists_test.parquet` row 2 has `int_list = []` (empty) and
    /// row 3 has `int_list = null`. The layer model encodes "empty" as
    /// equal-offsets at the REPEATED layer (`offsets[r+1] - offsets[r] == 0`)
    /// and "null" as a cleared validity bit; this pins that both states are
    /// reachable independently through the public `ColumnReader` API.
    @Test
    void testEmptyAndNullListsAreDistinguishable() throws Exception {
        Path filePath = Paths.get("src/test/resources/primitive_lists_test.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("int_list.list.element"))) {

            ColumnReader reader = columns.getColumnReader("int_list.list.element");
            assertThat(columns.nextBatch()).isTrue();
            assertThat(reader.getRecordCount()).isEqualTo(4);

            Validity listValidity = reader.getLayerValidity(0);
            int[] offsets = reader.getLayerOffsets(0);
            assertThat(offsets).hasSize(reader.getRecordCount() + 1);

            assertThat(listValidity.hasNulls()).isTrue();
            assertThat(listValidity.isNull(3)).as("row 3 is null list").isTrue();
            assertThat(listValidity.isNotNull(2)).as("row 2 is empty (present), not null").isTrue();

            assertThat(offsets[3] - offsets[2]).as("row 2 has zero items (empty)").isEqualTo(0);
            assertThat(offsets[4] - offsets[3]).as("row 3 has zero items (null)").isEqualTo(0);
            assertThat(offsets[1] - offsets[0]).as("row 0 has values").isGreaterThan(0);
            assertThat(offsets[2] - offsets[1]).as("row 1 has values").isGreaterThan(0);
        }
    }

    @Test
    void testGetLayerOffsetsThrowsBeforeNextBatch() throws Exception {
        Path filePath = Paths.get("src/test/resources/primitive_lists_test.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("int_list.list.element"))) {

            ColumnReader reader = columns.getColumnReader("int_list.list.element");
            assertThatThrownBy(() -> reader.getLayerOffsets(0))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("[primitive_lists_test.parquet] No batch available. Call ColumnReaders.nextBatch() first.");
        }
    }

    @Test
    void testGetLayerOffsetsThrowsForFlatColumn() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            ColumnReader reader = columns.getColumnReader("id");
            assertThat(columns.nextBatch()).isTrue();
            assertThatThrownBy(() -> reader.getLayerOffsets(0))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[plain_uncompressed.parquet: column 'id'] Layer 0 out of range [0, 0)");
        }
    }

    @Test
    void testGetLayerOffsetsThrowsForLayerOutOfRange() throws Exception {
        Path filePath = Paths.get("src/test/resources/primitive_lists_test.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("int_list.list.element"))) {

            ColumnReader reader = columns.getColumnReader("int_list.list.element");
            assertThat(columns.nextBatch()).isTrue();
            String outOfRange = "[primitive_lists_test.parquet: column 'int_list.list.element'] Layer 5 out of range [0, 1)";
            assertThatThrownBy(() -> reader.getLayerOffsets(5))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage(outOfRange);
            assertThatThrownBy(() -> reader.getLayerValidity(5))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage(outOfRange);
            assertThatThrownBy(() -> reader.getLayerKind(5))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage(outOfRange);
            assertThatThrownBy(() -> reader.getLayerKind(-1))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[primitive_lists_test.parquet: column 'int_list.list.element'] Layer -1 out of range [0, 1)");
        }
    }

    // ==================== Coordinated nextBatch() ====================

    @Test
    void testCoordinatedNextBatchAdvancesAllReadersInLockstep() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id", "value"))) {

            assertThat(columns.nextBatch()).isTrue();
            assertThat(columns.getRecordCount()).isEqualTo(3);
            // Per-reader counts also reflect the same batch.
            assertThat(columns.getColumnReader("id").getRecordCount()).isEqualTo(3);
            assertThat(columns.getColumnReader("value").getRecordCount()).isEqualTo(3);
            assertThat(columns.getColumnReader("id").getLongs()[0]).isEqualTo(1L);
            assertThat(columns.getColumnReader("value").getLongs()[0]).isEqualTo(100L);

            assertThat(columns.nextBatch()).isFalse();
        }
    }

    @Test
    void testCoordinatedNextBatchAcrossMultipleFiles() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");
        List<Path> files = List.of(filePath, filePath, filePath);

        long idSum = 0;
        long valueSum = 0;
        long rowCount = 0;

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(files));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id", "value"))) {

            while (columns.nextBatch()) {
                int count = columns.getRecordCount();
                long[] ids = columns.getColumnReader("id").getLongs();
                long[] values = columns.getColumnReader("value").getLongs();
                for (int i = 0; i < count; i++) {
                    idSum += ids[i];
                    valueSum += values[i];
                }
                rowCount += count;
            }
        }

        assertThat(rowCount).isEqualTo(9);
        assertThat(idSum).isEqualTo(18L);
        assertThat(valueSum).isEqualTo(1800L);
    }

    @Test
    void testGetRecordCountBeforeNextBatchThrows() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            assertThatThrownBy(columns::getRecordCount)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("[plain_uncompressed.parquet] No batch available. Call nextBatch() first.");
        }
    }

    @Test
    void testGetRecordCountAfterExhaustionThrows() throws Exception {
        Path filePath = Paths.get("src/test/resources/plain_uncompressed.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            assertThat(columns.nextBatch()).isTrue();
            assertThat(columns.nextBatch()).isFalse();

            // After exhaustion, getRecordCount() should fail rather than return a stale value.
            assertThatThrownBy(columns::getRecordCount)
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testCoordinatedNextBatchOnMultiRowGroupFile() throws Exception {
        // filter_pushdown_int.parquet has 3 row groups (id 1-100, 101-200, 201-300).
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {

            int batches = 0;
            long totalRows = 0;
            while (columns.nextBatch()) {
                batches++;
                totalRows += columns.getRecordCount();
            }
            assertThat(totalRows).isEqualTo(300);
            assertThat(batches).isGreaterThanOrEqualTo(1);
        }
    }

    // ==================== Multi-column alignment (#1062) ====================

    @Test
    void testCoordinatedNextBatchKeepsMixedWidthColumnsAligned() throws Exception {
        // Readers built separately batch at their own row boundaries, so pairing them reads
        // different rows from each. ColumnReaders carries that guarantee instead, and it has
        // to hold across batch and row-group boundaries for columns of different physical
        // widths — INT64 `id`/`value` alongside BYTE_ARRAY `label`.
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReaders columns = parquet.buildColumnReaders(
                             ColumnProjection.columns("id", "value", "label"))
                     .batchSize(7).build()) {

            ColumnReader idReader = columns.getColumnReader("id");
            ColumnReader valueReader = columns.getColumnReader("value");
            ColumnReader labelReader = columns.getColumnReader("label");

            int batches = 0;
            long totalRows = 0;
            while (columns.nextBatch()) {
                int count = columns.getRecordCount();
                assertThat(idReader.getRecordCount()).isEqualTo(count);
                assertThat(valueReader.getRecordCount()).isEqualTo(count);
                assertThat(labelReader.getRecordCount()).isEqualTo(count);

                long[] ids = idReader.getLongs();
                long[] values = valueReader.getLongs();
                String[] labels = labelReader.getStrings();
                for (int i = 0; i < count; i++) {
                    assertThat(values[i]).isEqualTo(ids[i]);
                    assertThat(labels[i]).isEqualTo(expectedLabel(ids[i]));
                }

                batches++;
                totalRows += count;
            }

            assertThat(batches).isGreaterThan(1);
            assertThat(totalRows).isEqualTo(300);
        }
    }

    @Test
    void testCoordinatedNextBatchKeepsFilteredColumnsAligned() throws Exception {
        // #1062 in miniature: a filtered read of several columns must return every matching
        // row of every column, paired row for row. The batch size is small enough that the
        // match set spans many batches and a row-group boundary, and the predicate column is
        // not projected, so it is decoded to evaluate the filter but never exposed.
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReaders columns = parquet.buildColumnReaders(
                             ColumnProjection.columns("value", "label"))
                     .filter(FilterPredicate.gt("id", 120L))
                     .batchSize(7).build()) {

            ColumnReader valueReader = columns.getColumnReader("value");
            ColumnReader labelReader = columns.getColumnReader("label");

            int batches = 0;
            long totalRows = 0;
            while (columns.nextBatch()) {
                int count = columns.getRecordCount();
                assertThat(valueReader.getRecordCount()).isEqualTo(count);
                assertThat(labelReader.getRecordCount()).isEqualTo(count);

                long[] values = valueReader.getLongs();
                String[] labels = labelReader.getStrings();
                for (int i = 0; i < count; i++) {
                    assertThat(values[i]).isGreaterThan(120L);
                    assertThat(labels[i]).isEqualTo(expectedLabel(values[i]));
                }

                batches++;
                totalRows += count;
            }

            assertThat(batches).isGreaterThan(1);
            assertThat(totalRows).isEqualTo(180); // id 121..300
        }
    }

    @Test
    void testSelectiveFilterReturnsNoEmptyBatch() throws Exception {
        // ids 150..152 lie inside one row group of 100 rows, which statistics cannot prune, so
        // at batch size 7 its decoded rows span 15 batches, of which the filter keeps rows in one
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("id", "value"))
                     .filter(FilterPredicate.and(FilterPredicate.gtEq("id", 150L), FilterPredicate.lt("id", 153L)))
                     .batchSize(7).build()) {

            ColumnReader idReader = columns.getColumnReader("id");
            List<Integer> counts = new ArrayList<>();
            List<Long> ids = new ArrayList<>();
            while (columns.nextBatch()) {
                counts.add(columns.getRecordCount());
                long[] batch = idReader.getLongs();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    ids.add(batch[i]);
                }
            }

            assertThat(counts).allMatch(count -> count > 0);
            assertThat(ids).containsExactly(150L, 151L, 152L);
        }
    }

    @Test
    void testSelectiveFilterReturnsNoEmptyBatchOnSingleColumn() throws Exception {
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReader value = parquet.buildColumnReader("value")
                     .filter(FilterPredicate.and(FilterPredicate.gtEq("id", 150L), FilterPredicate.lt("id", 153L)))
                     .batchSize(7).build()) {

            List<Integer> counts = new ArrayList<>();
            int rows = 0;
            while (value.nextBatch()) {
                counts.add(value.getRecordCount());
                rows += value.getRecordCount();
            }

            assertThat(counts).allMatch(count -> count > 0);
            assertThat(rows).isEqualTo(3);
        }
    }

    @Test
    void testSelectiveFilterReturnsNoEmptyBatchOfNestedColumn() throws Exception {
        // the first row group's three rows are one batch each at batch size 1; the filter keeps
        // only the second, so the list column's first and third batches compact to no record
        Path filePath = Paths.get("src/test/resources/filter_pushdown_list.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReader scores = parquet.buildColumnReader("scores.list.element")
                     .filter(FilterPredicate.eq("id", 2))
                     .batchSize(1).build()) {

            List<Integer> counts = new ArrayList<>();
            List<Integer> values = new ArrayList<>();
            while (scores.nextBatch()) {
                counts.add(scores.getRecordCount());
                int[] batch = scores.getInts();
                for (int i = 0; i < scores.getValueCount(); i++) {
                    values.add(batch[i]);
                }
            }

            assertThat(counts).containsExactly(1);
            assertThat(values).containsExactly(5, 15);
        }
    }

    @Test
    void testSelectiveFilterPassesOverEmptyBatchesAcrossFiles() throws Exception {
        // in each file the filter keeps ids 50 and 51 of the first row group, and statistics
        // prune the others, so the batches from id 52 of the first file to id 49 of the second
        // are all passed over in one advance that crosses into the second file
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(filePath, filePath)));
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("id", "value"))
                     .filter(FilterPredicate.and(FilterPredicate.gtEq("id", 50L), FilterPredicate.lt("id", 52L)))
                     .batchSize(7).build()) {

            ColumnReader idReader = columns.getColumnReader("id");
            List<Integer> counts = new ArrayList<>();
            List<Long> ids = new ArrayList<>();
            while (columns.nextBatch()) {
                counts.add(columns.getRecordCount());
                long[] batch = idReader.getLongs();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    ids.add(batch[i]);
                }
            }

            assertThat(counts).allMatch(count -> count > 0);
            assertThat(ids).containsExactly(50L, 51L, 50L, 51L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void testMemberRefusesToAdvanceAndLeavesTheGroupWhereItWas(boolean filtered) throws Exception {
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath))) {
            ParquetFileReader.ColumnReadersBuilder builder = parquet
                    .buildColumnReaders(ColumnProjection.columns("id", "label"))
                    .batchSize(7);
            if (filtered) {
                builder.filter(FilterPredicate.gt("id", 0L));
            }
            try (ColumnReaders columns = builder.build()) {
                assertMemberRefusesToAdvance(columns);
            }
        }
    }

    private static void assertMemberRefusesToAdvance(ColumnReaders columns) throws Exception {
        ColumnReader idReader = columns.getColumnReader("id");
        ColumnReader labelReader = columns.getColumnReader("label");

        assertThatThrownBy(idReader::nextBatch)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("[filter_pushdown_int.parquet] ColumnReader 'id' belongs to a ColumnReaders group: advance the group"
                        + " with ColumnReaders.nextBatch()");

        assertThat(columns.nextBatch()).isTrue();
        assertThatThrownBy(labelReader::nextBatch)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("[filter_pushdown_int.parquet] ColumnReader 'label' belongs to a ColumnReaders group:"
                        + " advance the group"
                        + " with ColumnReaders.nextBatch()");

        assertThat(idReader.getLongs()).containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L);
        assertThat(labelReader.getStrings())
                .containsExactly("rg1_1", "rg1_2", "rg1_3", "rg1_4", "rg1_5", "rg1_6", "rg1_7");
    }

    @Test
    void testGroupHasNoBatchOnceExhausted() throws Exception {
        // 300 rows in batches of 7 end on a batch of 6; past the end the group has no batch.
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("id", "value"))
                     .batchSize(7).build()) {

            ColumnReader idReader = columns.getColumnReader("id");
            int lastCount = 0;
            while (columns.nextBatch()) {
                assertThat(idReader.getRecordCount()).isEqualTo(columns.getRecordCount());
                lastCount = columns.getRecordCount();
            }
            assertThat(lastCount).isEqualTo(6);

            assertThatThrownBy(columns::getRecordCount)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("[filter_pushdown_int.parquet] No batch available. Call nextBatch() first.");
            assertThatThrownBy(idReader::getRecordCount)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("[filter_pushdown_int.parquet] No batch available. Call ColumnReaders.nextBatch() first.");
        }
    }

    @Test
    void testNestedAndFlatMembersStayAligned() throws Exception {
        // primitive_lists_test.parquet: id 1..4, int_list [1,2,3], [10,20], [], null.
        Path filePath = Paths.get("src/test/resources/primitive_lists_test.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReaders columns = parquet.buildColumnReaders(
                             ColumnProjection.columns("id", "int_list.list.element"))
                     .batchSize(1).build()) {

            ColumnReader idReader = columns.getColumnReader("id");
            ColumnReader listReader = columns.getColumnReader("int_list.list.element");

            int[][] expectedLists = { { 1, 2, 3 }, { 10, 20 }, {}, {} };
            for (int row = 0; row < 4; row++) {
                assertThat(columns.nextBatch()).isTrue();

                assertThat(idReader.getInts()).containsExactly(row + 1);
                assertThat(listReader.getRecordCount()).isEqualTo(1);
                assertThat(listReader.getValueCount()).isEqualTo(expectedLists[row].length);
                assertThat(Arrays.copyOf(listReader.getInts(), listReader.getValueCount()))
                        .containsExactly(expectedLists[row]);
                assertThat(listReader.getLayerValidity(0).isNull(0)).isEqualTo(row == 3);
            }
            assertThat(columns.nextBatch()).isFalse();
        }
    }

    @Test
    void testFilteredSingleColumnReaderRejectsAGroupName() throws Exception {
        Path filePath = Paths.get("src/test/resources/primitive_lists_test.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath))) {
            assertThatThrownBy(() -> parquet.buildColumnReader("int_list")
                    .filter(FilterPredicate.gt("id", 0))
                    .build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Column not found: int_list");
        }
    }

    @Test
    void testClosingAMemberLeavesTheGroupOpen() throws Exception {
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("id", "value"))
                     .batchSize(7).build()) {

            ColumnReader idReader = columns.getColumnReader("id");
            assertThat(columns.nextBatch()).isTrue();

            idReader.close();

            assertThat(columns.nextBatch()).isTrue();
            assertThat(idReader.getLongs()).containsExactly(8L, 9L, 10L, 11L, 12L, 13L, 14L);

            columns.close();

            assertThatThrownBy(columns::nextBatch)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("The read is closed");
        }
    }

    @Test
    void testSingleReaderCannotAdvanceOnceClosed() throws Exception {
        Path filePath = Paths.get("src/test/resources/filter_pushdown_int.parquet");

        try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(filePath));
             ColumnReader idReader = parquet.buildColumnReader("id").batchSize(7).build()) {

            assertThat(idReader.nextBatch()).isTrue();

            idReader.close();

            assertThatThrownBy(idReader::nextBatch)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("The read is closed");
        }
    }

    /// A mistake names the read's first file before the first batch, and the last batch's file once
    /// the read is exhausted, on the group and on its members alike.
    @Test
    void aMistakeNamesTheFileOfTheLastBatch(@TempDir Path tempDir) throws Exception {
        Path source = Paths.get("src/test/resources/plain_uncompressed.parquet");
        Path first = Files.copy(source, tempDir.resolve("part-0.parquet"));
        Path second = Files.copy(source, tempDir.resolve("part-1.parquet"));
        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(InputFile.ofPaths(List.of(first, second)));
             ColumnReaders columns = parquet.columnReaders(ColumnProjection.columns("id"))) {
            ColumnReader id = columns.getColumnReader("id");
            assertThatThrownBy(columns::getRecordCount)
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage("[part-0.parquet] No batch available. Call nextBatch() first.");
            assertThatThrownBy(() -> columns.getColumnReader("x"))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[part-0.parquet] Field 'x' not in projection");
            while (columns.nextBatch()) {
                // drain both files
            }
            assertThatThrownBy(columns::getRecordCount)
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage("[part-1.parquet] No batch available. Call nextBatch() first.");
            assertThatThrownBy(id::getLongs)
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage("[part-1.parquet] No batch available. Call ColumnReaders.nextBatch() first.");
            assertThatThrownBy(() -> columns.getColumnReader(1))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[part-1.parquet] Column index 1 is out of bounds for a projection of 1 column");
        }
    }

    /// `filter_pushdown_int.parquet` labels every row `rg<N>_<id>`, `N` being its 1-based
    /// hundred, so a label identifies the exact row its neighbours must have come from.
    private static String expectedLabel(long id) {
        return "rg" + ((id - 1) / 100 + 1) + "_" + id;
    }
}
