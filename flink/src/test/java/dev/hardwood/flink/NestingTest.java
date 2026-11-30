/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;

import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;
import dev.hardwood.reader.ParquetFileReader;

import static org.assertj.core.api.Assertions.assertThat;

/// Reads the [NestingFixture] through Flink's `parquet` format and through
/// [HardwoodParquetInputFormat] and compares the rows.
class NestingTest {

    @TempDir
    static Path dir;

    private static Path file;

    @BeforeAll
    static void writeFixture() throws IOException {
        file = dir.resolve("nesting.parquet");
        NestingFixture.write(file);
    }

    @Test
    void readsEveryNestingLikeFlinkParquet() throws IOException {
        RowType rowType = fileType();
        assertThat(rowType.getFieldNames()).containsExactly("id", "grid", "people", "scores", "index", "layers", "point", "ids");
        assertReadsLikeFlinkParquet(rowType);
    }

    @Test
    void matchesRowFieldsByNameAtEveryLevel() throws IOException {
        RowType rowType = (RowType) DataTypes.ROW(
                DataTypes.FIELD("people", DataTypes.ARRAY(DataTypes.ROW(
                        DataTypes.FIELD("tags", DataTypes.ARRAY(DataTypes.STRING())),
                        DataTypes.FIELD("age", DataTypes.INT()),
                        DataTypes.FIELD("name", DataTypes.STRING())))),
                DataTypes.FIELD("index", DataTypes.MAP(DataTypes.STRING(), DataTypes.ROW(
                        DataTypes.FIELD("kv", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT())),
                        DataTypes.FIELD("missing", DataTypes.STRING())))),
                DataTypes.FIELD("point", DataTypes.ROW(
                        DataTypes.FIELD("inner", DataTypes.ROW(DataTypes.FIELD("absent", DataTypes.INT())))))).getLogicalType();
        assertReadsLikeFlinkParquet(rowType);
    }

    /// The file's fields as Flink types, in the file's order.
    private static RowType fileType() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            return FlinkColumns.of(reader.getFileSchema());
        }
    }

    /// Compares with the rows Flink's `parquet` reads as the file's own type, which matches the
    /// fields of a nested row by position, taken by name ([Rows#toString(Object, LogicalType, LogicalType)]).
    private static void assertReadsLikeFlinkParquet(RowType rowType) throws IOException {
        RowType fileType = fileType();
        List<String> expected = Rows.read(DifferentialTest.flinkParquet(fileType), fileType, Rows.splits(file.toFile(), 1), rowType);
        assertThat(expected).hasSize(NestingFixture.ROWS);
        HardwoodParquetInputFormat hardwood = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).build();
        Rows.assertSameRows(Rows.read(hardwood, rowType, Rows.splits(file.toFile(), 1)), expected);
        for (int batchSize : new int[]{ 1, 3, 7 }) {
            HardwoodParquetInputFormat small = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                    .batchSize(batchSize)
                    .build();
            List<FileSourceSplit> splits = Rows.splits(file.toFile(), 3);
            Rows.assertSameRows(Rows.read(small, rowType, splits), expected);
        }
    }
}
