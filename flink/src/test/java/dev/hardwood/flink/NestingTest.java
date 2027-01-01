/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.Timeout.ThreadMode;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;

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

    /// A list of dictionary-encoded strings whose first batches hold no element at all, then some.
    @Test
    @Timeout(value = 60, threadMode = ThreadMode.SEPARATE_THREAD)
    void readsDictionaryEncodedStringsAfterBatchesWithoutElements() throws IOException {
        Path strings = dir.resolve("strings.parquet");
        FileSchema schema = FileSchema.builder("strings")
                .list("tags", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.string(), RepetitionType.OPTIONAL))
                .build();
        List<String> expected = new ArrayList<>();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(strings), schema)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < 200; i++) {
                String tag = i < 100 ? null : "t" + i % 3;
                rows.writeRow(row -> row.setList("tags", tags -> {
                    if (tag != null) {
                        tags.addString(tag);
                    }
                }));
                expected.add(tag == null ? "([])" : "([" + tag + "])");
            }
        }
        RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("tags", DataTypes.ARRAY(DataTypes.STRING()))).getLogicalType();
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .batchSize(10)
                .build();
        assertThat(Rows.read(format, rowType, Rows.splits(strings.toFile(), 1))).isEqualTo(expected);
    }

    /// The nested fields the row type leaves out hold no readable data, so the read succeeds only without them.
    @Test
    void readsOnlyTheNestedFieldsOfTheRowType() throws IOException {
        Path nested = dir.resolve("undeclared.parquet");
        FileSchema schema = FileSchema.builder("undeclared")
                .struct("s", RepetitionType.OPTIONAL, s -> s.primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)
                        .primitive("broken", PhysicalType.INT64, RepetitionType.OPTIONAL))
                .list("l", RepetitionType.OPTIONAL, e -> e.struct(RepetitionType.OPTIONAL,
                        s -> s.primitive("broken", PhysicalType.INT64, RepetitionType.OPTIONAL)
                                .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(nested), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setStruct("s", s -> s.setInt("a", 1).setLong("broken", 1))
                    .setList("l", l -> l.addStruct(s -> s.setInt("a", 2).setLong("broken", 2)).addNull()));
            rows.writeRow(row -> row.setNull("s").setNull("l"));
        }
        overwriteColumns(nested, "broken");
        RowType declared = (RowType) DataTypes.ROW(
                DataTypes.FIELD("s", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))),
                DataTypes.FIELD("l", DataTypes.ARRAY(DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))))).getLogicalType();
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(declared, InternalTypeInfo.of(declared)).build();
        assertThat(Rows.read(format, declared, Rows.splits(nested.toFile(), 1))).containsExactly("((1), [(2), null])", "(null, null)");
    }

    /// Overwrites the chunks of every column whose path ends with `name` in `file`.
    private static void overwriteColumns(Path file, String name) throws IOException {
        List<ColumnChunk> chunks = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            reader.getFileMetaData().rowGroups().forEach(rowGroup -> chunks.addAll(rowGroup.columns()));
        }
        chunks.removeIf(chunk -> !chunk.metaData().pathInSchema().leafName().equals(name));
        assertThat(chunks).hasSize(2);
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            for (ColumnChunk chunk : chunks) {
                byte[] garbage = new byte[Math.toIntExact(chunk.metaData().totalCompressedSize())];
                Arrays.fill(garbage, (byte) 0xFF);
                channel.write(ByteBuffer.wrap(garbage), chunk.chunkStartOffset());
            }
        }
    }

    /// The file's fields as Flink types, in the file's order.
    private static RowType fileType() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            return FlinkColumns.of(reader.getFileSchema());
        }
    }

    /// Compares with the rows Flink's `parquet` reads as the file's own type, taken by name
    /// ([Rows#toString(Object, LogicalType, LogicalType)]): it fails on a nested row whose field
    /// order changes the type at a position.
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
