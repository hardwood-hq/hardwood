/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.CheckpointedPosition;
import org.apache.flink.connector.file.src.util.RecordAndPosition;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.flink.internal.Filter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HardwoodParquetInputFormatTest {

    private static final File RESOURCES = new File("../core/src/test/resources");

    @Test
    void rejectsUnsupportedTypeAtAnyDepth() {
        RowType rowType = rowType(DataTypes.FIELD("mylist",
                DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(), DataTypes.ROW(DataTypes.FIELD("i", DataTypes.INTERVAL(DataTypes.MONTH())))))));
        assertThatThrownBy(() -> HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Flink type INTERVAL MONTH is not supported");
    }

    @Test
    void rejectsNonPositiveBatchSize() {
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        assertThatThrownBy(() -> HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).batchSize(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("batchSize must be positive: 0");
    }

    @Test
    void rejectsColumnOfAnotherType() {
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.INT()));
        assertThatThrownBy(() -> read(rowType, "bloom_filter_multi_rg_test.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column id of type INT64 cannot be read as Flink type INT");
    }

    @Test
    void rejectsRepeatedFieldReadAsRow() {
        RowType rowType = rowType(DataTypes.FIELD("foo", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))));
        assertThatThrownBy(() -> read(rowType, "unannotated_repeated_group_test.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field foo is repeated and cannot be read as Flink type ROW<`a` INT>");
    }

    @Test
    void rejectsGroupReadAsPrimitive() {
        RowType rowType = rowType(DataTypes.FIELD("mylist", DataTypes.ARRAY(DataTypes.INT())));
        assertThatThrownBy(() -> read(rowType, "list_of_lists_modern_test.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field mylist.list.element is a group and cannot be read as Flink type INT");
    }

    @Test
    void restoresAfterTheCheckpointedRows() throws Exception {
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        FileSourceSplit split = Rows.splits(new File(RESOURCES, "bloom_filter_multi_rg_test.parquet"), 1).get(0)
                .updateWithCheckpointedPosition(new CheckpointedPosition(CheckpointedPosition.NO_OFFSET, 456));
        try (BulkFormat.Reader<RowData> reader = format(rowType).restoreReader(new Configuration(), split)) {
            BulkFormat.RecordIterator<RowData> batch = reader.readBatch();
            RecordAndPosition<RowData> first = batch.next();
            assertThat(first.getRecord().getLong(0)).isEqualTo(456L);
            assertThat(first.getRecordSkipCount()).isEqualTo(457L);
            long last = first.getRecord().getLong(0);
            long rows = 1;
            for (; batch != null; batch = reader.readBatch()) {
                for (RecordAndPosition<RowData> record = batch.next(); record != null; record = batch.next()) {
                    last = record.getRecord().getLong(0);
                    rows++;
                }
                batch.releaseBatch();
            }
            assertThat(rows).isEqualTo(1000 - 456);
            assertThat(last).isEqualTo(999L);
        }
    }

    @Test
    void returnsOnlyTheRowsOfAPushedFilter(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("filters.parquet");
        FilterFixture.write(file);
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()), DataTypes.FIELD("i", DataTypes.INT()));
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .filters(List.of(new Filter.Comparison("i", Filter.Op.GT, 50)))
                .build();
        List<String> expected = new ArrayList<>();
        for (int id = 0; id < FilterFixture.ROWS; id++) {
            if (id % 17 != 0 && id / 10 > 50) {
                expected.add("(" + id + ", " + id / 10 + ")");
            }
        }
        assertThat(Rows.read(format, rowType, Rows.splits(file.toFile(), 3))).isEqualTo(expected);

        FileSourceSplit split = Rows.splits(file.toFile(), 1).get(0)
                .updateWithCheckpointedPosition(new CheckpointedPosition(CheckpointedPosition.NO_OFFSET, 100));
        List<String> restored = new ArrayList<>();
        try (BulkFormat.Reader<RowData> reader = format.restoreReader(new Configuration(), split)) {
            for (BulkFormat.RecordIterator<RowData> batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                for (RecordAndPosition<RowData> record = batch.next(); record != null; record = batch.next()) {
                    restored.add(Rows.toString(record.getRecord(), rowType));
                }
                batch.releaseBatch();
            }
        }
        assertThat(restored).isEqualTo(expected.subList(100, expected.size()));
    }

    private static List<String> read(RowType rowType, String fixture) throws Exception {
        return Rows.read(format(rowType), rowType, Rows.splits(new File(RESOURCES, fixture), 1));
    }

    private static HardwoodParquetInputFormat format(RowType rowType) {
        return HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).build();
    }

    private static RowType rowType(DataTypes.Field... fields) {
        return (RowType) DataTypes.ROW(fields).getLogicalType();
    }
}
