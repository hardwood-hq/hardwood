/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.SchemaNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The generic decode of a leaf inside a struct, list or map, which every nested flyweight's
/// `getValue` reaches through [NestedBatchIndex#decodeLeaf].
class NestedBatchIndexDecodeTest {

    private static final LogicalType INT_8 = LogicalType.intType(8, true);

    @Test
    void leafInsideItsAnnotationIsNarrowed() {
        NestedBatchIndex batch = int8Batch(-128, 127);

        assertThat(batch.decodeLeaf(0, 0, leaf())).isEqualTo((byte) -128);
        assertThat(batch.decodeLeaf(0, 1, leaf())).isEqualTo((byte) 127);
    }

    /// A value past its annotation fails naming the file and the column it was read from.
    @Test
    void leafPastItsAnnotationIsRefusedWithItsColumn() {
        NestedBatchIndex batch = int8Batch(300);

        assertThatThrownBy(() -> batch.decodeLeaf(0, 0, leaf()))
                .isExactlyInstanceOf(ParquetReadException.class)
                .hasMessage("[nested.parquet: column 's.i8'] The INT_8 value 300 lies outside its range, "
                        + "which holds -128 to 127");
    }

    /// A nested column can hold more leaves than a batch has rows, past the all-present sentinel
    /// the flyweights test a value against; a column without nulls then gets an all-set validity
    /// of its own size.
    @Test
    void aColumnOfMoreLeavesThanTheSentinelHoldsIsAllPresentToItsLastLeaf() {
        int leaves = RowReaderImpl.ALL_PRESENT.length * 64 + 1_000;
        NestedColumnBatch col = new NestedColumnBatch();
        col.values = new int[leaves];
        col.recordCount = 1;
        col.realView = new NestedLevelComputer.RealView(new int[][]{ { 0, leaves } }, new long[1][], null, leaves);
        col.fileName = "nested.parquet";
        ColumnSchema schema = new ColumnSchema(FieldPath.of("l", "list", "element"), PhysicalType.INT32,
                RepetitionType.REQUIRED, null, 0, 1, 1, null, null);
        NestedBatchIndex batch = NestedBatchIndex.buildFromBatches(new NestedColumnBatch[]{ col },
                new ColumnSchema[]{ schema }, new NestedLevelComputer.Layers[]{
                        NestedLevelComputer.Layers.of(new LayerKind[]{ LayerKind.REPEATED }, new int[]{ 0 }) },
                null, new TopLevelFieldMap.SiblingCheck[0]);

        int last = leaves - 1;
        assertThat(batch.presence[0][last >>> 6] & (1L << last)).isNotZero();
        assertThat(batch.isElementNull(0, last)).isFalse();
    }

    private static SchemaNode.PrimitiveNode leaf() {
        return new SchemaNode.PrimitiveNode(new ColumnSchema(FieldPath.of("i8"), PhysicalType.INT32,
                RepetitionType.REQUIRED, null, 0, 0, 0, INT_8, null));
    }

    private static NestedBatchIndex int8Batch(int... values) {
        NestedColumnBatch col = new NestedColumnBatch();
        NestedLevelComputer.Layers layers = NestedLevelComputer.Layers.of(new LayerKind[0], new int[0]);
        col.values = values;
        col.recordCount = values.length;
        col.realView = NestedLevelComputer.realView(new int[values.length], null, values.length, values.length, 0, false,
                0, layers);
        col.fileName = "nested.parquet";
        ColumnSchema schema = new ColumnSchema(FieldPath.of("s", "i8"), PhysicalType.INT32,
                RepetitionType.REQUIRED, null, 0, 0, 0, INT_8, null);
        return NestedBatchIndex.buildFromBatches(new NestedColumnBatch[] { col }, new ColumnSchema[] { schema },
                new NestedLevelComputer.Layers[] { layers }, null, new TopLevelFieldMap.SiblingCheck[0]);
    }
}
