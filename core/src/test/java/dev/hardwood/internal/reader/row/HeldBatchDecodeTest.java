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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The generic decode of a leaf inside a struct, list or map, which every nested flyweight's
/// `getValue` reaches through [HeldBatch#decodeLeaf].
class HeldBatchDecodeTest {

    private static final LogicalType INT_8 = LogicalType.intType(8, true);

    @Test
    void leafInsideItsAnnotationIsNarrowed() {
        HeldBatch batch = int8Batch(-128, 127);

        assertThat(batch.decodeLeaf(0, 0)).isEqualTo((byte) -128);
        assertThat(batch.decodeLeaf(0, 1)).isEqualTo((byte) 127);
    }

    /// A value past its annotation fails naming the file and the column it was read from.
    @Test
    void leafPastItsAnnotationIsRefusedWithItsColumn() {
        HeldBatch batch = int8Batch(300);

        assertThatThrownBy(() -> batch.decodeLeaf(0, 0))
                .isExactlyInstanceOf(ParquetReadException.class)
                .hasMessage("[nested.parquet: column 's.i8'] The INT_8 value 300 lies outside its range, "
                        + "which holds -128 to 127");
    }

    private static HeldBatch int8Batch(int... values) {
        NestedColumnBatch col = new NestedColumnBatch();
        NestedLevelComputer.Layers layers = NestedLevelComputer.Layers.of(new LayerKind[0], new int[0]);
        col.values = values;
        col.recordCount = values.length;
        col.realView = NestedLevelComputer.realView(new int[values.length], null, values.length, values.length, 0, false,
                0, layers);
        col.fileName = "nested.parquet";
        ColumnSchema schema = new ColumnSchema(FieldPath.of("s", "i8"), PhysicalType.INT32,
                RepetitionType.REQUIRED, null, 0, 0, 0, INT_8, null);
        return HeldBatch.of(new NestedColumnBatch[] { col }, new ColumnSchema[] { schema },
                new LeafKind[] { LeafKind.of(schema) }, new NestedLevelComputer.Layers[] { layers }, null, new TopLevelFieldMap.SiblingCheck[0]);
    }
}
