/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.schema.ColumnSchema;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A read decodes a column through levels exactly when the column repeats: it is started with a
/// column's layers where the column repeats and without them where it does not, and refused
/// otherwise.
class ColumnContextTest {

    private static final NestedLevelComputer.Layers LIST =
            NestedLevelComputer.Layers.of(new LayerKind[]{ LayerKind.REPEATED }, new int[]{ 0 });

    @Test
    void aColumnWithoutRepetitionIsNotDecodedThroughLevels() {
        ColumnSchema flat = new ColumnSchema(FieldPath.of("a"), PhysicalType.INT64, RepetitionType.REQUIRED, null, 0,
                0, 0, null, null);

        assertThatThrownBy(() -> new ColumnContext(new ColumnSchema[]{ flat }, new BatchValueForm[1], List.of(LIST),
                null, false))
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column 'a' is decoded through levels, but has a maximum repetition level of 0");
    }

    @Test
    void aColumnWithRepetitionIsDecodedThroughLevels() {
        ColumnSchema repeated = new ColumnSchema(FieldPath.of("a", "list", "element"), PhysicalType.INT64,
                RepetitionType.REQUIRED, null, 0, 1, 1, null, null);

        assertThatThrownBy(() -> new ColumnContext(new ColumnSchema[]{ repeated }, new BatchValueForm[1],
                Arrays.asList((NestedLevelComputer.Layers) null), null, false))
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column 'a.list.element' is not decoded through levels, but has a maximum repetition "
                        + "level of 1");
    }
}
