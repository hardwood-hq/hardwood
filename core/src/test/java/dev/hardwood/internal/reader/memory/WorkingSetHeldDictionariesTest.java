/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.memory;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Checks which dictionaries a column's working set counts together: those of the row groups one
/// batch holds rows of, charged through handles bound to each row group, in either order.
class WorkingSetHeldDictionariesTest {

    /// An `INT64` dictionary of this many bytes holds as many bytes of entries, and its parse
    /// holds the page's bytes again.
    private static final int PAGE_BYTES = 10_000;
    private static final int ENTRIES = PAGE_BYTES / Long.BYTES;

    @Test
    void rowGroupsOneBatchHoldsCountTogether() {
        WorkingSet.Column column = column(3L * PAGE_BYTES - 1);

        column.inRowGroup(0, 100).dictionary(ENTRIES, PAGE_BYTES);
        assertThatThrownBy(() -> column.inRowGroup(0, 200).dictionary(ENTRIES, PAGE_BYTES))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary page needs 20000 bytes to decode, which takes the read's working set to "
                        + "30000 bytes, more than its limit of 29999 (hardwood.internal.maxWorkingSetBytes)");
    }

    @Test
    void rowGroupsOneBatchHoldsCountTogetherInEitherOrder() {
        WorkingSet.Column column = column(3L * PAGE_BYTES - 1);

        column.inRowGroup(0, 200).dictionary(ENTRIES, PAGE_BYTES);
        assertThatThrownBy(() -> column.inRowGroup(0, 100).dictionary(ENTRIES, PAGE_BYTES))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary page needs 20000 bytes to decode, which takes the read's working set to "
                        + "30000 bytes, more than its limit of 29999 (hardwood.internal.maxWorkingSetBytes)");
    }

    /// Row group 3 starts a batch past row group 1's rows, and row group 2 shares row group 1's
    /// batch: charged 1, 3, 2, the batch of rows 0 to 150 still counts row groups 1 and 2 together.
    @Test
    void rowGroupsChargedOutOfRowOrderCountAsInRowOrder() {
        WorkingSet.Column column = column(3L * PAGE_BYTES - 1);

        column.inRowGroup(0, 100).dictionary(ENTRIES, PAGE_BYTES);
        column.inRowGroup(150, 300).dictionary(1, Long.BYTES);
        assertThatThrownBy(() -> column.inRowGroup(0, 200).dictionary(ENTRIES, PAGE_BYTES))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary page needs 20000 bytes to decode, which takes the read's working set to "
                        + "30000 bytes, more than its limit of 29999 (hardwood.internal.maxWorkingSetBytes)");
    }

    /// Row group 2 is charged last, but the batch starting at row 150 holds row groups 2 and 3:
    /// charging row group 2 counts row group 3's dictionary, charged before it, with its own.
    @Test
    void laterRowGroupChargedFirstCountsWithEarlierOne() {
        WorkingSet.Column column = column(3L * PAGE_BYTES - 1);

        column.inRowGroup(0, 100).dictionary(ENTRIES, PAGE_BYTES);
        column.inRowGroup(150, 300).dictionary(ENTRIES, PAGE_BYTES);
        assertThatThrownBy(() -> column.inRowGroup(100, 200).dictionary(ENTRIES, PAGE_BYTES))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary page needs 20000 bytes to decode, which takes the read's working set to "
                        + "30000 bytes, more than its limit of 29999 (hardwood.internal.maxWorkingSetBytes)");
    }

    /// Letting go of the dictionaries before row 100 keeps row group 1's, whose rows reach into the
    /// batch starting at row 150.
    @Test
    void droppingKeepsDictionariesALaterBatchHolds() {
        WorkingSet set = new WorkingSet(1, 3L * PAGE_BYTES - 1);
        WorkingSet.Column column = set.column(0, SCHEMA, BatchValueForm.of(SCHEMA));

        column.inRowGroup(0, 200).dictionary(ENTRIES, PAGE_BYTES);
        set.dropHeldDictionariesBefore(100);
        assertThatThrownBy(() -> column.inRowGroup(150, 300).dictionary(ENTRIES, PAGE_BYTES))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary page needs 20000 bytes to decode, which takes the read's working set to "
                        + "30000 bytes, more than its limit of 29999 (hardwood.internal.maxWorkingSetBytes)");
    }

    /// A dictionary refused is held by no batch: row group 1's, read after row group 2's was
    /// refused, counts alone though one batch holds rows of both.
    @Test
    void refusedDictionaryIsNotCountedWithEarlierRowGroups() {
        WorkingSet.Column column = column(3L * PAGE_BYTES - 1);

        assertThatThrownBy(() -> column.inRowGroup(0, 200).dictionary(2 * ENTRIES, 2 * PAGE_BYTES))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Dictionary page needs 40000 bytes to decode, which takes the read's working set to "
                        + "40000 bytes, more than its limit of 29999 (hardwood.internal.maxWorkingSetBytes)");
        assertThatCode(() -> column.inRowGroup(0, 100).dictionary(ENTRIES, PAGE_BYTES)).doesNotThrowAnyException();
    }

    @Test
    void rowGroupStartingItsOwnBatchCountsAlone() {
        WorkingSet.Column column = column(2L * PAGE_BYTES);

        column.inRowGroup(0, 100).dictionary(ENTRIES, PAGE_BYTES);
        assertThatCode(() -> column.inRowGroup(100, 200).dictionary(ENTRIES, PAGE_BYTES))
                .doesNotThrowAnyException();
    }

    @Test
    void dictionaryOutsideRowGroupCountsAlone() {
        WorkingSet.Column column = column(2L * PAGE_BYTES);

        column.dictionary(ENTRIES, PAGE_BYTES);
        assertThatCode(() -> column.dictionary(ENTRIES, PAGE_BYTES)).doesNotThrowAnyException();
    }

    private static final ColumnSchema SCHEMA = new ColumnSchema(FieldPath.of("c"), PhysicalType.INT64,
            RepetitionType.REQUIRED, null, 0, 0, 0, null, null);

    private static WorkingSet.Column column(long limit) {
        return new WorkingSet(1, limit).column(0, SCHEMA, BatchValueForm.of(SCHEMA));
    }
}
