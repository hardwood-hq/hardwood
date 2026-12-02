/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;

import static org.assertj.core.api.Assertions.assertThat;

/// Row-set correctness when statistics prove row groups match a filter in full.
///
/// `filter_pushdown_int.parquet` holds `id`/`value` 1–300 across three row groups
/// (1–100, 101–200, 201–300) with statistics, so threshold sweeps cross every
/// configuration of dropped, partially-matching, and fully-matching row groups —
/// including the all-groups-fully-matching case where filtering is skipped
/// wholesale, and mixed cases where fully-matching groups skip per-row evaluation
/// while partially-matching groups are still evaluated exactly.
class AlwaysMatchingRowGroupTest {

    private static final Path FIXTURE =
            Paths.get("src/test/resources/filter_pushdown_int.parquet");

    private static final List<InputFile> MULTI_FIXTURE = InputFile.ofPaths(
            Paths.get("src/test/resources/multi_file_part0.parquet"),
            Paths.get("src/test/resources/multi_file_part1.parquet")
    );

    @Test
    void thresholdSweepMatchesBruteForce() throws Exception {
        // Thresholds cross row-group boundaries (100, 200, 300) exactly, adjacently,
        // and far outside, exercising every mix of full/partial/dropped groups.
        int[] thresholds = { 0, 1, 2, 50, 100, 101, 102, 150, 200, 201, 250, 300, 301 };
        for (int threshold : thresholds) {
            assertGtEqMatchesBruteForce(threshold);
            assertLtMatchesBruteForce(threshold);
        }
    }

    @Test
    void nonFilterColumnsStayRowAlignedAcrossMixedGroups() throws Exception {
        // gtEq(150) drops RG1, partially matches RG2 (150-200), and fully matches RG3
        // (201-300). Reading all three columns crosses the batch-flush boundary between
        // the evaluated group and the always-matching group on every column, so any
        // desync between the filter column and the non-filter columns surfaces as a
        // value/label misaligned with its id.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rows = reader.buildRowReader()
                     .filter(FilterPredicate.gtEq("id", 150L))
                     .build()) {
            long expected = 150;
            while (rows.hasNext()) {
                rows.next();
                long id = rows.getLong("id");
                assertThat(id).isEqualTo(expected);
                assertThat(rows.getLong("value")).isEqualTo(id);
                String prefix = id <= 200 ? "rg2_" : "rg3_";
                assertThat(rows.getString("label")).isEqualTo(prefix + id);
                expected++;
            }
            assertThat(expected).as("all rows with id in [150, 300] returned").isEqualTo(301);
        }
    }

    @Test
    void fullyMatchingRangePredicateKeepsEveryRow() throws Exception {
        // AND of two bounds, both satisfied by all three row groups.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rows = reader.buildRowReader()
                     .filter(FilterPredicate.and(
                             FilterPredicate.gtEq("id", 1L),
                             FilterPredicate.ltEq("id", 300L)))
                     .build()) {
            long count = 0;
            long sum = 0;
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getLong("id");
                count++;
            }
            assertThat(count).isEqualTo(300);
            assertThat(sum).isEqualTo(300L * 301 / 2);
        }
    }

    @Test
    void cappedReadHandsTheCapBackAtTheFirstUndecidedRowGroup() throws Exception {
        // lt(250) fully matches RG1 (1-100) and RG2 (101-200) and splits RG3 (201-300).
        // While the groups are proven, scanned rows are matching rows and the batch plan holds
        // the cap itself; at RG3 it can no longer tell them apart and the reader counts
        // matches from there. A cap that spans the boundary is the case where the two have
        // to agree: 200 rows counted by the batch plan, the remaining 20 by the reader.
        assertHeadUnderPartlyProvenFilter(220, 220);
        // The same cap satisfied before the boundary is reached, so the batch plan alone
        // enforces it and RG3 is never planned.
        assertHeadUnderPartlyProvenFilter(150, 150);
        // Every matching row, so the cap never binds — the handoff still has to yield
        // exactly the 249 rows below the threshold.
        assertHeadUnderPartlyProvenFilter(500, 249);
    }

    /// Statistics leave row group 0 undecided for `k == 50`, and its dictionary then empties it;
    /// row groups 1 to 6 are proven to match. The emptied row group keeps no row, so the cap still
    /// holds and ends the read in row group 1: no data of a later row group is fetched.
    @Test
    void aRowGroupItsDictionaryEmptiesLeavesTheCapHeld() throws Exception {
        CountingInputFile file = new CountingInputFile(InputFile.of(
                Paths.get("src/test/resources/filtered_head_after_pruned_row_group.parquet")));
        List<Long> values = new ArrayList<>();
        List<RowGroup> rowGroups;
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             RowReader rows = reader.buildRowReader()
                     .filter(FilterPredicate.eq("k", 50L))
                     .head(10)
                     .build()) {
            rowGroups = reader.getFileMetaData().rowGroups();
            while (rows.hasNext()) {
                rows.next();
                values.add(rows.getLong("v"));
            }
        }
        assertThat(values).containsExactlyElementsOf(LongStream.range(10_000, 10_010).boxed().toList());
        for (int rg = 2; rg < rowGroups.size(); rg++) {
            for (ColumnChunk chunk : rowGroups.get(rg).columns()) {
                long start = chunk.chunkStartOffset();
                long end = start + chunk.metaData().totalCompressedSize();
                assertThat(file.reads())
                        .as("reads of row group %d, past the one the cap ends the read in", rg)
                        .noneMatch(read -> read.offset() < end && read.end() > start);
            }
        }
    }

    /// Reads `head(head)` under `lt(id, 250)` and asserts it yields ids `1..expectedRows`.
    private static void assertHeadUnderPartlyProvenFilter(long head, long expectedRows) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rows = reader.buildRowReader()
                     .filter(FilterPredicate.lt("id", 250L))
                     .head(head)
                     .build()) {
            long expected = 1;
            while (rows.hasNext()) {
                rows.next();
                assertThat(rows.getLong("id")).isEqualTo(expected);
                assertThat(rows.getLong("value")).isEqualTo(expected);
                expected++;
            }
            assertThat(expected - 1)
                    .as("head(%d) under a partly proven filter yields matching rows, not scanned ones", head)
                    .isEqualTo(expectedRows);
        }
    }

    @Test
    void multiFileReadWithFullyMatchingAndDroppedRowGroups() throws Exception {
        // Files hold id 0–149 and 150–249 in row groups of 50: lt(200) fully matches
        // every surviving row group and drops the last one entirely.
        try (ParquetFileReader reader = ParquetFileReader.openAll(MULTI_FIXTURE);
             RowReader rows = reader.buildRowReader()
                     .filter(FilterPredicate.lt("id", 200L))
                     .build()) {
            long expected = 0;
            while (rows.hasNext()) {
                rows.next();
                assertThat(rows.getLong("id")).isEqualTo(expected);
                expected++;
            }
            assertThat(expected).isEqualTo(200);
        }
    }

    private static void assertGtEqMatchesBruteForce(int threshold) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rows = reader.buildRowReader()
                     .filter(FilterPredicate.gtEq("id", (long) threshold))
                     .build()) {
            long expected = Math.max(threshold, 1);
            long count = 0;
            while (rows.hasNext()) {
                rows.next();
                assertThat(rows.getLong("id"))
                        .as("gtEq(%s), match %s", threshold, count)
                        .isEqualTo(expected);
                expected++;
                count++;
            }
            assertThat(count).isEqualTo(Math.max(0, 300 - Math.max(threshold, 1) + 1));
        }
    }

    private static void assertLtMatchesBruteForce(int threshold) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE));
             RowReader rows = reader.buildRowReader()
                     .filter(FilterPredicate.lt("id", (long) threshold))
                     .build()) {
            long expected = 1;
            long count = 0;
            while (rows.hasNext()) {
                rows.next();
                assertThat(rows.getLong("id"))
                        .as("lt(%s), match %s", threshold, count)
                        .isEqualTo(expected);
                expected++;
                count++;
            }
            assertThat(count).isEqualTo(Math.max(0, Math.min(threshold - 1, 300)));
        }
    }
}
