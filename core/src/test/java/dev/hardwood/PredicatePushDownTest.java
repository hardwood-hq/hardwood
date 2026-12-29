/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.thrift.PageHeaderReader;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ReaderConfig;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PredicatePushDownTest {

    private static final Path INT_FILE = Paths.get("src/test/resources/filter_pushdown_int.parquet");
    private static final Path MIXED_FILE = Paths.get("src/test/resources/filter_pushdown_mixed.parquet");
    private static final Path LIST_FILE = Paths.get("src/test/resources/filter_pushdown_list.parquet");

    /// `tags = [[a,b,c], [], null, [single]]` — a list that is present but empty next to one that
    /// is absent, which is the distinction a null predicate on a `LIST` has to make.
    private static final Path NULLABLE_LIST_FILE = Paths.get("src/test/resources/list_basic_test.parquet");
    private static final Path NESTED_FILE = Paths.get("src/test/resources/filter_pushdown_nested.parquet");
    /// No ColumnIndex/OffsetIndex; inline DataPageHeader.statistics only. One row group,
    /// id (required) = [0, 9999], value (nullable) = [1000, 10999], sorted. Many pages
    /// of ~128 values each so per-page skipping is observable.
    private static final Path INLINE_STATS_FILE = Paths.get("src/test/resources/inline_page_stats.parquet");
    /// One row group, 10000 rows, sorted id [0,9999] across ~10 pages, with a
    /// ColumnIndex/OffsetIndex (Parquet v2). Exercises the page-index fetch path
    /// (per-page pruning + `truncateToMaxRows`) as opposed to the sequential
    /// inline-stats path of [#INLINE_STATS_FILE].
    private static final Path COLUMN_INDEX_FILE = Paths.get("src/test/resources/column_index_pushdown.parquet");
    private static final Path GROUP_NULL_FILE = Paths.get("src/test/resources/group_null_predicate.parquet");

    /// Three row groups of four rows: `address` present throughout the first, absent throughout
    /// the second, mixed in the third, so the definition level histogram decides two of them
    /// outright and the record filter has to settle the last.
    private static final Path GROUP_NULL_PRUNING_FILE =
            Paths.get("src/test/resources/group_null_pruning.parquet");

    // ==================== ColumnReader with Filter ====================

    @Test
    void testColumnReaderFilterSkipsRowGroups() throws Exception {
        // RG0: id 1-100, RG1: id 101-200, RG2: id 201-300
        // Filter: id > 200 -> should only read RG2 (100 rows)
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 200L);

            try (ColumnReader idReader = reader.buildColumnReader("id").filter(filter).build()) {
                int totalRows = 0;
                while (idReader.nextBatch()) {
                    long[] values = idReader.getLongs();
                    int count = idReader.getRecordCount();
                    totalRows += count;
                    for (int i = 0; i < count; i++) {
                        assertThat(values[i]).isGreaterThan(200L);
                    }
                }
                assertThat(totalRows).isEqualTo(100);
            }
        }
    }

    @Test
    void testColumnReaderFilterByIndex() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.lt("id", 101L);

            // Column 0 is "id"
            try (ColumnReader idReader = reader.buildColumnReader(0).filter(filter).build()) {
                int totalRows = 0;
                while (idReader.nextBatch()) {
                    totalRows += idReader.getRecordCount();
                }
                assertThat(totalRows).isEqualTo(100);
            }
        }
    }

    @Test
    void testColumnReaderFilterMatchesAllRowGroups() throws Exception {
        // Filter that matches all row groups -> all 300 rows returned
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 0L);

            try (ColumnReader idReader = reader.buildColumnReader("id").filter(filter).build()) {
                int totalRows = 0;
                while (idReader.nextBatch()) {
                    totalRows += idReader.getRecordCount();
                }
                assertThat(totalRows).isEqualTo(300);
            }
        }
    }

    @Test
    void testColumnReaderFilterMatchesNoRowGroups() throws Exception {
        // Filter that matches no row groups -> 0 rows returned
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 300L);

            try (ColumnReader idReader = reader.buildColumnReader("id").filter(filter).build()) {
                assertThat(idReader.nextBatch()).isFalse();
            }
        }
    }

    @Test
    void testColumnReaderFilterMiddleRowGroup() throws Exception {
        // Filter: id >= 101 AND id <= 200 -> should read only RG1
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.and(
                    FilterPredicate.gtEq("id", 101L),
                    FilterPredicate.ltEq("id", 200L)
            );

            try (ColumnReader idReader = reader.buildColumnReader("id").filter(filter).build()) {
                int totalRows = 0;
                while (idReader.nextBatch()) {
                    long[] values = idReader.getLongs();
                    int count = idReader.getRecordCount();
                    totalRows += count;
                    for (int i = 0; i < count; i++) {
                        assertThat(values[i]).isBetween(101L, 200L);
                    }
                }
                assertThat(totalRows).isEqualTo(100);
            }
        }
    }

    // ==================== RowReader with Filter ====================

    @Test
    void testRowReaderWithFilter() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 200L);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getLong("id")).isGreaterThan(200L);
                }
                assertThat(totalRows).isEqualTo(100);
            }
        }
    }

    @Test
    void testRowReaderWithProjectionAndFilter() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.lt("id", 101L);
            ColumnProjection projection = ColumnProjection.columns("id", "label");

            try (RowReader rows = reader.buildRowReader().projection(projection).filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getLong("id")).isBetween(1L, 100L);
                    assertThat(rows.getString("label")).startsWith("rg1_");
                }
                assertThat(totalRows).isEqualTo(100);
            }
        }
    }

    @Test
    void testRowReaderFiltersOnAColumnOutsideTheProjection() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            // 'id' carries the predicate and is not projected. The file holds 300 rows in
            // three row groups of 100; statistics prove the second and third match in full
            // and leave the first straddling the literal, so the record matcher evaluates
            // 'id' row by row over RG1 and keeps 51-100 of it.
            FilterPredicate filter = FilterPredicate.gt("id", 50L);
            ColumnProjection projection = ColumnProjection.columns("label");

            try (RowReader rows = reader.buildRowReader().projection(projection).filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getString("label")).isNotEmpty();
                }
                assertThat(totalRows).isEqualTo(250);
            }
        }
    }

    @Test
    void testPredicateColumnOutsideTheProjectionIsNotAFieldOfTheRow() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 50L);
            ColumnProjection projection = ColumnProjection.columns("label");

            try (RowReader rows = reader.buildRowReader().projection(projection).filter(filter).build()) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                // The projection bounds the row's fields; 'id' is decoded for the filter and is
                // not one of them.
                assertThat(rows.getFieldCount()).isEqualTo(1);
                assertThat(rows.getFieldName(0)).isEqualTo("label");
                assertThatThrownBy(() -> rows.getFieldName(1))
                        .isInstanceOf(IndexOutOfBoundsException.class)
                        .hasMessage("[filter_pushdown_int.parquet] Field index 1 is out of bounds"
                                + " for a projection of 1 field");
                // 'id' is decoded for the filter and is not reachable through the row, by name
                // or by index. See `_designs/RECORD_FILTERING.md`.
                assertThatThrownBy(() -> rows.getLong("id"))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("[filter_pushdown_int.parquet] Field 'id' not in projection");
                // The JVM's own bounds check raises it; its message is dropped once the
                // throw site is compiled, so only the type is pinned.
                assertThatThrownBy(() -> rows.getLong(1))
                        .isInstanceOf(IndexOutOfBoundsException.class);
                assertThatThrownBy(() -> rows.getLong("value"))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("[filter_pushdown_int.parquet] Field 'value' not in projection");
            }
        }
    }

    @Test
    void testNestedSchemaFiltersOnAColumnOutsideTheProjection() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 4);
            ColumnProjection projection = ColumnProjection.columns("address");

            try (RowReader rows = reader.buildRowReader().projection(projection).filter(filter).build()) {
                List<String> cities = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    cities.add(rows.getStruct("address").getString("city"));
                }
                // The file holds ids 1-9; the projected struct stays aligned with the rows the
                // unprojected 'id' selects.
                assertThat(cities).containsExactly("Eugene", "Fresno", "Gary", "Houston", "Irvine");
                assertThat(rows.getFieldCount()).isEqualTo(1);
                assertThat(rows.getFieldName(0)).isEqualTo("address");
                assertThatThrownBy(() -> rows.getFieldName(1))
                        .isInstanceOf(IndexOutOfBoundsException.class)
                        .hasMessage("[filter_pushdown_nested.parquet] Field index 1 is out of"
                                + " bounds for a projection of 1 field");
            }
        }
    }

    @Test
    void testPredicateLeafUnderAProjectedStructIsNotAFieldOfIt() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            // 'address.zip' carries the predicate and sits under the projected struct, whose
            // other leaf 'address.city' is the projection.
            FilterPredicate filter = FilterPredicate.gt("address.zip", 70000);
            ColumnProjection projection = ColumnProjection.columns("address.city");

            try (RowReader rows = reader.buildRowReader().projection(projection).filter(filter).build()) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                PqStruct address = rows.getStruct("address");
                // The projection bounds the struct's fields too: 'zip' is decoded for the
                // filter and is not one of them.
                assertThat(address.getFieldCount()).isEqualTo(1);
                assertThat(address.getFieldName(0)).isEqualTo("city");
                assertThat(address.toString()).isEqualTo("PqStruct{city=Boston}");
                assertThatThrownBy(() -> address.getFieldName(1))
                        .isInstanceOf(IndexOutOfBoundsException.class)
                        .hasMessage("[filter_pushdown_nested.parquet] Field index 1 is out of bounds for struct 'address' of 1 field");
                assertThatThrownBy(() -> address.getInt(1))
                        .isInstanceOf(IndexOutOfBoundsException.class)
                        .hasMessage("[filter_pushdown_nested.parquet] Field index 1 is out of bounds for struct 'address' of 1 field");
            }
        }
    }

    @Test
    void testHeadWithFilterLimitsMatchingRows() throws Exception {
        // RG1 holds id 1-100. gt(id, 50) keeps 51-100; the first 50 scanned rows
        // (id 1-50) do not match. head(5) must yield the first five *matching*
        // rows (id 51-55), not stop after scanning five rows and return nothing.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 50L);

            try (RowReader rows = reader.buildRowReader().filter(filter).head(5).build()) {
                List<Long> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
                assertThat(ids).containsExactly(51L, 52L, 53L, 54L, 55L);
            }
        }
    }

    @Test
    void testHeadWithFilterAfterLeadingRowGroupsPruned() throws Exception {
        // gtEq(id, 201) drops RG1 (1-100) and RG2 (101-200) by row-group statistics;
        // RG3 holds 201-300. head(60) must return the first 60 matching rows (201-260),
        // confirming the matched-row cap counts from the first surviving row group.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gtEq("id", 201L);

            try (RowReader rows = reader.buildRowReader().filter(filter).head(60).build()) {
                List<Long> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
                assertThat(ids).hasSize(60);
                assertThat(ids.getFirst()).isEqualTo(201L);
                assertThat(ids.getLast()).isEqualTo(260L);
            }
        }
    }

    @Test
    void testHeadWithFilterFewerMatchesThanLimit() throws Exception {
        // eq(id, 75) matches a single row;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.eq("id", 75L);

            try (RowReader rows = reader.buildRowReader().filter(filter).head(100).build()) {
                List<Long> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
                assertThat(ids).containsExactly(75L);
            }
        }
    }

    @Test
    void testHeadWithFilterOnNestedSchemaLimitsMatchingRows() throws Exception {
        // `id` is a top-level column of a nested schema.
        // RG2 holds id 4-6; gt(id, 4) skips id 4 and matches 5, 6. head(2) must yield
        // the first two matches (id 5, 6), not scan two rows and return only id 5.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 4);

            try (RowReader rows = reader.buildRowReader().filter(filter).head(2).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }
                assertThat(ids).containsExactly(5, 6);
            }
        }
    }

    @Test
    void testNestedSchemaProvenRowGroupSkipsEvaluationAndHandsBackTheCap() throws Exception {
        // lt(id, 5) fully matches RG1 (id 1-3), splits RG2 (id 4-6) and drops RG3 (id 7-9).
        // RG1's batch is proven (filterAlwaysMatches) and served without the predicate being
        // evaluated on any of its rows, RG2's is evaluated.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.lt("id", 5);

            // Uncapped: the proven batch clears the active matcher and runs on the plain
            // cursor, then the undecided batch installs it again.
            assertNestedIdsUnderFilter(reader, filter, 0, List.of(1, 2, 3, 4));
            // Capped across the boundary: the batch plan holds the cap over RG1's three proven
            // rows and hands it back at RG2, where the reader counts the fourth match.
            assertNestedIdsUnderFilter(reader, filter, 4, List.of(1, 2, 3, 4));
            // Capped inside the proven group: the batch plan alone enforces it, and the rows it
            // yields are matches because statistics already proved them.
            assertNestedIdsUnderFilter(reader, filter, 2, List.of(1, 2));
        }
    }

    /// Reads `NESTED_FILE` under `filter`, with `head(maxRows)` when positive, and asserts
    /// the ids returned. Also reads the nested `address.zip` leaf, so a proven batch taking
    /// a different cursor than an evaluated one would show up as a misaligned struct.
    private static void assertNestedIdsUnderFilter(ParquetFileReader reader, FilterPredicate filter,
                                                   long maxRows, List<Integer> expectedIds)
            throws IOException {
        ParquetFileReader.RowReaderBuilder builder = reader.buildRowReader().filter(filter);
        if (maxRows > 0) {
            builder = builder.head(maxRows);
        }
        try (RowReader rows = builder.build()) {
            List<Integer> ids = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                int id = rows.getInt("id");
                assertThat(rows.getStruct("address").getInt("zip"))
                        .as("address stays aligned with id %d", id)
                        .isEqualTo(id <= 3 ? 70000 + (id - 1) * 1000 : 80000 + (id - 4) * 1000);
                ids.add(id);
            }
            assertThat(ids).containsExactlyElementsOf(expectedIds);
        }
    }

    @Test
    void testHeadWithFilterAcrossManyPagesWithinRowGroup() throws Exception {
        // INLINE_STATS_FILE: one row group, id sorted 0-9999 across many ~small pages,
        // no page index (sequential fetch path). gt(id, 1000) matches 1001-9999; the
        // first match sits far past the first scanned page, so a scanned-row fetch
        // bound must NOT truncate it away. head(5) must yield id 1001-1005.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INLINE_STATS_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 1000L);

            try (RowReader rows = reader.buildRowReader().filter(filter).head(5).build()) {
                List<Long> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
                assertThat(ids).containsExactly(1001L, 1002L, 1003L, 1004L, 1005L);
            }
        }
    }

    @Test
    void testHeadWithFilterAcrossManyPagesWithPageIndex() throws Exception {
        // COLUMN_INDEX_FILE: one row group, id sorted 0-9999 across ~10 pages, with a
        // ColumnIndex/OffsetIndex. gt(id, 5000) prunes the leading pages by page stats;
        // the surviving pages all start well past row 5, so the page-index fetch path
        // must not truncate them to the first head() rows. head(5) -> id 5001-5005.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(COLUMN_INDEX_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 5000L);

            try (RowReader rows = reader.buildRowReader().filter(filter).head(5).build()) {
                List<Long> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
                assertThat(ids).containsExactly(5001L, 5002L, 5003L, 5004L, 5005L);
            }
        }
    }

    @Test
    void testSkipWithFilterIsLogicalOffsetSpanningRowGroups() throws Exception {
        // gt(id, 50) matches 51-300 (250 rows). skip(150) discards the first 150
        // matches — 51-100 (RG1), 101-200 (RG2), crossing both boundaries — so reading
        // resumes at the 151st match (id 201) and yields through id 300. The first 50
        // matches live in RG1, which a physical seek would wrongly skip past.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 50L);

            try (RowReader rows = reader.buildRowReader().skip(150).filter(filter).build()) {
                List<Long> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
                assertThat(ids).hasSize(100);
                assertThat(ids.getFirst()).isEqualTo(201L);
                assertThat(ids.getLast()).isEqualTo(300L);
            }
        }
    }

    @Test
    void testSkipWithFilterAndHeadIsOffsetLimitOverMatches() throws Exception {
        // OFFSET 150 LIMIT 5 over gt(id, 50): matches 51-300; skip the first 150
        // matches (51-200, spanning RG1 and RG2), then return the next 5 -> 201-205.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 50L);

            try (RowReader rows = reader.buildRowReader().skip(150).filter(filter).head(5).build()) {
                List<Long> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
                assertThat(ids).containsExactly(201L, 202L, 203L, 204L, 205L);
            }
        }
    }

    @Test
    void testSkipWithFilterBeyondMatchCountYieldsEmpty() throws Exception {
        // gt(id, 50) matches 250 rows; skip(1000) discards them all and yields an
        // empty reader (SQL OFFSET past the result set), without throwing.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 50L);

            try (RowReader rows = reader.buildRowReader().skip(1000).filter(filter).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    @Test
    void testSkipWithFilterAtExactMatchCountYieldsEmpty() throws Exception {
        // gt(id, 50) matches exactly 250 rows; skip(250) discards all of them — the
        // OFFSET == result-set-size boundary — yielding an empty reader.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 50L);

            try (RowReader rows = reader.buildRowReader().skip(250).filter(filter).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    @Test
    void testSkipWithFilterOnNestedSchemaIsLogicalOffset() throws Exception {
        // `id` is a top-level column of a nested schema.
        // RG2 holds id 4-6, RG3 id 7-9. gt(id, 4) matches 5,6,7,8,9; skip(2) discards
        // the first two matches (5, 6) and yields 7, 8, 9, crossing the RG2/RG3 boundary.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 4);

            try (RowReader rows = reader.buildRowReader().skip(2).filter(filter).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }
                assertThat(ids).containsExactly(7, 8, 9);
            }
        }
    }

    @Test
    void testRowReaderFilterNoMatchReturnsZeroRows() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.eq("id", 999L);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    @Test
    void testGroupIsNullPredicate() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_NULL_FILE))) {
            FilterPredicate filter = FilterPredicate.isNull("address");
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }

                assertThat(ids).containsExactly(4);
            }
        }
    }

    @Test
    void testGroupIsNotNullPredicate() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_NULL_FILE))) {
            FilterPredicate filter = FilterPredicate.isNotNull("address");
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }

                assertThat(ids).containsExactly(1, 2, 3);
            }
        }
    }

    @Test
    void testGroupIsNullAcrossRowGroups() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_NULL_PRUNING_FILE))) {
            try (RowReader rows = reader.buildRowReader().filter(FilterPredicate.isNull("address")).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }

                assertThat(ids).containsExactly(5, 6, 7, 8, 10, 12);
            }
        }
    }

    @Test
    void testGroupIsNotNullAcrossRowGroups() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(GROUP_NULL_PRUNING_FILE))) {
            try (RowReader rows = reader.buildRowReader().filter(FilterPredicate.isNotNull("address")).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }

                // id=11 has address present with every field null, which is still present.
                assertThat(ids).containsExactly(1, 2, 3, 4, 9, 11);
            }
        }
    }

    // ==================== Mixed Type Filters ====================

    @Test
    void testIntFilterOnMixedFile() throws Exception {
        // RG0: id 1-5, RG1: id 6-10, RG2: id 11-15
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 10);

            try (ColumnReader idReader = reader.buildColumnReader("id").filter(filter).build()) {
                int totalRows = 0;
                while (idReader.nextBatch()) {
                    int[] values = idReader.getInts();
                    int count = idReader.getRecordCount();
                    totalRows += count;
                    for (int i = 0; i < count; i++) {
                        assertThat(values[i]).isGreaterThan(10);
                    }
                }
                assertThat(totalRows).isEqualTo(5);
            }
        }
    }

    @Test
    void testDoubleFilterOnMixedFile() throws Exception {
        // RG0: price 10-50, RG1: price 60-100, RG2: price 110-150
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            FilterPredicate filter = FilterPredicate.ltEq("price", 50.0);

            try (ColumnReader priceReader = reader.buildColumnReader("price").filter(filter).build()) {
                int totalRows = 0;
                while (priceReader.nextBatch()) {
                    double[] values = priceReader.getDoubles();
                    int count = priceReader.getRecordCount();
                    totalRows += count;
                    for (int i = 0; i < count; i++) {
                        assertThat(values[i]).isLessThanOrEqualTo(50.0);
                    }
                }
                assertThat(totalRows).isEqualTo(5);
            }
        }
    }

    @Test
    void testFloatFilterOnMixedFile() throws Exception {
        // RG0: rating 1.0-5.0, RG1: rating 6.0-10.0, RG2: rating 1.5-5.5
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("rating", 5.5f);

            try (ColumnReader ratingReader = reader.buildColumnReader("rating").filter(filter).build()) {
                int totalRows = 0;
                while (ratingReader.nextBatch()) {
                    totalRows += ratingReader.getRecordCount();
                }
                // Only RG1 (rating 6.0-10.0) has values > 5.5
                assertThat(totalRows).isEqualTo(5);
            }
        }
    }

    @Test
    void testStringFilterOnMixedFile() throws Exception {
        // RG0: name apple-elderberry, RG1: fig-jackfruit, RG2: kiwi-orange
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            // Filter for names >= "kiwi" -> should only read RG2
            FilterPredicate filter = FilterPredicate.gtEq("name", "kiwi");

            try (ColumnReader nameReader = reader.buildColumnReader("name").filter(filter).build()) {
                int totalRows = 0;
                while (nameReader.nextBatch()) {
                    totalRows += nameReader.getRecordCount();
                }
                assertThat(totalRows).isEqualTo(5);
            }
        }
    }

    @Test
    void testBooleanFilterOnMixedFile() throws Exception {
        // RG0: active all true, RG1: active all false, RG2: active mixed
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            // Filter for active == false -> skip RG0 (all true)
            FilterPredicate filter = FilterPredicate.eq("active", false);

            try (ColumnReader activeReader = reader.buildColumnReader("active").filter(filter).build()) {
                int totalRows = 0;
                while (activeReader.nextBatch()) {
                    boolean[] values = activeReader.getBooleans();
                    int count = activeReader.getRecordCount();
                    totalRows += count;
                    for (int i = 0; i < count; i++) {
                        assertThat(values[i]).isFalse();
                    }
                }
                // Exact (#624): RG1 (5 false) + RG2's two false rows = 7.
                assertThat(totalRows).isEqualTo(7);
            }
        }
    }

    // ==================== OR Filter ====================

    @Test
    void testOrFilterSelectsMultipleRowGroups() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            // id < 101 OR id > 200 -> should read RG0 and RG2
            FilterPredicate filter = FilterPredicate.or(
                    FilterPredicate.lt("id", 101L),
                    FilterPredicate.gt("id", 200L)
            );

            try (ColumnReader idReader = reader.buildColumnReader("id").filter(filter).build()) {
                int totalRows = 0;
                while (idReader.nextBatch()) {
                    totalRows += idReader.getRecordCount();
                }
                assertThat(totalRows).isEqualTo(200);
            }
        }
    }

    // ==================== Repeated (list) columns ====================

    @Test
    void testComparisonPredicateOnListColumnIsRejected() throws Exception {
        // A comparison predicate has no meaning against a LIST, and fails at resolution time.
        // Only null predicates accept a group.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(LIST_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("scores", 200);

            assertThatThrownBy(() -> reader.buildRowReader().filter(filter).build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Filter predicates require a leaf column. Column 'scores' is a group.");
        }
    }

    @Test
    void testListIsNullSeparatesANullListFromAnEmptyOne() throws Exception {
        // Only row 3 has no list at all.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NULLABLE_LIST_FILE))) {
            try (RowReader rows = reader.buildRowReader().filter(FilterPredicate.isNull("tags")).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }

                assertThat(ids).containsExactly(3);
            }
        }
    }

    /// A null test on a list below two structs walks the structs by name: a record matches where
    /// `outer`, `outer.inner` or the list is null, in a row read and a column read alike.
    @Test
    void testListBelowStructsIsNullWalksTheStructs() throws Exception {
        Path file = Paths.get("src/test/resources/nested_compaction_shapes.parquet");
        List<Integer> expected = new ArrayList<>();
        List<Integer> present = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
                RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct outer = rows.getStruct("outer");
                PqStruct inner = outer == null ? null : outer.getStruct("inner");
                boolean absent = inner == null || inner.getList("values") == null;
                (absent ? expected : present).add(rows.getInt("id"));
            }
        }
        assertThat(expected).hasSize(386);

        assertThat(rowIds(file, FilterPredicate.isNull("outer.inner.values"))).isEqualTo(expected);
        assertThat(rowIds(file, FilterPredicate.isNotNull("outer.inner.values"))).isEqualTo(present);
        assertThat(columnIds(file, FilterPredicate.isNull("outer.inner.values"))).isEqualTo(expected);
        assertThat(columnIds(file, FilterPredicate.isNotNull("outer.inner.values"))).isEqualTo(present);
    }

    private static List<Integer> rowIds(Path file, FilterPredicate filter) throws IOException {
        List<Integer> ids = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
                RowReader rows = reader.buildRowReader().filter(filter).build()) {
            while (rows.hasNext()) {
                rows.next();
                ids.add(rows.getInt("id"));
            }
        }
        return ids;
    }

    private static List<Integer> columnIds(Path file, FilterPredicate filter) throws IOException {
        List<Integer> ids = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
                ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("id")).filter(filter).build()) {
            while (columns.nextBatch()) {
                for (int id : columns.getColumnReader("id").getInts()) {
                    ids.add(id);
                }
            }
        }
        return ids;
    }

    @Test
    void testListIsNotNullKeepsTheEmptyList() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NULLABLE_LIST_FILE))) {
            try (RowReader rows = reader.buildRowReader().filter(FilterPredicate.isNotNull("tags")).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }

                // Row 2 holds an empty list, which is a list that is present.
                assertThat(ids).containsExactly(1, 2, 4);
            }
        }
    }

    @Test
    void testFilterOnMapSubFieldIsRejected() throws Exception {
        // A MAP's key_value group is REPEATED, so any leaf below it inherits a
        // rep level > 0 and is rejected by the same guard. This pins the safety
        // net the SelectionEngine relies on: the literal-projection path it uses
        // for predicate columns (no map-key force-include) is structurally
        // unreachable because the predicate is rejected before resolution.
        Path mapFile = Paths.get("src/test/resources/map_struct_value_test.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(mapFile))) {
            FilterPredicate filter = FilterPredicate.eq("people.key_value.value.age", 30);

            assertThatThrownBy(() -> reader.buildColumnReaders(ColumnProjection.columns("id"))
                    .filter(filter).build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Filter predicates do not support repeated columns. Column "
                             + "'people.key_value.value.age' is repeated.");
        }
    }

    @Test
    void testMapIsNullSeparatesANullMapFromAnEmptyOne() throws Exception {
        // people = [two entries, one entry, empty] — no row has a null map, and the empty one on
        // row 3 is a map that is present.
        Path mapFile = Paths.get("src/test/resources/map_struct_value_test.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(mapFile))) {
            try (RowReader rows = reader.buildRowReader().filter(FilterPredicate.isNull("people")).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(mapFile))) {
            try (RowReader rows = reader.buildRowReader().filter(FilterPredicate.isNotNull("people")).build()) {
                List<Integer> ids = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getInt("id"));
                }

                assertThat(ids).containsExactly(1, 2, 3);
            }
        }
    }

    @Test
    void testFilterOnMapValueGroupIsRejected() throws Exception {
        // The MAP value group inherits a repetition level from the repeated
        // key_value group, so filtering on the group must be rejected.
        Path mapFile = Paths.get("src/test/resources/map_struct_value_test.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(mapFile))) {
            FilterPredicate filter = FilterPredicate.isNull("people.key_value.value");

            assertThatThrownBy(() -> reader.buildRowReader().filter(filter).build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Filter predicates do not support repeated columns. Column "
                             + "'people.key_value.value' is repeated.");
        }
    }

    @Test
    void testFilterOnFlatColumnFiltersRepeatedColumn() throws Exception {
        // Filter on flat "id" column, read all columns including repeated "scores"
        // id > 6 -> skip RG0 (id 1-3) and RG1 (id 4-6), keep RG2 (id 7-9)
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(LIST_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 6);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getInt("id")).isGreaterThanOrEqualTo(7);
                }
                assertThat(totalRows).isEqualTo(3);
            }
        }
    }

    // ==================== Nested struct columns ====================

    @Test
    void testFilterOnNestedColumnByDottedPath() throws Exception {
        // RG0: zip 70000-72000, RG1: zip 80000-82000, RG2: zip 90000-92000
        // Filter: address.zip > 82000 -> skip RG0 and RG1, keep only RG2
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("address.zip", 82000);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getInt("id")).isGreaterThanOrEqualTo(7);
                }
                assertThat(totalRows).isEqualTo(3);
            }
        }
    }

    @Test
    void testFilterOnNestedStringColumn() throws Exception {
        // RG0: city Austin-Chicago, RG1: city Denver-Fresno, RG2: city Gary-Irvine
        // Filter: address.city >= "Gary" -> skip RG0 and RG1, keep RG2
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.gtEq("address.city", "Gary");

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                }
                assertThat(totalRows).isEqualTo(3);
            }
        }
    }

    @Test
    void testFilterOnNestedColumnMatchesNoRowGroups() throws Exception {
        // Filter: address.zip > 92000 -> no matches
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("address.zip", 92000);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    // ==================== Nested record-level filtering ====================

    @Test
    void testRecordLevelFilterOnNestedSchema() throws Exception {
        // RG2 has id 4-6 (address.zip 80000-82000).
        // Filter: id == 5 matches RG2 by statistics, but only 1 of 3 rows should be returned.
        // Without record-level filtering, all 3 rows from RG2 would be returned.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.eq("id", 5);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getInt("id")).isEqualTo(5);
                }
                assertThat(totalRows).isEqualTo(1);
            }
        }
    }

    @Test
    void testRecordLevelFilterOnNestedLeafColumn() throws Exception {
        // RG1 has address.zip 80000-82000 (id 4-6).
        // Filter: address.zip == 81000 matches RG1 by statistics, but only 1 of 3 rows
        // should be returned. Without record-level filtering on nested leaves, all 3 rows
        // from RG1 would be returned.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FILE))) {
            FilterPredicate filter = FilterPredicate.eq("address.zip", 81000);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getInt("id")).isEqualTo(5);
                }
                assertThat(totalRows).isEqualTo(1);
            }
        }
    }

    @Test
    void testFloatInOnNestedLeafColumn() throws Exception {
        // m.d: RG0 1.5-3.5, RG1 4.5-5.5 (one null struct), RG2 6.5-8.5.
        // The record path (batch support declines nested leaves) must filter RG1's rows exactly.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FLOAT_FILE))) {
            FilterPredicate filter = FilterPredicate.in("m.d", 2.5f, 5.5f);
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    int id = rows.getInt("id");
                    assertThat(id).isIn(2, 5);
                }
                assertThat(totalRows).isEqualTo(2);
            }
        }
    }

    @Test
    void testFloatInOnNestedLeafColumnWithMetadataFilteringDisabled() throws Exception {
        // Same predicate with pruning off: the record matcher alone is exact.
        ReaderConfig statsOff = ReaderConfig.builder()
                .option("hardwood.metadata-filtering", "false")
                .build();
        try (HardwoodContext context = HardwoodContext.create();
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_FLOAT_FILE), context, statsOff);
             RowReader rows = reader.buildRowReader().filter(FilterPredicate.in("m.d", 2.5f, 5.5f)).build()) {
            int totalRows = 0;
            while (rows.hasNext()) {
                rows.next();
                totalRows++;
                assertThat(rows.getInt("id")).isIn(2, 5);
            }
            assertThat(totalRows).isEqualTo(2);
        }
    }

    // ==================== Nested struct with logical type ====================

    private static final Path NESTED_TS_FILE = Paths.get("src/test/resources/filter_pushdown_nested_ts.parquet");
    private static final Path NESTED_FLOAT_FILE = Paths.get("src/test/resources/filter_pushdown_nested_float.parquet");

    @Test
    void testFilterOnNestedTimestampColumn() throws Exception {
        // event.ts: RG0 Jan 2024, RG1 Jun 2024, RG2 Dec 2024
        // Filter: event.ts >= 2024-06-01 → skip RG0, keep RG1 and RG2
        Instant cutoff = Instant.parse("2024-06-01T00:00:00Z");

        FilterPredicate filter = FilterPredicate.gtEq("event.ts", cutoff);
        List<Instant> timestamps = readFiltered(NESTED_TS_FILE, filter,
                r -> r.getStruct("event").getTimestamp("ts"));
            assertThat(timestamps).hasSize(6);
        for (Instant ts : timestamps) {
            assertThat(ts).isAfterOrEqualTo(cutoff);
        }
    }

    @Test
    void testFilterOnNestedTimestampSkipsAllRowGroups() throws Exception {
        // Filter: event.ts > 2025-01-01 → no row group matches
        Instant cutoff = Instant.parse("2025-01-01T00:00:00Z");

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NESTED_TS_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("event.ts", cutoff);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    @Test
    void testFilterOnNestedTimestampKeepsOnlyLastRowGroup() throws Exception {
        // Filter: event.ts >= 2024-12-01 → skip RG0 and RG1, keep only RG2
        Instant cutoff = Instant.parse("2024-12-01T00:00:00Z");

        FilterPredicate filter = FilterPredicate.gtEq("event.ts", cutoff);
        List<String> labels = readFiltered(NESTED_TS_FILE, filter,
                r -> r.getStruct("event").getString("label"));
        assertThat(labels).containsExactly("g", "h", "i");
    }

    // ==================== IN predicate end-to-end ====================

    @Test
    void testIntInPredicateEndToEnd() throws Exception {
        // INT_FILE: RG0 id 1-100, RG1 id 101-200, RG2 id 201-300
        // IN(id, 50, 250) → record-level filtering returns exactly 2 rows
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.in("id", 50L, 250L);

            List<Long> ids = new ArrayList<>();
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
            }
            assertThat(ids).containsExactly(50L, 250L);
        }
    }

    @Test
    void testStringInPredicateEndToEnd() throws Exception {
        // INT_FILE: RG0 labels rg1_*, RG1 labels rg2_*, RG2 labels rg3_*
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.in("label", "rg1_1", "rg3_300");

            List<String> labels = new ArrayList<>();
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    labels.add(rows.getString("label"));
                }
            }
            assertThat(labels).containsExactly("rg1_1", "rg3_300");
        }
    }

    @Test
    void testDoubleInPredicateOnDoubleColumnEndToEnd() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            FilterPredicate filter = FilterPredicate.in("price", 20.0, 120.0);

            List<Double> prices = new ArrayList<>();
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    prices.add(rows.getDouble("price"));
                }
            }
            assertThat(prices).containsExactly(20.0, 120.0);
        }
    }

    @Test
    void testFloatInPredicateOnFloatColumnEndToEnd() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            FilterPredicate filter = FilterPredicate.in("rating", 2.0f, 8.0f, 0.1f);

            List<Float> ratings = new ArrayList<>();
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    ratings.add(rows.getFloat("rating"));
                }
            }
            assertThat(ratings).containsExactly(2.0f, 8.0f);
        }
    }

    // ==================== NOT(IN) end-to-end ====================

    @Test
    void testNotInPredicateEndToEnd() throws Exception {
        // INT_FILE: id values 1-300 across 3 row groups
        // NOT(IN(50, 150, 250)) → AND(NOT_EQ(50), NOT_EQ(150), NOT_EQ(250)) → all rows except those three
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.not(FilterPredicate.in("id", 50L, 150L, 250L));

            List<Long> ids = new ArrayList<>();
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                }
            }
            assertThat(ids).hasSize(297); // 300 - 3
            assertThat(ids).doesNotContain(50L, 150L, 250L);
        }
    }

    // ==================== Filter on non-filtered column ====================

    @Test
    void testFilterOnDifferentColumnThanRead() throws Exception {
        // Filter on "id" but read "value" column
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.gt("id", 200L);

            try (ColumnReader valueReader = reader.buildColumnReader("value").filter(filter).build()) {
                int totalRows = 0;
                while (valueReader.nextBatch()) {
                    long[] values = valueReader.getLongs();
                    int count = valueReader.getRecordCount();
                    totalRows += count;
                    for (int i = 0; i < count; i++) {
                        assertThat(values[i]).isGreaterThan(200L);
                    }
                }
                assertThat(totalRows).isEqualTo(100);
            }
        }
    }

    // ==================== Multi-file RowReader with Filter ====================

    @Test
    void testMultiFileRowReaderWithFilter() throws Exception {
        // Two copies of INT_FILE: 300 rows each, 600 total
        // Filter: id > 200 -> RG2 from each file = 200 rows
        List<InputFile> files = InputFile.ofPaths(List.of(INT_FILE, INT_FILE));
        FilterPredicate filter = FilterPredicate.gt("id", 200L);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(files);
             RowReader rows = parquet.buildRowReader().filter(filter).build()) {

            int totalRows = 0;
            while (rows.hasNext()) {
                rows.next();
                totalRows++;
                assertThat(rows.getLong("id")).isGreaterThan(200L);
            }
            assertThat(totalRows).isEqualTo(200);
        }
    }

    @Test
    void testMultiFileRowReaderWithProjectionAndFilter() throws Exception {
        List<InputFile> files = InputFile.ofPaths(List.of(INT_FILE, INT_FILE));
        FilterPredicate filter = FilterPredicate.lt("id", 101L);
        ColumnProjection projection = ColumnProjection.columns("id", "label");

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(files);
             RowReader rows = parquet.buildRowReader().projection(projection).filter(filter).build()) {

            int totalRows = 0;
            while (rows.hasNext()) {
                rows.next();
                totalRows++;
                assertThat(rows.getLong("id")).isBetween(1L, 100L);
                assertThat(rows.getString("label")).startsWith("rg1_");
            }
            assertThat(totalRows).isEqualTo(200);
        }
    }

    @Test
    void testMultiFileRowReaderFilterMatchesNoRowGroups() throws Exception {
        List<InputFile> files = InputFile.ofPaths(List.of(INT_FILE, INT_FILE));
        FilterPredicate filter = FilterPredicate.gt("id", 300L);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(files);
             RowReader rows = parquet.buildRowReader().filter(filter).build()) {

            assertThat(rows.hasNext()).isFalse();
        }
    }

    // ==================== Logical vs physical predicate equivalence ====================

    private static final Path LOGICAL_TYPES_FILE = Paths.get("src/test/resources/logical_types_test.parquet");

    @Test
    void datePredicateReturnsSameRowsAsPhysicalInt() throws Exception {
        // birth_date: [1990-01-15, 1985-06-30, 2000-12-25]
        // Filter: birth_date > 1990-01-15 → should return only 2000-12-25
        LocalDate cutoff = LocalDate.of(1990, 1, 15);
        FilterPredicate logical = FilterPredicate.gt("birth_date", cutoff);
        FilterPredicate physical = FilterPredicate.gt("birth_date", (int) cutoff.toEpochDay());

        List<LocalDate> expected = List.of(LocalDate.of(2000, 12, 25));
        assertThat(readFiltered(logical, r -> r.getDate("birth_date"))).isEqualTo(expected);
        assertThat(readFiltered(physical, r -> r.getDate("birth_date"))).isEqualTo(expected);
    }

    @Test
    void timestampPredicateReturnsSameRowsAsPhysicalLong() throws Exception {
        // created_at_micros: [2025-01-01T10:30:00.123456Z, 2025-01-02T14:45:30.654321Z, 2025-01-03T09:15:45.111222Z]
        // Filter: created_at_micros >= 2025-01-02T00:00:00Z → should return last 2 rows
        Instant cutoff = Instant.parse("2025-01-02T00:00:00Z");
        long cutoffMicros = Math.addExact(
                Math.multiplyExact(cutoff.getEpochSecond(), 1_000_000L),
                cutoff.getNano() / 1_000L);
        FilterPredicate logical = FilterPredicate.gtEq("created_at_micros", cutoff);
        FilterPredicate physical = FilterPredicate.gtEq("created_at_micros", cutoffMicros);

        List<Instant> expected = List.of(
                Instant.parse("2025-01-02T14:45:30.654321Z"),
                Instant.parse("2025-01-03T09:15:45.111222Z"));
        assertThat(readFiltered(logical, r -> r.getTimestamp("created_at_micros"))).isEqualTo(expected);
        assertThat(readFiltered(physical, r -> r.getTimestamp("created_at_micros"))).isEqualTo(expected);
    }

    @Test
    void timePredicateReturnsSameRowsAsPhysicalInt() throws Exception {
        // wake_time_millis: [07:30, 08:00, 06:45]
        // Filter: wake_time_millis < 07:30 → should return only 06:45
        LocalTime cutoff = LocalTime.of(7, 30);
        int cutoffMillis = Math.toIntExact(cutoff.toNanoOfDay() / 1_000_000L);
        FilterPredicate logical = FilterPredicate.lt("wake_time_millis", cutoff);
        FilterPredicate physical = FilterPredicate.lt("wake_time_millis", cutoffMillis);

        List<LocalTime> expected = List.of(LocalTime.of(6, 45));
        assertThat(readFiltered(logical, r -> r.getTime("wake_time_millis"))).isEqualTo(expected);
        assertThat(readFiltered(physical, r -> r.getTime("wake_time_millis"))).isEqualTo(expected);
    }

    @Test
    void decimalPredicateReturnsCorrectRows() throws Exception {
        // balance: [1234.56, 9876.54, 5555.55] (DECIMAL(10,2) stored as FIXED_LEN_BYTE_ARRAY)
        // Filter: balance > 5555.55 → should return only 9876.54
        FilterPredicate filter = FilterPredicate.gt("balance", new BigDecimal("5555.55"));

        List<BigDecimal> expected = List.of(new BigDecimal("9876.54"));
        assertThat(readFiltered(filter, r -> r.getDecimal("balance"))).isEqualTo(expected);
    }

    private <T> List<T> readFiltered(FilterPredicate filter, RowValueExtractor<T> extractor) throws Exception {
        return readFiltered(LOGICAL_TYPES_FILE, filter, extractor);
    }

    private <T> List<T> readFiltered(Path file, FilterPredicate filter, RowValueExtractor<T> extractor) throws Exception {
        List<T> values = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
                RowReader rows = reader.buildRowReader().filter(filter).build()) {
            while (rows.hasNext()) {
                rows.next();
                values.add(extractor.extract(rows));
            }
        }
        return values;
    }

    @FunctionalInterface
    private interface RowValueExtractor<T> {
        T extract(RowReader row);
    }

    // ==================== Type mismatch ====================

    @Test
    void intPredicateOnStringColumnThrowsAtReaderCreation() throws Exception {
        // "name" is a STRING (BYTE_ARRAY) column; applying an int predicate must fail immediately
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            assertThatThrownBy(() -> reader.buildRowReader().filter(FilterPredicate.eq("name", 42)).build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Column 'name' is annotated STRING"
                            + ", which takes String and byte[] literals, not an int");
        }
    }

    @Test
    void longPredicateOnDoubleColumnThrowsAtReaderCreation() throws Exception {
        // "price" is a DOUBLE column; applying a long predicate must fail immediately
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(MIXED_FILE))) {
            assertThatThrownBy(() -> reader.buildColumnReader("price").filter(FilterPredicate.gt("price", 100L)).build())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Column 'price' is an unannotated DOUBLE"
                            + ", which takes double literals, not a long");
        }
    }

    // ==================== Inline-stats per-page skip (files without ColumnIndex) ====================

    @Test
    void inlineStatsSkipProducesCorrectRowsForLeafFilter() throws Exception {
        // Files without a ColumnIndex still carry inline DataPageHeader.statistics.
        // Where a page's stats prove it cannot match, a null-placeholder may stand
        // for it instead of decoding. The record-level filter drops synthetic nulls
        // via three-valued logic.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INLINE_STATS_FILE))) {
            // value column is nullable (optional), so its pages can be skipped.
            FilterPredicate filter = FilterPredicate.lt("value", 2000L);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    long value = rows.getLong("value");
                    long id = rows.getLong("id");
                    assertThat(value).isLessThan(2000L);
                    // id is 0..9999; the filter keeps only the first 1000 rows (value 1000..1999).
                    assertThat(id).isBetween(0L, 999L);
                    totalRows++;
                }
                assertThat(totalRows).isEqualTo(1000);
            }
        }
    }

    @Test
    void inlineStatsSkipEmptyResultWhenNothingMatches() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INLINE_STATS_FILE))) {
            // value range is [1000, 10999]; this matches nothing — every page is droppable.
            FilterPredicate filter = FilterPredicate.gtEq("value", 100000L);
            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    @Test
    void inlineStatsSkipRespectsOrBranchConservatively() throws Exception {
        // Leaves under an OR are NOT AND-necessary, so pages must not be dropped
        // based on them. Expected rows: value < 500 (500 rows) + value > 10500 (499 rows) = 999.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INLINE_STATS_FILE))) {
            FilterPredicate filter = FilterPredicate.or(
                    FilterPredicate.lt("value", 1500L),
                    FilterPredicate.gt("value", 10500L));

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    long value = rows.getLong("value");
                    assertThat(value).matches(v -> v < 1500L || v > 10500L);
                    totalRows++;
                }
                // value 1000..1499 = 500 rows + value 10501..10999 = 499 rows
                assertThat(totalRows).isEqualTo(999);
            }
        }
    }

    /// The first page of `value` claims bounds of `[1, 5]` in its header, while its values and the
    /// row group's statistics lie in `[1000, 10999]`. The row group is proved to match in full, so
    /// its rows are not filtered, and a page dropped by its header would be returned as nulls.
    @Test
    void inlineStatsDropNoPageOfARowGroupProvedToMatch() throws Exception {
        byte[] file = withFirstPageBounds(Files.readAllBytes(INLINE_STATS_FILE), 1, 1L, 5L);

        List<Long> values = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
             RowReader rows = reader.buildRowReader().filter(FilterPredicate.gtEq("value", 1000L)).build()) {
            while (rows.hasNext()) {
                rows.next();
                values.add(rows.isNull("value") ? null : rows.getLong("value"));
            }
        }

        assertThat(values).containsExactlyElementsOf(LongStream.range(1000, 11000).boxed().toList());
    }

    /// `file` with the bounds in the first page header of `column`, an `INT64` column, overwritten
    /// by `min` and `max`.
    private static byte[] withFirstPageBounds(byte[] file, int column, long min, long max) throws IOException {
        int start;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            start = Math.toIntExact(
                    reader.getFileMetaData().rowGroups().getFirst().columns().get(column).chunkStartOffset());
        }
        ThriftCompactReader header = new ThriftCompactReader(ByteBuffer.wrap(file, start, file.length - start).slice(), 0);
        Statistics written = PageHeaderReader.read(header).dataPageHeader().statistics();
        ByteBuffer patched = ByteBuffer.wrap(file.clone()).order(ByteOrder.LITTLE_ENDIAN);
        long writtenMin = ByteBuffer.wrap(written.minValue()).order(ByteOrder.LITTLE_ENDIAN).getLong();
        long writtenMax = ByteBuffer.wrap(written.maxValue()).order(ByteOrder.LITTLE_ENDIAN).getLong();
        for (int i = start; i <= start + header.getBytesRead() - Long.BYTES; i++) {
            long bound = patched.getLong(i);
            if (bound == writtenMin) {
                patched.putLong(i, min);
            }
            else if (bound == writtenMax) {
                patched.putLong(i, max);
            }
        }
        return patched.array();
    }

    // ==================== Multi-file ColumnReaders with Filter ====================

    @Test
    void testColumnReadersWithFilter() throws Exception {
        // Filter: id > 200 -> RG2 from each file = 200 rows
        List<InputFile> files = InputFile.ofPaths(List.of(INT_FILE, INT_FILE));
        FilterPredicate filter = FilterPredicate.gt("id", 200L);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(files);
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("id", "value")).filter(filter).build()) {

            ColumnReader idReader = columns.getColumnReader("id");
            ColumnReader valueReader = columns.getColumnReader("value");

            int totalRows = 0;
            while (columns.nextBatch()) {
                int count = columns.getRecordCount();
                long[] ids = idReader.getLongs();
                long[] values = valueReader.getLongs();
                for (int i = 0; i < count; i++) {
                    assertThat(ids[i]).isGreaterThan(200L);
                    assertThat(values[i]).isGreaterThan(200L);
                }
                totalRows += count;
            }
            assertThat(totalRows).isEqualTo(200);
        }
    }

    @Test
    void testColumnReadersFilterMatchesNoRowGroups() throws Exception {
        List<InputFile> files = InputFile.ofPaths(List.of(INT_FILE, INT_FILE));
        FilterPredicate filter = FilterPredicate.eq("id", 999L);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(files);
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("id")).filter(filter).build()) {

            assertThat(columns.nextBatch()).isFalse();
        }
    }

    @Test
    void testColumnReadersFilterOnDifferentColumn() throws Exception {
        // Filter on "id" but read "value" and "label"
        List<InputFile> files = InputFile.ofPaths(List.of(INT_FILE, INT_FILE));
        FilterPredicate filter = FilterPredicate.gt("id", 200L);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(files);
             ColumnReaders columns = parquet.buildColumnReaders(ColumnProjection.columns("value", "label")).filter(filter).build()) {

            ColumnReader valueReader = columns.getColumnReader("value");
            ColumnReader labelReader = columns.getColumnReader("label");

            int totalRows = 0;
            while (columns.nextBatch()) {
                int count = columns.getRecordCount();
                long[] values = valueReader.getLongs();
                String[] labels = labelReader.getStrings();
                for (int i = 0; i < count; i++) {
                    assertThat(values[i]).isGreaterThan(200L);
                    assertThat(labels[i]).startsWith("rg3_");
                }
                totalRows += count;
            }
            assertThat(totalRows).isEqualTo(200);
        }
    }

    // ==================== Record-Level Filtering ====================

    @Test
    void testRecordLevelFilterReturnsOnlyMatchingRows() throws Exception {
        // RG1 has id 101-200. EQ filter for id=150 should return exactly 1 row.
        // Without record-level filtering, all 100 rows from RG1 would be returned.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.eq("id", 150L);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getLong("id")).isEqualTo(150L);
                }
                assertThat(totalRows).isEqualTo(1);
            }
        }
    }

    @Test
    void testRecordLevelFilterWithRangePredicate() throws Exception {
        // RG0: id 1-100. Filter: id > 90 AND id <= 100 → exactly 10 rows
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.and(
                    FilterPredicate.gt("id", 90L),
                    FilterPredicate.ltEq("id", 100L));

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getLong("id")).isBetween(91L, 100L);
                }
                assertThat(totalRows).isEqualTo(10);
            }
        }
    }

    @Test
    void testRecordLevelFilterWithProjection() throws Exception {
        // EQ filter returns 1 row; verify projected columns are accessible
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.eq("id", 250L);
            ColumnProjection projection = ColumnProjection.columns("id", "value", "label");

            try (RowReader rows = reader.buildRowReader().projection(projection).filter(filter).build()) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                assertThat(rows.getLong("id")).isEqualTo(250L);
                assertThat(rows.getLong("value")).isEqualTo(250L);
                assertThat(rows.getString("label")).isEqualTo("rg3_250");

                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    @Test
    void testRecordLevelFilterMultiFile() throws Exception {
        // Two copies of INT_FILE. EQ filter for id=50 → 1 matching row per file = 2 total
        List<InputFile> files = InputFile.ofPaths(List.of(INT_FILE, INT_FILE));
        FilterPredicate filter = FilterPredicate.eq("id", 50L);

        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader parquet = hardwood.openAll(files);
             RowReader rows = parquet.buildRowReader().filter(filter).build()) {

            int totalRows = 0;
            while (rows.hasNext()) {
                rows.next();
                totalRows++;
                assertThat(rows.getLong("id")).isEqualTo(50L);
            }
            assertThat(totalRows).isEqualTo(2);
        }
    }

    @Test
    void testRecordLevelFilterNoMatch() throws Exception {
        // RG1 has id 101-200. Row-group stats keep RG1 for id > 100,
        // but no row has id == 999. Record-level filter should return zero rows.
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INT_FILE))) {
            FilterPredicate filter = FilterPredicate.eq("id", 999L);

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    // ==================== IS NULL / IS NOT NULL end-to-end ====================

    private static final Path NULLS_FILE = Paths.get("src/test/resources/plain_uncompressed_with_nulls.parquet");

    @Test
    void testIsNullFilterReturnsOnlyNullRows() throws Exception {
        // File: id=[1,2,3], name=["alice", null, "charlie"]
        // IS NULL on "name" should return only row 1 (id=2)
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NULLS_FILE))) {
            FilterPredicate filter = FilterPredicate.isNull("name");

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getLong("id")).isEqualTo(2L);
                    assertThat(rows.isNull("name")).isTrue();
                }
                assertThat(totalRows).isEqualTo(1);
            }
        }
    }

    @Test
    void testIsNotNullFilterReturnsOnlyNonNullRows() throws Exception {
        // File: id=[1,2,3], name=["alice", null, "charlie"]
        // IS NOT NULL on "name" should return rows 0 and 2 (id=1 and id=3)
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NULLS_FILE))) {
            FilterPredicate filter = FilterPredicate.isNotNull("name");

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                List<Long> ids = new ArrayList<>();
                List<String> names = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    ids.add(rows.getLong("id"));
                    names.add(rows.getString("name"));
                }
                assertThat(ids).containsExactly(1L, 3L);
                assertThat(names).containsExactly("alice", "charlie");
            }
        }
    }

    @Test
    void testIsNotNullOnRequiredColumnReturnsAllRows() throws Exception {
        // IS NOT NULL on "id" (REQUIRED) -> all 3 rows
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NULLS_FILE))) {
            FilterPredicate filter = FilterPredicate.isNotNull("id");

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                }
                assertThat(totalRows).isEqualTo(3);
            }
        }
    }

    @Test
    void testIsNullCombinedWithAnd() throws Exception {
        // IS NULL on "name" AND id > 1 -> only id=2 matches (the null row)
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NULLS_FILE))) {
            FilterPredicate filter = FilterPredicate.and(
                    FilterPredicate.isNull("name"),
                    FilterPredicate.gt("id", 1L));

            try (RowReader rows = reader.buildRowReader().filter(filter).build()) {
                int totalRows = 0;
                while (rows.hasNext()) {
                    rows.next();
                    totalRows++;
                    assertThat(rows.getLong("id")).isEqualTo(2L);
                }
                assertThat(totalRows).isEqualTo(1);
            }
        }
    }
}
