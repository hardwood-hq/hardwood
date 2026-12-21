/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.reader.fetch.IoBudget;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ReaderConfig;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class RowRangeTest {
    private static final Path RES = Path.of("src/test/resources");
    private static final Path FILE = RES.resolve("page_index_windows.parquet");
    private static final Path LISTS = RES.resolve("nested_v1_no_index.parquet");

    // Twelve groups of 400 records. The filter-only column rejects the first two
    // groups and part of the next. DuckDB supplies the physical positions.
    @ParameterizedTest
    @CsvSource({
            "100, 750, 0, 11",
            "100, 1251, 9, 500",
            "805, 1100, 0, 12",
            "799, 1201, 17, 400",
            "1213, 1680, 7, 91",
            "4790, 5100, 2, 100",
            "4800, 5100, 0, 1",
            "900, 901, 1, 1"
    })
    void matchesDuckDb(long start, long end, long skip, long head) throws Exception {
        List<Long> expected = new ArrayList<>();
        String sql = "SELECT c01 FROM read_parquet('" + FILE.toAbsolutePath() + "', file_row_number=true)"
                + " WHERE file_row_number >= " + start + " AND file_row_number < " + end
                + " AND c02 >= 17000 ORDER BY file_row_number LIMIT " + head + " OFFSET " + skip;
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:");
             Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            while (result.next()) {
                expected.add(result.getLong(1));
            }
        }
        FilterPredicate filter = FilterPredicate.gtEq("c02", 17000L);
        ColumnProjection projection = ColumnProjection.columns("c01");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE))) {
            List<Long> actual = new ArrayList<>();
            try (RowReader rows = reader.buildRowReader().projection(projection).head(head)
                    .filter(filter).rowRange(start, end).skip(skip).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    actual.add(rows.getLong("c01"));
                }
            }
            assertThat(actual).isEqualTo(expected);
            actual.clear();
            try (ColumnReader column = reader.buildColumnReader("c01").rowRange(start, end)
                    .filter(filter).skip(skip).head(head).batchSize(63).build()) {
                while (column.nextBatch()) {
                    for (int i = 0; i < column.getRecordCount(); i++) {
                        actual.add(column.getLongs()[i]);
                    }
                }
            }
            assertThat(actual).isEqualTo(expected);
            actual.clear();
            try (ColumnReaders columns = reader.buildColumnReaders(projection).skip(skip)
                    .filter(filter).head(head).rowRange(start, end).batchSize(65).build()) {
                while (columns.nextBatch()) {
                    for (int i = 0; i < columns.getRecordCount(); i++) {
                        actual.add(columns.getColumnReader(0).getLongs()[i]);
                    }
                }
            }
            assertThat(actual).isEqualTo(expected);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 4 })
    void unindexedListsAcrossFiles(int threads) throws Exception {
        List<InputFile> files = List.of(InputFile.of(LISTS), InputFile.of(LISTS));
        try (HardwoodContext context = HardwoodContext.create(threads);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("narrow", "tags.list.element"))
                     .filter(FilterPredicate.gtEq("narrow", 11)).rowRange(1971, 2050).skip(4).batchSize(63).build()) {
            int count = 0;
            while (columns.nextBatch()) {
                int[] values = columns.getColumnReader(0).getInts();
                String[] tags = columns.getColumnReader(1).getStrings();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    int expected = count < 25 ? 1975 + count : 11 + count - 25;
                    assertThat(values[i]).isEqualTo(expected);
                    assertThat(tags[2 * i]).isEqualTo(String.format("row=%05d", expected));
                    count++;
                }
            }
            assertThat(count).isEqualTo(64);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void boundsDataReads(boolean filtered) throws Exception {
        CountingInputFile input = new CountingInputFile(InputFile.of(FILE));
        try (ParquetFileReader reader = ParquetFileReader.open(input)) {
            ParquetFileReader.ColumnReaderBuilder builder = reader.buildColumnReader("c01")
                    .rowRange(450, 3900).head(800);
            if (filtered) {
                builder.filter(FilterPredicate.gtEq("c01", 0L));
            }
            int count = 0;
            try (ColumnReader column = builder.build()) {
                while (column.nextBatch()) {
                    for (int i = 0; i < column.getRecordCount(); i++) {
                        assertThat(column.getLongs()[i]).isEqualTo(20L * (450 + count++) + 1);
                    }
                }
            }
            assertThat(count).isEqualTo(800);
        }
        IoBudget.of(FILE, List.of("c01"), 450, 1250).assertWithin(input);
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void unindexedListWithBothBoundariesInOneGroup(boolean metadata) throws Exception {
        ReaderConfig config = ReaderConfig.builder().option("hardwood.metadata-filtering", Boolean.toString(metadata)).build();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(LISTS), config);
             RowReader rows = reader.buildRowReader().projection(ColumnProjection.columns("narrow", "tags"))
                     .rowRange(0, 12).rowRange(135, 203).filter(FilterPredicate.gtEq("narrow", 100)).skip(5).build()) {
            int expected = 140;
            while (rows.hasNext()) {
                rows.next();
                assertThat(rows.getInt("narrow")).isEqualTo(expected);
                assertThat(rows.getList("tags").get(0)).isEqualTo(String.format("row=%05d", expected));
                expected++;
            }
            assertThat(expected).isEqualTo(203);
        }
    }

    @Test
    void skipConsumesRange() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE));
             RowReader rows = reader.buildRowReader().rowRange(1, Long.MAX_VALUE).skip(Long.MAX_VALUE).build()) {
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @Test
    void rejectsInvalidCombinations() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE))) {
            RowGroupPredicate split = RowGroupPredicate.byteRange(0, 100);
            assertThatIllegalArgumentException().isThrownBy(() -> reader.buildRowReader().rowRange(-1, 4));
            assertThatIllegalArgumentException().isThrownBy(() -> reader.buildColumnReader(0).rowRange(3, 3));
            assertThatIllegalArgumentException().isThrownBy(() -> reader.buildRowReader().rowRange(4, 2));
            assertThatIllegalArgumentException().isThrownBy(() -> reader.buildRowReader().rowRange(1, 2).tail(1).build());
            assertThatIllegalArgumentException().isThrownBy(() -> reader.buildColumnReader(0).filter(split).rowRange(1, 2));
            assertThatIllegalArgumentException().isThrownBy(() -> reader.buildColumnReaders(ColumnProjection.all())
                    .rowRange(1, 2).filter(split));
        }
    }
}
