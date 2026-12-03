/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// Columns without an offset index, read beside a filter column that has a page index: a
/// primitive `v` and a struct's leaf `s.x`. The filter's column index keeps two separate runs of
/// rows, so the header scan of each such column masks its pages against more than one matching
/// interval, its pages flushing at rows of their own, and the columns must stay aligned. Neither
/// has repetition, so its values are its rows and the scan masks its pages also where the read
/// decodes it through levels: `s.x` in a column read, and every column in a row read holding the
/// list `tags`.
class ScannedColumnUnderPageFilterTest {

    private static final int ROWS = 1000;
    private static final Set<FieldPath> UNINDEXED = Set.of(FieldPath.of("v"), FieldPath.of("s", "x"));
    /// Keeps the rows below 150 and those from 750 on: two runs, which the column index widens to
    /// the pages holding them, so each scan meets two matching intervals.
    private static final FilterPredicate TWO_RUNS =
            FilterPredicate.or(FilterPredicate.lt("key", 150), FilterPredicate.gtEq("key", 750));

    private static byte[] file;

    /// How the columns are read: `v` is decoded flat in all three, `s.x` through levels in the
    /// latter two.
    enum Read {
        FLAT_ROWS, NESTED_ROWS, COLUMNS
    }

    @BeforeAll
    static void writeFile() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("key", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("v", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .struct("s", RepetitionType.OPTIONAL, s -> s.primitive("x", PhysicalType.INT64, RepetitionType.REQUIRED))
                .list("tags", RepetitionType.REQUIRED, element -> element.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        // small pages, so that `key` has many and the other columns, whose values are wider,
        // flush at other rows
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema,
                WriterConfig.builder().pageTargetBytes(400).build())) {
            for (int i = 0; i < ROWS; i++) {
                int key = i;
                writer.rowWriter().writeRow(row -> row.setInt("key", key).setString("v", value(key))
                        .setStruct("s", s -> s.setLong("x", x(key)))
                        .setList("tags", tags -> tags.addInt(key)));
            }
        }
        file = FooterRewriter.rewrite(InMemoryFiles.toByteArray(out), ScannedColumnUnderPageFilterTest::withoutIndexes);
    }

    /// The footer with the offset index and column index of `v` and `s.x` taken away, so that their
    /// pages are found by scanning their headers.
    private static FileMetaData withoutIndexes(FileMetaData metaData) {
        return new FileMetaData(metaData.version(), metaData.schema(), metaData.numRows(),
                metaData.rowGroups().stream()
                        .map(rowGroup -> new RowGroup(rowGroup.columns().stream()
                                .map(chunk -> UNINDEXED.contains(chunk.metaData().pathInSchema())
                                        ? new ColumnChunk(chunk.metaData(), null, null, null, null, chunk.filePath())
                                        : chunk)
                                .toList(), rowGroup.totalByteSize(), rowGroup.numRows()))
                        .toList(),
                metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
    }

    private static String value(int key) {
        return String.format("value-of-row-%05d", key);
    }

    private static long x(int key) {
        return 10L * key;
    }

    @Test
    void fixtureIndexesOnlyKeyAndTags() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            List<ColumnChunk> chunks = reader.getFileMetaData().rowGroups().getFirst().columns();
            assertThat(chunks.get(0).offsetIndexOffset()).as("key's offset index").isNotNull();
            assertThat(chunks.get(1).offsetIndexOffset()).as("v's offset index").isNull();
            assertThat(chunks.get(2).offsetIndexOffset()).as("s.x's offset index").isNull();
            assertThat(chunks.get(3).offsetIndexOffset()).as("tags' offset index").isNotNull();
        }
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    void scannedColumnsStayAlignedAcrossTwoMatchingIntervals(Read read) throws IOException {
        List<Integer> expected = new ArrayList<>();
        for (int key = 0; key < ROWS; key++) {
            if (key < 150 || key >= 750) {
                expected.add(key);
            }
        }
        assertThat(read == Read.COLUMNS ? readColumns(TWO_RUNS, 0) : readRows(read == Read.NESTED_ROWS))
                .containsExactlyElementsOf(expected);
    }

    /// A skip masks the leading rows of the unit, which the scans mask their pages to.
    @Test
    void scannedColumnsStayAlignedPastSkip() throws IOException {
        List<Integer> expected = new ArrayList<>();
        for (int key = 600; key < ROWS; key++) {
            expected.add(key);
        }
        assertThat(readColumns(null, 600)).containsExactlyElementsOf(expected);
    }

    /// The keys of a row read filtered by [#TWO_RUNS], checking each row's `v` and `s.x`; a row read
    /// holding the list `tags` is a nested one.
    private static List<Integer> readRows(boolean nested) throws IOException {
        ColumnProjection projection = nested ? ColumnProjection.all() : ColumnProjection.columns("key", "v", "s");
        List<Integer> keys = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)));
             RowReader rows = reader.buildRowReader().projection(projection).filter(TWO_RUNS).build()) {
            while (rows.hasNext()) {
                rows.next();
                int key = rows.getInt("key");
                assertThat(rows.getString("v")).as("v of key %d", key).isEqualTo(value(key));
                assertThat(rows.getStruct("s").getLong("x")).as("s.x of key %d", key).isEqualTo(x(key));
                keys.add(key);
            }
        }
        return keys;
    }

    /// The keys of a column read of `key`, `v` and `s.x`, filtered by `filter` where it is not
    /// `null` and past `skip` rows, checking each row's `v` and `s.x`.
    private static List<Integer> readColumns(FilterPredicate filter, long skip) throws IOException {
        List<Integer> keys = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            ParquetFileReader.ColumnReadersBuilder builder =
                    reader.buildColumnReaders(ColumnProjection.columns("key", "v", "s.x")).skip(skip);
            try (ColumnReaders columns = (filter == null ? builder : builder.filter(filter)).build()) {
                readColumns(columns, keys);
            }
        }
        return keys;
    }

    /// Adds the keys of `columns`' batches to `keys`, checking each row's `v` and `s.x`.
    private static void readColumns(ColumnReaders columns, List<Integer> keys) throws IOException {
        ColumnReader key = columns.getColumnReader("key");
        ColumnReader v = columns.getColumnReader("v");
        ColumnReader x = columns.getColumnReader("s.x");
        while (columns.nextBatch()) {
            int[] keyValues = key.getInts();
            String[] vValues = v.getStrings();
            long[] xValues = x.getLongs();
            for (int i = 0; i < key.getRecordCount(); i++) {
                assertThat(vValues[i]).as("v of key %d", keyValues[i]).isEqualTo(value(keyValues[i]));
                assertThat(xValues[i]).as("s.x of key %d", keyValues[i]).isEqualTo(x(keyValues[i]));
                keys.add(keyValues[i]);
            }
        }
    }
}
