/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.LongPredicate;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The row indexes the row reader and the column readers report for the rows they return,
/// whichever rows the read skips before them.
///
/// The file holds row groups of 1000 rows in pages of 20. `row` is each row's index in the
/// file, so a read's indexes must equal the values it returns. `stripe` changes from page to
/// page, so that a filter on it leaves gaps within a row group, `group` is constant in a row
/// group, `parity` is even in every other row group and odd in the rest, over the same range, so
/// that only a dictionary or a Bloom filter tells them apart, and `list` repeats.
class RowIndexesReadTest {

    private static final int ROWS = 5_500;

    private static ByteBuffer file;

    @BeforeAll
    static void write() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("row", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("stripe", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("group", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("parity", PhysicalType.INT32, RepetitionType.REQUIRED)
                .list("list", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
                .build();
        long[] row = new long[ROWS];
        int[] stripe = new int[ROWS];
        int[] group = new int[ROWS];
        int[] parity = new int[ROWS];
        int[] offsets = new int[ROWS + 1];
        for (int i = 0; i < ROWS; i++) {
            row[i] = i;
            stripe[i] = i / 20 % 3;
            group[i] = i / 1000;
            parity[i] = i / 1000 % 2 + 2 * (i % 5);
            offsets[i + 1] = offsets[i] + i % 3;
        }
        long[] elements = LongStream.range(0, offsets[ROWS]).toArray();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.uncompressed())
                .rowGroupTargetRows(1000)
                .pageTargetRows(20)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.longs("row", row).ints("stripe", stripe)
                    .ints("group", group).ints("parity", parity).list("list", offsets).longs("list.list.element", elements));
        }
        file = out.buffer();
    }

    @Test
    void anUnfilteredReadReturnsEveryIndex() throws IOException {
        assertIndexes(new Read(), row -> true);
    }

    @Test
    void skippedPagesLeaveGaps() throws IOException {
        assertIndexes(new Read().filter(FilterPredicate.eq("stripe", 1)), row -> row / 20 % 3 == 1);
    }

    @Test
    void rowsDroppedWithinAPageLeaveGaps() throws IOException {
        assertIndexes(new Read().filter(FilterPredicate.and(FilterPredicate.gtEq("row", 1_990L),
                FilterPredicate.lt("row", 2_013L))), row -> row >= 1_990 && row < 2_013);
    }

    @Test
    void skippedRowGroupsCount() throws IOException {
        assertIndexes(new Read().filter(FilterPredicate.or(FilterPredicate.eq("group", 1),
                FilterPredicate.eq("group", 4))), row -> row / 1000 == 1 || row / 1000 == 4);
    }

    @Test
    void rowGroupsDroppedByTheirDictionaryCount() throws IOException {
        assertIndexes(new Read().filter(FilterPredicate.eq("parity", 5)),
                row -> row / 1000 % 2 == 1 && row % 5 == 2);
    }

    @Test
    void aFilterMatchingNothingReturnsNoIndex() throws IOException {
        assertIndexes(new Read().filter(FilterPredicate.eq("row", 1_000_000L)), row -> false);
    }

    @Test
    void rowGroupsOutsideTheByteRangeCount() throws IOException {
        // cuts the file before its fourth row group
        long cut;
        try (ParquetFileReader reader = open(1)) {
            cut = reader.getFileMetaData().rowGroups().get(3).columns().get(0).metaData().dataPageOffset();
        }
        FilterPredicate filter = FilterPredicate.eq("stripe", 2);
        assertIndexes(new Read().filter(filter).rowGroups(RowGroupPredicate.byteRange(0, cut)),
                row -> row < 3_000 && row / 20 % 3 == 2);
        assertIndexes(new Read().filter(filter).rowGroups(RowGroupPredicate.byteRange(cut, Long.MAX_VALUE)),
                row -> row >= 3_000 && row / 20 % 3 == 2);
    }

    @Test
    void skipAndHeadLeaveIndexesAsTheyAre() throws IOException {
        assertIndexes(new Read().skip(1_733).head(1_500), row -> row >= 1_733 && row < 3_233);
    }

    @Test
    void skipAndHeadOverAFilterLeaveIndexesAsTheyAre() throws IOException {
        // 20 of every 60 rows match: 10 matches into the second stripe up to its end
        assertIndexes(new Read().filter(FilterPredicate.eq("stripe", 0)).skip(30).head(10),
                row -> row >= 70 && row < 80);
    }

    @Test
    void indexesStartFromZeroInEachFile() throws IOException {
        List<Long> once = indexes(row -> row / 20 % 3 == 1);
        List<Long> twice = Stream.concat(once.stream(), once.stream()).toList();
        assertRead(new Read().files(2).filter(FilterPredicate.eq("stripe", 1)), twice);
    }

    @Test
    void aSkipIntoALaterFileLeavesIndexesAsTheyAre() throws IOException {
        assertRead(new Read().files(2).skip(ROWS + 1_733), indexes(row -> row >= 1_733));
    }

    /// Five files, of which the skip passes the first, and the third has no matching row.
    @Test
    void eachRowNamesItsFile() throws IOException {
        List<ByteBuffer> files = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            files.add(rows(i == 2 ? 50 : 100));
        }
        List<Integer> expected = new ArrayList<>();
        for (int fileIndex : new int[] { 1, 3, 4 }) {
            expected.addAll(Collections.nCopies(40, fileIndex));
        }
        FilterPredicate filter = FilterPredicate.gtEq("row", 60L);
        try (ParquetFileReader reader = ParquetFileReader.openAll(
                files.stream().map(f -> InputFile.of(f.duplicate())).toList());
             RowReader rows = reader.buildRowReader().filter(filter).skip(40).build();
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("row")).filter(filter)
                     .skip(40).batchSize(30).build()) {
            List<Integer> fileIndexes = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                fileIndexes.add(rows.getFileIndex());
            }
            assertThat(fileIndexes).as("row reader").isEqualTo(expected);

            fileIndexes.clear();
            while (columns.nextBatch()) {
                fileIndexes.addAll(Collections.nCopies(columns.getRecordCount(), columns.getFileIndex()));
            }
            assertThat(fileIndexes).as("column readers").isEqualTo(expected);
        }
    }

    @Test
    void aTailReadReportsIndexes() throws IOException {
        try (ParquetFileReader reader = open(1);
             RowReader rows = reader.buildRowReader().tail(733).rowIndexes().build()) {
            assertThat(indexesOf(rows)).isEqualTo(indexes(row -> row >= ROWS - 733));
        }
    }

    @Test
    void aRepeatedColumnHasAnIndexPerRecord() throws IOException {
        List<Long> indexes = new ArrayList<>();
        try (ParquetFileReader reader = open(1);
             ColumnReader list = reader.buildColumnReader("list.list.element")
                     .filter(FilterPredicate.eq("stripe", 1)).rowIndexes().build()) {
            while (list.nextBatch()) {
                assertThat(list.getRowIndexes()).hasSize(list.getRecordCount());
                LongStream.of(list.getRowIndexes()).forEach(indexes::add);
            }
        }
        assertThat(indexes).isEqualTo(indexes(row -> row / 20 % 3 == 1));
    }

    @Test
    void indexesAreKeptWhereArraysAreReused() throws IOException {
        List<long[]> kept = new ArrayList<>();
        try (ParquetFileReader reader = open(1);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("row"))
                     .batchSize(100).reuseArrays().rowIndexes().build()) {
            while (columns.nextBatch()) {
                kept.add(columns.getRowIndexes());
            }
        }
        assertThat(kept.stream().flatMapToLong(LongStream::of).boxed().toList()).isEqualTo(indexes(row -> true));
    }

    /// A file without an OffsetIndex, whose pages are found by scanning it, with pages that
    /// their inline statistics drop. Its `id` is each row's index.
    @ParameterizedTest
    @ValueSource(strings = { "v1", "v2" })
    void aScannedFileReportsIndexes(String pageVersion) throws IOException {
        Path path = Path.of("src/test/resources/inline_null_pages_" + pageVersion + ".parquet");
        FilterPredicate filter = FilterPredicate.isNotNull("value");
        List<Long> expected = LongStream.range(0, 1000).filter(row -> row < 300 || row >= 600).boxed().toList();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path));
             ColumnReader id = reader.buildColumnReader("id").filter(filter).rowIndexes().build();
             RowReader rows = reader.buildRowReader().filter(filter).rowIndexes().build()) {
            assertThat(indexesOf(id)).isEqualTo(expected);
            List<Long> read = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                read.add(rows.getRowIndex());
            }
            assertThat(read).isEqualTo(expected);
        }
    }

    @Test
    void aReaderBuiltWithoutIndexesRefusesThem() throws IOException {
        String message = "[<memory>] The reader was built without row indexes; "
                + "request them with rowIndexes() on its builder";
        try (ParquetFileReader reader = open(1);
             RowReader rows = reader.rowReader();
             ColumnReader column = reader.columnReader("row");
             ColumnReaders columns = reader.columnReaders(ColumnProjection.columns("row"))) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            assertThat(column.nextBatch()).isTrue();
            assertThat(columns.nextBatch()).isTrue();
            assertThatThrownBy(rows::getRowIndex).isInstanceOf(IllegalStateException.class).hasMessage(message);
            assertThatThrownBy(column::getRowIndexes).isInstanceOf(IllegalStateException.class).hasMessage(message);
            assertThatThrownBy(columns::getRowIndexes).isInstanceOf(IllegalStateException.class).hasMessage(message);
        }
    }

    @Test
    void aReaderWithoutACurrentRowOrBatchHasNoIndex() throws IOException {
        try (ParquetFileReader reader = open(1);
             RowReader rows = reader.buildRowReader().head(1).rowIndexes().build();
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("row")).rowIndexes()
                     .build()) {
            String noRow = "[<memory>] No current row; call next() before getRowIndex()";
            assertThatThrownBy(rows::getRowIndex).isInstanceOf(IllegalStateException.class).hasMessage(noRow);
            rows.hasNext();
            rows.next();
            assertThat(rows.getRowIndex()).isZero();
            assertThat(rows.getFileIndex()).isZero();
            assertThat(rows.hasNext()).isFalse();
            assertThatThrownBy(rows::getRowIndex).isInstanceOf(IllegalStateException.class).hasMessage(noRow);
            assertThatThrownBy(rows::getFileIndex).isInstanceOf(IllegalStateException.class)
                    .hasMessage("[<memory>] No current row; call next() before getFileIndex()");
            assertThatThrownBy(columns::getRowIndexes).isInstanceOf(IllegalStateException.class)
                    .hasMessage("[<memory>] No batch available. Call nextBatch() first.");
            assertThatThrownBy(columns::getFileIndex).isInstanceOf(IllegalStateException.class)
                    .hasMessage("[<memory>] No batch available. Call nextBatch() first.");
        }
    }

    /// A read of many files lets go of a file's metadata once it has passed the file, also where
    /// statistics drop every row group of it.
    @Test
    @Timeout(20)
    void theRowGroupsOfPassedFilesAreNotHeld() throws Exception {
        int files = 20;
        List<WeakReference<RowGroup>> rowGroups = Collections.synchronizedList(new ArrayList<>());
        MetadataSource source = input -> {
            ParsedFooter footer = ParsedFooter.readFrom(input);
            rowGroups.add(new WeakReference<>(footer.metaData().rowGroups().getFirst()));
            return footer;
        };
        try (HardwoodContext context = HardwoodContext.builder().metadataSource(source).build();
             ParquetFileReader reader = ParquetFileReader.openAll(
                     Stream.generate(() -> InputFile.of(file.duplicate())).limit(files).toList(), context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("row"))
                     .filter(FilterPredicate.eq("row", 1_000_000L)).rowIndexes().build()) {
            assertThat(columns.nextBatch()).isFalse();
            assertThat(rowGroups).hasSize(files);
            // the reader keeps the first file's footer
            while (rowGroups.stream().filter(rowGroup -> rowGroup.get() != null).count() > 1) {
                System.gc();
                Thread.sleep(10);
            }
        }
    }

    /// What a read selects, for each of the readers.
    private static final class Read {
        private int files = 1;
        private FilterPredicate filter;
        private RowGroupPredicate rowGroups;
        private long skip;
        private long head;

        Read files(int files) {
            this.files = files;
            return this;
        }

        Read filter(FilterPredicate filter) {
            this.filter = filter;
            return this;
        }

        Read rowGroups(RowGroupPredicate rowGroups) {
            this.rowGroups = rowGroups;
            return this;
        }

        Read skip(long skip) {
            this.skip = skip;
            return this;
        }

        Read head(long head) {
            this.head = head;
            return this;
        }
    }

    private static void assertIndexes(Read read, LongPredicate expected) throws IOException {
        assertRead(read, indexes(expected));
    }

    /// Reads `read` through each reader, and asserts that the indexes are `expected` and each is
    /// its row's `row` value.
    private static void assertRead(Read read, List<Long> expected) throws IOException {
        try (ParquetFileReader reader = open(read.files)) {
            ParquetFileReader.RowReaderBuilder rowBuilder = reader.buildRowReader()
                    .filter(read.filter).filter(read.rowGroups).skip(read.skip).rowIndexes();
            ParquetFileReader.ColumnReadersBuilder columnsBuilder = reader
                    .buildColumnReaders(ColumnProjection.columns("list", "row"))
                    .filter(read.filter).filter(read.rowGroups).skip(read.skip).rowIndexes();
            if (read.head > 0) {
                rowBuilder.head(read.head);
                columnsBuilder.head(read.head);
            }
            try (RowReader rows = rowBuilder.build(); ColumnReaders columns = columnsBuilder.build()) {
                assertThat(indexesOf(rows)).as("row reader").isEqualTo(expected);
                List<Long> indexes = new ArrayList<>();
                while (columns.nextBatch()) {
                    assertThat(columns.getRowIndexes()).isEqualTo(columns.getColumnReader("row").getLongs());
                    assertThat(columns.getColumnReader("list.list.element").getRowIndexes())
                            .isEqualTo(columns.getRowIndexes());
                    LongStream.of(columns.getRowIndexes()).forEach(indexes::add);
                }
                assertThat(indexes).as("column readers").isEqualTo(expected);
            }
            if (read.files > 1) {
                // a single column reader reads one file
                return;
            }
            ParquetFileReader.ColumnReaderBuilder columnBuilder = reader.buildColumnReader("row")
                    .filter(read.filter).filter(read.rowGroups).skip(read.skip).rowIndexes();
            if (read.head > 0) {
                columnBuilder.head(read.head);
            }
            try (ColumnReader column = columnBuilder.build()) {
                assertThat(indexesOf(column)).as("column reader").isEqualTo(expected);
            }
        }
    }

    /// A file of `count` rows with the column `row` alone.
    private static ByteBuffer rows(int count) throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("row", PhysicalType.INT64, RepetitionType.REQUIRED).build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.columnWriter().writeBatch(batch -> batch.longs("row", LongStream.range(0, count).toArray()));
        }
        return out.buffer();
    }

    private static ParquetFileReader open(int files) throws IOException {
        return ParquetFileReader.openAll(
                Stream.generate(() -> InputFile.of(file.duplicate())).limit(files).toList());
    }

    private static List<Long> indexes(LongPredicate expected) {
        return LongStream.range(0, ROWS).filter(expected).boxed().toList();
    }

    private static List<Long> indexesOf(RowReader rows) throws IOException {
        List<Long> indexes = new ArrayList<>();
        while (rows.hasNext()) {
            rows.next();
            assertThat(rows.getRowIndex()).isEqualTo(rows.getLong("row"));
            indexes.add(rows.getRowIndex());
        }
        return indexes;
    }

    /// The indexes of a reader of a column holding each row's index.
    private static List<Long> indexesOf(ColumnReader row) throws IOException {
        List<Long> indexes = new ArrayList<>();
        while (row.nextBatch()) {
            assertThat(row.getRowIndexes()).isEqualTo(row.getLongs());
            LongStream.of(row.getRowIndexes()).forEach(indexes::add);
        }
        return indexes;
    }
}
