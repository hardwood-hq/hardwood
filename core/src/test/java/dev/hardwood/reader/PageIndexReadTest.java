/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.ToLongFunction;
import java.util.function.UnaryOperator;

import org.junit.jupiter.api.Test;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.io.CountingInputFile.Read;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.internal.thrift.ThriftCompactConstants.FieldType;
import dev.hardwood.internal.thrift.ThriftStructBuilder;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [ParquetFileReader#getRowGroupIndexes(int, int)] gives a row group's indexes, and the handle
/// reads the page index of a chunk on first access, checked as a read checks it, and keeps it.
class PageIndexReadTest {

    /// One row group of 10,000 rows; `id` holds 1 to 10,000 in ten pages of 1,024 rows, the last
    /// shorter, with no dictionary page.
    private static final Path PAGE_INDEX = Path.of("src/test/resources/page_index_test.parquet");
    /// Three row groups of 1,000 rows; `id` holds 0 to 2,999, one page per row group.
    private static final Path MULTI_ROW_GROUP = Path.of("src/test/resources/multi_row_group_page_index.parquet");
    private static final Path NO_INDEX = Path.of("src/test/resources/misaligned_pages_no_index.parquet");

    @Test
    void readsTheColumnIndexAndOffsetIndexOfAChunk() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PAGE_INDEX))) {
            RowGroup rowGroup = reader.getFileMetaData().rowGroups().get(0);
            ColumnChunk id = rowGroup.columns().get(0);

            RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 0);
            ColumnIndex columnIndex = indexes.getColumnIndex(0);
            OffsetIndex offsetIndex = indexes.getOffsetIndex(0);

            assertThat(columnIndex.getPageCount()).isEqualTo(10);
            assertThat(columnIndex.boundaryOrder()).isEqualTo(ColumnIndex.BoundaryOrder.ASCENDING);
            assertThat(columnIndex.nullPages()).containsOnly(false);
            assertThat(columnIndex.nullCounts()).containsOnly(0L);

            List<PageLocation> pages = offsetIndex.pageLocations();
            assertThat(pages).hasSize(10);
            assertThat(pages.get(0)).isEqualTo(new PageLocation(4, 8214, 0));
            assertThat(pages.get(1)).isEqualTo(new PageLocation(8218, 8214, 1024));
            long chunkEnd = id.chunkStartOffset() + id.metaData().totalCompressedSize();
            for (int page = 0; page < pages.size(); page++) {
                PageLocation location = pages.get(page);
                long nextOffset = page + 1 < pages.size() ? pages.get(page + 1).offset() : chunkEnd;
                long nextFirstRow = page + 1 < pages.size() ? pages.get(page + 1).firstRowIndex() : rowGroup.numRows();
                assertThat(location.firstRowIndex()).as("first row of page %d", page).isEqualTo(page * 1024L);
                assertThat(location.offset() + location.compressedPageSize())
                        .as("end of page %d", page).isEqualTo(nextOffset);
                // id is the row's index plus one, so each page's bounds are its first and last row's
                assertThat(int64(columnIndex.minValues().get(page)))
                        .as("min of page %d", page).isEqualTo(location.firstRowIndex() + 1);
                assertThat(int64(columnIndex.maxValues().get(page)))
                        .as("max of page %d", page).isEqualTo(nextFirstRow);
            }
        }
    }

    @Test
    void aChunkWithoutAPageIndexReadsAsNull() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(NO_INDEX))) {
            RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 0);
            assertThat(indexes.getColumnIndex(0)).isNull();
            assertThat(indexes.getOffsetIndex(0)).isNull();
        }
    }

    /// Obtaining the handle reads no index; each structure is one read of its range, on its first
    /// access, and a later access reads nothing.
    @Test
    void eachStructureIsOneReadOfItsRangeOnFirstAccess() throws Exception {
        CountingInputFile file = new CountingInputFile(InputFile.of(MULTI_ROW_GROUP));
        try (ParquetFileReader reader = ParquetFileReader.open(file)) {
            ColumnChunk chunk = reader.getFileMetaData().rowGroups().get(1).columns().get(0);
            int footerReads = file.readCount();

            RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 1);
            assertThat(file.readCount()).as("obtaining the handle").isEqualTo(footerReads);

            ColumnIndex columnIndex = indexes.getColumnIndex(0);
            OffsetIndex offsetIndex = indexes.getOffsetIndex(0);
            assertThat(indexes.getColumnIndex(0)).isSameAs(columnIndex);
            assertThat(indexes.getOffsetIndex(0)).isSameAs(offsetIndex);

            assertThat(file.reads().subList(footerReads, file.readCount())).containsExactly(
                    new Read(chunk.columnIndexOffset(), chunk.columnIndexLength(), "rg=1 indexes"),
                    new Read(chunk.offsetIndexOffset(), chunk.offsetIndexLength(), "rg=1 indexes"));
        }
    }

    /// The reader keeps nothing: a second handle on the same row group reads the index again.
    @Test
    void aNewHandleReadsAgain() throws Exception {
        CountingInputFile file = new CountingInputFile(InputFile.of(MULTI_ROW_GROUP));
        try (ParquetFileReader reader = ParquetFileReader.open(file)) {
            reader.getRowGroupIndexes(0, 1).getColumnIndex(0);
            int reads = file.readCount();

            reader.getRowGroupIndexes(0, 1).getColumnIndex(0);

            assertThat(file.readCount()).isEqualTo(reads + 1);
        }
    }

    /// Threads asking for the same index at once all get the one the handle keeps.
    @Test
    void concurrentFirstRequestsGetOneIndex() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PAGE_INDEX));
                ExecutorService executor = Executors.newFixedThreadPool(8)) {
            RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 0);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<OffsetIndex>> results = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                results.add(executor.submit(() -> {
                    start.await();
                    return indexes.getOffsetIndex(0);
                }));
            }
            start.countDown();

            OffsetIndex kept = indexes.getOffsetIndex(0);
            for (Future<OffsetIndex> result : results) {
                assertThat(result.get()).isSameAs(kept);
            }
        }
    }

    /// The handle's indexes are plain values: they outlive the reader, and the handle refuses
    /// further access once it is closed, whether or not it read the structure before.
    @Test
    void afterTheReaderClosesIndexesStayValidAndTheHandleRefusesAccess() throws Exception {
        ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PAGE_INDEX));
        RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 0);
        OffsetIndex offsetIndex = indexes.getOffsetIndex(0);
        reader.close();

        assertThat(offsetIndex.pageLocations()).hasSize(10);
        assertThatThrownBy(() -> indexes.getOffsetIndex(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("ParquetFileReader is closed");
        assertThatThrownBy(() -> indexes.getColumnIndex(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("ParquetFileReader is closed");
    }

    /// Columns are numbered in the leaf order of each file's own schema. Two files whose leaves
    /// are (a, b) and (b, a), laid out like `compat_order_ab.parquet` and `compat_order_ba.parquet`
    /// but with a page index, which those fixtures lack: column 0 of the second file is `b`, while
    /// [ParquetFileReader#columnReader(int)] reads `a` from both.
    @Test
    void aLaterFilesColumnsAreNumberedInItsOwnLeafOrder() throws Exception {
        ByteBuffer ab = twoColumns(new String[]{ "a", "b" }, new long[]{ 1, 2, 3 }, new long[]{ 101, 102, 103 });
        ByteBuffer ba = twoColumns(new String[]{ "b", "a" }, new long[]{ 104, 105, 106 }, new long[]{ 4, 5, 6 });

        try (ParquetFileReader reader = ParquetFileReader.openAll(List.of(InputFile.of(ab), InputFile.of(ba)))) {
            assertThat(reader.getFileSchema().getColumn(0).name()).isEqualTo("a");
            assertThat(reader.getFileMetaData(1).rowGroups().get(0).columns().get(0).metaData().pathInSchema()
                    .toString()).isEqualTo("b");

            RowGroupIndexes second = reader.getRowGroupIndexes(1, 0);
            assertThat(int64(second.getColumnIndex(0).minValues().get(0))).isEqualTo(104L);
            assertThat(int64(second.getColumnIndex(1).minValues().get(0))).isEqualTo(4L);
        }
    }

    @Test
    void aChunkOfALaterFileIsReadFromThatFile() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.openAll(
                List.of(InputFile.of(PAGE_INDEX), InputFile.of(MULTI_ROW_GROUP)))) {
            RowGroupIndexes indexes = reader.getRowGroupIndexes(1, 1);
            assertThat(indexes.getOffsetIndex(0).pageLocations()).containsExactly(new PageLocation(16056, 8026, 0));
            ColumnIndex columnIndex = indexes.getColumnIndex(0);
            assertThat(int64(columnIndex.minValues().get(0))).isEqualTo(1000L);
            assertThat(int64(columnIndex.maxValues().get(0))).isEqualTo(1999L);
        }
    }

    /// The one-index form addresses the first file, as [ParquetFileReader#getFileMetaData()] does.
    @Test
    void theOneIndexFormReadsTheFirstFile() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.openAll(
                List.of(InputFile.of(MULTI_ROW_GROUP), InputFile.of(PAGE_INDEX)))) {
            RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 2);
            assertThat(int64(indexes.getColumnIndex(0).minValues().get(0))).isEqualTo(2000L);
            assertThat(indexes.getOffsetIndex(0).pageLocations()).containsExactly(new PageLocation(32108, 8026, 0));
        }
    }

    /// A read drops the footer of a later file once it is done with it; the call reads it again.
    @Test
    void aLaterFileWhoseFooterWasDroppedIsReadAgain() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.openAll(
                List.of(InputFile.of(PAGE_INDEX), InputFile.of(MULTI_ROW_GROUP)))) {
            FileMetaData metaData = reader.getFileMetaData(1);
            try (ColumnReaders columns = reader.columnReaders(ColumnProjection.columns("id"))) {
                while (columns.nextBatch()) {
                    // read both files
                }
            }
            assertThat(reader.getFileMetaData(1)).as("the footer is loaded afresh").isNotSameAs(metaData);

            assertThat(int64(reader.getRowGroupIndexes(1, 2).getColumnIndex(0).minValues().get(0))).isEqualTo(2000L);
        }
    }

    @Test
    void indexesCanBeReadWhileAColumnReaderIsOpen() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PAGE_INDEX));
                ColumnReader column = reader.columnReader("id")) {
            assertThat(column.nextBatch()).isTrue();

            RowGroupIndexes indexes = reader.getRowGroupIndexes(0, 0);
            assertThat(int64(indexes.getColumnIndex(1).minValues().get(0))).isEqualTo(7L);
            assertThat(indexes.getOffsetIndex(1).pageLocations()).hasSize(10);
        }
    }

    @Test
    void anIndexOutOfRangeIsRejected() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.openAll(
                List.of(InputFile.of(PAGE_INDEX), InputFile.of(MULTI_ROW_GROUP)))) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(2, 0).getColumnIndex(0))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("No file 2: the reader has 2 files");
            assertThatThrownBy(() -> reader.getFileMetaData(2))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("No file 2: the reader has 2 files");
            assertThatThrownBy(() -> reader.getRowGroupIndexes(1, 3).getColumnIndex(0))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[multi_row_group_page_index.parquet] No row group 3: the file has 3 row groups");
            assertThatThrownBy(() -> reader.getRowGroupIndexes(1, 0).getOffsetIndex(2))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[multi_row_group_page_index.parquet] No column 2: the row group has 2 columns");
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, -1).getOffsetIndex(0))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[page_index_test.parquet] No row group -1: the file has 1 row group");
        }
    }

    @Test
    void aClosedReaderGivesNoHandle() throws Exception {
        ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PAGE_INDEX));
        reader.close();

        assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getColumnIndex(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("ParquetFileReader is closed");
    }

    /// Whether or not the chunk has a page index: the data, and so the index, of a chunk in
    /// another file is not this file's to read.
    @Test
    void aChunkInAnotherFileIsRefusedEvenWithoutAnIndex() throws Exception {
        byte[] file = rewriteChunk(Files.readAllBytes(MULTI_ROW_GROUP), chunk -> new ColumnChunk(chunk.metaData(),
                null, null, null, null, "part-1.parquet"));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getColumnIndex(0))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("[<memory>: row group 0, column 'id'] Column chunk stores its data in a separate"
                            + " file ('part-1.parquet'); the split-file layout is not supported");
        }
    }

    /// A failure the file raises unchecked while the index is read is placed at the chunk, as a
    /// failure to parse it is.
    @Test
    void anUncheckedFailureReadingTheIndexNamesTheChunk() throws Exception {
        InputFile delegate = InputFile.of(PAGE_INDEX);
        long columnIndexOffset;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PAGE_INDEX))) {
            columnIndexOffset = reader.getFileMetaData().rowGroups().get(0).columns().get(0).columnIndexOffset();
        }
        InputFile failing = new CountingInputFile(delegate) {
            @Override
            public ByteBuffer readRange(long offset, int length) throws IOException {
                if (offset == columnIndexOffset) {
                    throw new UncheckedIOException(new IOException("connection reset"));
                }
                return super.readRange(offset, length);
            }
        };

        try (ParquetFileReader reader = ParquetFileReader.open(failing)) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getColumnIndex(0))
                    .isInstanceOf(UncheckedIOException.class)
                    .hasMessage("[page_index_test.parquet: row group 0, column 'id'] java.io.IOException: connection reset");
        }
    }

    /// An interrupt of the read leaves as raised, still an [InterruptedIOException].
    @Test
    void anInterruptedReadKeepsItsType() throws Exception {
        long columnIndexOffset;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(PAGE_INDEX))) {
            columnIndexOffset = reader.getFileMetaData().rowGroups().get(0).columns().get(0).columnIndexOffset();
        }
        InputFile interrupted = new CountingInputFile(InputFile.of(PAGE_INDEX)) {
            @Override
            public ByteBuffer readRange(long offset, int length) throws IOException {
                if (offset == columnIndexOffset) {
                    throw new InterruptedIOException("interrupted");
                }
                return super.readRange(offset, length);
            }
        };

        try (ParquetFileReader reader = ParquetFileReader.open(interrupted)) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getColumnIndex(0))
                    .isInstanceOf(InterruptedIOException.class)
                    .hasMessage("interrupted");
        }
    }

    @Test
    void aMalformedColumnIndexFailsNamingTheChunk() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(withMalformedColumnIndex()))) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getColumnIndex(0))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 'id'] Failed to parse the page index: "
                            + "ColumnIndex is missing required fields: min_values, max_values, boundary_order");
        }
    }

    /// With the footer from a [dev.hardwood.MetadataSource], the failure says so, as a read's does.
    @Test
    void aMalformedIndexUnderASuppliedFooterSaysWhereTheFooterCameFrom() throws Exception {
        ByteBuffer bytes = withMalformedColumnIndex();
        ParsedFooter footer;
        try (InputFile file = InputFile.of(bytes.duplicate())) {
            file.open();
            footer = ParsedFooter.readFrom(file);
        }
        try (HardwoodContext context = HardwoodContext.builder().metadataSource(file -> footer).build();
                ParquetFileReader reader = ParquetFileReader.open(InputFile.of(bytes.duplicate()), context)) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getColumnIndex(0))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 'id'] Failed to parse the page index: "
                            + "ColumnIndex is missing required fields: min_values, max_values, boundary_order"
                            + " (footer supplied by the MetadataSource; the file may have changed since the"
                            + " footer was read)");
        }
    }

    @Test
    void anOffsetIndexContradictingItsChunkFails() throws Exception {
        byte[] offsetIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST).structList()
                .stop().build();
        ByteBuffer file = withIndexBytes(MULTI_ROW_GROUP, ColumnChunk::offsetIndexOffset, offsetIndex);

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getOffsetIndex(0))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 'id'] Failed to parse the page index:"
                            + " Malformed Parquet metadata: OffsetIndex.page_locations is empty"
                            + " but the column chunk has 1000 values");
        }
    }

    @Test
    void aTruncatedOffsetIndexFails() throws Exception {
        byte[] file = rewriteChunk(Files.readAllBytes(MULTI_ROW_GROUP), chunk -> new ColumnChunk(chunk.metaData(),
                chunk.offsetIndexOffset(), 3, chunk.columnIndexOffset(), chunk.columnIndexLength(), ""));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getOffsetIndex(0))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 'id'] Failed to parse the page index: "
                            + "Unexpected EOF while reading varint");
        }
    }

    @Test
    void anIndexOutsideTheFileFails() throws Exception {
        byte[] bytes = Files.readAllBytes(MULTI_ROW_GROUP);
        byte[] file = rewriteChunk(bytes, chunk -> new ColumnChunk(chunk.metaData(), chunk.offsetIndexOffset(),
                chunk.offsetIndexLength(), chunk.columnIndexOffset(), bytes.length, ""));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            long start = reader.getFileMetaData().rowGroups().get(0).columns().get(0).columnIndexOffset();

            assertThatThrownBy(() -> reader.getRowGroupIndexes(0, 0).getColumnIndex(0))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 'id'] The column index [" + start + ", "
                            + (start + bytes.length) + ") lies outside the file of " + file.length + " bytes");
        }
    }

    /// `page_index_test.parquet` with the ColumnIndex of column `id` holding `null_pages` alone:
    /// the other three required fields never arrive.
    private static ByteBuffer withMalformedColumnIndex() throws Exception {
        byte[] columnIndex = new ThriftStructBuilder()
                .field(1, FieldType.LIST).boolList(false)
                .stop().build();
        return withIndexBytes(PAGE_INDEX, ColumnChunk::columnIndexOffset, columnIndex);
    }

    /// `fixture` with the page-index structure `offset` locates for column `id` of row group 0
    /// overwritten by `replacement`, which is shorter than the structure; the bytes after its stop
    /// field are left in place and never read.
    private static ByteBuffer withIndexBytes(Path fixture, ToLongFunction<ColumnChunk> offset, byte[] replacement)
            throws Exception {
        byte[] bytes = Files.readAllBytes(fixture);
        ColumnChunk chunk;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(bytes)))) {
            chunk = reader.getFileMetaData().rowGroups().get(0).columns().get(0);
        }
        System.arraycopy(replacement, 0, bytes, Math.toIntExact(offset.applyAsLong(chunk)), replacement.length);
        return ByteBuffer.wrap(bytes);
    }

    /// `file` with column `id` of row group 0 replaced by what `patch` makes of it.
    private static byte[] rewriteChunk(byte[] file, UnaryOperator<ColumnChunk> patch) throws Exception {
        return FooterRewriter.rewrite(file, metaData -> {
            List<RowGroup> rowGroups = metaData.rowGroups();
            RowGroup first = rowGroups.get(0);
            List<ColumnChunk> columns = new ArrayList<>(first.columns());
            columns.set(0, patch.apply(columns.get(0)));
            List<RowGroup> patched = new ArrayList<>(rowGroups);
            patched.set(0, new RowGroup(columns, first.totalByteSize(), first.numRows()));
            return new FileMetaData(metaData.version(), metaData.schema(), metaData.numRows(), patched,
                    metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
        });
    }

    /// One row group whose two `INT64` leaves are named `names`, holding `first` and `second`.
    private static ByteBuffer twoColumns(String[] names, long[] first, long[] second) throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive(names[0], PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive(names[1], PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.columnWriter().writeBatch(batch -> batch.longs(names[0], first).longs(names[1], second));
        }
        return ByteBuffer.wrap(InMemoryFiles.toByteArray(out));
    }

    private static long int64(byte[] plain) {
        return ByteBuffer.wrap(plain).order(ByteOrder.LITTLE_ENDIAN).getLong();
    }
}
