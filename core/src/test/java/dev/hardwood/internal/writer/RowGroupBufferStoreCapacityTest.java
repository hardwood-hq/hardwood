/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.compression.CompressorFactory;
import dev.hardwood.internal.compression.UncompressedCompressor;
import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.internal.thrift.FileMetaDataWriter;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.ColumnOrder;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.DataPageVersion;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A column chunk accumulates its row group in `int`-indexed stores, and [RowGroupBuffer#append]
/// cuts a row group before any of them would overflow, whatever the byte target says. The real
/// cap is two billion entries or two gigabytes of values per chunk, out of a test's reach, so
/// these lower it through the package-private constructor and hold the byte target far above it.
class RowGroupBufferStoreCapacityTest {

    private static final long LARGE_TARGET_BYTES = 1L << 30;
    private static final long DEFAULT_TARGET_ROWS = 1 << 20;

    @Test
    void rowGroupIsCutBeforeByteArrayContentOverflowsItsStore() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("s", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .build();
        byte[][] values = distinctValues(1000, 100);

        Buffered buffered = new Buffered(schema, DEFAULT_TARGET_ROWS, 10_000);
        buffered.append(Map.of(), new BinaryArrayColumnSource(values));

        assertThat(buffered.readBinaries()).isDeepEqualTo(values);
        // 10,000 bytes of content hold exactly 100 of the 100-byte values.
        assertThat(buffered.rowCounts()).containsExactlyElementsOf(Collections.nCopies(10, 100L));
    }

    @Test
    void rowGroupIsCutBeforeFixedLengthContentOverflowsItsStore() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("f", PhysicalType.FIXED_LEN_BYTE_ARRAY, RepetitionType.REQUIRED, col -> col.typeLength(16))
                .build();
        byte[][] values = distinctValues(400, 16);

        Buffered buffered = new Buffered(schema, DEFAULT_TARGET_ROWS, 1000);
        buffered.append(Map.of(), new BinaryArrayColumnSource(values));

        // 1,000 bytes of content hold 62 of the 16-byte values, far below the 999 entries.
        List<Long> rowCounts = new ArrayList<>(Collections.nCopies(6, 62L));
        rowCounts.add(28L);
        assertThat(buffered.readBinaries()).isDeepEqualTo(values);
        assertThat(buffered.rowCounts()).containsExactlyElementsOf(rowCounts);
    }

    @Test
    void rowGroupIsCutBeforeLevelEntriesOverflowTheirStore() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();
        int records = 1000;
        int perRecord = 10;
        int[] offsets = new int[records + 1];
        int[] elements = new int[records * perRecord];
        for (int r = 0; r < records; r++) {
            offsets[r + 1] = offsets[r] + perRecord;
        }
        for (int i = 0; i < elements.length; i++) {
            elements[i] = i;
        }

        Buffered buffered = new Buffered(schema, DEFAULT_TARGET_ROWS, 1000);
        buffered.append(Map.of("v", offsets), new IntArrayColumnSource(elements));

        // A store of 1000 holds 999 entries, the value offsets keeping a trailing bound past the
        // last, so a group takes 99 records of 10 entries and not the 100th.
        List<Long> rowCounts = new ArrayList<>(Collections.nCopies(10, 99L));
        rowCounts.add(10L);
        assertThat(buffered.readInts()).isEqualTo(elements);
        assertThat(buffered.rowCounts()).containsExactlyElementsOf(rowCounts);
    }

    @Test
    void flatColumnIsCutAtTheRowCeilingItsEntryCapMeets() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .build();
        int[] values = new int[2500];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }

        Buffered buffered = new Buffered(schema, Long.MAX_VALUE, 1000);
        // A store of 1000 holds 999 entries, one per record of a flat column, and the row ceiling
        // is those 999 records: the group is full on both counts at once, and the row ceiling
        // closes it as the 999th record goes in rather than the entry cap as the 1000th is
        // offered.
        buffered.append(Map.of(), new IntArrayColumnSource(Arrays.copyOf(values, 999)));
        assertThat(buffered.rowCounts()).containsExactly(999L);
        assertThat(buffered.buffer.isEmpty()).isTrue();

        buffered.append(Map.of(), new IntArrayColumnSource(Arrays.copyOfRange(values, 999, values.length)));
        assertThat(buffered.readInts()).isEqualTo(values);
        assertThat(buffered.rowCounts()).containsExactly(999L, 999L, 502L);
    }

    @Test
    void dictionaryTooLargeForAPageIsNotChosen() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        // 300 distinct values, each three times: a dictionary would win on size, but its body is
        // 2,400 bytes, more than the codec takes.
        long[] values = new long[900];
        for (int i = 0; i < values.length; i++) {
            values[i] = i % 300;
        }

        Buffered buffered = new Buffered(schema, DEFAULT_TARGET_ROWS, 10_000, new LimitedCompressor(1000));
        buffered.append(Map.of(), new LongArrayColumnSource(values));

        assertThat(buffered.readLongs()).isEqualTo(values);
        assertThat(buffered.rowGroups).hasSize(1);
        ColumnMetaData chunk = buffered.rowGroups.getFirst().columns().getFirst().metaData();
        assertThat(chunk.dictionaryPageOffset()).isNull();
        assertThat(chunk.encodings()).doesNotContain(Encoding.RLE_DICTIONARY);
    }

    @Test
    void recordLargerThanAStoreCanHoldIsRejected() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED,
                        el -> el.primitive(PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED))
                .build();
        // The first record fits a group; the second's three values are 1,200 bytes on their own.
        int[] offsets = { 0, 1, 4 };
        byte[][] elements = { new byte[10], new byte[400], new byte[400], new byte[400] };

        Buffered buffered = new Buffered(schema, DEFAULT_TARGET_ROWS, 1000);
        assertThatThrownBy(() -> buffered.append(Map.of("v", offsets), new BinaryArrayColumnSource(elements)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("A record is too large for a row group: its values for column 'v.list.element'"
                        + " take 3 entries and 1200 bytes, and a column chunk holds at most 999 entries"
                        + " and 1000 bytes of values");
        // The first record's group is cut to make room before the second is found not to fit.
        assertThat(buffered.rowCounts()).containsExactly(1L);
    }

    @Test
    void recordLargerThanTheCodecTakesIsRejected() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
                .build();
        // The first record fits a page; the second's 200 values are 1,600 bytes on their own, which
        // the stores could take.
        int[] offsets = { 0, 1, 201 };

        Buffered buffered = new Buffered(schema, DEFAULT_TARGET_ROWS, 10_000, new LimitedCompressor(1000));
        assertThatThrownBy(() -> buffered.append(Map.of("v", offsets), new LongArrayColumnSource(new long[201])))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("A record is too large for a data page: its values for column 'v.list.element'"
                        + " take up to 1789 bytes encoded, more than a page compressed with UNCOMPRESSED can hold");
        assertThat(buffered.rowCounts()).containsExactly(1L);
    }

    @ParameterizedTest
    @EnumSource(value = PhysicalType.class, names = { "INT64", "FIXED_LEN_BYTE_ARRAY" })
    void nullElementsOfARecordAreNotChargedAsValues(PhysicalType type) throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(type, RepetitionType.OPTIONAL, column -> {
                    if (type == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
                        column.typeLength(16);
                    }
                }))
                .build();
        // 1,000 elements of which 100 are present. With the nulls charged, 8,000 bytes are more than
        // the codec takes, and 16,000 more than the store holds as well.
        boolean[] nulls = new boolean[1000];
        for (int i = 0; i < nulls.length; i++) {
            nulls[i] = i % 10 != 0;
        }
        ColumnSource source = type == PhysicalType.INT64 ? new LongArrayColumnSource(new long[1000])
                : new BinaryArrayColumnSource(new byte[1000][16]);

        Buffered buffered = new Buffered(schema, DEFAULT_TARGET_ROWS, 10_000, new LimitedCompressor(3000));
        buffered.append(Map.of("v", new int[]{ 0, 1000 }), source, Validity.ofNulls(nulls));
        buffered.flush();

        assertThat(buffered.rowCounts()).containsExactly(1L);
    }

    /// Columns whose pages take the most beyond their values.
    enum CostlyPage {
        EMPTY_INNER_LISTS, FIXED_LENGTH_DELTA_BYTE_ARRAY, FEW_LARGE_DELTA_LENGTH, FEW_LARGE_DELTA_BYTE_ARRAY
    }

    @ParameterizedTest
    @EnumSource
    void recordsPageTakesNoMoreThanTheCodecWasAskedFor(CostlyPage page) throws Exception {
        Random random = new Random(2294);
        int count = 20_000;
        int[] offsets = { 0, count };
        LimitedCompressor compressor = new LimitedCompressor(Integer.MAX_VALUE);
        switch (page) {
            case EMPTY_INNER_LISTS -> {
                FileSchema schema = FileSchema.builder("schema")
                        .list("v", RepetitionType.REQUIRED, el -> el.list(RepetitionType.REQUIRED,
                                inner -> inner.primitive(PhysicalType.INT64, RepetitionType.REQUIRED)))
                        .build();
                int[] inner = new int[count + 1];
                for (int i = 0; i < count; i++) {
                    inner[i + 1] = inner[i] + (random.nextInt(10) == 0 ? 1 : 0);
                }
                new Buffered(schema, compressor, ColumnEncoding.PLAIN).appendAndFlush(
                        Map.of("v", offsets, "v.list.element", inner), new LongArrayColumnSource(new long[inner[count]]));
            }
            case FIXED_LENGTH_DELTA_BYTE_ARRAY -> {
                byte[][] values = new byte[count][16];
                for (int i = 0; i < count; i++) {
                    if (i % 128 == 1) {
                        values[i] = values[i - 1].clone();
                        values[i][15]++;
                    }
                    else {
                        random.nextBytes(values[i]);
                    }
                }
                new Buffered(listOf(PhysicalType.FIXED_LEN_BYTE_ARRAY), compressor, ColumnEncoding.DELTA_BYTE_ARRAY)
                        .appendAndFlush(Map.of("v", offsets), new BinaryArrayColumnSource(values));
            }
            case FEW_LARGE_DELTA_LENGTH -> fewLargeValues(compressor, ColumnEncoding.DELTA_LENGTH_BYTE_ARRAY);
            case FEW_LARGE_DELTA_BYTE_ARRAY -> fewLargeValues(compressor, ColumnEncoding.DELTA_BYTE_ARRAY);
        }

        assertThat(compressor.longestBody).isPositive().isLessThanOrEqualTo(compressor.longestAsked);
    }

    /// Lengths of 21 bits, padded to 32 of them: the padding takes more than the values' own charge.
    private static void fewLargeValues(Compressor compressor, ColumnEncoding encoding) throws IOException {
        byte[][] values = { new byte[0], new byte[(1 << 20) + 1], new byte[0], new byte[17] };
        new Buffered(listOf(PhysicalType.BYTE_ARRAY), compressor, encoding)
                .appendAndFlush(Map.of("v", new int[]{ 0, values.length }), new BinaryArrayColumnSource(values));
    }

    private static FileSchema listOf(PhysicalType type) {
        return FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(type, RepetitionType.REQUIRED, column -> {
                    if (type == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
                        column.typeLength(16);
                    }
                }))
                .build();
    }

    @Test
    void flushThatLeavesRecordsBufferedFailsTheAppend() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .build();

        Buffered buffered = new Buffered(schema, 10, 1000);
        ColumnSource[] sources = { new IntArrayColumnSource(new int[25]) };
        buffered.shredder.bind(sources, new Validity[1], Map.of(), Map.of(), Map.of(), Set.of());

        // A flush that does not reset would otherwise have the row target cut the group again
        // and again without the append ever advancing.
        RowGroupBuffer.Flush keepsRecords = () -> {
        };
        assertThatThrownBy(() -> buffered.buffer.append(buffered.shredder, sources, null, keepsRecords))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("A row group flush left 10 records buffered");
    }

    /// Stands for a codec that takes at most `limit` bytes; the real ones stop near 2 GB. Records
    /// the longest body it was asked about and the longest it was given.
    private static final class LimitedCompressor extends UncompressedCompressor {

        private final int limit;
        private long longestAsked;
        private long longestBody;

        LimitedCompressor(int limit) {
            this.limit = limit;
        }

        @Override
        public boolean accepts(long length) {
            longestAsked = Math.max(longestAsked, length);
            return length <= limit;
        }

        @Override
        public byte[] compress(byte[] data, int offset, int length) {
            longestBody = Math.max(longestBody, length);
            return super.compress(data, offset, length);
        }
    }

    private static byte[][] distinctValues(int count, int length) {
        byte[][] values = new byte[count][];
        for (int i = 0; i < count; i++) {
            values[i] = new byte[length];
            Arrays.fill(values[i], (byte) i);
        }
        return values;
    }

    /// A [RowGroupBuffer] under a lowered store capacity, flushing each row group it cuts into a
    /// Parquet file in memory. Reading the values back flushes the last row group and completes
    /// the file, so a test reads them once, before it asserts on the row counts.
    private static final class Buffered {

        private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.UTF_8);

        private final FileSchema schema;
        private final RecordShredder shredder;
        private final RowGroupBuffer buffer;
        private final InMemoryOutputFile out = OutputFile.inMemory();
        private final List<RowGroup> rowGroups = new ArrayList<>();

        Buffered(FileSchema schema, long targetRows, int storeCapacity) throws IOException {
            this(schema, targetRows, storeCapacity,
                    new CompressorFactory().getCompressor(CompressionCodec.UNCOMPRESSED));
        }

        Buffered(FileSchema schema, long targetRows, int storeCapacity, Compressor compressor) throws IOException {
            this(schema, targetRows, storeCapacity, compressor, CompressionCodec.UNCOMPRESSED, ColumnEncoding.AUTO);
        }

        /// Hands every page to `compressor`, which only a codec other than `UNCOMPRESSED` does; the
        /// file is not meant to be read.
        Buffered(FileSchema schema, Compressor compressor, ColumnEncoding encoding) throws IOException {
            this(schema, DEFAULT_TARGET_ROWS, RowGroupBuffer.MAX_STORE_CAPACITY, compressor, CompressionCodec.GZIP,
                    encoding);
        }

        private Buffered(FileSchema schema, long targetRows, int storeCapacity, Compressor compressor,
                         CompressionCodec codec, ColumnEncoding encoding) throws IOException {
            this.schema = schema;
            this.shredder = new RecordShredder(schema);
            ColumnEncoding[] encodings = new ColumnEncoding[schema.getColumnCount()];
            Arrays.fill(encodings, encoding);
            this.buffer = new RowGroupBuffer(schema, 1 << 20, WriterConfig.DEFAULT_PAGE_TARGET_ROWS, LARGE_TARGET_BYTES, targetRows, encodings, 64,
                    compressor, codec, DataPageVersion.V1, new double[schema.getColumnCount()], null,
                    storeCapacity);
            out.create();
            out.write(ByteBuffer.wrap(MAGIC));
        }

        /// Appends one batch of a single-column schema, whose repeated layers take `listOffsets`.
        void append(Map<String, int[]> listOffsets, ColumnSource source) throws IOException {
            append(listOffsets, source, null);
        }

        void appendAndFlush(Map<String, int[]> listOffsets, ColumnSource source) throws IOException {
            append(listOffsets, source);
            flush();
        }

        void append(Map<String, int[]> listOffsets, ColumnSource source, Validity validity) throws IOException {
            ColumnSource[] sources = { source };
            shredder.bind(sources, new Validity[]{ validity }, Map.of(), Map.of(), listOffsets, Set.of());
            buffer.append(shredder, sources, null, this::flush);
        }

        void flush() throws IOException {
            if (buffer.isEmpty()) {
                return;
            }
            rowGroups.add(buffer.flushTo(out, null, 0, null).rowGroup());
            buffer.reset();
        }

        List<Long> rowCounts() {
            return rowGroups.stream().map(RowGroup::numRows).toList();
        }

        byte[][] readBinaries() throws IOException {
            List<byte[]> all = new ArrayList<>();
            try (ParquetFileReader reader = open(); ColumnReader column = reader.columnReader(0)) {
                while (column.nextBatch()) {
                    all.addAll(Arrays.asList(column.getBinaries()).subList(0, column.getValueCount()));
                }
            }
            return all.toArray(new byte[0][]);
        }

        int[] readInts() throws IOException {
            int[] all = new int[0];
            try (ParquetFileReader reader = open(); ColumnReader column = reader.columnReader(0)) {
                while (column.nextBatch()) {
                    int at = all.length;
                    all = Arrays.copyOf(all, at + column.getValueCount());
                    System.arraycopy(column.getInts(), 0, all, at, column.getValueCount());
                }
            }
            return all;
        }

        long[] readLongs() throws IOException {
            long[] all = new long[0];
            try (ParquetFileReader reader = open(); ColumnReader column = reader.columnReader(0)) {
                while (column.nextBatch()) {
                    int at = all.length;
                    all = Arrays.copyOf(all, at + column.getValueCount());
                    System.arraycopy(column.getLongs(), 0, all, at, column.getValueCount());
                }
            }
            return all;
        }

        /// Flushes what is still buffered, writes the footer and opens the file.
        private ParquetFileReader open() throws IOException {
            flush();
            long numRows = rowGroups.stream().mapToLong(RowGroup::numRows).sum();
            FileMetaData metaData = new FileMetaData(1, SchemaElements.fromSchema(schema), numRows, List.copyOf(rowGroups),
                    Map.of(), "test", Collections.nCopies(schema.getColumnCount(), ColumnOrder.TYPE_DEFINED_ORDER));
            ThriftCompactWriter footer = new ThriftCompactWriter();
            FileMetaDataWriter.write(footer, metaData);
            byte[] footerBytes = footer.toByteArray();
            out.write(ByteBuffer.wrap(footerBytes));
            out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.length).flip());
            out.write(ByteBuffer.wrap(MAGIC));
            out.close();
            return ParquetFileReader.open(InputFile.of(out.buffer()));
        }
    }
}
