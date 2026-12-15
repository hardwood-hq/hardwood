/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Reads columns whose cells span several pages with their jobs run one at a time in seeded random
/// orders ([TaskOrderExecutor#shuffling]), and checks every read against the values written, or,
/// for a fixture, against a read on a context's own pool:
///
/// - the pages of a binary cell fill their segments in any order, each copying its `PLAIN` values'
///   bytes into chunks of its own ([BinaryFill]), and the page that fills the cell's last segment,
///   not necessarily the cell's last page, completes it;
/// - a page of a column decoded through levels measured before the page ahead of it waits, and is
///   placed behind it, including pages that begin inside a record, whose leading
///   values go into the cell of the record before;
/// - of two pages that fail at one row, the lower column's failure is the one the read reports,
///   whichever decode fails first.
///
/// The scans and plans run on the executor's thread too, among the decodes. A failure names the
/// seed; the order a seed gives also depends on when the executor's wait for more jobs times out,
/// so a seed reproduces an order only most of the time.
class ShuffledTaskOrderTest {

    private static final int SEEDS = 10;
    private static final int THREADS = 4;
    /// The decodes a read with [#THREADS] threads has in flight at most.
    private static final int IN_FLIGHT = 2 * THREADS;

    private static final int ROWS = 400;
    private static final String LONG_RECORDS = "src/test/resources/nested_v1_long_record_pages.parquet";

    @TempDir
    static Path dir;

    private static Path strings;
    private static Path lists;
    private static List<String> plainValues;
    private static List<String> dictValues;
    private static List<String> listRecords;

    @BeforeAll
    static void writeFiles() throws Exception {
        writeStrings();
        writeLists();
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void binaryCellsFillCorrectlyInEveryTaskOrder() throws Exception {
        for (long seed = 0; seed < SEEDS; seed++) {
            for (int batchSize : new int[]{ 7, 16 }) {
                assertThat(readFlat(seed, strings, "plain", batchSize))
                        .as("plain, seed %d, batch %d", seed, batchSize).isEqualTo(plainValues);
                assertThat(readFlat(seed, strings, "dict", batchSize))
                        .as("dict, seed %d, batch %d", seed, batchSize).isEqualTo(dictValues);
            }
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void nestedPagesArePlacedInPageOrderInEveryTaskOrder() throws Exception {
        List<String> longRecords = readList(HardwoodContextImpl.create(THREADS), Path.of(LONG_RECORDS), 3);
        for (long seed = 0; seed < SEEDS; seed++) {
            for (int batchSize : new int[]{ 3, 11 }) {
                assertThat(readList(seed, lists, batchSize))
                        .as("lists, seed %d, batch %d", seed, batchSize).isEqualTo(listRecords);
            }
            assertThat(readList(seed, Path.of(LONG_RECORDS), 3))
                    .as("long records, seed %d", seed).isEqualTo(longRecords);
        }
    }

    /// Both columns' only pages fail their checksum at row 0, so the read's failure is the first
    /// column's, however late its decode runs.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void theLowerColumnsFailureAtOneRowWinsInEveryTaskOrder() throws Exception {
        byte[] bytes = Files.readAllBytes(Path.of("src/test/resources/plain_with_crc.parquet"));
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(bytes)))) {
            for (ColumnChunk chunk : reader.getFileMetaData().rowGroups().get(0).columns()) {
                ColumnMetaData meta = chunk.metaData();
                bytes[Math.toIntExact(meta.dataPageOffset() + meta.totalCompressedSize() - 1)] ^= (byte) 0xFF;
            }
        }
        for (long seed = 0; seed < 5 * SEEDS; seed++) {
            TaskOrderExecutor executor = TaskOrderExecutor.shuffling(seed, IN_FLIGHT);
            assertThatThrownBy(() -> {
                try (HardwoodContextImpl context = executor.context(THREADS);
                        ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(bytes)), context);
                        RowReader rows = reader.rowReader()) {
                    while (rows.hasNext()) {
                        rows.next();
                    }
                }
            }).as("seed %d", seed)
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 0, column 'id', page 0] CRC mismatch: expected 2bcb8d87 but "
                            + "computed 6c9620a");
        }
    }

    // ==================== Reads ====================

    private List<String> readFlat(long seed, Path file, String column, int batchSize) throws Exception {
        TaskOrderExecutor executor = TaskOrderExecutor.shuffling(seed, IN_FLIGHT);
        List<String> values = new ArrayList<>();
        try (HardwoodContextImpl context = executor.context(THREADS);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ColumnReader columnReader = reader.buildColumnReader(column).batchSize(batchSize).build()) {
            while (columnReader.nextBatch()) {
                String[] strings = columnReader.getStrings();
                for (int i = 0; i < columnReader.getRecordCount(); i++) {
                    values.add(strings[i]);
                }
            }
        }
        assertThat(executor.failure()).isNull();
        return values;
    }

    private List<String> readList(long seed, Path file, int batchSize) throws Exception {
        TaskOrderExecutor executor = TaskOrderExecutor.shuffling(seed, IN_FLIGHT);
        List<String> records = readList(executor.context(THREADS), file, batchSize);
        assertThat(executor.failure()).isNull();
        return records;
    }

    /// The records of `file`'s `tags` list, each as `null` or its elements in brackets.
    private static List<String> readList(HardwoodContext context, Path file, int batchSize) throws Exception {
        List<String> records = new ArrayList<>();
        try (context;
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
             ColumnReader columnReader = reader
                     .buildColumnReader(reader.getFileSchema().getColumn("tags.list.element").columnIndex())
                     .batchSize(batchSize).build()) {
            while (columnReader.nextBatch()) {
                int[] offsets = columnReader.getLayerOffsets(0);
                Validity lists = columnReader.getLayerValidity(0);
                String[] elements = columnReader.getStrings();
                for (int r = 0; r < columnReader.getRecordCount(); r++) {
                    records.add(lists.isNull(r) ? null
                            : String.valueOf(Arrays.asList(elements).subList(offsets[r], offsets[r + 1])));
                }
            }
        }
        return records;
    }

    // ==================== Files ====================

    /// Two optional binary columns in pages of five rows and row groups of 150: `plain` in `PLAIN`,
    /// `dict` dictionary-encoded, each with nulls.
    private static void writeStrings() throws Exception {
        byte[][] plain = new byte[ROWS][];
        boolean[] plainNulls = new boolean[ROWS];
        byte[][] dict = new byte[ROWS][];
        boolean[] dictNulls = new boolean[ROWS];
        plainValues = new ArrayList<>();
        dictValues = new ArrayList<>();
        for (int i = 0; i < ROWS; i++) {
            plainNulls[i] = i % 7 == 3 || i % 11 == 0;
            String p = "p".repeat(i % 13) + i;
            plain[i] = p.getBytes(StandardCharsets.UTF_8);
            plainValues.add(plainNulls[i] ? null : p);
            dictNulls[i] = i % 9 == 4;
            String d = "entry-" + (i % 5);
            dict[i] = d.getBytes(StandardCharsets.UTF_8);
            dictValues.add(dictNulls[i] ? null : d);
        }
        FileSchema schema = FileSchema.builder("strings")
                .primitive("plain", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
                .primitive("dict", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
                .build();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.uncompressed())
                .columnEncoding("plain", ColumnEncoding.PLAIN)
                .pageTargetRows(5)
                .rowGroupTargetRows(150)
                .build();
        strings = dir.resolve("strings.parquet");
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(strings), schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.bytes("plain", plain, plainNulls).bytes("dict", dict, dictNulls));
        }
    }

    /// An optional list of optional strings, `tags`, with null and empty lists, in pages of three
    /// rows and row groups of 150.
    private static void writeLists() throws Exception {
        int[] offsets = new int[ROWS + 1];
        boolean[] listNulls = new boolean[ROWS];
        List<byte[]> elements = new ArrayList<>();
        List<Boolean> elementNulls = new ArrayList<>();
        listRecords = new ArrayList<>();
        for (int r = 0; r < ROWS; r++) {
            listNulls[r] = r % 10 == 7;
            List<String> record = new ArrayList<>();
            if (!listNulls[r]) {
                for (int k = 0; k < r % 9; k++) {
                    boolean isNull = (r + k) % 6 == 5;
                    String value = "e" + r + "." + k + "x".repeat(k);
                    elements.add(value.getBytes(StandardCharsets.UTF_8));
                    elementNulls.add(isNull);
                    record.add(isNull ? null : value);
                }
            }
            offsets[r + 1] = elements.size();
            listRecords.add(listNulls[r] ? null : String.valueOf(record));
        }
        boolean[] nulls = new boolean[elementNulls.size()];
        for (int i = 0; i < nulls.length; i++) {
            nulls[i] = elementNulls.get(i);
        }
        FileSchema schema = FileSchema.builder("lists")
                .list("tags", RepetitionType.OPTIONAL, el -> el.primitive(PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL))
                .build();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.uncompressed())
                .defaultEncoding(ColumnEncoding.PLAIN)
                .pageTargetRows(3)
                .rowGroupTargetRows(150)
                .build();
        lists = dir.resolve("lists.parquet");
        byte[][] values = elements.toArray(new byte[0][]);
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(lists), schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.list("tags", offsets, Validity.ofNulls(listNulls))
                    .bytes("tags.list.element", values, nulls));
        }
    }
}
