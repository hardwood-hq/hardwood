/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.scan;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.TestDecodeBuffers;
import dev.hardwood.internal.encoding.RleBitPackingHybridDecoder;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.DataPageVersion;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Stages every chunk of files written under each codec and page version, decodes the staged
/// sections with a reference decoder, and checks every row against the values written.
class ChunkStagerTest {

    private static final int ROWS = 20_000;

    static Stream<Arguments> layouts() {
        List<Arguments> layouts = new ArrayList<>();
        for (Compression compression : List.of(Compression.uncompressed(), Compression.snappy(), Compression.zstd(),
                Compression.gzip())) {
            for (DataPageVersion version : DataPageVersion.values()) {
                layouts.add(Arguments.of(compression, version));
            }
        }
        return layouts.stream();
    }

    @ParameterizedTest
    @MethodSource("layouts")
    void stagedPagesDecodeToTheWrittenValues(Compression compression, DataPageVersion version) throws IOException {
        byte[] file = write(compression, version);
        try (HardwoodContextImpl context = (HardwoodContextImpl) HardwoodContext.create(4)) {
            FileMetadataCache files = new FileMetadataCache(List.of(InputFile.of(ByteBuffer.wrap(file))), context);
            try {
                ScanPlan plan = ScanPlanner.plan(context, files, List.of("a", "b", "c", "d"), null);
                assertThat(plan.units()).hasSize(4);
                assertThat(plan.rows()).isEqualTo(ROWS);
                long firstRow = 0;
                boolean sawDictionary = false;
                boolean sawPlain = false;
                for (ScanPlan.Unit unit : plan.units()) {
                    List<StagedChunk> chunks = ChunkStager.stage(context, plan, unit);
                    for (int column = 0; column < chunks.size(); column++) {
                        StagedChunk chunk = chunks.get(column);
                        assertThat(chunk.rows()).isEqualTo(unit.rowGroup().numRows());
                        assertThat(chunk.pages()).hasSizeGreaterThan(1);
                        for (StagedPage page : chunk.pages()) {
                            sawDictionary |= page.encoding() != Encoding.PLAIN;
                            sawPlain |= page.encoding() == Encoding.PLAIN;
                            checkPage(column, chunk, page, firstRow);
                        }
                    }
                    firstRow += unit.rowGroup().numRows();
                }
                assertThat(sawDictionary).isTrue();
                assertThat(sawPlain).isTrue();
            }
            finally {
                files.close();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("layouts")
    void hostDecodeGivesTheWrittenValuesInEveryEncoding(Compression compression, DataPageVersion version)
            throws IOException {
        for (ColumnEncoding encoding : List.of(ColumnEncoding.AUTO, ColumnEncoding.BYTE_STREAM_SPLIT)) {
            byte[] file = write(compression, version, encoding);
            try (HardwoodContextImpl context = (HardwoodContextImpl) HardwoodContext.create(2)) {
                FileMetadataCache files = new FileMetadataCache(List.of(InputFile.of(ByteBuffer.wrap(file))), context);
                try {
                    ScanPlan plan = ScanPlanner.plan(context, files, List.of("a", "b", "c", "d"), null);
                    int firstRow = 0;
                    for (ScanPlan.Unit unit : plan.units()) {
                        for (int column = 0; column < plan.columns().size(); column++) {
                            DecodedChunk chunk = ChunkStager.decode(unit.file(), plan.columns().get(column),
                                    unit.rowGroup().columns().get(unit.columnOrdinals()[column]), context,
                                    TestDecodeBuffers.create());
                            checkDecoded(column, chunk, firstRow);
                        }
                        firstRow += Math.toIntExact(unit.rowGroup().numRows());
                    }
                    assertThat(firstRow).isEqualTo(ROWS);
                }
                finally {
                    files.close();
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("layouts")
    void filterPrunesRowGroupsByStatistics(Compression compression, DataPageVersion version) throws IOException {
        byte[] file = write(compression, version);
        try (HardwoodContextImpl context = (HardwoodContextImpl) HardwoodContext.create(2)) {
            FileMetadataCache files = new FileMetadataCache(List.of(InputFile.of(ByteBuffer.wrap(file))), context);
            try {
                // d = row * 1.25 rises with the row, so only the last row group holds d >= 24_000
                ScanPlan plan = ScanPlanner.plan(context, files, List.of("a"), FilterPredicate.gtEq("d", 24_000.0));
                assertThat(plan.units()).extracting(ScanPlan.Unit::rowGroupIndex).containsExactly(3);
            }
            finally {
                files.close();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("layouts")
    void refusesAnUnknownOrRepeatedColumn(Compression compression, DataPageVersion version) throws IOException {
        byte[] file = write(compression, version);
        try (HardwoodContextImpl context = (HardwoodContextImpl) HardwoodContext.create(1)) {
            FileMetadataCache files = new FileMetadataCache(List.of(InputFile.of(ByteBuffer.wrap(file))), context);
            try {
                assertThatThrownBy(() -> ScanPlanner.plan(context, files, List.of("a", "a"), null))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("Column 'a' is projected twice");
                assertThatThrownBy(() -> ScanPlanner.plan(context, files, List.of(), null))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("A scan projects at least one column");
            }
            finally {
                files.close();
            }
        }
    }

    /// a: optional INT32, high cardinality, a null every 7th row; b: required INT64, 13 distinct
    /// values; c: optional FLOAT, 5 distinct values, a null every 11th row; d: required DOUBLE,
    /// high cardinality.
    private static byte[] write(Compression compression, DataPageVersion version) throws IOException {
        return write(compression, version, ColumnEncoding.AUTO);
    }

    private static byte[] write(Compression compression, DataPageVersion version, ColumnEncoding encoding)
            throws IOException {
        FileSchema schema = FileSchema.builder("scan")
                .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("b", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("c", PhysicalType.FLOAT, RepetitionType.OPTIONAL)
                .primitive("d", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        WriterConfig config = WriterConfig.builder()
                .compression(compression)
                .dataPageVersion(version)
                .defaultEncoding(encoding)
                .pageTargetRows(1_000)
                .rowGroupTargetRows(ROWS / 4)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            for (int i = 0; i < ROWS; i++) {
                int row = i;
                writer.rowWriter().writeRow(r -> {
                    if (!aIsNull(row)) {
                        r.setInt("a", a(row));
                    }
                    r.setLong("b", b(row));
                    if (!cIsNull(row)) {
                        r.setFloat("c", c(row));
                    }
                    r.setDouble("d", d(row));
                });
            }
        }
        return InMemoryFiles.toByteArray(out);
    }

    private static boolean aIsNull(int row) {
        return row % 7 == 0;
    }

    private static int a(int row) {
        return row * 31 - 5_000;
    }

    private static long b(int row) {
        return (row % 13) * 1_000_000_007L;
    }

    private static boolean cIsNull(int row) {
        return row % 11 == 0;
    }

    private static float c(int row) {
        return (row % 5) * 0.5f;
    }

    private static double d(int row) {
        return row * 1.25;
    }

    private static void checkPage(int column, StagedChunk chunk, StagedPage page, long chunkFirstRow) {
        int[] ids = page.encoding() == Encoding.PLAIN ? null : ids(page);
        int value = 0;
        for (int i = 0; i < page.numValues(); i++) {
            int row = Math.toIntExact(chunkFirstRow + page.firstRow() + i);
            boolean isNull = page.definitionLevels() != null
                    && page.definitionLevels()[i] < chunk.column().maxDefinitionLevel();
            assertThat(isNull).as("null at row %d of column %d", row, column).isEqualTo(expectedNull(column, row));
            if (isNull) {
                continue;
            }
            long bits = ids == null ? plainBits(page.values(), column, value) : dictionaryBits(chunk.dictionary(), ids[value]);
            assertThat(bits).as("row %d of column %d", row, column).isEqualTo(expectedBits(column, row));
            value++;
        }
        assertThat(value).isEqualTo(page.nonNull());
    }

    private static void checkDecoded(int column, DecodedChunk chunk, int chunkFirstRow) {
        for (int i = 0; i < chunk.rows(); i++) {
            int row = chunkFirstRow + i;
            boolean isNull = chunk.validity() != null && (chunk.validity()[i >>> 6] & (1L << i)) == 0;
            assertThat(isNull).as("null at row %d of column %d", row, column).isEqualTo(expectedNull(column, row));
            long bits = switch (chunk.values()) {
                case int[] ints -> ints[i];
                case long[] longs -> longs[i];
                case float[] floats -> Float.floatToRawIntBits(floats[i]);
                case double[] doubles -> Double.doubleToRawLongBits(doubles[i]);
                default -> throw new IllegalStateException("Unexpected values " + chunk.values());
            };
            assertThat(bits).as("row %d of column %d", row, column).isEqualTo(isNull ? 0 : expectedBits(column, row));
        }
    }

    private static int[] ids(StagedPage page) {
        ByteBuffer values = page.values();
        byte[] bytes = new byte[values.limit()];
        values.get(0, bytes);
        int[] ids = new int[page.nonNull()];
        new RleBitPackingHybridDecoder(bytes, 1, bytes.length - 1, bytes[0] & 0xFF).readInts(ids, 0, ids.length);
        return ids;
    }

    private static long plainBits(ByteBuffer values, int column, int index) {
        return switch (column) {
            case 0 -> values.getInt(index * Integer.BYTES);
            case 1 -> values.getLong(index * Long.BYTES);
            case 2 -> Float.floatToRawIntBits(values.getFloat(index * Float.BYTES));
            default -> Double.doubleToRawLongBits(values.getDouble(index * Double.BYTES));
        };
    }

    private static long dictionaryBits(Dictionary dictionary, int id) {
        return switch (dictionary) {
            case Dictionary.IntDictionary ints -> ints.values()[id];
            case Dictionary.LongDictionary longs -> longs.values()[id];
            case Dictionary.FloatDictionary floats -> Float.floatToRawIntBits(floats.values()[id]);
            case Dictionary.DoubleDictionary doubles -> Double.doubleToRawLongBits(doubles.values()[id]);
            default -> throw new IllegalStateException("Unexpected dictionary " + dictionary);
        };
    }

    private static boolean expectedNull(int column, int row) {
        return column == 0 ? aIsNull(row) : column == 2 && cIsNull(row);
    }

    private static long expectedBits(int column, int row) {
        return switch (column) {
            case 0 -> a(row);
            case 1 -> b(row);
            case 2 -> Float.floatToRawIntBits(c(row));
            default -> Double.doubleToRawLongBits(d(row));
        };
    }
}
