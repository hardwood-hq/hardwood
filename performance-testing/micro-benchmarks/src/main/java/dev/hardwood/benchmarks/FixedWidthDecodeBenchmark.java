/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.decode.ChunkPages;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.PageReads;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PageEncodingStats;
import dev.hardwood.metadata.PageType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

/// Measures the decode of the pages of a fixed-width column, numeric or `FIXED_LEN_BYTE_ARRAY`, in
/// ns per value, for each encoding the column's type takes, with and without nulls.
///
/// Each page is read through [PageDecoder#decode] and its values written as a
/// fill writes them ([PageReads]), so the measured path is the reader's own. The file is
/// written `UNCOMPRESSED` in setup, so that no codec hides the decode. Two differences between the
/// encodings remain besides the decode: a numeric `PLAIN` page of an `UNCOMPRESSED` chunk is read
/// where it lies, and every other page is copied into the task's buffer first (one memcpy per
/// page); and a dense `PLAIN` page is a bulk copy, the floor any other encoding can approach.
///
/// `column` is the type and the encoding, `<type>/<encoding>`. `RLE_DICTIONARY` is written by the
/// writer's own choice, which takes a dictionary for the few distinct values that column holds.
/// The values are a random walk: as it is for `PLAIN`, `BYTE_STREAM_SPLIT` and
/// `DELTA_BINARY_PACKED`, rounded to two decimals for `ALP` and to whole numbers for
/// `RLE_DICTIONARY`. `nulls` is the fraction of rows that are null, scattered at random, or
/// `alternate` for every other row; at `0` the column is `REQUIRED`.
///
/// Run with:
/// ```shell
/// java -jar benchmarks.jar FixedWidthDecodeBenchmark -p column=DOUBLE/PLAIN,INT64/DELTA_BINARY_PACKED
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms1g", "-Xmx1g" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@OperationsPerInvocation(FixedWidthDecodeBenchmark.ROWS)
public class FixedWidthDecodeBenchmark {

    static final int ROWS = 1 << 20;
    private static final int PAGE_TARGET_BYTES = 1 << 20;
    private static final String COLUMN = "v";
    private static final String FLBA = "FLBA";
    private static final String ALTERNATE = "alternate";

    /// `<type>/<encoding>`: the type a physical type, or `FLBA<n>` for a `FIXED_LEN_BYTE_ARRAY` of
    /// `n` bytes; the encoding the data pages'.
    @Param({
            "BOOLEAN/PLAIN",
            "FLOAT/BYTE_STREAM_SPLIT", "DOUBLE/BYTE_STREAM_SPLIT", "INT32/BYTE_STREAM_SPLIT", "INT64/BYTE_STREAM_SPLIT",
            "FLBA2/BYTE_STREAM_SPLIT", "FLBA16/BYTE_STREAM_SPLIT",
            "FLOAT/PLAIN", "DOUBLE/PLAIN", "INT32/PLAIN", "INT64/PLAIN", "FLBA2/PLAIN", "FLBA16/PLAIN",
            "INT32/DELTA_BINARY_PACKED", "INT64/DELTA_BINARY_PACKED",
            "FLOAT/ALP", "DOUBLE/ALP",
            "INT64/RLE_DICTIONARY", "DOUBLE/RLE_DICTIONARY" })
    private String column;

    /// The fraction of rows that are null, or `alternate`.
    @Param({ "0", "0.01", "0.1", "0.5", ALTERNATE })
    private String nulls;

    private String type;
    private Encoding encoding;

    private HardwoodContextImpl context;
    private InputFile inputFile;
    private List<ChunkPages.Page> pages;
    private final PageReads reads = new PageReads();

    @Setup
    public void setup() throws IOException {
        int slash = column.indexOf('/');
        type = column.substring(0, slash);
        encoding = Encoding.valueOf(column.substring(slash + 1));
        PhysicalType physicalType = type.startsWith(FLBA) ? PhysicalType.FIXED_LEN_BYTE_ARRAY : PhysicalType.valueOf(type);
        ColumnEncoding columnEncoding = encoding == Encoding.RLE_DICTIONARY
                ? ColumnEncoding.AUTO
                : ColumnEncoding.valueOf(encoding.name());
        ByteBuffer file = write(physicalType, columnEncoding);

        inputFile = InputFile.of(file);
        inputFile.open();
        context = HardwoodContextImpl.create();
        pages = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            FileSchema schema = reader.getFileSchema();
            for (RowGroup rowGroup : reader.getFileMetaData().rowGroups()) {
                requireDataPageEncoding(rowGroup.columns().get(0).metaData());
                pages.addAll(ChunkPages.of(inputFile, schema.getColumn(0), rowGroup.columns().get(0), context));
            }
        }
        System.out.printf("%nFixedWidthDecodeBenchmark: %s nulls %s: %,d bytes, %d pages%n",
                column, nulls, file.remaining(), pages.size());
    }

    /// Fails unless every data page of the chunk is in [#encoding], and the chunk has a dictionary
    /// page only where that is `RLE_DICTIONARY`.
    private void requireDataPageEncoding(ColumnMetaData metaData) {
        if (metaData.encodingStats() == null) {
            throw new IllegalStateException("Chunk has no encoding stats");
        }
        for (PageEncodingStats stats : metaData.encodingStats()) {
            boolean dictionaryPage = stats.pageType() == PageType.DICTIONARY_PAGE;
            boolean expected = dictionaryPage ? encoding == Encoding.RLE_DICTIONARY : stats.encoding() == encoding;
            if (!expected) {
                throw new IllegalStateException("Chunk has pages " + metaData.encodingStats() + ", expected " + encoding);
            }
        }
    }

    private boolean[] nullMask(SplittableRandom random) {
        boolean[] mask = new boolean[ROWS];
        if (ALTERNATE.equals(nulls)) {
            for (int i = 1; i < ROWS; i += 2) {
                mask[i] = true;
            }
            return mask;
        }
        double fraction = Double.parseDouble(nulls);
        for (int i = 0; i < ROWS; i++) {
            mask[i] = random.nextDouble() < fraction;
        }
        return mask;
    }

    /// A random walk, rounded as the encoding is used for.
    private double[] walk(SplittableRandom random) {
        double[] walk = new double[ROWS];
        double value = 1000;
        for (int i = 0; i < ROWS; i++) {
            value += random.nextDouble(-1, 1);
            walk[i] = switch (encoding) {
                case ALP -> Math.round(value * 100) / 100.0;
                case RLE_DICTIONARY -> Math.rint(value);
                default -> value;
            };
        }
        return walk;
    }

    private ByteBuffer write(PhysicalType physicalType, ColumnEncoding columnEncoding) throws IOException {
        boolean optional = !"0".equals(nulls);
        RepetitionType repetition = optional ? RepetitionType.OPTIONAL : RepetitionType.REQUIRED;
        int typeLength = physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY ? Integer.parseInt(type.substring(FLBA.length())) : 0;
        FileSchema schema = physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY
                ? FileSchema.builder("bss").primitive(COLUMN, physicalType, repetition, col -> col.typeLength(typeLength)).build()
                : FileSchema.builder("bss").primitive(COLUMN, physicalType, repetition).build();
        WriterConfig config = WriterConfig.builder()
                .pageTargetBytes(PAGE_TARGET_BYTES)
                .compression(Compression.of(CompressionCodec.UNCOMPRESSED))
                .columnEncoding(COLUMN, columnEncoding)
                .build();

        SplittableRandom random = new SplittableRandom(42);
        boolean[] nullMask = nullMask(random);
        double[] walk = walk(random);

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            ColumnWriter columns = writer.columnWriter();
            columns.writeBatch(batch -> {
                switch (physicalType) {
                    case BOOLEAN -> {
                        // The walk's lowest mantissa bit, close to random
                        boolean[] v = new boolean[ROWS];
                        for (int i = 0; i < ROWS; i++) {
                            v[i] = (Double.doubleToRawLongBits(walk[i]) & 1) != 0;
                        }
                        if (optional) {
                            batch.booleans(COLUMN, v, nullMask);
                        }
                        else {
                            batch.booleans(COLUMN, v);
                        }
                    }
                    case FLOAT -> {
                        float[] v = new float[ROWS];
                        for (int i = 0; i < ROWS; i++) {
                            v[i] = (float) walk[i];
                        }
                        if (optional) {
                            batch.floats(COLUMN, v, nullMask);
                        }
                        else {
                            batch.floats(COLUMN, v);
                        }
                    }
                    case DOUBLE -> {
                        if (optional) {
                            batch.doubles(COLUMN, walk, nullMask);
                        }
                        else {
                            batch.doubles(COLUMN, walk);
                        }
                    }
                    case INT32 -> {
                        int[] v = new int[ROWS];
                        for (int i = 0; i < ROWS; i++) {
                            v[i] = (int) (walk[i] * 1000);
                        }
                        if (optional) {
                            batch.ints(COLUMN, v, nullMask);
                        }
                        else {
                            batch.ints(COLUMN, v);
                        }
                    }
                    case INT64 -> {
                        long[] v = new long[ROWS];
                        for (int i = 0; i < ROWS; i++) {
                            v[i] = (long) (walk[i] * 1_000_000);
                        }
                        if (optional) {
                            batch.longs(COLUMN, v, nullMask);
                        }
                        else {
                            batch.longs(COLUMN, v);
                        }
                    }
                    case FIXED_LEN_BYTE_ARRAY -> {
                        // The walk's bits, little-endian, repeated to the type's width
                        byte[][] v = new byte[ROWS][typeLength];
                        for (int i = 0; i < ROWS; i++) {
                            long bits = Double.doubleToRawLongBits(walk[i]);
                            for (int b = 0; b < typeLength; b++) {
                                v[i][b] = (byte) (bits >>> (8 * (b % Long.BYTES)));
                            }
                        }
                        if (optional) {
                            batch.fixed(COLUMN, v, nullMask);
                        }
                        else {
                            batch.fixed(COLUMN, v);
                        }
                    }
                    default -> throw new IllegalArgumentException("Not a fixed-width type: " + physicalType);
                }
            });
        }
        return out.buffer();
    }

    @TearDown
    public void tearDown() throws IOException {
        if (inputFile != null) {
            inputFile.close();
        }
        if (context != null) {
            context.close();
        }
    }

    @Benchmark
    public void decodePages(Blackhole blackhole) {
        context.decode(buffers -> {
            for (ChunkPages.Page page : pages) {
                PageDecoder decoder = new PageDecoder(page.columnMetaData(), page.columnSchema(),
                        context.decompressorFactory(), true, WorkingSet.standalone(page.columnSchema()));
                blackhole.consume(reads.read(decoder, page.columnSchema(), page.pageData(), page.dictionary(),
                        buffers));
            }
            return null;
        });
    }
}
