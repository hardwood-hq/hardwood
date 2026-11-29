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
import dev.hardwood.internal.reader.decode.InPlacePageReads;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.PageInfo;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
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

/// Measures the decode of `BYTE_STREAM_SPLIT` pages of a fixed-width column, numeric or
/// `FIXED_LEN_BYTE_ARRAY`, in ns per value, with `PLAIN` pages of the same values as the reference.
///
/// Each page is read through [PageDecoder]'s in-place entry point and its values written as a
/// fill writes them ([InPlacePageReads]), so the measured path is the reader's own. The file is
/// written `UNCOMPRESSED` in setup, so that no codec hides the decode. Two differences between the
/// encodings remain besides the decode: a numeric `PLAIN` page of an `UNCOMPRESSED` chunk is read
/// where it lies, and every other page is copied into the task's buffer first (one memcpy per
/// page); and a dense `PLAIN` page is a bulk copy, the floor a byte transpose can approach.
///
/// `nulls` is the fraction of rows that are null, scattered at random; at `0` the column is
/// `REQUIRED`. The values are a random walk, the shape the encoding is used for.
///
/// Run with:
/// ```shell
/// java -jar benchmarks.jar ByteStreamSplitDecodeBenchmark
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms1g", "-Xmx1g" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@OperationsPerInvocation(ByteStreamSplitDecodeBenchmark.ROWS)
public class ByteStreamSplitDecodeBenchmark {

    static final int ROWS = 1 << 20;
    private static final int PAGE_TARGET_BYTES = 1 << 20;
    private static final String COLUMN = "v";
    private static final String FLBA = "FLBA";

    /// A physical type, or `FLBA<n>` for a `FIXED_LEN_BYTE_ARRAY` of `n` bytes.
    @Param({ "FLOAT", "DOUBLE", "INT32", "INT64", "FLBA2", "FLBA16" })
    private String type;

    @Param({ "BYTE_STREAM_SPLIT", "PLAIN" })
    private String encoding;

    @Param({ "0", "0.1" })
    private double nulls;

    private HardwoodContextImpl context;
    private InputFile inputFile;
    private List<PageInfo> pages;
    private final InPlacePageReads reads = new InPlacePageReads();

    @Setup
    public void setup() throws IOException {
        PhysicalType physicalType = type.startsWith(FLBA) ? PhysicalType.FIXED_LEN_BYTE_ARRAY : PhysicalType.valueOf(type);
        ColumnEncoding columnEncoding = ColumnEncoding.valueOf(encoding);
        ByteBuffer file = write(physicalType, columnEncoding);

        inputFile = InputFile.of(file);
        inputFile.open();
        context = HardwoodContextImpl.create();
        pages = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            FileSchema schema = reader.getFileSchema();
            for (RowGroup rowGroup : reader.getFileMetaData().rowGroups()) {
                ColumnMetaData metaData = rowGroup.columns().get(0).metaData();
                Encoding expected = Encoding.valueOf(encoding);
                if (!metaData.encodings().contains(expected) || metaData.encodings().contains(Encoding.RLE_DICTIONARY)) {
                    throw new IllegalStateException("Chunk declares " + metaData.encodings() + ", expected " + expected);
                }
                pages.addAll(ChunkPages.of(inputFile, schema.getColumn(0), rowGroup.columns().get(0), context));
            }
        }
        System.out.printf("%nByteStreamSplitDecodeBenchmark: %s %s nulls %s: %,d bytes, %d pages%n",
                type, encoding, nulls, file.remaining(), pages.size());
    }

    private ByteBuffer write(PhysicalType physicalType, ColumnEncoding columnEncoding) throws IOException {
        RepetitionType repetition = nulls > 0 ? RepetitionType.OPTIONAL : RepetitionType.REQUIRED;
        int typeLength = physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY ? Integer.parseInt(type.substring(FLBA.length())) : 0;
        FileSchema schema = physicalType == PhysicalType.FIXED_LEN_BYTE_ARRAY
                ? FileSchema.builder("bss").primitive(COLUMN, physicalType, repetition, col -> col.typeLength(typeLength)).build()
                : FileSchema.builder("bss").primitive(COLUMN, physicalType, repetition).build();
        WriterConfig config = WriterConfig.builder()
                .pageTargetBytes(PAGE_TARGET_BYTES)
                .compression(Compression.of(CompressionCodec.UNCOMPRESSED))
                .encoding(COLUMN, columnEncoding)
                .build();

        SplittableRandom random = new SplittableRandom(42);
        boolean[] nullMask = new boolean[ROWS];
        for (int i = 0; i < ROWS; i++) {
            nullMask[i] = random.nextDouble() < nulls;
        }
        double[] walk = new double[ROWS];
        double value = 1000;
        for (int i = 0; i < ROWS; i++) {
            value += random.nextDouble(-1, 1);
            walk[i] = value;
        }

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            ColumnWriter columns = writer.columnWriter();
            columns.writeBatch(batch -> {
                switch (physicalType) {
                    case FLOAT -> {
                        float[] v = new float[ROWS];
                        for (int i = 0; i < ROWS; i++) {
                            v[i] = (float) walk[i];
                        }
                        if (nulls > 0) {
                            batch.floats(COLUMN, v, nullMask);
                        }
                        else {
                            batch.floats(COLUMN, v);
                        }
                    }
                    case DOUBLE -> {
                        if (nulls > 0) {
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
                        if (nulls > 0) {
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
                        if (nulls > 0) {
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
                        if (nulls > 0) {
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
            for (PageInfo page : pages) {
                PageDecoder decoder = new PageDecoder(page.columnMetaData(), page.columnSchema(),
                        context.decompressorFactory());
                blackhole.consume(reads.read(decoder, page.columnSchema(), page.pageData(), page.dictionary(),
                        buffers));
            }
            return null;
        });
    }
}
