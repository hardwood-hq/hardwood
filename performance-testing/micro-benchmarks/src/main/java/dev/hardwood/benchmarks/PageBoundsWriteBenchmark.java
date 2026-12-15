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
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.ColumnMetaData;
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

/// Writes a file whose page bounds are a visible share of the write (#1787): one column that
/// keeps its dictionary and one written `PLAIN`, both of the same physical type, on the calling
/// thread alone.
///
/// | Parameter | Values | What it selects |
/// |---|---|---|
/// | `type` | `INT32` / `INT64` / `FLOAT` / `DOUBLE` | the physical type of both columns, and so the encoder whose bounds loops run |
/// | `distinct` | 1,000 / 100,000 | the dictionary's entries per row group, which a page's bounds are read through value by value: 1,000 stay in the first-level cache, 100,000 do not |
///
/// The file has 8 row groups of 1,000,000 rows. `id` draws its values at random from `distinct`
/// values per row group, so a page's values name entries all over the dictionary; `payload`
/// holds random values. Both are `OPTIONAL` without nulls, and a `FLOAT` or `DOUBLE` column
/// holds finite, non-negative values, so no `NaN`. The output is uncompressed and in memory, and
/// the batches are built once per trial, so a write is the encoding of 16,000,000 values and
/// little else. The dictionary column comes first: its bounds loop is the one a flush reaches
/// first, and the `PLAIN` column's the one it reaches second.
///
/// The benchmark has one contender, so it is compared across builds. The trial setup writes the
/// file once, checks that `id` kept its dictionary and `payload` has none, and prints the file's
/// size; `WriterPageIndexTest` holds the bounds to the values of each page.
///
/// The JIT compiles the flush path during the first seconds of a fork, and a fork keeps what it
/// got, so the forks of one build can settle at different speeds. Hence five forks and a warm-up
/// that outlasts those compiles: read the per-fork results, not only their mean.
///
/// ```
/// java -jar benchmarks.jar PageBoundsWriteBenchmark
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 5, jvmArgsAppend = { "-Xms2g", "-Xmx2g", "--add-modules", "jdk.incubator.vector" })
@Warmup(iterations = 8, time = 1)
@Measurement(iterations = 5, time = 1)
public class PageBoundsWriteBenchmark {

    private static final int ROW_GROUPS = 8;
    private static final int ROWS_PER_ROW_GROUP = 1_000_000;
    private static final int BATCH_ROWS = 1_024;
    private static final int BATCHES = Math.ceilDiv(ROWS_PER_ROW_GROUP, BATCH_ROWS);

    private static final WriterConfig CONFIG = WriterConfig.builder()
            .compression(Compression.uncompressed())
            .columnEncoding("payload", ColumnEncoding.PLAIN)
            .build();

    @Param({ "INT32", "INT64", "FLOAT", "DOUBLE" })
    private PhysicalType type;

    @Param({ "1000", "100000" })
    private int distinct;

    private FileSchema schema;
    private HardwoodContext context;

    // The batches of the type under test, `[row group][batch]` for `id` and `[batch]` for
    // `payload`, which every row group repeats. The other types' arrays stay null.
    private int[][][] intIds;
    private int[][] intPayload;
    private long[][][] longIds;
    private long[][] longPayload;
    private float[][][] floatIds;
    private float[][] floatPayload;
    private double[][][] doubleIds;
    private double[][] doublePayload;

    @Setup
    public void setUp() throws IOException {
        schema = FileSchema.builder("page_bounds")
                .primitive("id", type, RepetitionType.OPTIONAL)
                .primitive("payload", type, RepetitionType.OPTIONAL)
                .build();
        Random random = new Random(1787L);
        long[] payload = new long[ROWS_PER_ROW_GROUP];
        for (int i = 0; i < ROWS_PER_ROW_GROUP; i++) {
            payload[i] = random.nextLong();
        }
        long[][] ids = new long[ROW_GROUPS][ROWS_PER_ROW_GROUP];
        for (long[] rowGroup : ids) {
            long[] values = new long[distinct];
            for (int d = 0; d < distinct; d++) {
                values[d] = random.nextLong();
            }
            for (int i = 0; i < ROWS_PER_ROW_GROUP; i++) {
                rowGroup[i] = values[random.nextInt(distinct)];
            }
        }
        switch (type) {
            case INT32 -> {
                intPayload = intBatches(payload);
                intIds = new int[ROW_GROUPS][][];
                for (int g = 0; g < ROW_GROUPS; g++) {
                    intIds[g] = intBatches(ids[g]);
                }
            }
            case INT64 -> {
                longPayload = longBatches(payload);
                longIds = new long[ROW_GROUPS][][];
                for (int g = 0; g < ROW_GROUPS; g++) {
                    longIds[g] = longBatches(ids[g]);
                }
            }
            case FLOAT -> {
                floatPayload = floatBatches(payload);
                floatIds = new float[ROW_GROUPS][][];
                for (int g = 0; g < ROW_GROUPS; g++) {
                    floatIds[g] = floatBatches(ids[g]);
                }
            }
            case DOUBLE -> {
                doublePayload = doubleBatches(payload);
                doubleIds = new double[ROW_GROUPS][][];
                for (int g = 0; g < ROW_GROUPS; g++) {
                    doubleIds[g] = doubleBatches(ids[g]);
                }
            }
            default -> throw new IllegalStateException("Unsupported type: " + type);
        }
        // No pool: every chunk is encoded on the benchmark thread, so the score is CPU time.
        context = HardwoodContext.create(0);

        reportProducedFile();
    }

    @TearDown
    public void tearDown() {
        context.close();
    }

    @Benchmark
    public InMemoryOutputFile write() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, context, CONFIG)) {
            ColumnWriter columns = writer.columnWriter();
            for (int g = 0; g < ROW_GROUPS; g++) {
                switch (type) {
                    case INT32 -> writeInts(columns, intIds[g]);
                    case INT64 -> writeLongs(columns, longIds[g]);
                    case FLOAT -> writeFloats(columns, floatIds[g]);
                    case DOUBLE -> writeDoubles(columns, doubleIds[g]);
                    default -> throw new IllegalStateException("Unsupported type: " + type);
                }
                writer.endRowGroup();
            }
        }
        return out;
    }

    private void writeInts(ColumnWriter columns, int[][] ids) throws IOException {
        for (int b = 0; b < BATCHES; b++) {
            int index = b;
            columns.writeBatch(batch -> batch.ints("id", ids[index]).ints("payload", intPayload[index]));
        }
    }

    private void writeLongs(ColumnWriter columns, long[][] ids) throws IOException {
        for (int b = 0; b < BATCHES; b++) {
            int index = b;
            columns.writeBatch(batch -> batch.longs("id", ids[index]).longs("payload", longPayload[index]));
        }
    }

    private void writeFloats(ColumnWriter columns, float[][] ids) throws IOException {
        for (int b = 0; b < BATCHES; b++) {
            int index = b;
            columns.writeBatch(batch -> batch.floats("id", ids[index]).floats("payload", floatPayload[index]));
        }
    }

    private void writeDoubles(ColumnWriter columns, double[][] ids) throws IOException {
        for (int b = 0; b < BATCHES; b++) {
            int index = b;
            columns.writeBatch(batch -> batch.doubles("id", ids[index]).doubles("payload", doublePayload[index]));
        }
    }

    /// Writes the file once, checks that it holds every row, that `id` kept its dictionary and
    /// that `payload` has none, and prints its size, so that a time is never read under a
    /// parameter the file did not honour.
    private void reportProducedFile() throws IOException {
        ByteBuffer file = write().buffer();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            long rows = reader.getFileMetaData().numRows();
            if (rows != (long) ROW_GROUPS * ROWS_PER_ROW_GROUP) {
                throw new IllegalStateException("Wrote " + rows + " rows");
            }
            for (RowGroup rowGroup : reader.getFileMetaData().rowGroups()) {
                requireDictionary(rowGroup.columns().get(0).metaData(), true);
                requireDictionary(rowGroup.columns().get(1).metaData(), false);
            }
            System.out.printf("%nPageBoundsWriteBenchmark: type %s, %,d dictionary entries per row group%n",
                    type, distinct);
            System.out.printf("  %,15d bytes, %d row groups%n", file.remaining(),
                    reader.getFileMetaData().rowGroups().size());
        }
    }

    private static void requireDictionary(ColumnMetaData column, boolean expected) {
        boolean dictionary = column.encodings().contains(Encoding.RLE_DICTIONARY);
        if (dictionary != expected) {
            throw new IllegalStateException(column.pathInSchema() + (expected ? " lost" : " built")
                    + " a dictionary: " + column.encodings());
        }
    }

    private static int[][] intBatches(long[] bits) {
        int[][] batches = new int[BATCHES][];
        for (int b = 0; b < BATCHES; b++) {
            int from = b * BATCH_ROWS;
            batches[b] = new int[Math.min(BATCH_ROWS, bits.length - from)];
            for (int i = 0; i < batches[b].length; i++) {
                batches[b][i] = (int) bits[from + i];
            }
        }
        return batches;
    }

    private static long[][] longBatches(long[] bits) {
        long[][] batches = new long[BATCHES][];
        for (int b = 0; b < BATCHES; b++) {
            int from = b * BATCH_ROWS;
            batches[b] = new long[Math.min(BATCH_ROWS, bits.length - from)];
            System.arraycopy(bits, from, batches[b], 0, batches[b].length);
        }
        return batches;
    }

    /// The low bits of each value as a finite, non-negative `float`.
    private static float[][] floatBatches(long[] bits) {
        float[][] batches = new float[BATCHES][];
        for (int b = 0; b < BATCHES; b++) {
            int from = b * BATCH_ROWS;
            batches[b] = new float[Math.min(BATCH_ROWS, bits.length - from)];
            for (int i = 0; i < batches[b].length; i++) {
                batches[b][i] = Float.intBitsToFloat((int) bits[from + i] & 0x7F7FFFFF);
            }
        }
        return batches;
    }

    /// Each value's bits as a finite, non-negative `double`.
    private static double[][] doubleBatches(long[] bits) {
        double[][] batches = new double[BATCHES][];
        for (int b = 0; b < BATCHES; b++) {
            int from = b * BATCH_ROWS;
            batches[b] = new double[Math.min(BATCH_ROWS, bits.length - from)];
            for (int i = 0; i < batches[b].length; i++) {
                batches[b][i] = Double.longBitsToDouble(bits[from + i] & 0x7FEFFFFFFFFFFFFFL);
            }
        }
        return batches;
    }
}
