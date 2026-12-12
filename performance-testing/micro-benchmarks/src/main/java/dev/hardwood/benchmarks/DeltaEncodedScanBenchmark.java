/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.avro.AvroParquetWriter;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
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
import org.openjdk.jmh.infra.Blackhole;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;

/// End-to-end scan of a delta-encoded file. The decoder micro-benchmarks isolate the decoder;
/// this one times a whole read, in one of two forms ([Decode]):
///
/// - `CALLER`: a context of zero threads, so the read decodes on the thread calling it and an
///   operation's time is the CPU time of the whole read path, the decoder's share included.
/// - `POOL`: the default context, whose pool decodes the pages in parallel; an operation's time
///   is the latency of one scan on an otherwise idle machine, which the decoder's cost barely
///   enters once it is spread over the pool.
///
/// The file is written by parquet-java at writer version 2.0, which encodes integer columns as
/// DELTA_BINARY_PACKED and string columns as DELTA_BYTE_ARRAY. It is generated into a temporary
/// directory during setup, so the benchmark carries no corpus dependency.
///
/// Every read shares one [HardwoodContext], created in setup, so an operation times the scan
/// rather than the start and shutdown of the decode pool a dedicated context would bring.
///
/// Run with:
/// ```shell
/// java -jar benchmarks.jar DeltaEncodedScanBenchmark
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgs = { "-Xms1g", "-Xmx1g" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class DeltaEncodedScanBenchmark {

    private static final int ROW_COUNT = 2_000_000;

    private static final String SCHEMA = """
            {
              "type": "record",
              "name": "Event",
              "fields": [
                {"name": "event_id", "type": "long"},
                {"name": "timestamp", "type": "long"},
                {"name": "user_id", "type": "int"},
                {"name": "path", "type": "string"}
              ]
            }
            """;

    /// Where the pages are decoded.
    public enum Decode {
        /// On the thread calling the read: a context of zero threads
        CALLER,
        /// On the default context's pool
        POOL
    }

    @Param
    private Decode decode;

    private Path directory;
    private Path file;
    private HardwoodContext context;

    @Setup
    public void setUp() throws IOException {
        directory = Files.createTempDirectory("hardwood-delta-scan");
        file = directory.resolve("delta_encoded.parquet");
        context = decode == Decode.CALLER ? HardwoodContext.create(0) : HardwoodContext.create();

        Schema schema = new Schema.Parser().parse(SCHEMA);
        Random random = new Random(42);

        try (ParquetWriter<GenericRecord> writer = AvroParquetWriter
                .<GenericRecord> builder(new org.apache.hadoop.fs.Path(file.toString()))
                .withSchema(schema)
                .withConf(new Configuration())
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_2_0)
                .withDictionaryEncoding(false)
                .build()) {

            long timestamp = 1_700_000_000_000L;
            for (int i = 0; i < ROW_COUNT; i++) {
                GenericRecord record = new GenericData.Record(schema);
                record.put("event_id", (long) i);
                timestamp += random.nextInt(1000);
                record.put("timestamp", timestamp);
                record.put("user_id", random.nextInt(1_000_000));
                record.put("path", "/api/v1/resource/" + random.nextInt(100_000));
                writer.write(record);
            }
        }
    }

    @TearDown
    public void tearDown() throws IOException {
        context.close();
        try (Stream<Path> entries = Files.walk(directory)) {
            entries.sorted(Comparator.reverseOrder()).forEach(path -> path.toFile().delete());
        }
    }

    @Benchmark
    public void scanTimestamps(Blackhole blackhole) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
                ColumnReader column = reader.columnReader("timestamp")) {
            while (column.nextBatch()) {
                blackhole.consume(column.getLongs());
            }
        }
    }

    @Benchmark
    public void scanUserIds(Blackhole blackhole) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
                ColumnReader column = reader.columnReader("user_id")) {
            while (column.nextBatch()) {
                blackhole.consume(column.getInts());
            }
        }
    }

    @Benchmark
    public void scanPaths(Blackhole blackhole) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file), context);
                ColumnReader column = reader.columnReader("path")) {
            while (column.nextBatch()) {
                blackhole.consume(column.getStrings());
            }
        }
    }
}
