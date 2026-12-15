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
import java.nio.ByteOrder;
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
import org.openjdk.jmh.infra.Blackhole;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

/// Reads a dictionary-encoded `STRING` column to `String`s, where every value is a lookup of its
/// entry's decoded `String` in the dictionary, across dictionaries that the reader holds in one
/// chunk or in several.
///
/// | Parameter | Values | What it selects |
/// |---|---|---|
/// | `shape` | `ONE_CHUNK` / `SEVERAL_CHUNKS` / `MANY_ENTRIES` | the dictionary of each row group, see [Shape] |
/// | `reader` | `ROW` / `COLUMN` | `RowReader.getString` per row, or `ColumnReader.getStrings()` per batch |
/// | `decode` | `CALLER` / `POOL` | a context of zero threads, so an operation is the CPU time of the whole read, or the default context, whose pool decodes the pages while the benchmark thread looks the values up |
///
/// The file has 2 row groups of 1,000,000 rows and the one column `value`, written by
/// Hardwood, uncompressed, into memory. Each row group's first rows name every entry once, so
/// its dictionary holds all of them, and the rest name entries at random, so the lookups hit the
/// whole dictionary. Every entry is ASCII of one length, so a shape's dictionary bytes are its
/// entry count times that length. The trial setup checks that each row group kept its
/// dictionary with every entry, and prints the number of chunks the reader splits it into.
///
/// ```
/// java --add-modules jdk.incubator.vector -jar benchmarks.jar DictionaryStringLookupBenchmark
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms2g", "-Xmx2g", "--add-modules", "jdk.incubator.vector" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class DictionaryStringLookupBenchmark {

    private static final int ROW_GROUPS = 2;
    private static final int ROWS_PER_ROW_GROUP = 1_000_000;
    private static final int BATCH_ROWS = 8_192;
    private static final String COLUMN = "value";
    private static final char[] ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyz".toCharArray();

    private static final WriterConfig CONFIG = WriterConfig.builder()
            .compression(Compression.uncompressed())
            .build();

    /// The dictionary of each row group: its entry count and the length of every entry. The
    /// reader holds a dictionary in chunks of at most 524,264 bytes and 131,065 entries.
    public enum Shape {
        /// 20,000 entries of 20 bytes, 400,000 bytes: one chunk
        ONE_CHUNK(20_000, 20),
        /// 25,000 entries of 30 bytes, 750,000 bytes: two chunks, split by size
        SEVERAL_CHUNKS(25_000, 30),
        /// 150,000 entries of 6 bytes, 900,000 bytes: two chunks, split by entry count
        MANY_ENTRIES(150_000, 6);

        private final int entries;
        private final int length;

        Shape(int entries, int length) {
            this.entries = entries;
            this.length = length;
        }
    }

    /// How the values are read.
    public enum Reader {
        /// `RowReader.getString` per row
        ROW,
        /// `ColumnReader.getStrings()` per batch
        COLUMN
    }

    /// Where the pages are decoded.
    public enum Decode {
        /// On the thread calling the read: a context of zero threads
        CALLER,
        /// On the default context's pool
        POOL
    }

    @Param
    private Shape shape;

    @Param
    private Reader reader;

    @Param
    private Decode decode;

    private ByteBuffer file;
    private HardwoodContext context;

    @Setup
    public void setUp() throws IOException {
        byte[][] entries = entries(shape, new Random(1497L));
        file = write(entries, new Random(1780L));
        context = decode == Decode.CALLER ? HardwoodContext.create(0) : HardwoodContext.create();
        checkProducedFile(entries);
    }

    @TearDown
    public void tearDown() {
        context.close();
    }

    @Benchmark
    public void read(Blackhole blackhole) throws IOException {
        if (reader == Reader.ROW) {
            readRows(blackhole);
        }
        else {
            readColumn(blackhole);
        }
    }

    private void readRows(Blackhole blackhole) throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file.duplicate()), context);
                RowReader rows = fileReader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                blackhole.consume(rows.getString(0));
            }
        }
    }

    private void readColumn(Blackhole blackhole) throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file.duplicate()), context);
                ColumnReader column = fileReader.columnReader(COLUMN)) {
            while (column.nextBatch()) {
                for (String value : column.getStrings()) {
                    blackhole.consume(value);
                }
            }
        }
    }

    /// `shape`'s distinct entries: an entry's index in base 36, padded with random characters to
    /// the shape's length.
    private static byte[][] entries(Shape shape, Random random) {
        byte[][] entries = new byte[shape.entries][];
        for (int e = 0; e < entries.length; e++) {
            byte[] entry = new byte[shape.length];
            int rest = e;
            int i = 0;
            do {
                entry[i++] = (byte) ALPHABET[rest % ALPHABET.length];
                rest /= ALPHABET.length;
            } while (rest > 0);
            // A separator no index digit uses keeps an index and its padding apart.
            if (i < entry.length) {
                entry[i++] = '-';
            }
            while (i < entry.length) {
                entry[i++] = (byte) ALPHABET[random.nextInt(ALPHABET.length)];
            }
            entries[e] = entry;
        }
        return entries;
    }

    private ByteBuffer write(byte[][] entries, Random random) throws IOException {
        FileSchema schema = FileSchema.builder("dictionary_string_lookup")
                .primitive(COLUMN, LogicalType.string(), RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (HardwoodContext writeContext = HardwoodContext.create(0);
                ParquetFileWriter writer = ParquetFileWriter.create(out, schema, writeContext, CONFIG)) {
            ColumnWriter columns = writer.columnWriter();
            for (int g = 0; g < ROW_GROUPS; g++) {
                for (int from = 0; from < ROWS_PER_ROW_GROUP; from += BATCH_ROWS) {
                    byte[][] values = new byte[Math.min(BATCH_ROWS, ROWS_PER_ROW_GROUP - from)][];
                    for (int i = 0; i < values.length; i++) {
                        int row = from + i;
                        values[i] = entries[row < entries.length ? row : random.nextInt(entries.length)];
                    }
                    columns.writeBatch(batch -> batch.bytes(COLUMN, values));
                }
                writer.endRowGroup();
            }
        }
        return out.buffer();
    }

    /// Checks that every row group kept a dictionary of all the entries, so that a time is never
    /// read under a shape the file did not honour, and prints the chunks the reader holds it in.
    private void checkProducedFile(byte[][] entries) throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file.duplicate()), context)) {
            for (RowGroup rowGroup : fileReader.getFileMetaData().rowGroups()) {
                ColumnMetaData column = rowGroup.columns().get(0).metaData();
                if (column.dictionaryPageOffset() == null || !column.encodings().contains(Encoding.RLE_DICTIONARY)) {
                    throw new IllegalStateException("The column lost its dictionary: " + column.encodings());
                }
            }
            try (ColumnReader column = fileReader.columnReader(COLUMN)) {
                long rows = 0;
                while (column.nextBatch()) {
                    int size = column.getBinaryDictionary().size();
                    if (size != entries.length) {
                        throw new IllegalStateException("A dictionary of " + size + " entries, not "
                                + entries.length);
                    }
                    rows += column.getRecordCount();
                }
                if (rows != (long) ROW_GROUPS * ROWS_PER_ROW_GROUP) {
                    throw new IllegalStateException("Read " + rows + " rows");
                }
            }
        }
        System.out.printf("%nDictionaryStringLookupBenchmark: %s, %,d entries of %d bytes in %d chunks, %,d file bytes%n",
                shape, entries.length, shape.length, chunks(entries), file.remaining());
    }

    /// The chunks the reader splits a dictionary of `entries` into.
    private static int chunks(byte[][] entries) {
        int size = 0;
        for (byte[] entry : entries) {
            size += Integer.BYTES + entry.length;
        }
        ByteBuffer encoded = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        for (byte[] entry : entries) {
            encoded.putInt(entry.length).put(entry);
        }
        Dictionary.ByteArrayDictionary dictionary = (Dictionary.ByteArrayDictionary) Dictionary.parse(
                encoded.array(), size, entries.length, PhysicalType.BYTE_ARRAY, null);
        return dictionary.chunkCount();
    }
}
