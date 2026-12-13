/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Comparator;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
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
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.investigation.data.SchemaFactory;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.DataPageVersion;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

/// Steady-state JMH write benchmarks covering `ColumnWriter.writeBatch`, `RowWriter.writeRow`
/// (by name and by index, flat and nested), codecs, encodings, page versions, row-group and
/// page targets, Bloom filters, `OutputFile.inMemory()` vs `OutputFile.of(Path)`, and
/// `HardwoodContext` thread pools.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
public class WriteBenchmarks {

    private static final int FLAT_WRITE_ROWS = 100_000;
    private static final int NESTED_WRITE_ROWS = 25_000;

    private static final String[] REGIONS = {
            "us-east-1", "us-west-2", "eu-central-1", "eu-west-1",
            "ap-northeast-1", "ap-southeast-1", "sa-east-1", "ca-central-1"
    };
    private static final byte[][] REGIONS_BYTES = toBytes(REGIONS);
    private static final String[] TAGS = buildStringPool("tag-", 50);
    private static final byte[][] TAGS_BYTES = toBytes(TAGS);
    private static final String[] META_SOURCES = buildStringPool("svc-", 16);
    private static final byte[][] META_SOURCES_BYTES = toBytes(META_SOURCES);
    private static final String[] MAP_KEYS = buildStringPool("k_", 24);
    private static final byte[][] MAP_KEYS_BYTES = toBytes(MAP_KEYS);

    // ==================== Reusable Fixture Holders ====================

    private static final class NarrowFixture {
        final FileSchema schema = SchemaFactory.narrowFlat();
        final long[] ids = new long[FLAT_WRITE_ROWS];
        final long[] tsMicros = new long[FLAT_WRITE_ROWS];
        final Instant[] tsInstants = new Instant[FLAT_WRITE_ROWS];
        final int[] catIds = new int[FLAT_WRITE_ROWS];
        final boolean[] catNulls = new boolean[FLAT_WRITE_ROWS];
        final double[] amounts = new double[FLAT_WRITE_ROWS];
        final String[] regionStrs = new String[FLAT_WRITE_ROWS];
        final byte[][] regionBytes = new byte[FLAT_WRITE_ROWS][];
        final String[] tagStrs = new String[FLAT_WRITE_ROWS];
        final byte[][] tagBytes = new byte[FLAT_WRITE_ROWS][];
        final boolean[] tagNulls = new boolean[FLAT_WRITE_ROWS];

        NarrowFixture() {
            SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED);
            long baseMicros = 1_700_000_000_000_000L;
            byte[] empty = new byte[0];
            for (int i = 0; i < FLAT_WRITE_ROWS; i++) {
                long r = rng.nextLong();
                ids[i] = i;
                tsMicros[i] = baseMicros + i * 100L + (r & 0x3FL);
                tsInstants[i] = Instant.ofEpochSecond(tsMicros[i] / 1_000_000L, (tsMicros[i] % 1_000_000L) * 1000L);
                catNulls[i] = (r & 0x1FL) == 0L;
                catIds[i] = 1 + (int) Math.floorMod(r >>> 8, 100);
                amounts[i] = ((r >>> 16) & 0xFFFFFL) / 100.0;
                int regIdx = (int) ((r >>> 36) & 7L);
                regionStrs[i] = REGIONS[regIdx];
                regionBytes[i] = REGIONS_BYTES[regIdx];
                boolean tNull = Math.floorMod(r >>> 40, 10) == 0;
                tagNulls[i] = tNull;
                if (tNull) {
                    tagStrs[i] = null;
                    tagBytes[i] = empty;
                }
                else {
                    int tagIdx = (int) Math.floorMod(r >>> 44, TAGS.length);
                    tagStrs[i] = TAGS[tagIdx];
                    tagBytes[i] = TAGS_BYTES[tagIdx];
                }
            }
        }
    }

    private static final class NestedFixture {
        final FileSchema schema = SchemaFactory.nestedComplex();
        final long[] ids = new long[NESTED_WRITE_ROWS];
        final boolean[] metaNulls = new boolean[NESTED_WRITE_ROWS];
        final String[] metaSourceStr = new String[NESTED_WRITE_ROWS];
        final byte[][] metaSourceBytes = new byte[NESTED_WRITE_ROWS][];
        final int[] metaPriority = new int[NESTED_WRITE_ROWS];
        final boolean[] metaPriorityNulls = new boolean[NESTED_WRITE_ROWS];
        final double[] metaLatency = new double[NESTED_WRITE_ROWS];

        final boolean[] tagsNulls = new boolean[NESTED_WRITE_ROWS];
        final String[][] rowTagsStr = new String[NESTED_WRITE_ROWS][];
        final byte[][][] rowTagsBytes = new byte[NESTED_WRITE_ROWS][][];

        final double[][] rowReadings = new double[NESTED_WRITE_ROWS][];

        final boolean[] attrsNulls = new boolean[NESTED_WRITE_ROWS];
        final String[][] attrKeysStr = new String[NESTED_WRITE_ROWS][];
        final byte[][][] attrKeysBytes = new byte[NESTED_WRITE_ROWS][][];
        final long[][] attrVals = new long[NESTED_WRITE_ROWS][];
        final boolean[][] attrValNulls = new boolean[NESTED_WRITE_ROWS][];

        NestedFixture() {
            SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 7L);
            for (int i = 0; i < NESTED_WRITE_ROWS; i++) {
                long r1 = rng.nextLong();
                long r2 = rng.nextLong();
                ids[i] = i;

                boolean mNull = Math.floorMod(r1, 20) == 0;
                metaNulls[i] = mNull;
                int srcIdx = (int) ((r1 >>> 8) & 15L);
                metaSourceStr[i] = META_SOURCES[srcIdx];
                metaSourceBytes[i] = META_SOURCES_BYTES[srcIdx];
                metaPriorityNulls[i] = mNull || Math.floorMod(r1 >>> 12, 5) == 0;
                metaPriority[i] = (int) ((r1 >>> 16) & 0xFFL);
                metaLatency[i] = ((r1 >>> 24) & 0xFFFFL) / 10.0;

                boolean tNull = Math.floorMod(r2, 20) == 0;
                tagsNulls[i] = tNull;
                int tLen = tNull ? 0 : (int) ((r2 >>> 5) % 9L);
                rowTagsStr[i] = new String[tLen];
                rowTagsBytes[i] = new byte[tLen][];
                for (int k = 0; k < tLen; k++) {
                    int idx = (int) ((r2 + k * 7L) & 31L) % TAGS.length;
                    rowTagsStr[i][k] = TAGS[idx];
                    rowTagsBytes[i][k] = TAGS_BYTES[idx];
                }

                int rLen = 4 + (int) Math.floorMod(r2 >>> 10, 13);
                rowReadings[i] = new double[rLen];
                for (int k = 0; k < rLen; k++) {
                    rowReadings[i][k] = ((r1 + k * 131L) & 0xFFFFL) / 100.0;
                }

                boolean aNull = Math.floorMod(r2 >>> 20, 10) == 0;
                attrsNulls[i] = aNull;
                int aLen = aNull ? 0 : (int) Math.floorMod(r2 >>> 24, 6);
                attrKeysStr[i] = new String[aLen];
                attrKeysBytes[i] = new byte[aLen][];
                attrVals[i] = new long[aLen];
                attrValNulls[i] = new boolean[aLen];
                for (int k = 0; k < aLen; k++) {
                    int idx = (k * 3 + (i & 7)) % MAP_KEYS.length;
                    attrKeysStr[i][k] = MAP_KEYS[idx];
                    attrKeysBytes[i][k] = MAP_KEYS_BYTES[idx];
                    attrValNulls[i][k] = ((r1 + k) & 7L) == 0L;
                    attrVals[i][k] = r1 + k * 17L;
                }
            }
        }
    }

    // ==================== States ====================

    @State(Scope.Benchmark)
    public static class ApiAndSinkState {

        @Param({""})
        public String dataDir;

        @Param({"inMemory", "tempFile"})
        public String sink;

        @Param({"default", "zero"})
        public String threads;

        NarrowFixture narrow;
        NestedFixture nested;
        HardwoodContext context;
        WriterConfig zstdConfig;
        WriterConfig uncompressedConfig;
        Path tempDir;
        Path tempFile;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            narrow = new NarrowFixture();
            nested = new NestedFixture();
            context = "zero".equals(threads) ? HardwoodContext.create(0) : HardwoodContext.create();
            zstdConfig = WriterConfig.builder().compression(Compression.zstd()).build();
            uncompressedConfig = WriterConfig.builder().compression(Compression.uncompressed()).build();
            tempDir = Files.createTempDirectory("hw-write-bench-api-");
            tempFile = tempDir.resolve("bench.parquet");
        }

        @TearDown(Level.Invocation)
        public void cleanInvocation() throws IOException {
            if ("tempFile".equals(sink)) {
                Files.deleteIfExists(tempFile);
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() throws IOException {
            if (context != null) {
                context.close();
            }
            deleteDirQuietly(tempDir);
        }

        OutputFile createOutput() {
            return "tempFile".equals(sink) ? OutputFile.of(tempFile) : OutputFile.inMemory();
        }
    }

    @State(Scope.Benchmark)
    public static class CodecState {

        @Param({""})
        public String dataDir;

        @Param({"uncompressed", "lz4_raw", "snappy", "zstd", "gzip"})
        public String codec;

        NarrowFixture narrow;
        HardwoodContext context;
        WriterConfig config;

        @Setup(Level.Trial)
        public void setup() {
            narrow = new NarrowFixture();
            context = HardwoodContext.create();
            Compression comp = switch (codec) {
                case "uncompressed" -> Compression.uncompressed();
                case "lz4_raw" -> Compression.lz4Raw();
                case "snappy" -> Compression.snappy();
                case "zstd" -> Compression.zstd();
                case "gzip" -> Compression.gzip();
                default -> throw new IllegalArgumentException("Unknown codec: " + codec);
            };
            config = WriterConfig.builder().compression(comp).build();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @State(Scope.Benchmark)
    public static class EncodingAndLayoutState {

        @Param({""})
        public String dataDir;

        @Param({"AUTO", "PLAIN", "DELTA_INT"})
        public String encoding;

        @Param({"V1", "V2"})
        public String pageVersion;

        @Param({"16", "128"})
        public int rowGroupMiB;

        @Param({"64", "1024"})
        public int pageKiB;

        @Param({"false", "true"})
        public boolean bloomFilter;

        NarrowFixture narrow;
        HardwoodContext context;
        WriterConfig config;

        @Setup(Level.Trial)
        public void setup() {
            narrow = new NarrowFixture();
            context = HardwoodContext.create();
            WriterConfig.Builder b = WriterConfig.builder()
                    .compression(Compression.lz4Raw())
                    .dataPageVersion("V2".equals(pageVersion) ? DataPageVersion.V2 : DataPageVersion.V1)
                    .rowGroupBufferTargetBytes((long) rowGroupMiB << 20)
                    .pageTargetBytes(pageKiB << 10);
            switch (encoding) {
                case "AUTO" -> b.encoding(ColumnEncoding.AUTO);
                case "PLAIN" -> b.encoding(ColumnEncoding.PLAIN);
                case "DELTA_INT" -> {
                    b.encoding(ColumnEncoding.AUTO);
                    b.encoding("id", ColumnEncoding.DELTA_BINARY_PACKED);
                    b.encoding("event_ts", ColumnEncoding.DELTA_BINARY_PACKED);
                    b.encoding("category_id", ColumnEncoding.DELTA_BINARY_PACKED);
                }
                default -> throw new IllegalArgumentException("Unknown encoding: " + encoding);
            }
            if (bloomFilter) {
                b.bloomFilter("id");
                b.bloomFilter("region");
            }
            config = b.build();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    // ==================== 1. ColumnWriter Batch Sizes & Sink/Threads ====================

    @Benchmark
    public void columnWriterFlatBatch1024(ApiAndSinkState state, Blackhole bh) throws IOException {
        writeFlatInBatches(state.createOutput(), state.narrow, state.zstdConfig, state.context, 1_024, bh);
    }

    @Benchmark
    public void columnWriterFlatBatch32768(ApiAndSinkState state, Blackhole bh) throws IOException {
        writeFlatInBatches(state.createOutput(), state.narrow, state.zstdConfig, state.context, 32_768, bh);
    }

    @Benchmark
    public void columnWriterFlatUncompressedBatch32768(ApiAndSinkState state, Blackhole bh) throws IOException {
        writeFlatInBatches(state.createOutput(), state.narrow, state.uncompressedConfig, state.context, 32_768, bh);
    }

    @Benchmark
    public void columnWriterNestedBatch4096(ApiAndSinkState state, Blackhole bh) throws IOException {
        writeNestedInBatches(state.createOutput(), state.nested, state.zstdConfig, state.context, 4_096, bh);
    }

    // ==================== 2. RowWriter Name vs Index (Flat & Nested) ====================

    @Benchmark
    public void rowWriterFlatByName(ApiAndSinkState state, Blackhole bh) throws IOException {
        NarrowFixture f = state.narrow;
        OutputFile out = state.createOutput();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, f.schema, state.zstdConfig, state.context)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < FLAT_WRITE_ROWS; i++) {
                final int idx = i;
                rows.writeRow(row -> {
                    row.setLong("id", f.ids[idx])
                            .setTimestamp("event_ts", f.tsInstants[idx]);
                    if (f.catNulls[idx]) {
                        row.setNull("category_id");
                    }
                    else {
                        row.setInt("category_id", f.catIds[idx]);
                    }
                    row.setDouble("amount", f.amounts[idx])
                            .setString("region", f.regionStrs[idx]);
                    if (f.tagNulls[idx]) {
                        row.setNull("tag");
                    }
                    else {
                        row.setString("tag", f.tagStrs[idx]);
                    }
                });
            }
        }
        consumeOutput(out, bh);
    }

    @Benchmark
    public void rowWriterFlatByIndex(ApiAndSinkState state, Blackhole bh) throws IOException {
        NarrowFixture f = state.narrow;
        OutputFile out = state.createOutput();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, f.schema, state.zstdConfig, state.context)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < FLAT_WRITE_ROWS; i++) {
                final int idx = i;
                rows.writeRow(row -> {
                    row.setLong(0, f.ids[idx])
                            .setTimestamp(1, f.tsInstants[idx]);
                    if (f.catNulls[idx]) {
                        row.setNull(2);
                    }
                    else {
                        row.setInt(2, f.catIds[idx]);
                    }
                    row.setDouble(3, f.amounts[idx])
                            .setString(4, f.regionStrs[idx]);
                    if (f.tagNulls[idx]) {
                        row.setNull(5);
                    }
                    else {
                        row.setString(5, f.tagStrs[idx]);
                    }
                });
            }
        }
        consumeOutput(out, bh);
    }

    @Benchmark
    public void rowWriterNestedByName(ApiAndSinkState state, Blackhole bh) throws IOException {
        NestedFixture f = state.nested;
        OutputFile out = state.createOutput();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, f.schema, state.zstdConfig, state.context)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < NESTED_WRITE_ROWS; i++) {
                final int idx = i;
                rows.writeRow(row -> {
                    row.setLong("id", f.ids[idx]);
                    if (!f.metaNulls[idx]) {
                        row.setStruct("meta", meta -> {
                            meta.setString("source", f.metaSourceStr[idx]);
                            if (!f.metaPriorityNulls[idx]) {
                                meta.setInt("priority", f.metaPriority[idx]);
                            }
                            meta.setDouble("latency_ms", f.metaLatency[idx]);
                        });
                    }
                    if (!f.tagsNulls[idx]) {
                        row.setList("tags", list -> {
                            for (String t : f.rowTagsStr[idx]) {
                                list.addString(t);
                            }
                        });
                    }
                    row.setList("readings", list -> list.addDoubles(f.rowReadings[idx]));
                    if (!f.attrsNulls[idx]) {
                        row.setMap("attrs", map -> {
                            String[] ks = f.attrKeysStr[idx];
                            long[] vs = f.attrVals[idx];
                            boolean[] vNulls = f.attrValNulls[idx];
                            for (int k = 0; k < ks.length; k++) {
                                if (vNulls[k]) {
                                    map.addStringKey(ks[k]).setNullValue();
                                }
                                else {
                                    map.addStringKey(ks[k]).setLongValue(vs[k]);
                                }
                            }
                        });
                    }
                });
            }
        }
        consumeOutput(out, bh);
    }

    @Benchmark
    public void rowWriterNestedByIndex(ApiAndSinkState state, Blackhole bh) throws IOException {
        NestedFixture f = state.nested;
        OutputFile out = state.createOutput();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, f.schema, state.zstdConfig, state.context)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < NESTED_WRITE_ROWS; i++) {
                final int idx = i;
                rows.writeRow(row -> {
                    row.setLong(0, f.ids[idx]);
                    if (!f.metaNulls[idx]) {
                        row.setStruct(1, meta -> {
                            meta.setString(0, f.metaSourceStr[idx]);
                            if (!f.metaPriorityNulls[idx]) {
                                meta.setInt(1, f.metaPriority[idx]);
                            }
                            meta.setDouble(2, f.metaLatency[idx]);
                        });
                    }
                    if (!f.tagsNulls[idx]) {
                        row.setList(2, list -> {
                            for (String t : f.rowTagsStr[idx]) {
                                list.addString(t);
                            }
                        });
                    }
                    row.setList(3, list -> list.addDoubles(f.rowReadings[idx]));
                    if (!f.attrsNulls[idx]) {
                        row.setMap(4, map -> {
                            String[] ks = f.attrKeysStr[idx];
                            long[] vs = f.attrVals[idx];
                            boolean[] vNulls = f.attrValNulls[idx];
                            for (int k = 0; k < ks.length; k++) {
                                if (vNulls[k]) {
                                    map.addStringKey(ks[k]).setNullValue();
                                }
                                else {
                                    map.addStringKey(ks[k]).setLongValue(vs[k]);
                                }
                            }
                        });
                    }
                });
            }
        }
        consumeOutput(out, bh);
    }

    // ==================== 3. Codec Matrix ====================

    @Benchmark
    public void codecMatrixColumnWriter(CodecState state, Blackhole bh) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        writeFlatInBatches(out, state.narrow, state.config, state.context, 32_768, bh);
    }

    // ==================== 4. Encoding, PageVersion, RG/Page Targets, Bloom ====================

    @Benchmark
    public void encodingAndLayoutMatrixColumnWriter(EncodingAndLayoutState state, Blackhole bh) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        writeFlatInBatches(out, state.narrow, state.config, state.context, 32_768, bh);
    }

    // ==================== Write Helpers ====================

    private static void writeFlatInBatches(
            OutputFile out,
            NarrowFixture f,
            WriterConfig config,
            HardwoodContext context,
            int batchSize,
            Blackhole bh) throws IOException {
        long[] bIds = new long[batchSize];
        long[] bTs = new long[batchSize];
        int[] bCat = new int[batchSize];
        boolean[] bCatNulls = new boolean[batchSize];
        double[] bAmt = new double[batchSize];
        byte[][] bReg = new byte[batchSize][];
        byte[][] bTag = new byte[batchSize][];
        boolean[] bTagNulls = new boolean[batchSize];

        try (ParquetFileWriter writer = ParquetFileWriter.create(out, f.schema, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int offset = 0;
            while (offset < FLAT_WRITE_ROWS) {
                int n = Math.min(batchSize, FLAT_WRITE_ROWS - offset);
                long[] ids = n == batchSize ? bIds : new long[n];
                long[] ts = n == batchSize ? bTs : new long[n];
                int[] cat = n == batchSize ? bCat : new int[n];
                boolean[] catN = n == batchSize ? bCatNulls : new boolean[n];
                double[] amt = n == batchSize ? bAmt : new double[n];
                byte[][] reg = n == batchSize ? bReg : new byte[n][];
                byte[][] tag = n == batchSize ? bTag : new byte[n][];
                boolean[] tagN = n == batchSize ? bTagNulls : new boolean[n];

                System.arraycopy(f.ids, offset, ids, 0, n);
                System.arraycopy(f.tsMicros, offset, ts, 0, n);
                System.arraycopy(f.catIds, offset, cat, 0, n);
                System.arraycopy(f.catNulls, offset, catN, 0, n);
                System.arraycopy(f.amounts, offset, amt, 0, n);
                System.arraycopy(f.regionBytes, offset, reg, 0, n);
                System.arraycopy(f.tagBytes, offset, tag, 0, n);
                System.arraycopy(f.tagNulls, offset, tagN, 0, n);

                cols.writeBatch(batch -> batch
                        .longs(0, ids)
                        .longs(1, ts)
                        .ints(2, cat, catN)
                        .doubles(3, amt)
                        .bytes(4, reg)
                        .bytes(5, tag, tagN));
                offset += n;
            }
        }
        consumeOutput(out, bh);
    }

    private static void writeNestedInBatches(
            OutputFile out,
            NestedFixture f,
            WriterConfig config,
            HardwoodContext context,
            int batchSize,
            Blackhole bh) throws IOException {
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, f.schema, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int offset = 0;
            while (offset < NESTED_WRITE_ROWS) {
                int n = Math.min(batchSize, NESTED_WRITE_ROWS - offset);
                long[] bIds = new long[n];
                boolean[] bMetaNulls = new boolean[n];
                byte[][] bMetaSrc = new byte[n][];
                int[] bMetaPrio = new int[n];
                boolean[] bMetaPrioNulls = new boolean[n];
                double[] bMetaLat = new double[n];
                int[] bTagsOffsets = new int[n + 1];
                boolean[] bTagsNulls = new boolean[n];
                int[] bReadingsOffsets = new int[n + 1];
                int[] bAttrsOffsets = new int[n + 1];
                boolean[] bAttrsNulls = new boolean[n];

                int totalTags = 0;
                int totalReadings = 0;
                int totalAttrs = 0;
                for (int i = 0; i < n; i++) {
                    int idx = offset + i;
                    bIds[i] = f.ids[idx];
                    bMetaNulls[i] = f.metaNulls[idx];
                    bMetaSrc[i] = f.metaSourceBytes[idx];
                    bMetaPrio[i] = f.metaPriority[idx];
                    bMetaPrioNulls[i] = f.metaPriorityNulls[idx];
                    bMetaLat[i] = f.metaLatency[idx];
                    bTagsNulls[i] = f.tagsNulls[idx];
                    bAttrsNulls[i] = f.attrsNulls[idx];
                    totalTags += f.rowTagsBytes[idx].length;
                    totalReadings += f.rowReadings[idx].length;
                    totalAttrs += f.attrKeysBytes[idx].length;
                    bTagsOffsets[i + 1] = totalTags;
                    bReadingsOffsets[i + 1] = totalReadings;
                    bAttrsOffsets[i + 1] = totalAttrs;
                }

                byte[][] bTagElems = new byte[totalTags][];
                double[] bReadingElems = new double[totalReadings];
                byte[][] bAttrKeys = new byte[totalAttrs][];
                long[] bAttrVals = new long[totalAttrs];
                boolean[] bAttrValNulls = new boolean[totalAttrs];
                int tp = 0;
                int rp = 0;
                int ap = 0;
                for (int i = 0; i < n; i++) {
                    int idx = offset + i;
                    byte[][] tb = f.rowTagsBytes[idx];
                    System.arraycopy(tb, 0, bTagElems, tp, tb.length);
                    tp += tb.length;
                    double[] rd = f.rowReadings[idx];
                    System.arraycopy(rd, 0, bReadingElems, rp, rd.length);
                    rp += rd.length;
                    byte[][] ak = f.attrKeysBytes[idx];
                    System.arraycopy(ak, 0, bAttrKeys, ap, ak.length);
                    System.arraycopy(f.attrVals[idx], 0, bAttrVals, ap, ak.length);
                    System.arraycopy(f.attrValNulls[idx], 0, bAttrValNulls, ap, ak.length);
                    ap += ak.length;
                }

                Validity metaVal = Validity.ofNulls(bMetaNulls);
                Validity tagsVal = Validity.ofNulls(bTagsNulls);
                Validity attrsVal = Validity.ofNulls(bAttrsNulls);

                cols.writeBatch(batch -> batch
                        .longs("id", bIds)
                        .struct("meta", metaVal)
                        .bytes("meta.source", bMetaSrc)
                        .ints("meta.priority", bMetaPrio, bMetaPrioNulls)
                        .doubles("meta.latency_ms", bMetaLat)
                        .list("tags", bTagsOffsets, tagsVal)
                        .bytes("tags.list.element", bTagElems)
                        .list("readings", bReadingsOffsets)
                        .doubles("readings.list.element", bReadingElems)
                        .map("attrs", bAttrsOffsets, attrsVal)
                        .bytes("attrs.key_value.key", bAttrKeys)
                        .longs("attrs.key_value.value", bAttrVals, bAttrValNulls));
                offset += n;
            }
        }
        consumeOutput(out, bh);
    }

    private static void consumeOutput(OutputFile out, Blackhole bh) {
        if (out instanceof InMemoryOutputFile mem) {
            bh.consume(mem.buffer().remaining());
        }
        else {
            bh.consume(out);
        }
    }

    private static String[] buildStringPool(String prefix, int count) {
        String[] out = new String[count];
        for (int i = 0; i < count; i++) {
            out[i] = prefix + String.format(Locale.ROOT, "%03d", i);
        }
        return out;
    }

    private static byte[][] toBytes(String[] strings) {
        byte[][] out = new byte[strings.length][];
        for (int i = 0; i < strings.length; i++) {
            out[i] = strings[i].getBytes(StandardCharsets.UTF_8);
        }
        return out;
    }

    private static void deleteDirQuietly(Path dir) throws IOException {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            for (Path p : walk.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(p);
            }
        }
    }
}
