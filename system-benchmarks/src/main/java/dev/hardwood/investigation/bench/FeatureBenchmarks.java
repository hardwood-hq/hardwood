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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.GroupReadSupport;
import org.apache.parquet.hadoop.ParquetReader;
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

import dev.hardwood.Hardwood;
import dev.hardwood.HardwoodContext;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.MetadataSource;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.investigation.data.ApacheParquetCorpus;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.investigation.data.FeatureDatasets;
import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.SortingColumn;
import dev.hardwood.reader.BinaryDictionary;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ReaderConfig;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqFloatList;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

/// Extended JMH benchmark suite covering previously uncovered Hardwood features and real
/// Apache Parquet compliance/benchmark datasets:
///
/// 1. Full encoding & codec matrix (read & write): {@code AUTO}, {@code PLAIN},
///    {@code BYTE_STREAM_SPLIT}, {@code DELTA_LENGTH_BYTE_ARRAY}, {@code DELTA_BYTE_ARRAY},
///    {@code ALP} (uncompressed & zstd), {@code BROTLI}, {@code ZSTD} levels 1/3/9,
///    {@code LZ4_RAW} fast vs HC level 9.
/// 2. Dictionary-index accessor API ({@code getDictionaryIds()} + {@code getBinaryDictionary()})
///    vs zero-copy {@code getBinaryValues()} vs {@code getStrings()}.
/// 3. Bloom-filter read pruning (hit & miss vs {@code ReaderConfig} metadata-filtering opt-out),
///    filter-only non-projected columns, compound {@code IN}/{@code OR}/{@code NOT} predicates,
///    and nested struct field predicates.
/// 4. Extended logical & complex types ({@code FLOAT16}, narrow 5B FLBA {@code DECIMAL},
///    {@code TIME}, {@code INTERVAL}, {@code UINT_8..64}, {@code ENUM}, {@code JSON},
///    {@code BSON}, {@code GEOMETRY}, {@code GEOGRAPHY}, {@code FILE}, {@code FINITE_VECTOR},
///    and deeper {@code LIST<STRUCT<..., LIST<DOUBLE>>>} nesting).
/// 5. {@code FINITE_VECTOR} fixed-size-list fast path ({@code hardwood.internal.fixedListFastPath}
///    enabled vs disabled).
/// 6. {@code MetadataSource} footer caching on wide 500-column multi-RG footers,
///    {@code batchSize} tuning, multi-file schema evolution, writer {@code sortingColumns},
///    high-cardinality strings + narrow FLBA3 (Apache {@code parquet-java} {@code DataGenerator}
///    workload), and {@code parquet-java-compat} {@code ParquetReader<Group>}.
/// 7. Real Apache {@code parquet-testing} compliance corpus sweeps (including {@code VARIANT}
///    shredding reassembly, {@code INT96}, {@code RLE} booleans, tiny pages, {@code ALP},
///    {@code BYTE_STREAM_SPLIT}, {@code FLOAT16}, {@code FILE}, and {@code GEOMETRY}/{@code GEOGRAPHY}).
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
public class FeatureBenchmarks {

    private static final int WRITE_ROWS = 100_000;

    private static Path resolveDataDir(String dataDir) {
        if (dataDir == null || dataDir.isBlank()) {
            return DatasetGenerator.defaultDataDir();
        }
        return Path.of(dataDir);
    }

    private static void requireExists(Path p) {
        if (!Files.isRegularFile(p)) {
            throw new IllegalStateException("Missing feature dataset: " + p.toAbsolutePath()
                    + " (generate via FeatureDatasets first)");
        }
    }

    // ==================== 1. Encoding & Codec Read Matrix ====================

    @State(Scope.Benchmark)
    public static class EncodingReadState {

        @Param({""})
        public String dataDir;

        @Param({
                "enc_auto_zstd",
                "enc_plain_zstd",
                "enc_byte_stream_split_zstd",
                "enc_delta_length_ba_zstd",
                "enc_delta_ba_zstd",
                "enc_alp_uncompressed",
                "enc_alp_zstd",
                "codec_brotli_l4",
                "codec_zstd_l1",
                "codec_zstd_l9",
                "codec_lz4_hc_l9"
        })
        public String variant;

        Path filePath;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() {
            filePath = FeatureDatasets.featureFile(resolveDataDir(dataDir), variant + ".parquet");
            requireExists(filePath);
            context = HardwoodContext.create();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void readEncodingAndCodecColumnar(EncodingReadState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeAllColumnsZeroCopy(cols, bh);
        }
    }

    // ==================== 2. Encoding & Codec Write Matrix ====================

    @State(Scope.Benchmark)
    public static class EncodingWriteState {

        @Param({
                "AUTO_ZSTD",
                "PLAIN_ZSTD",
                "BYTE_STREAM_SPLIT_ZSTD",
                "DELTA_LENGTH_BA_ZSTD",
                "DELTA_BA_ZSTD",
                "ALP_UNCOMPRESSED",
                "ALP_ZSTD",
                "BROTLI_L1",
                "BROTLI_L4",
                "ZSTD_L1",
                "ZSTD_L9",
                "LZ4_FAST",
                "LZ4_HC_L9"
        })
        public String variant;

        FileSchema schema;
        WriterConfig config;
        HardwoodContext context;

        long[] ids;
        long[] ts;
        float[] f32;
        double[] f64;
        byte[][] dec5;
        byte[][] f16;
        byte[][] prefixKey;
        byte[][] varStr;
        byte[][] highCard;

        @Setup(Level.Trial)
        public void setup() {
            schema = FeatureDatasets.encodingSchema();
            context = HardwoodContext.create();
            config = buildWriteConfig(variant);

            ids = new long[WRITE_ROWS];
            ts = new long[WRITE_ROWS];
            f32 = new float[WRITE_ROWS];
            f64 = new double[WRITE_ROWS];
            dec5 = new byte[WRITE_ROWS][];
            f16 = new byte[WRITE_ROWS][];
            prefixKey = new byte[WRITE_ROWS][];
            varStr = new byte[WRITE_ROWS][];
            highCard = new byte[WRITE_ROWS][];

            byte[][] decPool = new byte[256][];
            byte[][] f16Pool = new byte[256][];
            byte[][] varPool = new byte[256][];
            for (int i = 0; i < 256; i++) {
                long u = (i - 64) * 125L + 25L;
                decPool[i] = new byte[] {
                        (byte) (u >>> 32), (byte) (u >>> 24), (byte) (u >>> 16), (byte) (u >>> 8), (byte) u
                };
                short h = Float.floatToFloat16((i - 64) * 0.25f);
                f16Pool[i] = new byte[] { (byte) h, (byte) (h >>> 8) };
                varPool[i] = ("payload_" + i + "_abcdefghijklmnopqrstuvwxyz").substring(0, 14 + (i % 16))
                        .getBytes(StandardCharsets.UTF_8);
            }

            SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 777L);
            long baseTs = 1_700_000_000_000_000L;
            for (int i = 0; i < WRITE_ROWS; i++) {
                long r = rng.nextLong();
                ids[i] = i;
                ts[i] = baseTs + i * 1_000L + (r & 0xFFL);
                f32[i] = ((i % 10_000) - 5_000) * 0.01f;
                f64[i] = (((r & 0xFFFFFL) - 500_000L) / 100.0);
                dec5[i] = decPool[(int) ((r >>> 20) & 0xFFL)];
                f16[i] = f16Pool[(int) ((r >>> 28) & 0xFFL)];
                prefixKey[i] = String.format(Locale.ROOT, "/api/v1/tenant-%04d/events/%07d", i / 2_000, i)
                        .getBytes(StandardCharsets.UTF_8);
                varStr[i] = varPool[(int) ((r >>> 36) & 0xFFL)];
                highCard[i] = String.format(Locale.ROOT, "uid-%08x-%07d", (int) (r ^ (r >>> 32)), i)
                        .getBytes(StandardCharsets.UTF_8);
            }
        }

        private static WriterConfig buildWriteConfig(String variant) {
            return switch (variant) {
                case "AUTO_ZSTD" -> WriterConfig.builder().compression(Compression.zstd())
                        .encoding(ColumnEncoding.AUTO).build();
                case "PLAIN_ZSTD" -> WriterConfig.builder().compression(Compression.zstd())
                        .encoding(ColumnEncoding.PLAIN).build();
                case "BYTE_STREAM_SPLIT_ZSTD" -> WriterConfig.builder().compression(Compression.zstd())
                        .encoding(ColumnEncoding.AUTO)
                        .encoding("id", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("event_ts", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("metric_f32", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("metric_f64", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("decimal_flba5", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("float16_val", ColumnEncoding.BYTE_STREAM_SPLIT).build();
                case "DELTA_LENGTH_BA_ZSTD" -> WriterConfig.builder().compression(Compression.zstd())
                        .encoding(ColumnEncoding.AUTO)
                        .encoding("prefix_key", ColumnEncoding.DELTA_LENGTH_BYTE_ARRAY)
                        .encoding("var_str", ColumnEncoding.DELTA_LENGTH_BYTE_ARRAY)
                        .encoding("high_card_str", ColumnEncoding.DELTA_LENGTH_BYTE_ARRAY).build();
                case "DELTA_BA_ZSTD" -> WriterConfig.builder().compression(Compression.zstd())
                        .encoding(ColumnEncoding.AUTO)
                        .encoding("prefix_key", ColumnEncoding.DELTA_BYTE_ARRAY)
                        .encoding("var_str", ColumnEncoding.DELTA_BYTE_ARRAY)
                        .encoding("high_card_str", ColumnEncoding.DELTA_BYTE_ARRAY)
                        .encoding("decimal_flba5", ColumnEncoding.DELTA_BYTE_ARRAY).build();
                case "ALP_UNCOMPRESSED" -> WriterConfig.builder().compression(Compression.uncompressed())
                        .encoding(ColumnEncoding.AUTO)
                        .encoding("metric_f32", ColumnEncoding.ALP)
                        .encoding("metric_f64", ColumnEncoding.ALP).build();
                case "ALP_ZSTD" -> WriterConfig.builder().compression(Compression.zstd())
                        .encoding(ColumnEncoding.AUTO)
                        .encoding("metric_f32", ColumnEncoding.ALP)
                        .encoding("metric_f64", ColumnEncoding.ALP).build();
                case "BROTLI_L1" -> WriterConfig.builder().compression(Compression.brotli().level(1)).build();
                case "BROTLI_L4" -> WriterConfig.builder().compression(Compression.brotli().level(4)).build();
                case "ZSTD_L1" -> WriterConfig.builder().compression(Compression.zstd().level(1)).build();
                case "ZSTD_L9" -> WriterConfig.builder().compression(Compression.zstd().level(9)).build();
                case "LZ4_FAST" -> WriterConfig.builder().compression(Compression.lz4Raw()).build();
                case "LZ4_HC_L9" -> WriterConfig.builder().compression(Compression.lz4Raw().level(9)).build();
                default -> throw new IllegalArgumentException("Unknown variant: " + variant);
            };
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void writeEncodingAndCodecInMemory(EncodingWriteState state, Blackhole bh) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, state.schema, state.config, state.context)) {
            ColumnWriter cols = writer.columnWriter();
            cols.writeBatch(b -> b
                    .longs("id", state.ids)
                    .longs("event_ts", state.ts)
                    .floats("metric_f32", state.f32)
                    .doubles("metric_f64", state.f64)
                    .fixed("decimal_flba5", state.dec5)
                    .fixed("float16_val", state.f16)
                    .bytes("prefix_key", state.prefixKey)
                    .bytes("var_str", state.varStr)
                    .bytes("high_card_str", state.highCard));
        }
        bh.consume(out.buffer().remaining());
    }

    // ==================== 3. Bloom Filters, Predicates, Dict IDs & Core Features ====================

    @State(Scope.Benchmark)
    public static class QueryFeatureState {

        @Param({""})
        public String dataDir;

        Path bloomFile;
        Path extendedFile;
        Path apacheDatagenFile;
        Path wide500File;
        List<Path> evolvedShards;

        String bloomHitKey;
        HardwoodContext context;
        HardwoodContext cachedMetaContext;
        Map<String, ParsedFooter> footerCache;
        ReaderConfig noMetadataFilterConfig;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            Path root = resolveDataDir(dataDir);
            bloomFile = FeatureDatasets.featureFile(root, "bloom_sorted_zstd.parquet");
            extendedFile = FeatureDatasets.featureFile(root, "extended_types_zstd.parquet");
            apacheDatagenFile = FeatureDatasets.featureFile(root, "apache_datagen_zstd.parquet");
            wide500File = FeatureDatasets.featureFile(root, "wide_500_zstd.parquet");
            evolvedShards = FeatureDatasets.evolvedShardPaths(root);

            requireExists(bloomFile);
            requireExists(extendedFile);
            requireExists(apacheDatagenFile);
            requireExists(wide500File);
            for (Path shard : evolvedShards) {
                requireExists(shard);
            }

            context = HardwoodContext.create();
            try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(bloomFile), context)) {
                long rows = r.getFileMetaData().numRows();
                int hitIdx = (int) Math.min(FeatureDatasets.BLOOM_HIT_ROW_INDEX, rows / 2);
                bloomHitKey = FeatureDatasets.bloomKeyForRow(hitIdx);
            }

            footerCache = new ConcurrentHashMap<>();
            MetadataSource source = file -> {
                String key = file.identity().orElse(file.name());
                ParsedFooter cached = footerCache.get(key);
                if (cached == null) {
                    cached = ParsedFooter.readFrom(file);
                    footerCache.put(key, cached);
                }
                return cached;
            };
            cachedMetaContext = HardwoodContext.builder()
                    .metadataSource(source)
                    .build();
            // Warm cache once
            try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(wide500File), cachedMetaContext)) {
                r.getFileMetaData();
            }

            noMetadataFilterConfig = ReaderConfig.builder()
                    .option("hardwood.metadata-filtering", "false")
                    .build();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
            if (cachedMetaContext != null) {
                cachedMetaContext.close();
            }
        }
    }

    @Benchmark
    public void dictIdsAccessorVsDict(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReader col = file.columnReader("region")) {
            long acc = 0L;
            BinaryDictionary lastDict = null;
            int[] entryLen = null;
            while (col.nextBatch()) {
                int[] ids = col.getDictionaryIds();
                int n = col.getRecordCount();
                if (ids != null) {
                    BinaryDictionary dict = col.getBinaryDictionary();
                    if (dict != lastDict) {
                        lastDict = dict;
                        entryLen = new int[dict.size()];
                        for (int e = 0; e < entryLen.length; e++) {
                            entryLen[e] = dict.getString(e).length();
                        }
                    }
                    for (int i = 0; i < n; i++) {
                        int id = ids[i];
                        if (id >= 0) {
                            acc += entryLen[id];
                        }
                    }
                }
                else {
                    BinaryValues bv = col.getBinaryValues();
                    for (int i = 0; i < n; i++) {
                        acc += bv.length(i);
                    }
                }
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void dictZeroCopyBinaryValues(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReader col = file.columnReader("region")) {
            long acc = 0L;
            while (col.nextBatch()) {
                BinaryValues bv = col.getBinaryValues();
                int n = col.getRecordCount();
                for (int i = 0; i < n; i++) {
                    acc += bv.length(i);
                }
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void dictMaterializeStrings(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReader col = file.columnReader("region")) {
            long acc = 0L;
            while (col.nextBatch()) {
                String[] strs = col.getStrings();
                for (String s : strs) {
                    if (s != null) {
                        acc += s.length();
                    }
                }
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void bloomFilterReadHit(QueryFeatureState state, Blackhole bh) throws IOException {
        FilterPredicate filter = FilterPredicate.eq("lookup_key", state.bloomHitKey);
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                     .filter(filter)
                     .build()) {
            long matches = 0L;
            double sum = 0.0;
            ColumnReader amt = cols.getColumnReader("amount");
            while (cols.nextBatch()) {
                double[] vals = amt.getDoubles();
                int n = amt.getRecordCount();
                for (int i = 0; i < n; i++) {
                    sum += vals[i];
                }
                matches += n;
            }
            if (matches != 1L) {
                throw new IllegalStateException("Expected 1 Bloom hit, got " + matches);
            }
            bh.consume(sum);
        }
    }

    @Benchmark
    public void bloomFilterReadMiss(QueryFeatureState state, Blackhole bh) throws IOException {
        FilterPredicate filter = FilterPredicate.eq("lookup_key", FeatureDatasets.BLOOM_MISS_KEY);
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                     .filter(filter)
                     .build()) {
            long matches = 0L;
            while (cols.nextBatch()) {
                matches += cols.getRecordCount();
            }
            bh.consume(matches);
        }
    }

    @Benchmark
    public void bloomFilterReadMissMetadataFilteringDisabled(QueryFeatureState state, Blackhole bh) throws IOException {
        FilterPredicate filter = FilterPredicate.eq("lookup_key", FeatureDatasets.BLOOM_MISS_KEY);
        try (ParquetFileReader file = ParquetFileReader.open(
                InputFile.of(state.bloomFile), state.context, state.noMetadataFilterConfig);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                     .filter(filter)
                     .build()) {
            long matches = 0L;
            while (cols.nextBatch()) {
                matches += cols.getRecordCount();
            }
            bh.consume(matches);
        }
    }

    @Benchmark
    public void filterOnlyNonProjectedColumn(QueryFeatureState state, Blackhole bh) throws IOException {
        FilterPredicate filter = FilterPredicate.eq("region", "eu-central-1");
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("amount"))
                     .filter(filter)
                     .build()) {
            double sum = 0.0;
            ColumnReader amt = cols.getColumnReader("amount");
            while (cols.nextBatch()) {
                double[] vals = amt.getDoubles();
                int n = amt.getRecordCount();
                for (int i = 0; i < n; i++) {
                    sum += vals[i];
                }
            }
            bh.consume(sum);
        }
    }

    @Benchmark
    public void compoundInOrNotPredicate(QueryFeatureState state, Blackhole bh) throws IOException {
        FilterPredicate filter = FilterPredicate.or(
                FilterPredicate.in("region", "us-east-1", "eu-central-1"),
                FilterPredicate.not(FilterPredicate.gtEq("amount", 100.0)));
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                     .filter(filter)
                     .build()) {
            long rows = 0L;
            while (cols.nextBatch()) {
                rows += cols.getRecordCount();
            }
            bh.consume(rows);
        }
    }

    @Benchmark
    public void nestedStructFieldPredicate(QueryFeatureState state, Blackhole bh) throws IOException {
        FilterPredicate filter = FilterPredicate.eq("meta.source", "svc-03");
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                     .filter(filter)
                     .build()) {
            long rows = 0L;
            while (cols.nextBatch()) {
                rows += cols.getRecordCount();
            }
            bh.consume(rows);
        }
    }

    @Benchmark
    public void extendedTypesRowReader(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.extendedFile), state.context);
             RowReader rows = file.rowReader()) {
            long acc = 0L;
            while (rows.hasNext()) {
                rows.next();
                acc += rows.getLong(0);
                acc += Float.floatToRawIntBits(rows.getFloat(1)); // FLOAT16 widened to float
                acc += rows.getDecimal(2).scale();
                acc += rows.getTime(3).toNanoOfDay();
                PqInterval iv = rows.getInterval(4);
                acc += iv.months() + iv.days() + iv.milliseconds();
                acc += rows.getInt(5) + rows.getInt(6) + rows.getInt(7);
                acc += rows.getLong(8);
                acc += rows.getString(9).length();
                acc += rows.getString(10).length();
                acc += rows.getBinary(11).length;
                acc += rows.getBinary(12).length;
                acc += rows.getBinary(13).length;
                if (!rows.isNull(14)) {
                    PqFile f = rows.getFile(14);
                    acc += f.uri() != null ? f.uri().length() : f.inline().length;
                }
                PqFloatList vec = rows.getList(15).floats();
                for (int k = 0; k < vec.size(); k++) {
                    acc += Float.floatToRawIntBits(vec.get(k));
                }
                if (!rows.isNull(16)) {
                    PqList items = rows.getList(16);
                    for (PqStruct item : items.structs()) {
                        acc += item.getString(0).length();
                        acc += item.getList(1).doubles().size();
                    }
                }
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void extendedTypesColumnReaders(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.extendedFile), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeAllColumnsZeroCopy(cols, bh);
        }
    }

    @Benchmark
    public void wideFooterOpenUncached(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.wide500File), state.context)) {
            bh.consume(file.getFileMetaData().numRows());
            bh.consume(file.getFileSchema().getColumnCount());
        }
    }

    @Benchmark
    public void wideFooterOpenMetadataSourceCached(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.wide500File), state.cachedMetaContext)) {
            bh.consume(file.getFileMetaData().numRows());
            bh.consume(file.getFileSchema().getColumnCount());
        }
    }

    @Benchmark
    public void multiFileSchemaEvolutionColumnar(QueryFeatureState state, Blackhole bh) throws IOException {
        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader reader = hardwood.openAll(InputFile.ofPaths(state.evolvedShards));
             ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
            consumeAllColumnsZeroCopy(cols, bh);
        }
    }

    @Benchmark
    public void apacheDatagenReadNativeRowReader(QueryFeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.apacheDatagenFile), state.context);
             RowReader rows = file.rowReader()) {
            long acc = 0L;
            while (rows.hasNext()) {
                rows.next();
                acc += rows.getBinary(0).length;
                acc += rows.getInt(1);
                acc += rows.getLong(2);
                if (rows.getBoolean(3)) {
                    acc++;
                }
                acc += Float.floatToRawIntBits(rows.getFloat(4));
                acc += Double.doubleToRawLongBits(rows.getDouble(5));
                acc += rows.getBinary(6).length;
                acc += rows.getBinary(7).length;
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void apacheDatagenReadParquetJavaCompat(QueryFeatureState state, Blackhole bh) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = new org.apache.hadoop.fs.Path(state.apacheDatagenFile.toString());
        try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), hadoopPath).build()) {
            long acc = 0L;
            Group g;
            while ((g = reader.read()) != null) {
                acc += g.getBinary(0, 0).length();
                acc += g.getInteger(1, 0);
                acc += g.getLong(2, 0);
                if (g.getBoolean(3, 0)) {
                    acc++;
                }
                acc += Float.floatToRawIntBits(g.getFloat(4, 0));
                acc += Double.doubleToRawLongBits(g.getDouble(5, 0));
                acc += g.getBinary(6, 0).length();
                acc += g.getBinary(7, 0).length();
            }
            bh.consume(acc);
        }
    }

    // ==================== 4. Fixed-Size-List Fast Path & Batch Size Tuning ====================

    @State(Scope.Benchmark)
    public static class FixedVectorState {

        @Param({""})
        public String dataDir;

        @Param({"true", "false"})
        public String fixedListFastPath;

        Path vectorFile;
        HardwoodContext context;
        String previousProp;

        @Setup(Level.Trial)
        public void setup() {
            vectorFile = FeatureDatasets.featureFile(resolveDataDir(dataDir), "finite_vector_zstd.parquet");
            requireExists(vectorFile);
            previousProp = System.getProperty("hardwood.internal.fixedListFastPath");
            System.setProperty("hardwood.internal.fixedListFastPath", fixedListFastPath);
            context = HardwoodContext.create();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
            if (previousProp == null) {
                System.clearProperty("hardwood.internal.fixedListFastPath");
            }
            else {
                System.setProperty("hardwood.internal.fixedListFastPath", previousProp);
            }
        }
    }

    @Benchmark
    public void finiteVectorColumnarRead(FixedVectorState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.vectorFile), state.context);
             ColumnReader col = file.columnReader("embedding.list.element")) {
            long acc = 0L;
            while (col.nextBatch()) {
                float[] vals = col.getFloats();
                int n = col.getValueCount();
                for (int i = 0; i < n; i++) {
                    acc += Float.floatToRawIntBits(vals[i]);
                }
                int[] offsets = col.getLayerOffsets(0);
                acc += offsets[col.getRecordCount()];
            }
            bh.consume(acc);
        }
    }

    @State(Scope.Benchmark)
    public static class BatchSizeState {

        @Param({""})
        public String dataDir;

        @Param({"1024", "8192", "32768"})
        public int batchSize;

        Path bloomFile;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() {
            bloomFile = FeatureDatasets.featureFile(resolveDataDir(dataDir), "bloom_sorted_zstd.parquet");
            requireExists(bloomFile);
            context = HardwoodContext.create();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void columnReadersBatchSizeTuning(BatchSizeState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.bloomFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "region", "amount"))
                     .batchSize(state.batchSize)
                     .build()) {
            consumeAllColumnsZeroCopy(cols, bh);
        }
    }

    // ==================== 5. High-Card Strings, Narrow FLBA3 & SortingColumns Write ====================

    @State(Scope.Benchmark)
    public static class HighCardAndSortingWriteState {

        @Param({"false", "true"})
        public boolean sortingColumns;

        @Param({"AUTO", "PLAIN"})
        public String encoding;

        FileSchema schema;
        WriterConfig config;
        HardwoodContext context;

        byte[][] binCol;
        int[] i32Col;
        long[] i64Col;
        boolean[] boolCol;
        float[] f32Col;
        double[] f64Col;
        byte[][] flba3Col;
        byte[][] flba12Col;

        @Setup(Level.Trial)
        public void setup() {
            schema = FeatureDatasets.apacheDatagenSchema();
            context = HardwoodContext.create();
            WriterConfig.Builder b = WriterConfig.builder()
                    .compression(Compression.lz4Raw())
                    .encoding("PLAIN".equals(encoding) ? ColumnEncoding.PLAIN : ColumnEncoding.AUTO);
            if (sortingColumns) {
                b.sortingColumns(SortingColumn.ascending("int64_field", SortingColumn.NullOrder.NULLS_LAST));
            }
            config = b.build();

            binCol = new byte[WRITE_ROWS][];
            i32Col = new int[WRITE_ROWS];
            i64Col = new long[WRITE_ROWS];
            boolCol = new boolean[WRITE_ROWS];
            f32Col = new float[WRITE_ROWS];
            f64Col = new double[WRITE_ROWS];
            flba3Col = new byte[WRITE_ROWS][];
            flba12Col = new byte[WRITE_ROWS][];

            byte[][] flba3Pool = new byte[1024][];
            for (int i = 0; i < flba3Pool.length; i++) {
                flba3Pool[i] = new byte[] {
                        (byte) ('a' + (i % 26)),
                        (byte) ('a' + ((i / 26) % 26)),
                        (byte) ('a' + ((i / 676) % 26))
                };
            }
            byte[] flba12Const = new byte[12];
            SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 505L);
            for (int i = 0; i < WRITE_ROWS; i++) {
                binCol[i] = ("binary_" + i).getBytes(StandardCharsets.UTF_8);
                i32Col[i] = i;
                i64Col[i] = i;
                boolCol[i] = (i & 1) == 0;
                f32Col[i] = 1.0f + (i & 0xFF) * 0.25f;
                f64Col[i] = 2.0d + (i & 0xFFF) * 0.125d;
                flba3Col[i] = flba3Pool[rng.nextInt(flba3Pool.length)];
                flba12Col[i] = flba12Const;
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void writeApacheDatagenHighCardAndSorting(HighCardAndSortingWriteState state, Blackhole bh) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, state.schema, state.config, state.context)) {
            ColumnWriter cols = writer.columnWriter();
            cols.writeBatch(b -> b
                    .bytes("binary_field", state.binCol)
                    .ints("int32_field", state.i32Col)
                    .longs("int64_field", state.i64Col)
                    .booleans("boolean_field", state.boolCol)
                    .floats("float_field", state.f32Col)
                    .doubles("double_field", state.f64Col)
                    .fixed("flba_field", state.flba3Col)
                    .fixed("flba12_field", state.flba12Col));
        }
        bh.consume(out.buffer().remaining());
    }

    // ==================== 6. Apache parquet-testing Real Corpus Sweeps ====================

    @State(Scope.Benchmark)
    public static class ApacheCorpusState {

        @Param({""})
        public String parquetTestingDir;

        List<Path> encodingFiles;
        List<Path> legacyFiles;
        List<Path> logicalFiles;
        List<Path> shreddedVariantFiles;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            Path root = ApacheParquetCorpus.resolveRoot(parquetTestingDir);
            if (!ApacheParquetCorpus.isAvailable(root)) {
                throw new IllegalStateException("Apache parquet-testing corpus not found at " + root);
            }
            encodingFiles = ApacheParquetCorpus.encodingFiles(root);
            legacyFiles = ApacheParquetCorpus.legacyAndInteropFiles(root);
            logicalFiles = ApacheParquetCorpus.logicalAndComplexFiles(root);
            shreddedVariantFiles = ApacheParquetCorpus.shreddedVariantFiles(root);
            context = HardwoodContext.create();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void apacheCorpusEncodingAndPageSweep(ApacheCorpusState state, Blackhole bh) throws IOException {
        bh.consume(sweepFilesColumnar(state.encodingFiles, state.context));
    }

    @Benchmark
    public void apacheCorpusLegacyAndInteropSweep(ApacheCorpusState state, Blackhole bh) throws IOException {
        bh.consume(sweepFilesColumnar(state.legacyFiles, state.context));
    }

    @Benchmark
    public void apacheCorpusLogicalAndGeospatialSweep(ApacheCorpusState state, Blackhole bh) throws IOException {
        bh.consume(sweepFilesColumnar(state.logicalFiles, state.context));
    }

    @Benchmark
    public void apacheCorpusShreddedVariantSweep(ApacheCorpusState state, Blackhole bh) throws IOException {
        long acc = 0L;
        for (Path p : state.shreddedVariantFiles) {
            try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(p), state.context);
                 RowReader rows = file.rowReader()) {
                while (rows.hasNext()) {
                    rows.next();
                    PqVariant v = rows.getVariant("var");
                    if (v != null) {
                        acc += v.metadata().length + v.value().length + v.type().ordinal();
                    }
                }
            }
        }
        bh.consume(acc);
    }

    // ==================== Shared Helpers ====================

    private static long sweepFilesColumnar(List<Path> files, HardwoodContext context) throws IOException {
        long totalValues = 0L;
        for (Path p : files) {
            try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(p), context);
                 ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
                int colCount = cols.getColumnCount();
                ColumnReader[] readers = new ColumnReader[colCount];
                PhysicalType[] types = new PhysicalType[colCount];
                for (int c = 0; c < colCount; c++) {
                    readers[c] = cols.getColumnReader(c);
                    types[c] = readers[c].getColumnSchema().type();
                }
                while (cols.nextBatch()) {
                    for (int c = 0; c < colCount; c++) {
                        ColumnReader r = readers[c];
                        int vc = r.getValueCount();
                        totalValues += vc;
                        switch (types[c]) {
                            case INT32 -> {
                                int[] a = r.getInts();
                                if (vc > 0) {
                                    totalValues += a[0] & 1;
                                }
                            }
                            case INT64 -> {
                                long[] a = r.getLongs();
                                if (vc > 0) {
                                    totalValues += a[0] & 1L;
                                }
                            }
                            case FLOAT -> {
                                float[] a = r.getFloats();
                                if (vc > 0) {
                                    totalValues += Float.floatToRawIntBits(a[0]) & 1;
                                }
                            }
                            case DOUBLE -> {
                                double[] a = r.getDoubles();
                                if (vc > 0) {
                                    totalValues += Double.doubleToRawLongBits(a[0]) & 1L;
                                }
                            }
                            case BOOLEAN -> {
                                boolean[] a = r.getBooleans();
                                if (vc > 0 && a[0]) {
                                    totalValues++;
                                }
                            }
                            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> {
                                BinaryValues bv = r.getBinaryValues();
                                if (vc > 0) {
                                    totalValues += bv.length(0);
                                }
                            }
                        }
                    }
                }
            }
        }
        return totalValues;
    }

    private static void consumeAllColumnsZeroCopy(ColumnReaders cols, Blackhole bh) throws IOException {
        int colCount = cols.getColumnCount();
        ColumnReader[] readers = new ColumnReader[colCount];
        PhysicalType[] types = new PhysicalType[colCount];
        for (int c = 0; c < colCount; c++) {
            readers[c] = cols.getColumnReader(c);
            ColumnSchema schema = readers[c].getColumnSchema();
            types[c] = schema.type();
        }
        long acc = 0L;
        while (cols.nextBatch()) {
            for (int c = 0; c < colCount; c++) {
                ColumnReader r = readers[c];
                int n = r.getValueCount();
                Validity v = r.getLeafValidity();
                boolean hasNulls = v.hasNulls();
                switch (types[c]) {
                    case INT64 -> {
                        long[] a = r.getLongs();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += a[i];
                            }
                        }
                    }
                    case INT32 -> {
                        int[] a = r.getInts();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += a[i];
                            }
                        }
                    }
                    case DOUBLE -> {
                        double[] a = r.getDoubles();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += Double.doubleToRawLongBits(a[i]);
                            }
                        }
                    }
                    case FLOAT -> {
                        float[] a = r.getFloats();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += Float.floatToRawIntBits(a[i]);
                            }
                        }
                    }
                    case BOOLEAN -> {
                        boolean[] a = r.getBooleans();
                        for (int i = 0; i < n; i++) {
                            if ((!hasNulls || !v.isNull(i)) && a[i]) {
                                acc++;
                            }
                        }
                    }
                    case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> {
                        BinaryValues bv = r.getBinaryValues();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += bv.length(i);
                            }
                        }
                    }
                }
            }
        }
        bh.consume(acc);
    }
}
