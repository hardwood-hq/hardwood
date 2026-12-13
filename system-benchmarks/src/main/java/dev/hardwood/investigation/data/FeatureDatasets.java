/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.data;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;

import dev.hardwood.HardwoodContext;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.EdgeInterpolationAlgorithm;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SortingColumn;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.DataPageVersion;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

/// Deterministic generator for the extended feature-coverage datasets under
/// {@code <dataDir>/features/}:
///
/// 1. Full encoding & codec matrix ({@code AUTO}, {@code PLAIN}, {@code BYTE_STREAM_SPLIT},
///    {@code DELTA_LENGTH_BYTE_ARRAY}, {@code DELTA_BYTE_ARRAY}, {@code ALP} uncompressed & zstd,
///    {@code BROTLI}, {@code ZSTD} levels 1/9, {@code LZ4_RAW} HC level 9).
/// 2. Multi-row-group Bloom-filter & sorting-column dataset with unsorted high-cardinality keys
///    so row-group min/max cannot prune and Bloom filters must do the pruning, plus nested struct
///    fields for nested predicate pushdown.
/// 3. Extended logical & complex types ({@code FLOAT16}, narrow 5-byte {@code FIXED_LEN_BYTE_ARRAY}
///    {@code DECIMAL}, {@code TIME}, {@code INTERVAL}, {@code UINT_8/16/32/64}, {@code ENUM},
///    {@code JSON}, {@code BSON}, {@code GEOMETRY}, {@code GEOGRAPHY}, {@code FILE},
///    {@code FINITE_VECTOR}, and deeper {@code LIST<STRUCT<..., LIST<DOUBLE>>>} nesting).
/// 4. Dedicated {@code FINITE_VECTOR(16)} dataset for fixed-size-list fast-path benchmarking.
/// 5. Apache {@code parquet-java} {@code DataGenerator}-shaped benchmark dataset (high-cardinality
///    strings + narrow 3-byte {@code FIXED_LEN_BYTE_ARRAY} + 12-byte FLBA).
/// 6. Schema-evolution multi-file shards (reordered columns, missing & added optional columns).
/// 7. Wide-500 multi-row-group dataset (inspired by {@code apache/parquet-benchmark} wide footers)
///    for {@code MetadataSource} footer caching benchmarks.
public final class FeatureDatasets {

    public static final String TIER_DIR = "features";
    private static final String COMPLETE_MARKER = ".complete";
    private static final String VERSION = "1";

    public static final int DEFAULT_ENCODING_ROWS = 500_000;
    public static final int DEFAULT_BLOOM_ROWS = 1_000_000;
    public static final int DEFAULT_BLOOM_RG_ROWS = 100_000;
    public static final int DEFAULT_EXTENDED_ROWS = 200_000;
    public static final int DEFAULT_VECTOR_ROWS = 500_000;
    public static final int VECTOR_WIDTH = 16;
    public static final int DEFAULT_APACHE_ROWS = 500_000;
    public static final int DEFAULT_EVOLVED_SHARD_ROWS = 100_000;
    public static final int WIDE_500_COLS = 500;
    public static final int DEFAULT_WIDE_500_ROWS = 8_000;
    public static final int WIDE_500_RG_ROWS = 2_000;

    /// Known key present in row group 5 of {@code bloom_sorted_zstd.parquet} (row index 543_210).
    public static final int BLOOM_HIT_ROW_INDEX = 543_210;
    public static final String BLOOM_MISS_KEY = "k-ffffffff-missing";

    private static final byte[][] REGIONS = {
            "us-east-1".getBytes(StandardCharsets.UTF_8),
            "us-west-2".getBytes(StandardCharsets.UTF_8),
            "eu-central-1".getBytes(StandardCharsets.UTF_8),
            "eu-west-1".getBytes(StandardCharsets.UTF_8),
            "ap-northeast-1".getBytes(StandardCharsets.UTF_8),
            "ap-southeast-1".getBytes(StandardCharsets.UTF_8),
            "sa-east-1".getBytes(StandardCharsets.UTF_8),
            "ca-central-1".getBytes(StandardCharsets.UTF_8)
    };
    private static final byte[][] SOURCES = buildPool("svc-", 16);
    private static final String[] STATUS_ENUMS = { "NEW", "ACTIVE", "PENDING", "CLOSED", "ARCHIVED" };
    private static final byte[][] VAR_STR_POOL = buildVarStringPool(256);

    private static final FileSchema ENCODING_SCHEMA = buildEncodingSchema();
    private static final FileSchema BLOOM_SORTED_SCHEMA = buildBloomSortedSchema();
    private static final FileSchema EXTENDED_TYPES_SCHEMA = buildExtendedTypesSchema();
    private static final FileSchema FINITE_VECTOR_SCHEMA = buildFiniteVectorSchema();
    private static final FileSchema APACHE_DATAGEN_SCHEMA = buildApacheDatagenSchema();
    private static final FileSchema WIDE_500_SCHEMA = buildWide500Schema();

    public static final List<String> ALL_RELATIVE_FILES = List.of(
            "enc_auto_zstd.parquet",
            "enc_plain_zstd.parquet",
            "enc_byte_stream_split_zstd.parquet",
            "enc_delta_length_ba_zstd.parquet",
            "enc_delta_ba_zstd.parquet",
            "enc_alp_uncompressed.parquet",
            "enc_alp_zstd.parquet",
            "codec_brotli_l4.parquet",
            "codec_zstd_l1.parquet",
            "codec_zstd_l9.parquet",
            "codec_lz4_hc_l9.parquet",
            "bloom_sorted_zstd.parquet",
            "extended_types_zstd.parquet",
            "finite_vector_zstd.parquet",
            "apache_datagen_zstd.parquet",
            "wide_500_zstd.parquet",
            "evolved/part-00000.parquet",
            "evolved/part-00001.parquet",
            "evolved/part-00002.parquet",
            "evolved/part-00003.parquet"
    );

    private FeatureDatasets() {
    }

    public static void main(String[] args) throws Exception {
        Path outputDir = DatasetGenerator.defaultDataDir();
        boolean force = false;
        boolean compact = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--output-dir" -> outputDir = Path.of(requireArg(args, ++i, "--output-dir"));
                case "--force" -> force = true;
                case "--compact" -> compact = true;
                case "--help", "-h" -> {
                    System.out.println("Usage: FeatureDatasets [--output-dir <dir>] [--force] [--compact]");
                    return;
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        try (HardwoodContext context = HardwoodContext.create()) {
            generateAll(outputDir, force, compact, context);
        }
    }

    public static Path featureDir(Path dataDir) {
        return dataDir.resolve(TIER_DIR);
    }

    public static Path featureFile(Path dataDir, String relativePath) {
        return featureDir(dataDir).resolve(relativePath);
    }

    public static List<Path> evolvedShardPaths(Path dataDir) {
        Path dir = featureDir(dataDir).resolve("evolved");
        return List.of(
                dir.resolve("part-00000.parquet"),
                dir.resolve("part-00001.parquet"),
                dir.resolve("part-00002.parquet"),
                dir.resolve("part-00003.parquet"));
    }

    public static String bloomKeyForRow(int rowIndex) {
        long mixed = mix64(rowIndex + 0x123456789ABCDEFL);
        int h = (int) (mixed ^ (mixed >>> 32));
        return String.format(Locale.ROOT, "k-%08x-%06d", h, rowIndex);
    }

    // ==================== Schemas ====================

    public static FileSchema encodingSchema() {
        return ENCODING_SCHEMA;
    }

    public static FileSchema bloomSortedSchema() {
        return BLOOM_SORTED_SCHEMA;
    }

    public static FileSchema extendedTypesSchema() {
        return EXTENDED_TYPES_SCHEMA;
    }

    public static FileSchema finiteVectorSchema() {
        return FINITE_VECTOR_SCHEMA;
    }

    public static FileSchema apacheDatagenSchema() {
        return APACHE_DATAGEN_SCHEMA;
    }

    public static FileSchema wide500Schema() {
        return WIDE_500_SCHEMA;
    }

    private static FileSchema buildEncodingSchema() {
        return FileSchema.builder("encoding_bench")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("event_ts", LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.REQUIRED)
                .primitive("metric_f32", PhysicalType.FLOAT, RepetitionType.REQUIRED)
                .primitive("metric_f64", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("decimal_flba5", LogicalType.decimal(10, 2), RepetitionType.REQUIRED,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY).typeLength(5))
                .primitive("float16_val", LogicalType.float16(), RepetitionType.REQUIRED)
                .primitive("prefix_key", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("var_str", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("high_card_str", LogicalType.string(), RepetitionType.REQUIRED)
                .build();
    }

    private static FileSchema buildBloomSortedSchema() {
        return FileSchema.builder("bloom_sorted")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("region", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("lookup_key", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("amount", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .struct("meta", RepetitionType.OPTIONAL, s -> s
                        .primitive("source", LogicalType.string(), RepetitionType.REQUIRED)
                        .primitive("tier", PhysicalType.INT32, RepetitionType.OPTIONAL))
                .build();
    }

    private static FileSchema buildExtendedTypesSchema() {
        return FileSchema.builder("extended_types")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("f16", LogicalType.float16(), RepetitionType.REQUIRED)
                .primitive("narrow_dec5", LogicalType.decimal(10, 2), RepetitionType.REQUIRED,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY).typeLength(5))
                .primitive("event_time", LogicalType.time(true, TimeUnit.MICROS), RepetitionType.REQUIRED)
                .primitive("duration", LogicalType.interval(), RepetitionType.REQUIRED)
                .primitive("u8", LogicalType.intType(8, false), RepetitionType.REQUIRED)
                .primitive("u16", LogicalType.intType(16, false), RepetitionType.REQUIRED)
                .primitive("u32", LogicalType.intType(32, false), RepetitionType.REQUIRED)
                .primitive("u64", LogicalType.intType(64, false), RepetitionType.REQUIRED)
                .primitive("status_enum", LogicalType.enumType(), RepetitionType.REQUIRED)
                .primitive("json_doc", LogicalType.json(), RepetitionType.REQUIRED)
                .primitive("bson_doc", LogicalType.bson(), RepetitionType.REQUIRED)
                .primitive("geom_wkb", LogicalType.geometry("OGC:CRS84"), RepetitionType.REQUIRED)
                .primitive("geog_wkb", LogicalType.geography("OGC:CRS84", EdgeInterpolationAlgorithm.SPHERICAL),
                        RepetitionType.REQUIRED)
                .file("file_ref", RepetitionType.OPTIONAL)
                .finiteVector("embedding", RepetitionType.REQUIRED, VECTOR_WIDTH,
                        el -> el.primitive(PhysicalType.FLOAT))
                .list("deep_items", RepetitionType.OPTIONAL, el -> el
                        .struct(RepetitionType.REQUIRED, item -> item
                                .primitive("label", LogicalType.string(), RepetitionType.REQUIRED)
                                .list("scores", RepetitionType.REQUIRED,
                                        sc -> sc.primitive(PhysicalType.DOUBLE, RepetitionType.REQUIRED))))
                .build();
    }

    private static FileSchema buildFiniteVectorSchema() {
        return FileSchema.builder("finite_vector")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .finiteVector("embedding", RepetitionType.REQUIRED, VECTOR_WIDTH,
                        el -> el.primitive(PhysicalType.FLOAT))
                .build();
    }

    private static FileSchema buildApacheDatagenSchema() {
        return FileSchema.builder("apache_datagen")
                .primitive("binary_field", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .primitive("int32_field", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("int64_field", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("boolean_field", PhysicalType.BOOLEAN, RepetitionType.REQUIRED)
                .primitive("float_field", PhysicalType.FLOAT, RepetitionType.REQUIRED)
                .primitive("double_field", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("flba_field", PhysicalType.FIXED_LEN_BYTE_ARRAY, RepetitionType.REQUIRED,
                        c -> c.typeLength(3))
                .primitive("flba12_field", PhysicalType.FIXED_LEN_BYTE_ARRAY, RepetitionType.REQUIRED,
                        c -> c.typeLength(12))
                .build();
    }

    private static FileSchema buildWide500Schema() {
        FileSchema.Builder b = FileSchema.builder("wide_500");
        for (int i = 0; i < WIDE_500_COLS; i++) {
            String name = String.format(Locale.ROOT, "c_%03d", i);
            switch (i % 4) {
                case 0 -> b.primitive(name, PhysicalType.INT64, RepetitionType.REQUIRED);
                case 1 -> b.primitive(name, PhysicalType.DOUBLE, RepetitionType.REQUIRED);
                case 2 -> b.primitive(name, PhysicalType.INT32, RepetitionType.OPTIONAL);
                default -> b.primitive(name, LogicalType.string(), RepetitionType.OPTIONAL);
            }
        }
        return b.build();
    }

    // ==================== Generation Entry Point ====================

    public static void generateAll(Path dataDir, boolean force, boolean compact, HardwoodContext context)
            throws IOException {
        Path dir = featureDir(dataDir);
        Path marker = dir.resolve(COMPLETE_MARKER);
        if (!force && isComplete(dir, marker)) {
            System.out.println("Skipping feature datasets (already complete at " + dir + ")");
            return;
        }
        Files.createDirectories(dir);
        Files.createDirectories(dir.resolve("evolved"));
        Files.deleteIfExists(marker);

        int encRows = compact ? 20_000 : DEFAULT_ENCODING_ROWS;
        int bloomRows = compact ? 20_000 : DEFAULT_BLOOM_ROWS;
        int bloomRgRows = compact ? 2_000 : DEFAULT_BLOOM_RG_ROWS;
        int extRows = compact ? 10_000 : DEFAULT_EXTENDED_ROWS;
        int vecRows = compact ? 20_000 : DEFAULT_VECTOR_ROWS;
        int apacheRows = compact ? 20_000 : DEFAULT_APACHE_ROWS;
        int evolvedRows = compact ? 5_000 : DEFAULT_EVOLVED_SHARD_ROWS;
        int wideRows = compact ? 800 : DEFAULT_WIDE_500_ROWS;
        int wideRgRows = compact ? 200 : WIDE_500_RG_ROWS;

        long startAll = System.nanoTime();
        long totalBytes = 0L;
        List<String> manifest = new ArrayList<>();
        manifest.add("version=" + VERSION);
        manifest.add("compact=" + compact);
        manifest.add("generatedAt=" + Instant.now());

        // 1. Encoding & Codec Matrix
        totalBytes += writeEncodingFile(dir.resolve("enc_auto_zstd.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd()).encoding(ColumnEncoding.AUTO)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("enc_plain_zstd.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd()).encoding(ColumnEncoding.PLAIN)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("enc_byte_stream_split_zstd.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd()).encoding(ColumnEncoding.AUTO)
                        .encoding("id", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("event_ts", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("metric_f32", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("metric_f64", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("decimal_flba5", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .encoding("float16_val", ColumnEncoding.BYTE_STREAM_SPLIT)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("enc_delta_length_ba_zstd.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd()).encoding(ColumnEncoding.AUTO)
                        .encoding("prefix_key", ColumnEncoding.DELTA_LENGTH_BYTE_ARRAY)
                        .encoding("var_str", ColumnEncoding.DELTA_LENGTH_BYTE_ARRAY)
                        .encoding("high_card_str", ColumnEncoding.DELTA_LENGTH_BYTE_ARRAY)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("enc_delta_ba_zstd.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd()).encoding(ColumnEncoding.AUTO)
                        .encoding("prefix_key", ColumnEncoding.DELTA_BYTE_ARRAY)
                        .encoding("var_str", ColumnEncoding.DELTA_BYTE_ARRAY)
                        .encoding("high_card_str", ColumnEncoding.DELTA_BYTE_ARRAY)
                        .encoding("decimal_flba5", ColumnEncoding.DELTA_BYTE_ARRAY)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("enc_alp_uncompressed.parquet"), encRows,
                WriterConfig.builder().compression(Compression.uncompressed()).encoding(ColumnEncoding.AUTO)
                        .encoding("metric_f32", ColumnEncoding.ALP)
                        .encoding("metric_f64", ColumnEncoding.ALP)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("enc_alp_zstd.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd()).encoding(ColumnEncoding.AUTO)
                        .encoding("metric_f32", ColumnEncoding.ALP)
                        .encoding("metric_f64", ColumnEncoding.ALP)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("codec_brotli_l4.parquet"), encRows,
                WriterConfig.builder().compression(Compression.brotli().level(4)).encoding(ColumnEncoding.AUTO)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("codec_zstd_l1.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd().level(1)).encoding(ColumnEncoding.AUTO)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("codec_zstd_l9.parquet"), encRows,
                WriterConfig.builder().compression(Compression.zstd().level(9)).encoding(ColumnEncoding.AUTO)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        totalBytes += writeEncodingFile(dir.resolve("codec_lz4_hc_l9.parquet"), encRows,
                WriterConfig.builder().compression(Compression.lz4Raw().level(9)).encoding(ColumnEncoding.AUTO)
                        .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB).build(),
                context, manifest);

        // 2. Bloom filter + sorting columns + nested struct predicate
        totalBytes += writeBloomSortedFile(dir.resolve("bloom_sorted_zstd.parquet"),
                bloomRows, bloomRgRows, context, manifest);

        // 3. Extended logical & complex types
        totalBytes += writeExtendedTypesFile(dir.resolve("extended_types_zstd.parquet"),
                extRows, context, manifest);

        // 4. Dedicated FINITE_VECTOR(16) dataset
        totalBytes += writeFiniteVectorFile(dir.resolve("finite_vector_zstd.parquet"),
                vecRows, context, manifest);

        // 5. Apache parquet-java DataGenerator-shaped dataset
        totalBytes += writeApacheDatagenFile(dir.resolve("apache_datagen_zstd.parquet"),
                apacheRows, context, manifest);

        // 6. Wide 500-column multi-RG footer dataset
        totalBytes += writeWide500File(dir.resolve("wide_500_zstd.parquet"),
                wideRows, wideRgRows, context, manifest);

        // 7. Schema-evolution multi-file shards
        totalBytes += writeEvolvedShards(dir.resolve("evolved"), evolvedRows, context, manifest);

        manifest.add("totalBytes=" + totalBytes);
        Files.write(marker, manifest);

        double sec = (System.nanoTime() - startAll) / 1e9;
        System.out.printf(Locale.ROOT,
                "Completed feature datasets: %d files, %.2f MiB total in %.2f s%n",
                ALL_RELATIVE_FILES.size(), totalBytes / (1024.0 * 1024.0), sec);
    }

    private static boolean isComplete(Path dir, Path marker) {
        if (!Files.isRegularFile(marker)) {
            return false;
        }
        for (String rel : ALL_RELATIVE_FILES) {
            Path p = dir.resolve(rel);
            try {
                if (!Files.isRegularFile(p) || Files.size(p) == 0L) {
                    return false;
                }
            }
            catch (IOException e) {
                return false;
            }
        }
        return true;
    }

    // ==================== Individual Writers ====================

    private static long writeEncodingFile(Path target, int rowCount, WriterConfig config,
                                          HardwoodContext context, List<String> manifest) throws IOException {
        long t0 = System.nanoTime();
        int batchCap = Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, rowCount);
        SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 101L);

        long[] ids = new long[batchCap];
        long[] ts = new long[batchCap];
        float[] f32 = new float[batchCap];
        double[] f64 = new double[batchCap];
        byte[][] dec5 = new byte[batchCap][];
        byte[][] f16 = new byte[batchCap][];
        byte[][] prefixKey = new byte[batchCap][];
        byte[][] varStr = new byte[batchCap][];
        byte[][] highCard = new byte[batchCap][];

        // Pre-built narrow FLBA5 decimals (256 distinct values) and exact binary16 pool (256 values)
        byte[][] decPool = new byte[256][];
        byte[][] f16Pool = new byte[256][];
        for (int i = 0; i < 256; i++) {
            decPool[i] = encodeFixed5BigEndian((i - 64) * 125L + 25L);
            short h = Float.floatToFloat16((i - 64) * 0.25f);
            f16Pool[i] = new byte[] { (byte) h, (byte) (h >>> 8) };
        }

        long baseTs = 1_700_000_000_000_000L;
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), ENCODING_SCHEMA, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int written = 0;
            while (written < rowCount) {
                int n = Math.min(batchCap, rowCount - written);
                long[] bIds = n == batchCap ? ids : new long[n];
                long[] bTs = n == batchCap ? ts : new long[n];
                float[] bF32 = n == batchCap ? f32 : new float[n];
                double[] bF64 = n == batchCap ? f64 : new double[n];
                byte[][] bDec5 = n == batchCap ? dec5 : new byte[n][];
                byte[][] bF16 = n == batchCap ? f16 : new byte[n][];
                byte[][] bPrefix = n == batchCap ? prefixKey : new byte[n][];
                byte[][] bVar = n == batchCap ? varStr : new byte[n][];
                byte[][] bHigh = n == batchCap ? highCard : new byte[n][];

                for (int i = 0; i < n; i++) {
                    int row = written + i;
                    long r = rng.nextLong();
                    bIds[i] = row;
                    bTs[i] = baseTs + row * 1_000L + (r & 0xFFL);
                    // ALP-friendly decimal floats & doubles (2 decimal digits)
                    bF32[i] = ((row % 10_000) - 5_000) * 0.01f;
                    bF64[i] = (((r & 0xFFFFFL) - 500_000L) / 100.0);
                    bDec5[i] = decPool[(int) ((r >>> 20) & 0xFFL)];
                    bF16[i] = f16Pool[(int) ((r >>> 28) & 0xFFL)];
                    int tenant = row / 2_000;
                    bPrefix[i] = String.format(Locale.ROOT, "/api/v1/tenant-%04d/events/%07d", tenant, row)
                            .getBytes(StandardCharsets.UTF_8);
                    bVar[i] = VAR_STR_POOL[(int) ((r >>> 36) & 0xFFL)];
                    bHigh[i] = String.format(Locale.ROOT, "uid-%08x-%07d", (int) (r ^ (r >>> 32)), row)
                            .getBytes(StandardCharsets.UTF_8);
                }

                cols.writeBatch(b -> b
                        .longs("id", bIds)
                        .longs("event_ts", bTs)
                        .floats("metric_f32", bF32)
                        .doubles("metric_f64", bF64)
                        .fixed("decimal_flba5", bDec5)
                        .fixed("float16_val", bF16)
                        .bytes("prefix_key", bPrefix)
                        .bytes("var_str", bVar)
                        .bytes("high_card_str", bHigh));
                written += n;
            }
        }
        return logFile(target, rowCount, t0, manifest);
    }

    private static long writeBloomSortedFile(Path target, int rowCount, int rgRows,
                                             HardwoodContext context, List<String> manifest) throws IOException {
        long t0 = System.nanoTime();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.zstd())
                .dataPageVersion(DataPageVersion.V1)
                .rowGroupTargetRows(rgRows)
                .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_128_MIB)
                .bloomFilter("id", 0.01)
                .bloomFilter("region", 0.01)
                .bloomFilter("lookup_key", 0.01)
                .sortingColumns(SortingColumn.ascending("id", SortingColumn.NullOrder.NULLS_LAST))
                .build();

        int batchCap = Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, rowCount);
        SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 202L);
        long[] ids = new long[batchCap];
        byte[][] regions = new byte[batchCap][];
        byte[][] keys = new byte[batchCap][];
        double[] amounts = new double[batchCap];
        byte[][] sources = new byte[batchCap][];
        int[] tiers = new int[batchCap];

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), BLOOM_SORTED_SCHEMA, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int written = 0;
            while (written < rowCount) {
                int n = Math.min(batchCap, rowCount - written);
                long[] bIds = n == batchCap ? ids : new long[n];
                byte[][] bRegions = n == batchCap ? regions : new byte[n][];
                byte[][] bKeys = n == batchCap ? keys : new byte[n][];
                double[] bAmounts = n == batchCap ? amounts : new double[n];
                byte[][] bSources = n == batchCap ? sources : new byte[n][];
                int[] bTiers = n == batchCap ? tiers : new int[n];
                boolean[] metaNulls = new boolean[n];
                boolean[] tierNulls = new boolean[n];

                for (int i = 0; i < n; i++) {
                    int row = written + i;
                    long r = rng.nextLong();
                    bIds[i] = row;
                    bRegions[i] = REGIONS[(int) (r & 7L)];
                    bKeys[i] = bloomKeyForRow(row).getBytes(StandardCharsets.UTF_8);
                    bAmounts[i] = ((r >>> 8) & 0xFFFFFL) / 100.0;
                    boolean mNull = (row % 20) == 0;
                    metaNulls[i] = mNull;
                    bSources[i] = SOURCES[(int) ((r >>> 32) & 15L)];
                    tierNulls[i] = mNull || ((row % 7) == 0);
                    bTiers[i] = 1 + (int) ((r >>> 36) & 3L);
                }

                Validity metaValidity = validityFromNulls(metaNulls);
                Validity tierValidity = validityFromNulls(tierNulls);
                cols.writeBatch(b -> b
                        .longs("id", bIds)
                        .bytes("region", bRegions)
                        .bytes("lookup_key", bKeys)
                        .doubles("amount", bAmounts)
                        .struct("meta", metaValidity)
                        .bytes("meta.source", bSources)
                        .ints("meta.tier", bTiers, tierValidity));
                written += n;
            }
        }
        return logFile(target, rowCount, t0, manifest);
    }

    private static long writeExtendedTypesFile(Path target, int rowCount,
                                               HardwoodContext context, List<String> manifest) throws IOException {
        long t0 = System.nanoTime();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.zstd())
                .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB)
                .build();

        SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 303L);
        BigDecimal[] decPool = new BigDecimal[64];
        for (int i = 0; i < decPool.length; i++) {
            decPool[i] = BigDecimal.valueOf((i - 16) * 12345L, 2);
        }
        byte[] inlineSample = "inline-payload-bytes".getBytes(StandardCharsets.UTF_8);
        float[] vec = new float[VECTOR_WIDTH];

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), EXTENDED_TYPES_SCHEMA, config, context)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < rowCount; i++) {
                final int rowIdx = i;
                final long r = rng.nextLong();
                final float halfVal = ((i & 255) - 128) * 0.25f;
                final BigDecimal decVal = decPool[(int) (r & 63L)];
                final LocalTime timeVal = LocalTime.ofNanoOfDay(((i * 1_000_000L) % 86_400_000_000L) * 1_000L);
                final PqInterval intervalVal = PqInterval.of(i % 24, i % 30, (i * 17L) % 86_400_000L);
                final int u8 = (int) ((r >>> 8) & 0xFFL);
                final int u16 = (int) ((r >>> 16) & 0xFFFFL);
                final int u32 = (int) (r >>> 32);
                final long u64 = r;
                final String status = STATUS_ENUMS[i % STATUS_ENUMS.length];
                final String json = "{\"id\":" + i + ",\"ok\":" + ((i & 1) == 0) + "}";
                final byte[] bson = encodeMiniBson(i);
                final double lon = -180.0 + ((i % 3600) * 0.1);
                final double lat = -90.0 + ((i % 1800) * 0.1);
                final byte[] wkb = encodeWkbPoint(lon, lat);
                final PqFile fileRef = (i % 5 == 0) ? null
                        : ((i & 1) == 0
                                ? PqFile.external("s3://bucket/obj-" + (i % 128) + ".bin", (i % 1024) * 64L, 4096L)
                                        .withContentType("application/octet-stream")
                                : PqFile.inline(inlineSample).withContentType("text/plain"));
                for (int k = 0; k < VECTOR_WIDTH; k++) {
                    vec[k] = ((rowIdx + k) % 100) * 0.01f;
                }
                final boolean nullDeep = (i % 10 == 0);
                final int deepLen = nullDeep ? 0 : (1 + (i % 3));

                rows.writeRow(row -> {
                    row.setLong("id", rowIdx)
                            .setFloat("f16", halfVal)
                            .setDecimal("narrow_dec5", decVal)
                            .setTime("event_time", timeVal)
                            .setInterval("duration", intervalVal)
                            .setInt("u8", u8)
                            .setInt("u16", u16)
                            .setInt("u32", u32)
                            .setLong("u64", u64)
                            .setString("status_enum", status)
                            .setString("json_doc", json)
                            .setBinary("bson_doc", bson)
                            .setBinary("geom_wkb", wkb)
                            .setBinary("geog_wkb", wkb);
                    if (fileRef != null) {
                        row.setFile("file_ref", fileRef);
                    }
                    row.setList("embedding", v -> v.addFloats(vec));
                    if (!nullDeep) {
                        row.setList("deep_items", list -> {
                            for (int d = 0; d < deepLen; d++) {
                                final int di = d;
                                list.addStruct(item -> item
                                        .setString("label", "item-" + ((rowIdx + di) & 31))
                                        .setList("scores", sc -> {
                                            sc.addDouble((rowIdx + di) * 0.5);
                                            sc.addDouble((rowIdx + di) * 1.25);
                                        }));
                            }
                        });
                    }
                });
            }
        }
        return logFile(target, rowCount, t0, manifest);
    }

    private static long writeFiniteVectorFile(Path target, int rowCount,
                                              HardwoodContext context, List<String> manifest) throws IOException {
        long t0 = System.nanoTime();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.zstd())
                .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB)
                .build();
        int batchCap = Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, rowCount);
        long[] ids = new long[batchCap];
        float[] elems = new float[batchCap * VECTOR_WIDTH];

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), FINITE_VECTOR_SCHEMA, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int written = 0;
            while (written < rowCount) {
                int n = Math.min(batchCap, rowCount - written);
                long[] bIds = n == batchCap ? ids : new long[n];
                float[] bElems = n == batchCap ? elems : new float[n * VECTOR_WIDTH];
                for (int i = 0; i < n; i++) {
                    int row = written + i;
                    bIds[i] = row;
                    int base = i * VECTOR_WIDTH;
                    for (int k = 0; k < VECTOR_WIDTH; k++) {
                        bElems[base + k] = ((row * 31 + k) & 1023) * 0.001f;
                    }
                }
                cols.writeBatch(b -> b
                        .longs("id", bIds)
                        .vector("embedding")
                        .floats("embedding.list.element", bElems));
                written += n;
            }
        }
        return logFile(target, rowCount, t0, manifest);
    }

    private static long writeApacheDatagenFile(Path target, int rowCount,
                                               HardwoodContext context, List<String> manifest) throws IOException {
        long t0 = System.nanoTime();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.zstd())
                .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB)
                .build();
        int batchCap = Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, rowCount);
        SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 404L);

        // 3-byte FLBA pool matching Apache parquet-java DataGenerator's "aaa".."zzz" (subset of 1024)
        byte[][] flba3Pool = new byte[1024][];
        for (int i = 0; i < flba3Pool.length; i++) {
            flba3Pool[i] = new byte[] {
                    (byte) ('a' + (i % 26)),
                    (byte) ('a' + ((i / 26) % 26)),
                    (byte) ('a' + ((i / 676) % 26))
            };
        }
        byte[] flba12Const = new byte[12];
        Arrays.fill(flba12Const, (byte) 0x2A);

        byte[][] binCol = new byte[batchCap][];
        int[] i32Col = new int[batchCap];
        long[] i64Col = new long[batchCap];
        boolean[] boolCol = new boolean[batchCap];
        float[] f32Col = new float[batchCap];
        double[] f64Col = new double[batchCap];
        byte[][] flba3Col = new byte[batchCap][];
        byte[][] flba12Col = new byte[batchCap][];

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), APACHE_DATAGEN_SCHEMA, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int written = 0;
            while (written < rowCount) {
                int n = Math.min(batchCap, rowCount - written);
                byte[][] bBin = n == batchCap ? binCol : new byte[n][];
                int[] bI32 = n == batchCap ? i32Col : new int[n];
                long[] bI64 = n == batchCap ? i64Col : new long[n];
                boolean[] bBool = n == batchCap ? boolCol : new boolean[n];
                float[] bF32 = n == batchCap ? f32Col : new float[n];
                double[] bF64 = n == batchCap ? f64Col : new double[n];
                byte[][] bFlba3 = n == batchCap ? flba3Col : new byte[n][];
                byte[][] bFlba12 = n == batchCap ? flba12Col : new byte[n][];

                for (int i = 0; i < n; i++) {
                    int row = written + i;
                    bBin[i] = ("binary_" + row).getBytes(StandardCharsets.UTF_8);
                    bI32[i] = row;
                    bI64[i] = row;
                    bBool[i] = (row & 1) == 0;
                    bF32[i] = 1.0f + (row & 0xFF) * 0.25f;
                    bF64[i] = 2.0d + (row & 0xFFF) * 0.125d;
                    bFlba3[i] = flba3Pool[rng.nextInt(flba3Pool.length)];
                    bFlba12[i] = flba12Const;
                }
                cols.writeBatch(b -> b
                        .bytes("binary_field", bBin)
                        .ints("int32_field", bI32)
                        .longs("int64_field", bI64)
                        .booleans("boolean_field", bBool)
                        .floats("float_field", bF32)
                        .doubles("double_field", bF64)
                        .fixed("flba_field", bFlba3)
                        .fixed("flba12_field", bFlba12));
                written += n;
            }
        }
        return logFile(target, rowCount, t0, manifest);
    }

    private static long writeWide500File(Path target, int rowCount, int rgRows,
                                         HardwoodContext context, List<String> manifest) throws IOException {
        long t0 = System.nanoTime();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.zstd())
                .rowGroupTargetRows(rgRows)
                .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_128_MIB)
                .build();

        byte[][] strPool = buildPool("wv-", 32);
        int batchCap = Math.min(2_000, rowCount);
        long[] i64 = new long[batchCap];
        double[] f64 = new double[batchCap];
        int[] i32 = new int[batchCap];
        byte[][] strs = new byte[batchCap][];

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), WIDE_500_SCHEMA, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int written = 0;
            while (written < rowCount) {
                int n = Math.min(batchCap, rowCount - written);
                long[] bI64 = n == batchCap ? i64 : new long[n];
                double[] bF64 = n == batchCap ? f64 : new double[n];
                int[] bI32 = n == batchCap ? i32 : new int[n];
                byte[][] bStr = n == batchCap ? strs : new byte[n][];
                for (int i = 0; i < n; i++) {
                    int row = written + i;
                    bI64[i] = row;
                    bF64[i] = row * 0.5;
                    bI32[i] = row & 0x3FF;
                    bStr[i] = strPool[row & 31];
                }
                cols.writeBatch(b -> {
                    for (int c = 0; c < WIDE_500_COLS; c++) {
                        switch (c % 4) {
                            case 0 -> b.longs(c, bI64);
                            case 1 -> b.doubles(c, bF64);
                            case 2 -> b.ints(c, bI32, Validity.NO_NULLS);
                            default -> b.bytes(c, bStr, Validity.NO_NULLS);
                        }
                    }
                });
                written += n;
            }
        }
        return logFile(target, rowCount, t0, manifest);
    }

    private static long writeEvolvedShards(Path dir, int rowsPerShard,
                                           HardwoodContext context, List<String> manifest) throws IOException {
        long total = 0L;
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.zstd())
                .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB)
                .build();

        // Shard 0: (id, region, amount)
        FileSchema s0 = FileSchema.builder("evolved_v0")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("region", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("amount", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        total += writeEvolvedShard(dir.resolve("part-00000.parquet"), s0, config, context, 0, rowsPerShard, false, false, manifest);

        // Shard 1: reordered + optional tag
        FileSchema s1 = FileSchema.builder("evolved_v1")
                .primitive("amount", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("region", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("tag", LogicalType.string(), RepetitionType.OPTIONAL)
                .build();
        total += writeEvolvedShard(dir.resolve("part-00001.parquet"), s1, config, context, 1, rowsPerShard, true, false, manifest);

        // Shard 2: reordered + tag + optional score
        FileSchema s2 = FileSchema.builder("evolved_v2")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("tag", LogicalType.string(), RepetitionType.OPTIONAL)
                .primitive("amount", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("region", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("score", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .build();
        total += writeEvolvedShard(dir.resolve("part-00002.parquet"), s2, config, context, 2, rowsPerShard, true, true, manifest);

        // Shard 3: missing tag, reordered score + region + id + amount
        FileSchema s3 = FileSchema.builder("evolved_v3")
                .primitive("score", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("region", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("amount", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        total += writeEvolvedShard(dir.resolve("part-00003.parquet"), s3, config, context, 3, rowsPerShard, false, true, manifest);
        return total;
    }

    private static long writeEvolvedShard(Path target, FileSchema schema, WriterConfig config,
                                          HardwoodContext context, int shard, int rows,
                                          boolean hasTag, boolean hasScore, List<String> manifest) throws IOException {
        long t0 = System.nanoTime();
        byte[][] tagPool = buildPool("etag-", 32);
        int batchCap = Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, rows);
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), schema, config, context)) {
            ColumnWriter cols = writer.columnWriter();
            int written = 0;
            while (written < rows) {
                int n = Math.min(batchCap, rows - written);
                long[] ids = new long[n];
                byte[][] regs = new byte[n][];
                double[] amts = new double[n];
                byte[][] tags = hasTag ? new byte[n][] : null;
                boolean[] tagNulls = hasTag ? new boolean[n] : null;
                int[] scores = hasScore ? new int[n] : null;
                boolean[] scoreNulls = hasScore ? new boolean[n] : null;
                for (int i = 0; i < n; i++) {
                    int row = written + i;
                    ids[i] = shard * 1_000_000L + row;
                    regs[i] = REGIONS[(row + shard) & 7];
                    amts[i] = (row % 10_000) * 0.25;
                    if (hasTag) {
                        boolean nl = (row % 10 == 0);
                        tagNulls[i] = nl;
                        tags[i] = nl ? new byte[0] : tagPool[row & 31];
                    }
                    if (hasScore) {
                        boolean nl = (row % 8 == 0);
                        scoreNulls[i] = nl;
                        scores[i] = row % 1000;
                    }
                }
                Validity tv = hasTag ? validityFromNulls(tagNulls) : null;
                Validity sv = hasScore ? validityFromNulls(scoreNulls) : null;
                cols.writeBatch(b -> {
                    b.longs("id", ids)
                            .bytes("region", regs)
                            .doubles("amount", amts);
                    if (hasTag) {
                        b.bytes("tag", tags, tv);
                    }
                    if (hasScore) {
                        b.ints("score", scores, sv);
                    }
                });
                written += n;
            }
        }
        return logFile(target, rows, t0, manifest);
    }

    // ==================== Helpers ====================

    private static long logFile(Path target, int rowCount, long startNanos, List<String> manifest) throws IOException {
        long size = Files.size(target);
        long ms = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
        System.out.printf(Locale.ROOT, "[features] wrote %s (%,d rows, %.2f MiB in %,d ms)%n",
                target.getFileName(), rowCount, size / (1024.0 * 1024.0), ms);
        manifest.add("file=" + target.getFileName() + "|" + rowCount + "|" + size);
        return size;
    }

    private static Validity validityFromNulls(boolean[] nulls) {
        int n = nulls.length;
        long[] words = new long[(n + 63) >>> 6];
        boolean anyNull = false;
        for (int i = 0; i < n; i++) {
            if (nulls[i]) {
                anyNull = true;
            }
            else {
                words[i >>> 6] |= (1L << (i & 63));
            }
        }
        return anyNull ? Validity.of(words) : Validity.NO_NULLS;
    }

    private static byte[] encodeFixed5BigEndian(long unscaled) {
        return new byte[] {
                (byte) (unscaled >>> 32),
                (byte) (unscaled >>> 24),
                (byte) (unscaled >>> 16),
                (byte) (unscaled >>> 8),
                (byte) unscaled
        };
    }

    private static byte[] encodeMiniBson(int value) {
        // BSON document: {"k": int32(value)} -> total size 12 bytes
        ByteBuffer buf = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN);
        buf.putInt(12);
        buf.put((byte) 0x10); // int32 element
        buf.put((byte) 'k');
        buf.put((byte) 0x00);
        buf.putInt(value);
        buf.put((byte) 0x00);
        return buf.array();
    }

    private static byte[] encodeWkbPoint(double x, double y) {
        ByteBuffer buf = ByteBuffer.allocate(21).order(ByteOrder.LITTLE_ENDIAN);
        buf.put((byte) 0x01); // NDR little-endian
        buf.putInt(1); // Point
        buf.putDouble(x);
        buf.putDouble(y);
        return buf.array();
    }

    private static byte[][] buildPool(String prefix, int count) {
        byte[][] out = new byte[count][];
        for (int i = 0; i < count; i++) {
            out[i] = String.format(Locale.ROOT, "%s%02d", prefix, i).getBytes(StandardCharsets.UTF_8);
        }
        return out;
    }

    private static byte[][] buildVarStringPool(int count) {
        byte[][] out = new byte[count][];
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) {
            sb.setLength(0);
            int len = 12 + (i % 48);
            sb.append("payload_").append(i).append('_');
            while (sb.length() < len) {
                sb.append((char) ('a' + ((i + sb.length()) % 26)));
            }
            out[i] = sb.toString().getBytes(StandardCharsets.UTF_8);
        }
        return out;
    }

    private static long mix64(long z) {
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    private static String requireArg(String[] args, int index, String flag) {
        if (index >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[index];
    }
}
