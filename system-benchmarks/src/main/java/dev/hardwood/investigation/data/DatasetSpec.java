/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.data;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.DataPageVersion;
import dev.hardwood.writer.WriterConfig;

/// Canonical dataset specifications (tiers, schemas, codecs, encodings, and deterministic file layouts)
/// shared by {@link DatasetGenerator}, benchmark suites, and tests.
public final class DatasetSpec {

    /// Deterministic master seed ("HARDWOOD" in ASCII).
    public static final long MASTER_SEED = 0x48415244574F4F44L;

    /// Golden-ratio Weyl constant used to derive distinct deterministic shard seeds.
    public static final long SHARD_SEED_STEP = 0x9E3779B97F4A7C15L;

    public static final int DEFAULT_BATCH_SIZE = 32_768;
    public static final long ROW_GROUP_16_MIB = 16L << 20;
    public static final long ROW_GROUP_128_MIB = 128L << 20;

    public static final int LARGE_BEYOND_RAM_SHARDS = 16;
    public static final long SMALL_ROWS = 50_000L;
    public static final long SMALL_WIDE_ROWS = 5_000L;
    public static final long LARGE_IN_RAM_ROWS = 13_000_000L;
    public static final long LARGE_BEYOND_RAM_SHARD_ROWS = 9_500_000L;

    public enum Tier {
        SMALL("small"),
        MEDIUM("medium"),
        LARGE_IN_RAM("large-in-ram"),
        LARGE_BEYOND_RAM("large-beyond-ram");

        private final String cliName;

        Tier(String cliName) {
            this.cliName = cliName;
        }

        public String cliName() {
            return cliName;
        }

        public boolean requiresOver2GiB() {
            return this == LARGE_IN_RAM || this == LARGE_BEYOND_RAM;
        }

        public static Tier fromCliName(String name) {
            if (name == null) {
                throw new IllegalArgumentException("Tier name must not be null");
            }
            String normalized = name.trim().toLowerCase(Locale.ROOT);
            for (Tier tier : values()) {
                if (tier.cliName.equals(normalized)) {
                    return tier;
                }
            }
            throw new IllegalArgumentException("Unknown tier: " + name);
        }
    }

    public enum SchemaKind {
        NARROW_FLAT("narrow-flat"),
        MIXED_RICH("mixed-rich"),
        NESTED_COMPLEX("nested-complex"),
        WIDE_200("wide-200");

        private final String cliName;

        SchemaKind(String cliName) {
            this.cliName = cliName;
        }

        public String cliName() {
            return cliName;
        }
    }

    public enum EncodingPolicy {
        AUTO,
        PLAIN,
        /// Sets DELTA_BINARY_PACKED exclusively per-column on INT32 and INT64 leaf columns,
        /// leaving all other column types at AUTO.
        DELTA_INT_COLS
    }

    public record FileSpec(
            Tier tier,
            SchemaKind schemaKind,
            String relativePath,
            long rowCount,
            Compression compression,
            EncodingPolicy encodingPolicy,
            DataPageVersion pageVersion,
            long rowGroupBufferBytes,
            long shardIndex) {

        public WriterConfig toWriterConfig(FileSchema schema) {
            WriterConfig.Builder builder = WriterConfig.builder()
                    .compression(compression)
                    .dataPageVersion(pageVersion)
                    .rowGroupBufferTargetBytes(rowGroupBufferBytes);
            switch (encodingPolicy) {
                case AUTO -> builder.encoding(ColumnEncoding.AUTO);
                case PLAIN -> builder.encoding(ColumnEncoding.PLAIN);
                case DELTA_INT_COLS -> {
                    builder.encoding(ColumnEncoding.AUTO);
                    for (ColumnSchema col : schema.getColumns()) {
                        switch (col.type()) {
                            case INT32, INT64 -> builder.encoding(col.fieldPath().toString(),
                                    ColumnEncoding.DELTA_BINARY_PACKED);
                            default -> {
                            }
                        }
                    }
                }
            }
            return builder.build();
        }

        public Path resolve(Path outputDir) {
            return outputDir.resolve(tier.cliName()).resolve(relativePath);
        }

        public long seed() {
            return MASTER_SEED + shardIndex * SHARD_SEED_STEP;
        }
    }

    private DatasetSpec() {
    }

    public static List<FileSpec> filesForTier(Tier tier) {
        return switch (tier) {
            case SMALL -> smallFiles();
            case MEDIUM -> mediumFiles();
            case LARGE_IN_RAM -> largeInRamFiles();
            case LARGE_BEYOND_RAM -> largeBeyondRamFiles();
        };
    }

    public static Path filePath(Path outputDir, Tier tier, String relativePath) {
        return outputDir.resolve(tier.cliName()).resolve(relativePath);
    }

    public static List<Path> largeBeyondRamShardPaths(Path outputDir) {
        return filesForTier(Tier.LARGE_BEYOND_RAM).stream()
                .map(spec -> spec.resolve(outputDir))
                .toList();
    }

    public static List<Path> mediumShardPaths(Path outputDir) {
        return filesForTier(Tier.MEDIUM).stream()
                .filter(spec -> spec.relativePath().startsWith("sharded/"))
                .map(spec -> spec.resolve(outputDir))
                .toList();
    }

    private static List<FileSpec> smallFiles() {
        return List.of(
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_uncompressed.parquet",
                        SMALL_ROWS, Compression.uncompressed(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_snappy.parquet",
                        SMALL_ROWS, Compression.snappy(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_lz4_raw.parquet",
                        SMALL_ROWS, Compression.lz4Raw(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_gzip.parquet",
                        SMALL_ROWS, Compression.gzip(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_plain_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.PLAIN, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_delta_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.DELTA_INT_COLS, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.NARROW_FLAT, "narrow_flat_v2_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V2, ROW_GROUP_128_MIB, 0L),

                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_uncompressed.parquet",
                        SMALL_ROWS, Compression.uncompressed(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_snappy.parquet",
                        SMALL_ROWS, Compression.snappy(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_lz4_raw.parquet",
                        SMALL_ROWS, Compression.lz4Raw(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_gzip.parquet",
                        SMALL_ROWS, Compression.gzip(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_plain_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.PLAIN, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_delta_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.DELTA_INT_COLS, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.MIXED_RICH, "mixed_rich_v2_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V2, ROW_GROUP_128_MIB, 0L),

                new FileSpec(Tier.SMALL, SchemaKind.NESTED_COMPLEX, "nested_complex_zstd.parquet",
                        SMALL_ROWS, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L),
                new FileSpec(Tier.SMALL, SchemaKind.WIDE_200, "wide_200_zstd.parquet",
                        SMALL_WIDE_ROWS, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L)
        );
    }

    private static List<FileSpec> mediumFiles() {
        List<FileSpec> specs = new ArrayList<>();
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_zstd_rg16m.parquet",
                3_000_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_zstd_rg128m.parquet",
                3_000_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_uncompressed_rg16m.parquet",
                3_000_000L, Compression.uncompressed(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_snappy_rg16m.parquet",
                3_000_000L, Compression.snappy(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_lz4_raw_rg16m.parquet",
                3_000_000L, Compression.lz4Raw(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_gzip_rg16m.parquet",
                1_500_000L, Compression.gzip(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_plain_zstd_rg16m.parquet",
                3_000_000L, Compression.zstd(), EncodingPolicy.PLAIN, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_delta_zstd_rg16m.parquet",
                3_000_000L, Compression.zstd(), EncodingPolicy.DELTA_INT_COLS, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NARROW_FLAT, "narrow_flat_v2_zstd_rg16m.parquet",
                3_000_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V2, ROW_GROUP_16_MIB, 0L));

        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, "mixed_rich_zstd_rg16m.parquet",
                1_500_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, "mixed_rich_uncompressed_rg16m.parquet",
                1_500_000L, Compression.uncompressed(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, "mixed_rich_snappy_rg16m.parquet",
                1_500_000L, Compression.snappy(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, "mixed_rich_lz4_raw_rg16m.parquet",
                1_500_000L, Compression.lz4Raw(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, "mixed_rich_plain_zstd_rg16m.parquet",
                1_500_000L, Compression.zstd(), EncodingPolicy.PLAIN, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, "mixed_rich_delta_zstd_rg16m.parquet",
                1_500_000L, Compression.zstd(), EncodingPolicy.DELTA_INT_COLS, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, "mixed_rich_v2_zstd_rg16m.parquet",
                1_500_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V2, ROW_GROUP_16_MIB, 0L));

        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.NESTED_COMPLEX, "nested_complex_zstd_rg16m.parquet",
                500_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));
        specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.WIDE_200, "wide_200_zstd_rg16m.parquet",
                200_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, 0L));

        for (int shard = 0; shard < 8; shard++) {
            String rel = String.format(Locale.ROOT, "sharded/part-%05d.parquet", shard);
            specs.add(new FileSpec(Tier.MEDIUM, SchemaKind.MIXED_RICH, rel,
                    200_000L, Compression.zstd(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_16_MIB, shard));
        }
        return List.copyOf(specs);
    }

    private static List<FileSpec> largeInRamFiles() {
        return List.of(
                new FileSpec(Tier.LARGE_IN_RAM, SchemaKind.MIXED_RICH, "mixed_rich_large.parquet",
                        LARGE_IN_RAM_ROWS, Compression.lz4Raw(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, 0L)
        );
    }

    private static List<FileSpec> largeBeyondRamFiles() {
        List<FileSpec> specs = new ArrayList<>(LARGE_BEYOND_RAM_SHARDS);
        for (int shard = 0; shard < LARGE_BEYOND_RAM_SHARDS; shard++) {
            String rel = String.format(Locale.ROOT, "part-%05d.parquet", shard);
            specs.add(new FileSpec(Tier.LARGE_BEYOND_RAM, SchemaKind.MIXED_RICH, rel,
                    LARGE_BEYOND_RAM_SHARD_ROWS, Compression.lz4Raw(), EncodingPolicy.AUTO, DataPageVersion.V1, ROW_GROUP_128_MIB, shard));
        }
        return List.copyOf(specs);
    }
}
