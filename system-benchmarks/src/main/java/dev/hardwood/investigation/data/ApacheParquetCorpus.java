/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.data;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/// Discovers and curates valid Apache {@code parquet-testing} reference Parquet files already
/// unpacked in {@code parquet-testing-runner/target/parquet-testing} (or a caller-supplied path).
///
/// Intentionally excludes malformed / corrupt-checksum files, encrypted files, invalid variant
/// cases ({@code *-INVALID.parquet}), and the 2 GiB zip-bomb fixture
/// ({@code large_string_map.brotli.parquet}).
public final class ApacheParquetCorpus {

    public static final String DIR_PROPERTY = "parquet.testing.dir";

    private static final List<String> ENCODING_AND_PAGE_FILES = List.of(
            "data/alp_extended.zstd.parquet",
            "data/byte_stream_split.zstd.parquet",
            "data/byte_stream_split_extended.gzip.parquet",
            "data/delta_binary_packed.parquet",
            "data/delta_byte_array.parquet",
            "data/delta_length_byte_array.parquet",
            "data/delta_encoding_required_column.parquet",
            "data/delta_encoding_optional_column.parquet",
            "data/rle_boolean_encoding.parquet",
            "data/alltypes_tiny_pages.parquet",
            "data/alltypes_tiny_pages_plain.parquet",
            "data/overflow_i16_page_cnt.parquet"
    );

    private static final List<String> LEGACY_AND_INTEROP_FILES = List.of(
            "data/alltypes_dictionary.parquet",
            "data/alltypes_plain.parquet",
            "data/alltypes_plain.snappy.parquet",
            "data/int96_from_spark.parquet",
            "data/int96_timestamp_order.parquet",
            "data/hadoop_lz4_compressed_larger.parquet",
            "data/lz4_raw_compressed_larger.parquet",
            "data/concatenated_gzip_members.parquet",
            "data/datapage_v1-uncompressed-checksum.parquet",
            "data/datapage_v1-snappy-compressed-checksum.parquet",
            "data/datapage_v2.snappy.parquet",
            "data/rle-dict-snappy-checksum.parquet",
            "data/plain-dict-uncompressed-checksum.parquet",
            "data/sort_columns.parquet",
            "data/data_index_bloom_encoding_stats.parquet",
            "data/data_index_bloom_encoding_with_length.parquet"
    );

    private static final List<String> LOGICAL_AND_COMPLEX_FILES = List.of(
            "data/float16_nonzeros_and_nans.parquet",
            "data/float16_zeros_and_nans.parquet",
            "data/floating_orders_nan_count.parquet",
            "data/flba12_timestamp.parquet",
            "data/json.parquet",
            "data/bson.parquet",
            "data/file_reference.parquet",
            "data/file_reference_shapes.parquet",
            "data/list_columns.parquet",
            "data/nested_lists.snappy.parquet",
            "data/nested_maps.snappy.parquet",
            "data/nested_structs.rust.parquet",
            "data/old_list_structure.parquet",
            "data/repeated_primitive_no_list.parquet",
            "data/geospatial/geospatial.parquet",
            "data/geospatial/geography-points.parquet",
            "data/geospatial/geography-lines.parquet",
            "data/geospatial/geography-polygons.parquet"
    );

    private ApacheParquetCorpus() {
    }

    public static Path resolveRoot(String overrideDir) {
        if (overrideDir != null && !overrideDir.isBlank()) {
            return Path.of(overrideDir);
        }
        String prop = System.getProperty(DIR_PROPERTY);
        if (prop != null && !prop.isBlank()) {
            return Path.of(prop);
        }
        List<Path> candidates = List.of(
                Path.of("parquet-testing-runner", "target", "parquet-testing"),
                Path.of("..", "parquet-testing-runner", "target", "parquet-testing")
        );
        for (Path candidate : candidates) {
            if (Files.isDirectory(candidate.resolve("data"))) {
                return candidate.toAbsolutePath().normalize();
            }
        }
        return candidates.get(0).toAbsolutePath().normalize();
    }

    public static boolean isAvailable(Path root) {
        return root != null && Files.isDirectory(root.resolve("data"));
    }

    public static List<Path> encodingFiles(Path root) {
        return resolveExisting(root, ENCODING_AND_PAGE_FILES);
    }

    public static List<Path> legacyAndInteropFiles(Path root) {
        return resolveExisting(root, LEGACY_AND_INTEROP_FILES);
    }

    public static List<Path> logicalAndComplexFiles(Path root) {
        return resolveExisting(root, LOGICAL_AND_COMPLEX_FILES);
    }

    /// Official Apache parquet-testing shredded_variant error cases expected to fail with ParquetReadException.
    private static final java.util.Set<String> SHREDDED_VARIANT_ERROR_CASES = java.util.Set.of(
            "case-040.parquet",
            "case-042.parquet",
            "case-087.parquet",
            "case-127.parquet",
            "case-128.parquet",
            "case-137.parquet"
    );

    public static List<Path> shreddedVariantFiles(Path root) throws IOException {
        Path dir = root.resolve("shredded_variant");
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        try (Stream<Path> stream = Files.list(dir)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(p -> {
                        String name = p.getFileName().toString();
                        return name.endsWith(".parquet")
                                && !name.contains("INVALID")
                                && !SHREDDED_VARIANT_ERROR_CASES.contains(name);
                    })
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
        }
    }

    public static List<Path> allCuratedDataFiles(Path root) {
        List<Path> all = new ArrayList<>();
        all.addAll(encodingFiles(root));
        all.addAll(legacyAndInteropFiles(root));
        all.addAll(logicalAndComplexFiles(root));
        return List.copyOf(all);
    }

    private static List<Path> resolveExisting(Path root, List<String> relativePaths) {
        List<Path> out = new ArrayList<>(relativePaths.size());
        for (String rel : relativePaths) {
            Path p = root.resolve(rel);
            if (Files.isRegularFile(p)) {
                out.add(p);
            }
        }
        return List.copyOf(out);
    }
}
