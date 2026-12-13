/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.Hardwood;
import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.investigation.bench.ConcurrencyScaleRunner;
import dev.hardwood.investigation.data.ApacheParquetCorpus;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.investigation.data.FeatureDatasets;
import dev.hardwood.investigation.io.ChannelInputFile;
import dev.hardwood.reader.BinaryDictionary;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;

class ExtendedFeatureAndConcurrencyTest {

    @Test
    void featureDatasetsCompactGenerateAndVerifyAllFeatures(@TempDir Path tempDir) throws Exception {
        try (HardwoodContext ctx = HardwoodContext.create()) {
            FeatureDatasets.generateAll(tempDir, true, true, ctx);

            // Verify all 20 files exist and are non-empty
            for (String rel : FeatureDatasets.ALL_RELATIVE_FILES) {
                Path p = FeatureDatasets.featureFile(tempDir, rel);
                assertThat(p).isRegularFile();
                assertThat(Files.size(p)).isGreaterThan(0L);
            }

            // Verify Brotli & ALP & ByteStreamSplit & Delta files read cleanly
            for (String rel : List.of(
                    "enc_auto_zstd.parquet",
                    "enc_byte_stream_split_zstd.parquet",
                    "enc_delta_length_ba_zstd.parquet",
                    "enc_delta_ba_zstd.parquet",
                    "enc_alp_uncompressed.parquet",
                    "enc_alp_zstd.parquet",
                    "codec_brotli_l4.parquet",
                    "codec_lz4_hc_l9.parquet")) {
                try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(FeatureDatasets.featureFile(tempDir, rel)), ctx);
                     ColumnReaders cols = r.columnReaders(ColumnProjection.all())) {
                    long rows = 0;
                    while (cols.nextBatch()) {
                        rows += cols.getRecordCount();
                    }
                    assertThat(rows).as(rel).isEqualTo(20_000L);
                }
            }

            // Verify Bloom filter hit & miss + dictionary IDs + nested struct predicate
            Path bloomFile = FeatureDatasets.featureFile(tempDir, "bloom_sorted_zstd.parquet");
            String hitKey = FeatureDatasets.bloomKeyForRow(10_000);
            try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(bloomFile), ctx)) {
                assertThat(r.getFileMetaData().rowGroups()).hasSize(10);
                try (ColumnReaders cols = r.buildColumnReaders(ColumnProjection.columns("id", "amount"))
                        .filter(FilterPredicate.eq("lookup_key", hitKey))
                        .build()) {
                    long matches = 0;
                    while (cols.nextBatch()) {
                        matches += cols.getRecordCount();
                    }
                    assertThat(matches).isEqualTo(1L);
                }
                try (ColumnReaders cols = r.buildColumnReaders(ColumnProjection.columns("id"))
                        .filter(FilterPredicate.eq("lookup_key", FeatureDatasets.BLOOM_MISS_KEY))
                        .build()) {
                    assertThat(cols.nextBatch()).isFalse();
                }
                try (ColumnReader reg = r.columnReader("region")) {
                    assertThat(reg.nextBatch()).isTrue();
                    int[] dictIds = reg.getDictionaryIds();
                    BinaryDictionary dict = reg.getBinaryDictionary();
                    assertThat(dictIds).isNotNull();
                    assertThat(dict).isNotNull();
                    assertThat(dict.size()).isEqualTo(8);
                }
                try (ColumnReaders cols = r.buildColumnReaders(ColumnProjection.columns("id"))
                        .filter(FilterPredicate.eq("meta.source", "svc-03"))
                        .build()) {
                    long matches = 0;
                    while (cols.nextBatch()) {
                        matches += cols.getRecordCount();
                    }
                    assertThat(matches).isGreaterThan(0L);
                }
            }

            // Verify Extended Logical & Complex Types via RowReader
            Path extFile = FeatureDatasets.featureFile(tempDir, "extended_types_zstd.parquet");
            try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(extFile), ctx);
                 RowReader rows = r.rowReader()) {
                long count = 0;
                long nonNullFiles = 0;
                while (rows.hasNext()) {
                    rows.next();
                    assertThat(rows.getList("embedding").floats().size()).isEqualTo(FeatureDatasets.VECTOR_WIDTH);
                    if (!rows.isNull("file_ref")) {
                        PqFile f = rows.getFile("file_ref");
                        assertThat(f).isNotNull();
                        nonNullFiles++;
                    }
                    count++;
                }
                assertThat(count).isEqualTo(10_000L);
                assertThat(nonNullFiles).isGreaterThan(0L);
            }

            // Verify Multi-File Schema Evolution
            List<Path> evolved = FeatureDatasets.evolvedShardPaths(tempDir);
            try (Hardwood hw = Hardwood.create();
                 ParquetFileReader r = hw.openAll(InputFile.ofPaths(evolved));
                 ColumnReaders cols = r.columnReaders(ColumnProjection.all())) {
                long rows = 0;
                while (cols.nextBatch()) {
                    rows += cols.getRecordCount();
                }
                assertThat(rows).isEqualTo(20_000L);
            }

            // Verify parquet-java-compat reader on apache_datagen
            Path apacheFile = FeatureDatasets.featureFile(tempDir, "apache_datagen_zstd.parquet");
            org.apache.hadoop.fs.Path hp = new org.apache.hadoop.fs.Path(apacheFile.toString());
            try (org.apache.parquet.hadoop.ParquetReader<org.apache.parquet.example.data.Group> pr =
                         org.apache.parquet.hadoop.ParquetReader.builder(
                                 new org.apache.parquet.hadoop.GroupReadSupport(), hp).build()) {
                long count = 0;
                while (pr.read() != null) {
                    count++;
                }
                assertThat(count).isEqualTo(20_000L);
            }
        }
    }

    @Test
    void channelInputFileExercisesHardwoodIoVirtualThreads(@TempDir Path tempDir) throws Exception {
        try (HardwoodContext ctx = HardwoodContext.create()) {
            DatasetGenerator.generateTier(DatasetSpec.Tier.SMALL, tempDir, true, ctx);
            Path file = tempDir.resolve("small").resolve("mixed_rich_zstd.parquet");

            ChannelInputFile cif = new ChannelInputFile(file, 25L);
            long rows = 0L;
            try (ParquetFileReader r = ParquetFileReader.open(cif, ctx);
                 ColumnReaders cols = r.columnReaders(ColumnProjection.all())) {
                while (cols.nextBatch()) {
                    rows += cols.getRecordCount();
                }
            }
            assertThat(rows).isEqualTo(DatasetSpec.SMALL_ROWS);
            assertThat(cif.getReadRangeCalls()).isGreaterThan(0L);
            assertThat(cif.getBytesRead()).isGreaterThan(0L);
            assertThat(cif.getVirtualThreadReads())
                    .as("Non-in-memory ChannelInputFile must exercise hardwood-io virtual threads")
                    .isGreaterThan(0L);
            assertThat(cif.getReaderThreadNames())
                    .anyMatch(name -> name.contains("hardwood-io"));
        }
    }

    @Test
    void apacheParquetTestingCorpusReadsCleanly() throws Exception {
        Path root = ApacheParquetCorpus.resolveRoot(null);
        Assumptions.assumeTrue(ApacheParquetCorpus.isAvailable(root),
                "Skipping Apache parquet-testing corpus test (not unpacked at " + root + ")");

        List<Path> dataFiles = ApacheParquetCorpus.allCuratedDataFiles(root);
        List<Path> variantFiles = ApacheParquetCorpus.shreddedVariantFiles(root);
        assertThat(dataFiles).hasSizeGreaterThanOrEqualTo(40);
        assertThat(variantFiles).hasSizeGreaterThanOrEqualTo(100);

        try (HardwoodContext ctx = HardwoodContext.create()) {
            for (Path p : dataFiles) {
                try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(p), ctx);
                     ColumnReaders cols = r.columnReaders(ColumnProjection.all())) {
                    while (cols.nextBatch()) {
                        cols.getRecordCount();
                    }
                }
            }
            for (Path p : variantFiles) {
                try (ParquetFileReader r = ParquetFileReader.open(InputFile.of(p), ctx);
                     RowReader rows = r.rowReader()) {
                    while (rows.hasNext()) {
                        rows.next();
                        PqVariant v = rows.getVariant("var");
                        if (v != null) {
                            assertThat(v.value()).isNotNull();
                        }
                    }
                }
            }
        }
    }

    @Test
    void concurrencyScaleRunnerSmokePasses(@TempDir Path tempDir) throws Exception {
        try (HardwoodContext ctx = HardwoodContext.create()) {
            DatasetGenerator.generateTier(DatasetSpec.Tier.SMALL, tempDir, true, ctx);
        }
        Path outDir = tempDir.resolve("conc-results");
        ConcurrencyScaleRunner.main(new String[] {
                "--data-dir", tempDir.toString(),
                "--results-dir", outDir.toString(),
                "--runs", "1",
                "--heap-mib", "512",
                "--quick-smoke",
                "--skip-idle-gate"
        });
        Path summary = outDir.resolve("summary.md");
        assertThat(summary).isRegularFile();
        String content = Files.readString(summary);
        assertThat(content).contains("smoke-channel-io");
        assertThat(content).contains("smoke-concurrent-writers");
        assertThat(content).contains("smoke-mixed-tail");
        assertThat(content).doesNotContain("FAILED");
    }
}
