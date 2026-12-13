/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;
import dev.hardwood.Validity;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.investigation.data.DatasetSpec.FileSpec;
import dev.hardwood.investigation.data.DatasetSpec.Tier;
import dev.hardwood.investigation.data.SchemaFactory;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;

class DatasetGeneratorTest {

    @Test
    void generatesDeterministicSmallTierIdempotentlyAndCleansUp(@TempDir Path tempRoot) throws Exception {
        Path dataDirA = tempRoot.resolve("run-a");
        Path dataDirB = tempRoot.resolve("run-b");

        // 1. Generate small tier into run-a
        DatasetGenerator.generateTier(Tier.SMALL, dataDirA, false);

        Path smallDirA = dataDirA.resolve(Tier.SMALL.cliName());
        Path markerA = smallDirA.resolve(".complete");
        assertThat(markerA).isRegularFile();

        List<FileSpec> smallSpecs = DatasetSpec.filesForTier(Tier.SMALL);
        assertThat(Files.readAllLines(markerA))
                .contains("tier=small", "fileCount=" + smallSpecs.size());

        // Verify every expected Parquet file exists, is non-empty, and has expected schema + row count
        Map<String, FileTime> mtimesBefore = new HashMap<>();
        for (FileSpec spec : smallSpecs) {
            Path file = spec.resolve(dataDirA);
            assertThat(file).isRegularFile();
            assertThat(Files.size(file)).isPositive();
            mtimesBefore.put(spec.relativePath(), Files.getLastModifiedTime(file));

            FileSchema expectedSchema = SchemaFactory.schemaFor(spec.schemaKind());
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
                assertThat(reader.getFileSchema().getColumnCount()).isEqualTo(expectedSchema.getColumnCount());
                assertThat(reader.getFileMetaData().numRows()).isEqualTo(spec.rowCount());
            }
        }

        // 2. Idempotent skip on second invocation without --force
        FileTime markerTimeBefore = Files.getLastModifiedTime(markerA);
        Thread.sleep(25L);
        DatasetGenerator.generateTier(Tier.SMALL, dataDirA, false);
        assertThat(Files.getLastModifiedTime(markerA)).isEqualTo(markerTimeBefore);
        for (FileSpec spec : smallSpecs) {
            assertThat(Files.getLastModifiedTime(spec.resolve(dataDirA)))
                    .isEqualTo(mtimesBefore.get(spec.relativePath()));
        }

        // 3. Generate into run-b and verify deterministic reproducibility across all four schemas
        DatasetGenerator.generateTier(Tier.SMALL, dataDirB, false);
        verifyNarrowFlatMatches(
                DatasetSpec.filePath(dataDirA, Tier.SMALL, "narrow_flat_zstd.parquet"),
                DatasetSpec.filePath(dataDirB, Tier.SMALL, "narrow_flat_zstd.parquet"),
                DatasetSpec.SMALL_ROWS);
        verifyMixedRichMatches(
                DatasetSpec.filePath(dataDirA, Tier.SMALL, "mixed_rich_zstd.parquet"),
                DatasetSpec.filePath(dataDirB, Tier.SMALL, "mixed_rich_zstd.parquet"),
                DatasetSpec.SMALL_ROWS);
        verifyNestedComplexMatches(
                DatasetSpec.filePath(dataDirA, Tier.SMALL, "nested_complex_zstd.parquet"),
                DatasetSpec.filePath(dataDirB, Tier.SMALL, "nested_complex_zstd.parquet"),
                DatasetSpec.SMALL_ROWS);
        verifyWide200Matches(
                DatasetSpec.filePath(dataDirA, Tier.SMALL, "wide_200_zstd.parquet"),
                DatasetSpec.filePath(dataDirB, Tier.SMALL, "wide_200_zstd.parquet"),
                DatasetSpec.SMALL_WIDE_ROWS);

        // Verify ColumnReaders and single-column ColumnReader agree with RowReader
        verifyColumnarReads(DatasetSpec.filePath(dataDirA, Tier.SMALL, "narrow_flat_zstd.parquet"),
                DatasetSpec.SMALL_ROWS);
        verifyColumnarReads(DatasetSpec.filePath(dataDirA, Tier.SMALL, "narrow_flat_delta_zstd.parquet"),
                DatasetSpec.SMALL_ROWS);

        // 4. Verify missing file triggers regeneration even without --force
        Path removed = DatasetSpec.filePath(dataDirA, Tier.SMALL, "narrow_flat_gzip.parquet");
        Files.delete(removed);
        DatasetGenerator.generateTier(Tier.SMALL, dataDirA, false);
        assertThat(removed).isRegularFile();
        assertThat(Files.size(removed)).isPositive();

        // 5. Verify --clean-all via CLI removes generated files cleanly
        DatasetGenerator.main(new String[] { "--output-dir", dataDirA.toString(), "--clean-all" });
        assertThat(smallDirA).doesNotExist();
    }

    private static void verifyNarrowFlatMatches(Path pathA, Path pathB, long expectedRows) throws IOException {
        try (ParquetFileReader readerA = ParquetFileReader.open(InputFile.of(pathA));
             ParquetFileReader readerB = ParquetFileReader.open(InputFile.of(pathB));
             RowReader rowsA = readerA.rowReader();
             RowReader rowsB = readerB.rowReader()) {
            long count = 0L;
            while (rowsA.hasNext()) {
                assertThat(rowsB.hasNext()).isTrue();
                rowsA.next();
                rowsB.next();

                assertThat(rowsA.getLong("id")).isEqualTo(count).isEqualTo(rowsB.getLong("id"));
                assertThat(rowsA.getTimestamp("event_ts")).isEqualTo(rowsB.getTimestamp("event_ts"));
                assertThat(rowsA.isNull("category_id")).isEqualTo(rowsB.isNull("category_id"));
                if (!rowsA.isNull("category_id")) {
                    assertThat(rowsA.getInt("category_id")).isEqualTo(rowsB.getInt("category_id"));
                }
                assertThat(rowsA.getDouble("amount")).isEqualTo(rowsB.getDouble("amount"));
                assertThat(rowsA.getString("region")).isEqualTo(rowsB.getString("region"));
                assertThat(rowsA.getString("tag")).isEqualTo(rowsB.getString("tag"));
                count++;
            }
            assertThat(rowsB.hasNext()).isFalse();
            assertThat(count).isEqualTo(expectedRows);
        }
    }

    private static void verifyMixedRichMatches(Path pathA, Path pathB, long expectedRows) throws IOException {
        try (ParquetFileReader readerA = ParquetFileReader.open(InputFile.of(pathA));
             ParquetFileReader readerB = ParquetFileReader.open(InputFile.of(pathB));
             RowReader rowsA = readerA.rowReader();
             RowReader rowsB = readerB.rowReader()) {
            long count = 0L;
            while (rowsA.hasNext()) {
                assertThat(rowsB.hasNext()).isTrue();
                rowsA.next();
                rowsB.next();

                assertThat(rowsA.getLong("row_id")).isEqualTo(count).isEqualTo(rowsB.getLong("row_id"));
                assertThat(rowsA.getBoolean("active")).isEqualTo(rowsB.getBoolean("active"));
                assertThat(rowsA.isNull("count32")).isEqualTo(rowsB.isNull("count32"));
                if (!rowsA.isNull("count32")) {
                    assertThat(rowsA.getInt("count32")).isEqualTo(rowsB.getInt("count32"));
                }
                assertThat(rowsA.getDouble("metric64")).isEqualTo(rowsB.getDouble("metric64"));
                assertThat(rowsA.isNull("score32")).isEqualTo(rowsB.isNull("score32"));
                if (!rowsA.isNull("score32")) {
                    assertThat(rowsA.getFloat("score32")).isEqualTo(rowsB.getFloat("score32"));
                }
                assertThat(rowsA.getDate("event_date")).isEqualTo(rowsB.getDate("event_date"));
                assertThat(rowsA.getTimestamp("created_ts")).isEqualTo(rowsB.getTimestamp("created_ts"));
                assertThat(rowsA.getDecimal("price_dec")).isEqualTo(rowsB.getDecimal("price_dec"));
                assertThat(rowsA.getUuid("record_uuid")).isEqualTo(rowsB.getUuid("record_uuid"));
                assertThat(rowsA.getString("dict_code")).isEqualTo(rowsB.getString("dict_code"));
                assertThat(rowsA.getString("nullable_note")).isEqualTo(rowsB.getString("nullable_note"));
                assertThat(rowsA.getBinary("payload")).containsExactly(rowsB.getBinary("payload"));
                count++;
            }
            assertThat(rowsB.hasNext()).isFalse();
            assertThat(count).isEqualTo(expectedRows);
        }
    }

    private static void verifyNestedComplexMatches(Path pathA, Path pathB, long expectedRows) throws IOException {
        try (ParquetFileReader readerA = ParquetFileReader.open(InputFile.of(pathA));
             ParquetFileReader readerB = ParquetFileReader.open(InputFile.of(pathB));
             RowReader rowsA = readerA.rowReader();
             RowReader rowsB = readerB.rowReader()) {
            long count = 0L;
            while (rowsA.hasNext()) {
                assertThat(rowsB.hasNext()).isTrue();
                rowsA.next();
                rowsB.next();

                assertThat(rowsA.getLong("id")).isEqualTo(count).isEqualTo(rowsB.getLong("id"));

                PqStruct metaA = rowsA.getStruct("meta");
                PqStruct metaB = rowsB.getStruct("meta");
                if (metaA == null) {
                    assertThat(metaB).isNull();
                }
                else {
                    assertThat(metaB).isNotNull();
                    assertThat(metaA.getString("source")).isEqualTo(metaB.getString("source"));
                    assertThat(metaA.isNull("priority")).isEqualTo(metaB.isNull("priority"));
                    if (!metaA.isNull("priority")) {
                        assertThat(metaA.getInt("priority")).isEqualTo(metaB.getInt("priority"));
                    }
                    assertThat(metaA.getDouble("latency_ms")).isEqualTo(metaB.getDouble("latency_ms"));
                }

                PqList tagsA = rowsA.getList("tags");
                PqList tagsB = rowsB.getList("tags");
                if (tagsA == null) {
                    assertThat(tagsB).isNull();
                }
                else {
                    assertThat(tagsB).isNotNull();
                    assertThat(tagsA.strings()).containsExactlyElementsOf(tagsB.strings());
                }

                PqList readingsA = rowsA.getList("readings");
                PqList readingsB = rowsB.getList("readings");
                assertThat(readingsA.doubles().toArray()).containsExactly(readingsB.doubles().toArray());

                PqMap attrsA = rowsA.getMap("attrs");
                PqMap attrsB = rowsB.getMap("attrs");
                if (attrsA == null) {
                    assertThat(attrsB).isNull();
                }
                else {
                    assertThat(attrsB).isNotNull();
                    List<PqMap.Entry> entriesA = attrsA.getEntries();
                    List<PqMap.Entry> entriesB = attrsB.getEntries();
                    assertThat(entriesA).hasSameSizeAs(entriesB);
                    for (int i = 0; i < entriesA.size(); i++) {
                        assertThat(entriesA.get(i).getStringKey()).isEqualTo(entriesB.get(i).getStringKey());
                        assertThat(entriesA.get(i).getValue()).isEqualTo(entriesB.get(i).getValue());
                    }
                }
                count++;
            }
            assertThat(rowsB.hasNext()).isFalse();
            assertThat(count).isEqualTo(expectedRows);
        }
    }

    private static void verifyWide200Matches(Path pathA, Path pathB, long expectedRows) throws IOException {
        try (ParquetFileReader readerA = ParquetFileReader.open(InputFile.of(pathA));
             ParquetFileReader readerB = ParquetFileReader.open(InputFile.of(pathB));
             RowReader rowsA = readerA.rowReader();
             RowReader rowsB = readerB.rowReader()) {
            assertThat(readerA.getFileSchema().getColumnCount()).isEqualTo(SchemaFactory.WIDE_TOTAL_COLUMNS);
            long count = 0L;
            while (rowsA.hasNext()) {
                assertThat(rowsB.hasNext()).isTrue();
                rowsA.next();
                rowsB.next();
                assertThat(rowsA.getLong(0)).isEqualTo(rowsB.getLong(0));
                assertThat(rowsA.getDouble(50)).isEqualTo(rowsB.getDouble(50));
                assertThat(rowsA.isNull(100)).isEqualTo(rowsB.isNull(100));
                if (!rowsA.isNull(100)) {
                    assertThat(rowsA.getInt(100)).isEqualTo(rowsB.getInt(100));
                }
                assertThat(rowsA.getString(199)).isEqualTo(rowsB.getString(199));
                count++;
            }
            assertThat(rowsB.hasNext()).isFalse();
            assertThat(count).isEqualTo(expectedRows);
        }
    }

    private static void verifyColumnarReads(Path path, long expectedRows) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path));
             ColumnReaders columns = reader.columnReaders(ColumnProjection.columns("id", "amount", "region", "tag"));
             ColumnReader idOnly = reader.columnReader("id")) {
            long totalColumnReadersRows = 0L;
            long expectedId = 0L;
            while (columns.nextBatch()) {
                int n = columns.getRecordCount();
                long[] ids = columns.getColumnReader("id").getLongs();
                double[] amounts = columns.getColumnReader("amount").getDoubles();
                String[] regions = columns.getColumnReader("region").getStrings();
                ColumnReader tagReader = columns.getColumnReader("tag");
                String[] tags = tagReader.getStrings();
                Validity tagValidity = tagReader.getLeafValidity();

                assertThat(ids).hasSize(n);
                assertThat(amounts).hasSize(n);
                assertThat(regions).hasSize(n);
                assertThat(tags).hasSize(n);

                for (int i = 0; i < n; i++) {
                    assertThat(ids[i]).isEqualTo(expectedId++);
                    assertThat(regions[i]).isNotNull();
                    if (tagValidity.isNull(i)) {
                        assertThat(tags[i]).isNull();
                    }
                    else {
                        assertThat(tags[i]).startsWith("tag-");
                    }
                }
                totalColumnReadersRows += n;
            }
            assertThat(totalColumnReadersRows).isEqualTo(expectedRows);

            long singleColRows = 0L;
            while (idOnly.nextBatch()) {
                int n = idOnly.getRecordCount();
                long[] ids = idOnly.getLongs();
                for (int i = 0; i < n; i++) {
                    assertThat(ids[i]).isEqualTo(singleColRows + i);
                }
                singleColRows += n;
            }
            assertThat(singleColRows).isEqualTo(expectedRows);
        }
    }
}
