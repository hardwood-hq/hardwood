/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.internal;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import dev.hardwood.InputFile;
import dev.hardwood.cli.TestResources;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetFileReader;

import static org.assertj.core.api.Assertions.assertThat;

/// Pins the shared footer report: labels, formatted values, and the bloom-filter
/// count that follows `bloom_filter_offset` rather than the optional length.
class FooterSummaryTest {

    @Test
    void trailerFactsUseDiveSpellings() {
        assertThat(FooterSummary.trailerFacts(37_313, 34_284, 3_021)).containsExactly(
                new FooterSummary.Fact("File size", "36.4 KiB  (37,313 B)"),
                new FooterSummary.Fact("Footer offset", "34,284"),
                new FooterSummary.Fact("Footer length", "3.0 KiB  (3,021 B)"));
    }

    @Test
    void bloomFilterWithoutALengthStillCounts() {
        ColumnMetaData withLength = chunk(100L, 64);
        ColumnMetaData withoutLength = chunk(200L, null);
        ColumnMetaData absent = chunk(null, null);
        FileMetaData metadata = new FileMetaData(2, List.of(), 3,
                List.of(new RowGroup(List.of(
                        chunkOf(withLength),
                        chunkOf(withoutLength),
                        chunkOf(absent)), 0, 3)),
                Map.of(), "test", List.of());

        FooterSummary.Report report = FooterSummary.of(metadata, 1_000, 900, 92);
        FooterSummary.Fact bloom = report.sections().stream()
                .filter(section -> section.title().equals("Bloom filters"))
                .findFirst()
                .orElseThrow()
                .facts()
                .getFirst();

        assertThat(bloom.label()).isEqualTo("Bloom filters");
        assertThat(bloom.value()).isEqualTo("64 B  (2/3 chunks  (67%))");
    }

    @Test
    void reportOfAFixtureCarriesTheSharedLayoutFacts() throws Exception {
        Path file = TestResources.path("/bloom_filter_multi_rg_dict_index_test.parquet");
        long fileSize = Files.size(file);
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            FooterSummary.Report report = FooterSummary.of(
                    reader.getFileMetaData(), fileSize, 0, 0);
            FooterSummary.Section layout = report.sections().getFirst();

            assertThat(layout.title()).isEqualTo("File layout");
            assertThat(layout.facts()).extracting(FooterSummary.Fact::label)
                    .startsWith("File size", "Footer offset", "Footer length",
                            "Format version", "Created by");
            assertThat(layout.facts().getFirst().value()).isEqualTo(Sizes.dualFormat(fileSize));
            assertThat(report.sections()).extracting(FooterSummary.Section::title)
                    .containsExactly("File layout", "Encodings", "Codecs", "Page indexes",
                            "Bloom filters", "Dictionary", "Aggregate");
        }
    }

    private static ColumnChunk chunkOf(ColumnMetaData metadata) {
        return new ColumnChunk(metadata, null, null, null, null, "");
    }

    private static ColumnMetaData chunk(Long bloomOffset, Integer bloomLength) {
        return new ColumnMetaData(PhysicalType.INT32, List.of(Encoding.PLAIN), FieldPath.of("c"),
                CompressionCodec.UNCOMPRESSED, 1, 8, 8, Map.of(), 4L, null,
                null, null, bloomOffset, bloomLength, List.of(), null);
    }
}
