/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.nio.file.Path;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import dev.hardwood.InputFile;
import dev.hardwood.internal.reader.fetch.TailedInputFile;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.reader.ParquetFileReader;

import static org.assertj.core.api.Assertions.assertThat;

/// A chunk's page index read through [ParquetFileReader#getRowGroupIndexes(int, int)] from an S3 object:
/// one range request per structure, or none where the structure lies in the tail the reader's open
/// took.
@Isolated("sets system properties that every read takes its limits from")
class S3PageIndexReadIT {

    private static final Path TEST_RESOURCES = Path.of("").toAbsolutePath()
            .resolve("../core/src/test/resources").normalize();
    private static final String FILE = "page_index_test.parquet";

    static TestBucket bucket = S3Proxy.get().bucketFor(S3PageIndexReadIT.class)
            .withObject(FILE, TEST_RESOURCES.resolve(FILE));

    static S3Source source;

    private final String tailBytes = System.getProperty(TailedInputFile.TAIL_BYTES_PROPERTY);

    @BeforeAll
    static void setup() {
        bucket.create();
        source = S3Source.builder()
                .endpoint(bucket.endpoint())
                .pathStyle(true)
                .credentials(S3Credentials.of(S3Proxy.ACCESS_KEY, S3Proxy.SECRET_KEY))
                .build();
    }

    @AfterAll
    static void tearDown() {
        source.close();
        bucket.delete();
    }

    @AfterEach
    void restoreTail() {
        if (tailBytes == null) {
            System.clearProperty(TailedInputFile.TAIL_BYTES_PROPERTY);
        }
        else {
            System.setProperty(TailedInputFile.TAIL_BYTES_PROPERTY, tailBytes);
        }
    }

    /// With the tail at the trailer's eight bytes, as the test JVMs set it, every structure lies
    /// outside the tail.
    @Test
    void eachStructureOutsideTheTailIsOneRequest() throws Exception {
        S3InputFile file = source.inputFile(bucket.name(), FILE);
        try (ParquetFileReader reader = ParquetFileReader.open(file);
                ParquetFileReader local = ParquetFileReader.open(InputFile.of(TEST_RESOURCES.resolve(FILE)))) {
            long opened = file.networkRequestCount();

            ColumnIndex columnIndex = reader.getRowGroupIndexes(0, 0).getColumnIndex(0);
            OffsetIndex offsetIndex = reader.getRowGroupIndexes(0, 0).getOffsetIndex(0);

            assertThat(file.networkRequestCount()).isEqualTo(opened + 2);
            assertSameIndexes(columnIndex, offsetIndex, local);
        }
    }

    /// At the default tail the whole object arrives in the request that opens it, and the page
    /// index is sliced from the tail the reader holds.
    @Test
    void aStructureInsideTheTailCostsNoRequest() throws Exception {
        System.clearProperty(TailedInputFile.TAIL_BYTES_PROPERTY);
        S3InputFile file = source.inputFile(bucket.name(), FILE);
        try (ParquetFileReader reader = ParquetFileReader.open(file);
                ParquetFileReader local = ParquetFileReader.open(InputFile.of(TEST_RESOURCES.resolve(FILE)))) {
            ColumnIndex columnIndex = reader.getRowGroupIndexes(0, 0).getColumnIndex(0);
            OffsetIndex offsetIndex = reader.getRowGroupIndexes(0, 0).getOffsetIndex(0);

            assertThat(file.networkRequestCount()).isEqualTo(1);
            assertSameIndexes(columnIndex, offsetIndex, local);
        }
    }

    private static void assertSameIndexes(ColumnIndex columnIndex, OffsetIndex offsetIndex, ParquetFileReader local)
            throws Exception {
        ColumnIndex expectedColumnIndex = local.getRowGroupIndexes(0, 0).getColumnIndex(0);
        assertThat(columnIndex.minValues()).containsExactlyElementsOf(expectedColumnIndex.minValues());
        assertThat(columnIndex.maxValues()).containsExactlyElementsOf(expectedColumnIndex.maxValues());
        assertThat(offsetIndex.pageLocations()).isEqualTo(local.getRowGroupIndexes(0, 0).getOffsetIndex(0).pageLocations());
    }
}
