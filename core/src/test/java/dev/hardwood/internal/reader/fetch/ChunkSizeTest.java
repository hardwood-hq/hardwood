/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.fetch;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.ColumnSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The first part of a column chunk without an OffsetIndex a read fetches
/// ([CoalescingPolicy#computeChunkSize]), the whole column when it is small enough, and the length
/// of a chunk this reader can address ([CoalescingPolicy#chunkLength]).
@Isolated("sets system properties that every read takes its limits from")
class ChunkSizeTest {

    private static final int ONE_MIB = 1024 * 1024;

    private static final String MAX_SPAN_PROPERTY = CoalescingPolicy.MAX_SPAN_BYTES_PROPERTY;

    @Test
    void smallColumnUnderHeadFetchesEntireChunk() {
        // 2 MB column under a tight `head(N)` — without #382 the chunk
        // size would clamp to the 1 MB floor; with #382 it returns the
        // full column length so the column is coalesce-safe.
        int columnLength = 2 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(
                columnLength, 100_000, 30, 128 * ONE_MIB);

        assertThat(chunk).isEqualTo(columnLength);
    }

    @Test
    void columnAtThresholdBoundaryFetchesEntireChunk() {
        // Exactly 4 MB sits at the threshold — included.
        int columnLength = 4 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(
                columnLength, 100_000, 30, 128 * ONE_MIB);

        assertThat(chunk).isEqualTo(columnLength);
    }

    @Test
    void columnAboveThresholdStaysTruncated() {
        // 5 MB column — the head(N)-driven floor of 1 MB still applies
        // so the per-column truncation keeps a 50+ MB column from
        // pulling its full bytes for a 30-row preview.
        int columnLength = 5 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(
                columnLength, 100_000, 30, 128 * ONE_MIB);

        assertThat(chunk).isEqualTo(ONE_MIB);
    }

    @Test
    void dynamicEstimateLandsBetweenFloorAndCeiling() {
        // Above the 4 MB short-circuit, `computeChunkSize` derives the
        // size from `bytesPerValue × maxRows × safetyFactor`. For a
        // 50 MB column of 100 rows (500 KB / row) and head(10),
        // the estimate is 10 × 500 KB × 2 = 10 MB — comfortably above
        // the 1 MB floor and below the column's length. Pins the
        // dynamic path so a regression that breaks the interpolation
        // is observable.
        int columnLength = 50 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(
                columnLength, 100, 10, 128 * ONE_MIB);

        assertThat(chunk)
                .as("dynamic estimate should land between floor and ceiling")
                .isGreaterThan(ONE_MIB)
                .isLessThan(columnLength);
    }

    @Test
    void estimateAboveTheSpanLimitIsNotCappedByIt() {
        // 100 MiB column of 100 rows (1 MiB / row) under head(20): the estimate is
        // 20 × 1 MiB × 2 = 40 MiB, above a 16 MiB span limit. The first part is fetched
        // as concurrent requests of at most S; capping it at S would leave the rest to the
        // scan, one request after another.
        int columnLength = 100 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(
                columnLength, 100, 20, 16 * ONE_MIB);

        assertThat(chunk).isEqualTo(40 * ONE_MIB);
    }

    @Test
    void estimateBeyondTheChunkIsCappedAtItsLength() {
        // 50 MiB column of 100 rows under head(50): the estimate, 50 MiB × 2, passes the chunk.
        int columnLength = 50 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(
                columnLength, 100, 50, 16 * ONE_MIB);

        assertThat(chunk).isEqualTo(columnLength);
    }

    @Test
    void estimateIsPerRowOfTheRowGroup() {
        // 40 MiB chunk of a repeated column in a row group of 1,000 rows, whatever the number of
        // values per row, under head(100): a tenth of the chunk, doubled, 8 MiB.
        int columnLength = 40 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(columnLength, 1_000, 100, 16 * ONE_MIB);

        assertThat(chunk).isEqualTo(8 * ONE_MIB);
    }

    @Test
    void noMaxRowsReturnsDefaultCeiling() {
        // Without head(N), behavior is unchanged: full chunk size up to
        // the configured ceiling.
        int columnLength = 50 * ONE_MIB;
        int chunk = CoalescingPolicy.computeChunkSize(
                columnLength, 100_000, 0, 128 * ONE_MIB);

        // computeChunkSize returns the ceiling; the build() caller
        // applies `Math.min(columnChunkLength, ceiling)`.
        assertThat(chunk).isGreaterThanOrEqualTo(columnLength);
    }

    @Test
    void spanOverrideAppliesAfterTheClassIsAlreadyInUse() {
        // Put the class into use before touching the property, so this holds
        // whatever order the methods run in.
        assertThat(chunkSizeWithoutRowLimit())
                .as("baseline before any override")
                .isEqualTo(16 * ONE_MIB);

        // A caller setting the property cannot know, or control, whether some
        // earlier read path already used this class. Reading the property once
        // at class-initialisation broke exactly that: the override was silently
        // dropped and callers kept the default.
        System.setProperty(MAX_SPAN_PROPERTY, String.valueOf(ONE_MIB));
        try {
            assertThat(chunkSizeWithoutRowLimit())
                    .as("override set after the class is already in use")
                    .isEqualTo(ONE_MIB);
        }
        finally {
            System.clearProperty(MAX_SPAN_PROPERTY);
        }

        assertThat(chunkSizeWithoutRowLimit())
                .as("clearing the override restores the default")
                .isEqualTo(16 * ONE_MIB);
    }

    @Test
    void unparseableSpanOverrideIsRejected() {
        System.setProperty(MAX_SPAN_PROPERTY, "128k");
        try {
            assertThatThrownBy(ChunkSizeTest::chunkSizeWithoutRowLimit)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(MAX_SPAN_PROPERTY + " must be a positive byte count, but was: 128k");
        }
        finally {
            System.clearProperty(MAX_SPAN_PROPERTY);
        }
    }

    /// A column chunk over 2 GB is a valid file this reader cannot fetch as one region. It
    /// fails as the limit it is, naming the limit, rather than as a corrupt file.
    @Test
    void columnChunkLargerThanTheReaderAddressesIsUnsupported() {
        long columnLength = Integer.MAX_VALUE + 1L;
        ColumnSchema columnSchema = new ColumnSchema(FieldPath.of("col"), PhysicalType.INT64,
                RepetitionType.REQUIRED, null, 0, 0, 0, null, null);
        ColumnChunk columnChunk = new ColumnChunk(fakeMetaData(columnLength, 100), null, null, null, null, null);

        assertThatThrownBy(() -> CoalescingPolicy.chunkLength(columnChunk, 3, "f.parquet", columnSchema))
                .isExactlyInstanceOf(UnsupportedOperationException.class)
                .hasMessage("[f.parquet: row group 3, column 'col'] Column chunk too large ("
                        + columnLength + " bytes); the reader supports column chunks of up to "
                        + Integer.MAX_VALUE + " bytes");
    }

    /// The size of the first part a read without a row limit fetches of a 64 MiB chunk, capped at
    /// the span limit in effect, as a read caps it.
    private static int chunkSizeWithoutRowLimit() {
        int maxSpan = CoalescingPolicy.maxSpanBytes();
        return Math.min(maxSpan, CoalescingPolicy.computeChunkSize(
                64 * ONE_MIB, 1_000_000, 0, maxSpan));
    }

    private static ColumnMetaData fakeMetaData(long totalCompressedSize, long numValues) {
        return new ColumnMetaData(
                PhysicalType.INT64,
                List.of(Encoding.PLAIN),
                FieldPath.of("col"),
                CompressionCodec.UNCOMPRESSED,
                numValues,
                totalCompressedSize,
                totalCompressedSize,
                Map.of(),
                0L,
                null,
                null,
                null,
                null,
                null,
                List.of(), null);
    }
}
