/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.Arrays;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.SizeStatistics;
import dev.hardwood.schema.ColumnSchema;

/// Assembles a chunk's size statistics from its pages, in page order: per page the repetition
/// and definition level histograms the `ColumnIndex` carries and the unencoded `BYTE_ARRAY` bytes
/// the `OffsetIndex` carries, and their sums as the chunk's `SizeStatistics`.
///
/// The repetition level histogram is kept where the column repeats, the definition level
/// histogram where the column's maximum definition level is above 1. At level 1 the only levels
/// are null and present, which the null count gives. The unencoded bytes are kept for a
/// `BYTE_ARRAY` column only, as the format defines them.
///
/// Above [#MAX_PAGE_HISTOGRAM_COUNTS] counts the pages' histograms are left out, and only the
/// chunk's is kept.
final class SizeStatisticsBuilder {

    /// The most counts the pages' histograms of one chunk hold together, 128 MB of them.
    private static final int MAX_PAGE_HISTOGRAM_COUNTS = 1 << 24;

    private final int repetitionBuckets; // 0 where the histogram is omitted
    private final int definitionBuckets;
    private final boolean countsBytes;
    private final int maxHistogramPages; // the pages whose histograms are kept apart
    private long[] repetitionHistograms;
    private long[] definitionHistograms;
    private long[] pageBytes;
    private int pageCount;

    SizeStatisticsBuilder(ColumnSchema column) {
        int maxRepetitionLevel = column.maxRepetitionLevel();
        int maxDefinitionLevel = column.maxDefinitionLevel();
        this.repetitionBuckets = maxRepetitionLevel > 0 ? maxRepetitionLevel + 1 : 0;
        this.definitionBuckets = maxDefinitionLevel > 1 ? maxDefinitionLevel + 1 : 0;
        this.countsBytes = column.type() == PhysicalType.BYTE_ARRAY;
        this.maxHistogramPages = MAX_PAGE_HISTOGRAM_COUNTS / Math.max(1, repetitionBuckets + definitionBuckets);
        this.repetitionHistograms = new long[repetitionBuckets * 16];
        this.definitionHistograms = new long[definitionBuckets * 16];
        this.pageBytes = new long[countsBytes ? 16 : 0];
    }

    /// Whether the chunk's pages are counted in unencoded `BYTE_ARRAY` bytes, which the caller
    /// supplies to [#add].
    boolean countsBytes() {
        return countsBytes;
    }

    /// Adds the page holding the `entries` level entries from `entryFrom`.
    ///
    /// @param repetitionLevels the chunk's repetition levels a byte per entry, `null` when the
    ///        column does not repeat
    /// @param definitionLevels the chunk's definition levels a byte per entry, `null` when the
    ///        column is unlevelled
    /// @param unencodedBytes the page's present values' bytes without their length prefixes;
    ///        ignored unless [#countsBytes]
    void add(byte[] repetitionLevels, byte[] definitionLevels, int entryFrom, int entries, long unencodedBytes) {
        int page = pageCount++;
        // The pages past the limit share the last slot, which keeps the chunk's sums right.
        int slot = Math.min(page, maxHistogramPages - 1);
        repetitionHistograms = count(repetitionHistograms, repetitionBuckets, slot, repetitionLevels, entryFrom,
                entries);
        definitionHistograms = count(definitionHistograms, definitionBuckets, slot, definitionLevels, entryFrom,
                entries);
        if (countsBytes) {
            if (page == pageBytes.length) {
                pageBytes = Arrays.copyOf(pageBytes, page * 2);
            }
            pageBytes[page] = unencodedBytes;
        }
    }

    /// Tallies one page's levels into the slice `slot` of `histograms`, growing the array where the
    /// slice does not fit, and returns the array.
    private static long[] count(long[] histograms, int buckets, int slot, byte[] levels, int entryFrom,
                                int entries) {
        if (buckets == 0) {
            return histograms;
        }
        int base = slot * buckets;
        if (base == histograms.length) {
            histograms = Arrays.copyOf(histograms, base * 2);
        }
        for (int entry = entryFrom; entry < entryFrom + entries; entry++) {
            histograms[base + (levels[entry] & 0xFF)]++;
        }
        return histograms;
    }

    /// The pages' repetition level histograms concatenated page by page, or `null` where they
    /// are omitted.
    long[] repetitionLevelHistograms() {
        return perPage(repetitionHistograms, repetitionBuckets);
    }

    /// The pages' definition level histograms concatenated page by page, or `null` where they
    /// are omitted.
    long[] definitionLevelHistograms() {
        return perPage(definitionHistograms, definitionBuckets);
    }

    private long[] perPage(long[] histograms, int buckets) {
        return buckets == 0 || pageCount > maxHistogramPages ? null : Arrays.copyOf(histograms, pageCount * buckets);
    }

    /// The pages' unencoded `BYTE_ARRAY` bytes, or `null` for a column of another type.
    long[] unencodedByteArrayDataBytes() {
        return countsBytes ? Arrays.copyOf(pageBytes, pageCount) : null;
    }

    /// The chunk's `SizeStatistics`, or `null` where it would hold no field.
    SizeStatistics build() {
        if (repetitionBuckets == 0 && definitionBuckets == 0 && !countsBytes) {
            return null;
        }
        Long bytes = null;
        if (countsBytes) {
            long total = 0;
            for (int page = 0; page < pageCount; page++) {
                total += pageBytes[page];
            }
            bytes = total;
        }
        return new SizeStatistics(bytes, sum(repetitionHistograms, repetitionBuckets),
                sum(definitionHistograms, definitionBuckets));
    }

    /// The pages' histograms added bucket by bucket, or `null` where they are omitted.
    private static long[] sum(long[] histograms, int buckets) {
        if (buckets == 0) {
            return null;
        }
        long[] chunk = new long[buckets];
        for (int i = 0; i < histograms.length; i++) {
            chunk[i % buckets] += histograms[i];
        }
        return chunk;
    }
}
