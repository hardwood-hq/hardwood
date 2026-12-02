/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import dev.hardwood.internal.reader.decode.BinaryPageValues;
import dev.hardwood.internal.reader.decode.KeptRuns;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.reader.ParquetReadException;

/// What a decoded page of a column decoded through levels reports for its placement and for the
/// sizes of its cells, computed on its task.
///
/// The page is trimmed to its kept records before it is measured, so its kept values are its
/// values. The measure says where the page's records start and how many bytes its values hold, so
/// that a [NestedSegment] of any of its record ranges knows its value and byte counts in O(1).
///
/// - [#values()]: the page's values, a position for each null or empty parent included.
/// - [#records()]: the records starting on the page. A column without repetition has one record
///   per value, a fixed-size-list page one per `k` values, any other page one per repetition level
///   of `0`.
/// - [#leadingValues()]: the values before the first record start, which belong to the record the
///   previous page ends with. Only a `V1` page with repetition can have any.
/// - [#recordStart(int)]: where record `i` starts, in values.
/// - [#bytes(int, int)]: the bytes of a range of plain binary values; `0` for any other page.
/// - [#keepsLastRecord()]: whether the page's last record is kept, which the next page's leading
///   values may continue.
///
/// The record starts and the byte prefix live in the page's own [PageDecoder.LevelScratch], which
/// the page keeps until its segments are filled.
public final class PageMeasure {

    /// The measured page, whose size, values and kept runs the measure reads.
    private final PageDecoder.DecodedPage page;
    private final int records;
    private final int leadingValues;
    private final int firstRepetitionLevel;
    /// Where each record starts, for a page whose repetition levels give its records; `null` when
    /// the starts are arithmetic.
    private final int[] recordStarts;

    private PageMeasure(PageDecoder.DecodedPage page, int records, int leadingValues, int firstRepetitionLevel,
                        int[] recordStarts) {
        this.page = page;
        this.records = records;
        this.leadingValues = leadingValues;
        this.firstRepetitionLevel = firstRepetitionLevel;
        this.recordStarts = recordStarts;
    }

    /// Measures a page that outlives its task from its levels, before its values are decoded.
    ///
    /// @throws ParquetReadException if the page's records disagree with its metadata
    static PageMeasure of(PageDecoder.DecodedPage page, int metadataRecords, PageDecoder.LevelScratch scratch) {
        int size = page.size();
        int k = page.fixedListK();
        int[] repetitionLevels = page.repetitionLevels();
        if (k > 0 || repetitionLevels == null) {
            int records = k > 0 ? size / k : size;
            checkMetadataRecords(records, metadataRecords);
            return new PageMeasure(page, records, 0, 0, null);
        }
        int[] starts = scratch.recordStarts(size);
        int records = 0;
        // Every position stores, and only a record's first moves the count on, so that the loop
        // does not branch on the levels
        for (int i = 0; i < size; i++) {
            starts[records] = i;
            records += (repetitionLevels[i] - 1) >>> 31;
        }
        int leading = records > 0 ? starts[0] : size;
        checkMetadataRecords(records, metadataRecords);
        return new PageMeasure(page, records, leading, size > 0 ? repetitionLevels[0] : 0, starts);
    }

    /// Fails unless the records a page decodes to are the records its metadata gives, where the
    /// metadata gives them.
    private static void checkMetadataRecords(int records, int metadataRecords) {
        if (metadataRecords != PageTask.UNKNOWN_RECORDS && records != metadataRecords) {
            throw new ParquetReadException("Invalid column chunk: page holds " + records
                    + " records but its header or offset index gives " + metadataRecords);
        }
    }

    int values() {
        return page.size();
    }

    int records() {
        return records;
    }

    int leadingValues() {
        return leadingValues;
    }

    /// The page's first repetition level, which is not `0` when it has [#leadingValues()].
    int firstRepetitionLevel() {
        return firstRepetitionLevel;
    }

    /// Where record `i` starts, in values; [#values()] for `i == records()`.
    int recordStart(int i) {
        if (i == records) {
            return page.size();
        }
        if (recordStarts != null) {
            return recordStarts[i];
        }
        int k = page.fixedListK();
        return k > 0 ? i * k : i;
    }

    /// The bytes of the plain binary values `[from, to)`; `0` for a page of any other values.
    int bytes(int from, int to) {
        BinaryPageValues binary = page.binary();
        if (binary == null) {
            return 0;
        }
        KeptRuns runs = page.runs();
        return runs == null ? binary.bytes(from, to) : runs.bytes(binary, from, to);
    }

    /// Whether the page keeps its last record: it is not masked, or its mask keeps that record.
    /// Values continuing a record the mask drops belong to no record the column holds.
    boolean keepsLastRecord() {
        return page.runs() == null || page.runs().keepsLastValue();
    }
}
