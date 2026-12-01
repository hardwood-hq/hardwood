/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.reader.select.PageRowMask;
import dev.hardwood.schema.ColumnSchema;

/// What placing a data page takes from its metadata, known before its bytes are: the records of the
/// page its [#mask()] keeps ([#records()]), or that it stands in for as a null placeholder.
///
/// A **null placeholder** stands for a page whose inline statistics prove that none of its rows
/// can match the active filter predicate ([dev.hardwood.internal.predicate.PageDropPredicates]):
/// [#isNullPlaceholder()] is `true` and [#placeholderNumValues()] gives the number of rows it
/// stands in for. It decodes as an all-null page without bytes, keeping the column row-aligned with
/// its siblings.
///
/// The [#mask()] selects which records of the page are kept: [PageRowMask#ALL] unless filter
/// pushdown attaches a tighter mask to a page that only partially overlaps the matching rows. A
/// masked nested page is trimmed to its kept records when it is decoded ([PageTrimmer]); a flat
/// column's fill copies the kept intervals.
///
/// [#records()] is the number of records the page contributes after its mask, from the page's
/// metadata: its header or its offset index row span. It is known for a column without
/// repetition, whose records are its values, and [#UNKNOWN_RECORDS] otherwise: a column with
/// repetition counts its records from its repetition levels once the page is decoded.
public final class PageInfo {

    /// [#records()] of a page whose records only its repetition levels give.
    public static final int UNKNOWN_RECORDS = -1;

    private final int placeholderNumValues;
    private final PageRowMask mask;
    private final int records;

    /// A data page.
    ///
    /// @param records the records the page contributes after `mask`, or [#UNKNOWN_RECORDS]
    public PageInfo(PageRowMask mask, int records) {
        this(0, mask, records);
    }

    private PageInfo(int placeholderNumValues, PageRowMask mask, int records) {
        if (mask == null) {
            throw new IllegalArgumentException("mask must not be null; use PageRowMask.ALL");
        }
        if (records < UNKNOWN_RECORDS) {
            throw new IllegalArgumentException("records must not be negative, got " + records);
        }
        this.placeholderNumValues = placeholderNumValues;
        this.mask = mask;
        this.records = records;
    }

    /// The records a page of `column` contributes after `mask`, for [#records()], where it holds
    /// `records` before it: those it keeps for a column without repetition, whose records are its
    /// values, and [#UNKNOWN_RECORDS] for a column with repetition, which counts its records from
    /// its repetition levels once decoded.
    public static int keptRecords(ColumnSchema column, PageRowMask mask, int records) {
        if (column.maxRepetitionLevel() > 0) {
            return UNKNOWN_RECORDS;
        }
        return mask.isAll() ? records : mask.totalRecords();
    }

    /// A null placeholder standing in for `numValues` rows whose values can be substituted with
    /// nulls because inline page statistics proved they cannot match the active predicate. Only
    /// valid for columns with `maxDefinitionLevel > 0`; callers must check before producing one.
    ///
    /// @param records the records the placeholder stands for, or [#UNKNOWN_RECORDS]
    public static PageInfo nullPlaceholder(int numValues, int records) {
        if (numValues <= 0) {
            throw new IllegalArgumentException("placeholder numValues must be positive: " + numValues);
        }
        return new PageInfo(numValues, PageRowMask.ALL, records);
    }

    public boolean isNullPlaceholder() {
        return placeholderNumValues > 0;
    }

    /// Number of rows the null-placeholder stands in for. Zero for regular pages.
    public int placeholderNumValues() {
        return placeholderNumValues;
    }

    /// Per-page row selection. [PageRowMask#ALL] when every row is kept;
    /// otherwise a tighter mask coming from filter pushdown.
    public PageRowMask mask() {
        return mask;
    }

    /// The records the page contributes after its [#mask()], or [#UNKNOWN_RECORDS] for a column
    /// with repetition.
    public int records() {
        return records;
    }
}
