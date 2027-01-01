/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.io.ReadRanges;
import dev.hardwood.internal.predicate.LogContext;
import dev.hardwood.internal.predicate.PageFilterEvaluator;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.DictionaryParser;
import dev.hardwood.internal.reader.fetch.CoalescingPolicy;
import dev.hardwood.internal.reader.plan.DictionaryPlan;
import dev.hardwood.internal.reader.plan.NeededPage;
import dev.hardwood.internal.reader.plan.RowGroupPruning;
import dev.hardwood.internal.reader.plan.UnitListing;
import dev.hardwood.internal.reader.plan.UnitPlan;
import dev.hardwood.internal.reader.select.RowRanges;
import dev.hardwood.jfr.PageFilterEvent;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowIndexSet;
import jdk.jfr.Event;

/// Plans a unit's pages and ranges on its plan job, once its page index has arrived: each decoded
/// column's pages and dictionary page from its OffsetIndex, kept by the rows it reads (its
/// listing's rows, which the ColumnIndex narrows to those its filter can match), and the ranges
/// they are fetched in, coalesced. Also gives the planner a unit's checked chunk extents, on its
/// pruning job, and the columns a unit skips. Changes no state of the read.
final class PagePlanner {

    private final ColumnContext columns;
    /// per decoded column, whether only the filter reads it
    private final boolean[] filterOnly;
    /// the rows of each file the read leaves out, `null` for none
    private final RowIndexSet excluded;
    private final int maxSpan = CoalescingPolicy.maxSpanBytes();

    PagePlanner(ColumnContext columns, boolean[] filterOnly, RowIndexSet excluded) {
        this.columns = columns;
        this.filterOnly = filterOnly;
        this.excluded = excluded;
    }

    /// Whether only the filter reads `column`.
    boolean filterOnly(int column) {
        return filterOnly[column];
    }

    /// Whether `column` is not read in `u`: a filter-only column where statistics proved every row
    /// matches, so nothing evaluates its values.
    boolean skips(UnitListing u, int column) {
        return filterOnly[column] && u.alwaysMatches();
    }

    /// `u`'s chunks' extents, checked to lie in its file.
    CoalescingPolicy.Extent[] extents(UnitListing u) throws IOException {
        u.requireSameFile();
        CoalescingPolicy.Extent[] extents = new CoalescingPolicy.Extent[columns.count()];
        for (int c = 0; c < columns.count(); c++) {
            ColumnChunk chunk = u.chunks()[c];
            extents[c] = new CoalescingPolicy.Extent(c, columns.schema(c).fieldPath().toString(), chunk.chunkStartOffset(),
                    chunk.chunkStartOffset() + chunk.metaData().totalCompressedSize());
        }
        return extents(u, extents);
    }

    private static CoalescingPolicy.Extent[] extents(UnitListing u, CoalescingPolicy.Extent[] extents) throws IOException {
        return checkedExtents(u.file().name(), u.file().length(), u.rowGroup(), extents);
    }

    /// The rows of `u` its filter keeps by the ColumnIndex, where it narrows them: all of them
    /// where a column with repetition without an OffsetIndex could not take a page mask.
    private RowRanges matching(Unit.AwaitingIndex p, UnitPageIndex indexes) {
        UnitListing u = p.listing();
        if (!RowGroupPruning.undecided(u)) {
            return RowRanges.ALL;
        }
        RowRanges matching = PageFilterEvaluator.computeMatchingRows(u.columnOrdinals().filter(), u.metaData(),
                indexes, new LogContext(u.file().name(), u.rowGroup()), u.columnOrdinals().boundsReadability());
        return matching.isAll() || matching.isEmpty() || UnitPlan.takesMask(columns.schemas(), u.chunks())
                ? matching : RowRanges.ALL;
    }

    /// The rows of `u` the read does not leave out. A read that leaves rows out was refused where a
    /// column cannot take a page mask ([PreparedRead#prepare]).
    private RowRanges notExcluded(UnitListing u) {
        if (excluded == null) {
            return RowRanges.ALL;
        }
        try {
            return RowRanges.without(excluded, u.firstRow(), u.metaData().numRows());
        }
        catch (RuntimeException e) {
            throw new ExcludedRowsException(e);
        }
    }

    /// A failure of the caller's set of excluded rows, its cause, which is not one of the file.
    static final class ExcludedRowsException extends RuntimeException {

        private static final long serialVersionUID = 1L;
        private final RuntimeException failure;

        private ExcludedRowsException(RuntimeException failure) {
            super(failure);
            this.failure = failure;
        }

        /// The failure, naming the file and the row group it was asked for.
        RuntimeException withContext(UnitListing u) {
            return ExceptionContext.addReadContext(u.file().name(), u.rowGroup(), null, failure);
        }
    }

    /// Plans the rows the unit reads, each decoded column's pages and dictionary page from its
    /// OffsetIndex, kept by those rows, and the unit's ranges: its chunks' extents, or where it
    /// reads fewer than all its rows the pages kept, adding to `events` what page filtering
    /// reports; on a job.
    @SuppressWarnings("unchecked")
    UnitPlan plan(Unit.AwaitingIndex p, List<RangeFetch> index, List<Event> events)
            throws IOException {
        UnitListing u = p.listing();
        u.requireSameFile();
        UnitPageIndex indexes = new UnitPageIndex(u.metaData(), (offset, length) -> RangeFetch.read(index, offset, length),
                p.listed().offsetIndexes(), p.listed().columnIndexes());
        RowRanges matching = matching(p, indexes);
        // whether a predicate narrowed the pages, which is what a page filter event reports
        boolean pageFiltered = !matching.isAll();
        RowRanges selected = matching.intersect(u.rows());
        RowRanges rows = selected.isEmpty() ? selected : selected.intersect(notExcluded(u));
        int n = columns.count();
        List<NeededPage>[] pages = new List[n];
        DictionaryPlan[] dictionaries = new DictionaryPlan[n];
        List<CoalescingPolicy.Need> needs = new ArrayList<>();
        // pages are read alone where the unit reads fewer than all its rows
        boolean pageRanges = !rows.isAll();
        CoalescingPolicy.Extent[] extents = new CoalescingPolicy.Extent[n];
        String[] names = new String[n];
        for (int c = 0; c < n; c++) {
            ColumnChunk chunk = u.chunks()[c];
            String path = columns.schema(c).fieldPath().toString();
            names[c] = columns.schema(c).name();
            int ordinal = u.columnOrdinals().fileOrdinal(columns.schema(c).columnIndex());
            long extentStart = chunk.chunkStartOffset();
            if (p.dictionaries() != null && p.dictionaries().loaded(ordinal) != null) {
                long pageEnd = p.dictionaries().loadedPageEnd(ordinal);
                dictionaries[c] = new DictionaryPlan.Preloaded(
                        Dictionary.inForm(p.dictionaries().loaded(ordinal), columns.schema(c), columns.form(c)), pageEnd);
                extentStart = pageEnd;
            }
            extents[c] = new CoalescingPolicy.Extent(c, path, extentStart,
                    chunk.chunkStartOffset() + chunk.metaData().totalCompressedSize());
            if (skips(u, c)) {
                pages[c] = List.of();
                continue;
            }
            if (chunk.offsetIndexOffset() == null) {
                // scanned once its unit is batched ([HeaderScanner]), unless no row of it is kept
                pages[c] = rows.isEmpty() ? List.of() : null;
                continue;
            }
            try {
                List<PageLocation> all = indexes.offsetIndex(ordinal).pageLocations();
                pages[c] = indexes.neededPages(ordinal, rows);
                if (pageFiltered) {
                    // the event tells what the filter did, so pages it kept count where excluded rows
                    // drop them
                    int kept = excluded == null ? pages[c].size() : indexes.neededPages(ordinal, selected).size();
                    events.add(pageFilterEvent(u, columns.schema(c).name(), all.size(), kept));
                }
                if (!all.isEmpty() && dictionaries[c] == null) {
                    long firstDataPage = all.getFirst().offset();
                    long dictionaryStart = DictionaryParser.dictionaryPageStart(chunk, firstDataPage);
                    if (dictionaryStart > 0) {
                        dictionaries[c] = new DictionaryPlan.Read(NeededPage.dictionary(dictionaryStart,
                                Math.toIntExact(firstDataPage - dictionaryStart)));
                        if (pageRanges && !pages[c].isEmpty()) {
                            needs.add(new CoalescingPolicy.Need(c, dictionaryStart, firstDataPage));
                        }
                    }
                }
                for (NeededPage page : pages[c]) {
                    long start = page.location().offset();
                    long end = start + page.location().compressedPageSize();
                    if (pageRanges) {
                        needs.add(new CoalescingPolicy.Need(c, start, end));
                    }
                }
            }
            catch (ParquetReadException e) {
                throw new ParquetReadException(ExceptionContext.readPrefix(u.file().name(), u.rowGroup(), path)
                        + "Failed to compute the fetch plan: " + e.getMessage(), e);
            }
        }
        extents = extents(u, extents);
        for (CoalescingPolicy.Extent extent : extents) {
            if (skips(u, extent.column()) || pageRanges && pages[extent.column()] != null) {
                continue;
            }
            long end = extent.end();
            if (pages[extent.column()] == null && rows.endRow() < u.metaData().numRows()) {
                // a chunk a scan reads where the unit's rows end before its own: its first part,
                // the scan fetching the rest as it reaches it
                end = Math.min(end, extent.start() + CoalescingPolicy.computeChunkSize(
                        end - extent.start(), u.metaData().numRows(), rows.endRow(), maxSpan));
            }
            for (long piece = extent.start(); piece < end; piece += maxSpan) {
                needs.add(new CoalescingPolicy.Need(extent.column(), piece, Math.min(end, piece + maxSpan)));
            }
        }
        return new UnitPlan(rows, pages, dictionaries,
                CoalescingPolicy.coalesce(needs, names, u.rowGroup(), maxSpan, HeldBytes.heldFrom(u.file())));
    }

    private static PageFilterEvent pageFilterEvent(UnitListing u, String column, int totalPages, int pagesKept) {
        PageFilterEvent event = new PageFilterEvent();
        event.file = u.file().name();
        event.rowGroupIndex = u.rowGroup();
        event.column = column;
        event.totalPages = totalPages;
        event.pagesKept = pagesKept;
        event.pagesSkipped = totalPages - pagesKept;
        return event;
    }

    /// `extents`, the chunk extents of row group `rowGroupIndex` of a file of `fileLength` bytes,
    /// in offset order, validated against the file and each other.
    ///
    /// @throws ParquetReadException if one lies outside the file or two overlap
    private static CoalescingPolicy.Extent[] checkedExtents(String fileName, long fileLength, int rowGroupIndex,
                                                    CoalescingPolicy.Extent[] extents) {
        CoalescingPolicy.Extent[] sorted = extents.clone();
        Arrays.sort(sorted, Comparator.comparingLong(CoalescingPolicy.Extent::start));
        CoalescingPolicy.Extent previous = null;
        for (CoalescingPolicy.Extent extent : sorted) {
            ReadRanges.requireInFile(fileName, rowGroupIndex, extent.name(), "column chunk", extent.start(),
                    extent.end(), fileLength);
            if (extent.end() > extent.start()) {
                if (previous != null && previous.end() > extent.start()) {
                    throw new ParquetReadException(ExceptionContext.readPrefix(fileName, rowGroupIndex, extent.name())
                            + "The column chunk [" + extent.start() + ", " + extent.end()
                            + ") overlaps the column chunk of '" + previous.name() + "' [" + previous.start() + ", "
                            + previous.end() + ")");
                }
                previous = extent;
            }
        }
        return sorted;
    }
}
