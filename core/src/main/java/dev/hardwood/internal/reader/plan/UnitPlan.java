/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.util.Arrays;
import java.util.List;

import dev.hardwood.internal.reader.fetch.FileRange;
import dev.hardwood.internal.reader.select.RowRanges;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.schema.ColumnSchema;

/// The plan the read makes for a [UnitListing] on a job, once its page index has arrived: the
/// rows it reads, each decoded column's pages and dictionary page, and the ranges its
/// columns read. Built whole and published as one value; the per-column arrays are not written
/// once built.
///
/// @param rows the rows it reads: those of its listing's rows its filter keeps, by its pages'
///        bounds; every column's pages are those holding one of them, masked to them
/// @param pages per decoded column, its planned pages, `null` for a chunk without an OffsetIndex,
///        which a scan finds
/// @param dictionaries per decoded column, how its chunk gets its dictionary, `null` for a chunk
///        without one to read
/// @param ranges the unit's requests, coalesced across its columns
public record UnitPlan(RowRanges rows, List<NeededPage>[] pages, DictionaryPlan[] dictionaries,
                       List<FileRange> ranges) {

    /// Whether the plan of a unit whose decoded columns are `columns`, held in `chunks`, can take a
    /// page mask: every column with repetition has an OffsetIndex, without which its pages' rows
    /// are unknown until they are decoded.
    public static boolean takesMask(ColumnSchema[] columns, ColumnChunk[] chunks) {
        for (int c = 0; c < columns.length; c++) {
            if (columns[c].maxRepetitionLevel() > 0 && chunks[c].offsetIndexOffset() == null) {
                return false;
            }
        }
        return true;
    }

    /// The plan of a unit of `columns` decoded columns of which no page is read, its rows `rows`.
    @SuppressWarnings("unchecked")
    public static UnitPlan empty(int columns, RowRanges rows) {
        List<NeededPage>[] pages = new List[columns];
        Arrays.fill(pages, List.of());
        return new UnitPlan(rows, pages, new DictionaryPlan[columns], List.of());
    }
}
