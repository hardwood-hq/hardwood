/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.function.IntPredicate;

import dev.hardwood.internal.predicate.BatchFilterCompiler;
import dev.hardwood.internal.predicate.CompiledBatchFilter;
import dev.hardwood.internal.predicate.RecordFilterCompiler;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.RowMatcher;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.schema.FileSchema;

/// Computes the per-batch **record selection** that makes a filter exact (#624).
/// Given the already-decoded batches of the decoded projection (payload columns
/// plus the predicate columns), it produces a bitmap whose set bits are the
/// records that satisfy the predicate, which the [ColumnScan] then trims.
///
/// Two backends, chosen before the read starts:
///
/// - **Batch-matcher** — when [BatchFilterCompiler] accepts the predicate (flat,
///   top-level, supported `(type, op)`), each predicate column ran its matcher
///   fragment into its batch's `matches` array as the batch's cell completed, and a
///   [BatchMatchMerger] combines those bitmaps into one survivor bitmap.
/// - **Record matcher** — otherwise (nested paths, float16, geospatial,
///   unsupported operators) the compiled [RowMatcher] is evaluated per record over a
///   [PredicateView] of the predicate columns.
final class SelectionEngine {

    // Batch-matcher backend (null when the record-matcher backend is used).
    private final BatchMatchMerger merger;
    /// The batches [#merger] reads, indexed by projected column index. Staged
    /// here rather than passed straight through because the merger takes the
    /// batches, and this engine is handed cursors. `null` on the record-matcher
    /// backend.
    private final FlatColumnBatch[] stagedBatches;
    /// The projected indices [#merger] reads — its own set, read once at
    /// construction, so nothing here re-derives which columns the plan touches.
    /// `null` on the record-matcher backend.
    private final int[] stagedColumns;

    // Record-matcher backend (null when the batch-matcher backend is used).
    private final RowMatcher rowMatcher;
    private final PredicateView predicateView;
    /// The batches [#predicateView] reads, indexed by projected column index and
    /// refreshed per evaluated batch. `null` on the batch-matcher backend.
    private final FlatColumnBatch[] flatBatches;
    private final NestedColumnBatch[] nestedBatches;

    /// The record matcher's bitmap of the current batch, overwritten every batch, so the
    /// scan must consume it before the next [#computeSelection]. Sized to the batch
    /// capacity, and allocated by the first batch the record matcher evaluates: a read whose
    /// row groups are all dropped produces no batch, and its batch capacity is sized for the
    /// rows it would have read. `null` on the batch-matcher backend, whose merger owns the
    /// bitmap.
    private long[] matchWords;
    /// The bitmap of the current batch's selection, valid below its record count.
    private long[] words;
    private final int batchSize;

    private SelectionEngine(BatchMatchMerger merger, int columnCount,
                            RowMatcher rowMatcher, PredicateView predicateView, int batchSize) {
        this.merger = merger;
        this.stagedBatches = merger != null ? new FlatColumnBatch[columnCount] : null;
        this.stagedColumns = merger != null ? merger.referencedColumns() : null;
        this.rowMatcher = rowMatcher;
        this.predicateView = predicateView;
        this.flatBatches = predicateView != null ? new FlatColumnBatch[columnCount] : null;
        this.nestedBatches = predicateView != null ? new NestedColumnBatch[columnCount] : null;
        this.batchSize = batchSize;
    }

    /// Compiles `resolved` to batch matchers for a read over `decoded`, or returns `null` where the
    /// compiler does not accept it and the record matcher evaluates it instead. A leaf below
    /// non-repeated structs is accepted as a top-level one is: every read decodes it flat, with its
    /// validity clear wherever it or a struct above it is absent.
    ///
    /// @param widensFloat16 whether the read holds a `FLOAT16` column's values as floats, as a row
    ///        read does
    static CompiledBatchFilter compile(FileSchema schema, ProjectedSchema decoded, ResolvedPredicate resolved,
                                       boolean widensFloat16) {
        return BatchFilterCompiler.tryCompile(resolved, schema, decoded::toProjectedIndex, true, widensFloat16);
    }

    /// Builds an engine for `resolved` over the decoded projection, whose
    /// [#computeSelection] reads the predicate values from the current batches of
    /// the cursors it is handed, indexed by the decoded column index.
    ///
    /// @param compiled the batch matchers compiled for `resolved`, or `null` where they
    ///        could not be; when non-null, every column it holds a matcher for ran that
    ///        matcher into its batches' `matches` arrays
    /// @param layers the layers of every column of `schema`, by column index
    /// @param nestedAt whether the column at a decoded column index arrives as a
    ///        [NestedColumnBatch] rather than a [FlatColumnBatch]
    static SelectionEngine create(FileSchema schema, NestedLevelComputer.Layers[] layers, ProjectedSchema decoded,
                                  ResolvedPredicate resolved, CompiledBatchFilter compiled,
                                  IntPredicate nestedAt, int batchSize) {
        int columnCount = decoded.getProjectedColumnCount();
        PredicateView.requireSupportedShredding(schema, decoded, resolved, nestedAt);
        if (compiled != null) {
            BatchMatchMerger merger = new BatchMatchMerger(compiled.mergePlan(), columnCount, (batchSize + 63) >>> 6);
            return new SelectionEngine(merger, columnCount, null, null, batchSize);
        }
        PredicateView view = PredicateView.create(schema, layers, decoded, resolved, nestedAt);
        RowMatcher matcher = RecordFilterCompiler.compile(resolved, schema, view::indexOf, view);
        return new SelectionEngine(null, columnCount, matcher, view, batchSize);
    }

    /// Computes the matching records of the current batch as the set bits of [#words] below
    /// `recordCount` and returns their count, or `-1` when every record matches (the
    /// no-compaction fast path). The bitmap is valid until the next call.
    ///
    /// A batch whose row group statistics proved to match in full is answered
    /// `-1` without evaluating anything: a predicate column outside the
    /// projection is not read for such a batch, and its cursor holds an earlier
    /// step's batch or none. The first cursor is a payload column's, which every step
    /// advances, and every column closes a batch where the flag changes, so its batch
    /// speaks for the step.
    ///
    /// @param cursors the cursors of the decoded columns, in decoded order
    int computeSelection(ColumnCursor[] cursors, int recordCount) {
        if (cursors[0].batch().filterAlwaysMatches) {
            return -1;
        }
        int count = merger != null
                ? computeBatchMatchers(cursors, recordCount)
                : computeRecordMatcher(cursors, recordCount);
        return count == recordCount ? -1 : count;
    }

    /// The bitmap of the most recent [#computeSelection] that did not answer `-1`: a set bit
    /// below that call's record count is a matching record.
    long[] words() {
        return words;
    }

    private int computeBatchMatchers(ColumnCursor[] cursors, int recordCount) {
        for (int i = 0; i < stagedColumns.length; i++) {
            int p = stagedColumns[i];
            stagedBatches[p] = cursors[p].flatBatch();
        }
        words = merger.merge(stagedBatches, recordCount);
        return BitmapWords.countSetBits(words, recordCount);
    }

    private int computeRecordMatcher(ColumnCursor[] cursors, int recordCount) {
        for (int p = 0; p < cursors.length; p++) {
            ColumnCursor cursor = cursors[p];
            if (cursor.isNested()) {
                nestedBatches[p] = cursor.nestedBatch();
            }
            else {
                flatBatches[p] = cursor.flatBatch();
            }
        }
        predicateView.refresh(flatBatches, nestedBatches, cursors[0].batch().fileName);
        if (matchWords == null) {
            matchWords = new long[(batchSize + 63) >>> 6];
        }
        words = matchWords;
        return matchRecords(recordCount);
    }

    /// Evaluates the record matcher over the batch's records into [#matchWords], apart from the
    /// per-batch setup so that the compiler spends its inlining on the matcher.
    ///
    /// @return the number of matching records
    private int matchRecords(int recordCount) {
        int count = 0;
        long word = 0L;
        for (int r = 0; r < recordCount; r++) {
            predicateView.setRecord(r);
            // a match sets its bit without a branch, which would mispredict on scattered matches
            long match = rowMatcher.test(predicateView) ? 1L : 0L;
            word |= match << r;
            count += (int) match;
            if ((r & 63) == 63 || r == recordCount - 1) {
                matchWords[r >>> 6] = word;
                word = 0L;
            }
        }
        return count;
    }
}
