/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.util.List;

import dev.hardwood.InputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.reader.plan.RowGroupPruning;
import dev.hardwood.internal.reader.plan.SchemaCompatibility;
import dev.hardwood.internal.reader.plan.UnitPlan;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// A read of a [dev.hardwood.reader.ParquetFileReader] before its columns exist: checks the first
/// file against the read's schema, prunes its row groups and finds where a skip lands, then starts
/// the read's [ReadEngine] once the reader has built its columns ([#start]). Runs no job and holds
/// nothing to close; only the engine it starts is tracked by the reader.
public final class PreparedRead {

    /// How the reader tracks the engine a prepared read starts, until the engine closes.
    public interface Tracking {

        /// `read` started `engine`, which the reader closes where the caller never does.
        void started(PreparedRead read, ReadEngine engine);

        /// The engine `read` started has closed.
        void closed(PreparedRead read);
    }

    private final FileMetadataCache files;
    private final HardwoodContextImpl context;
    private final Tracking tracking;
    private final FileSchema schema;
    /// the first file, as the reader holds it: with its tail
    private final InputFile file;
    private final ReadProjection projection;
    private final ResolvedPredicate filter;
    /// the read's row limit, `0` for none: under a filter it counts matching rows
    private final long limit;
    private final RowGroupPruning pruning;
    private final SchemaCompatibility compatibility;
    private final FileColumnOrdinals firstOrdinals;
    private final List<RowGroup> sizingGroups;
    /// the first file's row groups its statistics keep
    private final RowGroupPruning.FilteredRowGroups firstKept;
    /// where the skip lands
    private final SkipLanding landing;
    private boolean started;

    private PreparedRead(FileMetadataCache files, HardwoodContextImpl context, Tracking tracking, FileSchema schema,
                         InputFile file, ReadProjection projection, ResolvedPredicate filter, long limit,
                         RowGroupPruning pruning, SchemaCompatibility compatibility, FileColumnOrdinals firstOrdinals,
                         List<RowGroup> sizingGroups, RowGroupPruning.FilteredRowGroups firstKept, SkipLanding landing) {
        this.files = files;
        this.context = context;
        this.tracking = tracking;
        this.schema = schema;
        this.file = file;
        this.projection = projection;
        this.filter = filter;
        this.limit = limit;
        this.pruning = pruning;
        this.compatibility = compatibility;
        this.firstOrdinals = firstOrdinals;
        this.sizingGroups = sizingGroups;
        this.firstKept = firstKept;
        this.landing = landing;
    }

    /// Prepares a read over the files of `files`.
    ///
    /// @param tracking how the reader tracks the engine the read starts
    /// @param rowGroups the first file's row groups, `null` for all of them
    /// @param filter the read's resolved filter, `null` for none
    /// @param metadataFiltering whether the filter takes metadata-derived shortcuts
    /// @param limit the read's row limit, `0` for none; under a filter it counts matching rows, and
    ///        bounds the listing only over row groups statistics prove to match
    /// @param skip the read's leading rows it does not return, `0` for none; a read with a filter
    ///        skips none, its reader skipping matching rows
    /// @throws IOException the failure of a footer of a file the skip reaches, read on the caller's
    ///         thread
    /// @throws IllegalStateException on a thread of `context`'s own pool, whose read would wait for
    ///         the jobs it holds up
    public static PreparedRead prepare(FileMetadataCache files, HardwoodContextImpl context, Tracking tracking,
                                       FileSchema schema, List<RowGroup> rowGroups, ReadProjection projection,
                                       ResolvedPredicate filter, boolean metadataFiltering, long limit, long skip)
            throws IOException {
        return prepare(files, context, tracking, schema, rowGroups, projection, filter, metadataFiltering, limit, skip, 0, 0);
    }

    public static PreparedRead prepare(FileMetadataCache files, HardwoodContextImpl context, Tracking tracking,
                                       FileSchema schema, List<RowGroup> rowGroups, ReadProjection projection,
                                       ResolvedPredicate filter, boolean metadataFiltering, long limit, long skip,
                                       long rangeStart, long rangeEnd)
            throws IOException {
        context.requireOffPool();
        List<RowGroup> first = rowGroups != null ? rowGroups : files.getFileMetaData(0).rowGroups();
        InputFile file = files.preparedInputFile(0);
        FileMetadataCache.PreparedFile firstFile = files.getFile(0);
        // A filter counts matches for skip and head, but a row range always counts physical rows.
        // Across files, pruning carries the physical range from one footer to the next.
        int start = 0;
        boolean ranged = rangeEnd > 0;
        if (files.inputFiles().size() == 1 && (ranged || filter == null && limit > 0)) {
            long leading = ranged ? rangeStart : skip;
            long length = ranged ? rangeEnd - rangeStart : limit;
            while (start < first.size() && leading >= first.get(start).numRows()) {
                leading -= first.get(start).numRows();
                start++;
            }
            int end = start;
            long remaining = length;
            while (end < first.size() && remaining > 0) {
                remaining -= first.get(end).numRows() - (end == start ? leading : 0);
                end++;
            }
            if (start != 0 || end != first.size()) {
                first = first.subList(start, end);
            }
            if (ranged) {
                rangeStart = leading;
                rangeEnd = leading + length;
            }
            else {
                skip = leading;
            }
        }
        SchemaCompatibility.validateFirstFile(file, schema, firstFile.unreadableGroups(),
                projection.decoded(), first, start);
        RowGroupPruning pruning = new RowGroupPruning(context, filter, metadataFiltering, rangeStart, rangeEnd);
        SchemaCompatibility compatibility = new SchemaCompatibility(projection.decoded(), filter);
        FileColumnOrdinals firstOrdinals = FileColumnOrdinals.identity(schema.getColumnCount(), filter,
                firstFile.boundsReadability());
        RowGroupPruning.FilteredRowGroups firstKept = pruning.filterRowGroups(first, file, firstOrdinals, start);
        return new PreparedRead(files, context, tracking, schema, file, projection, filter, limit, pruning,
                compatibility, firstOrdinals, first, firstKept,
                land(files, schema, first, projection.decoded(), skip, start));
    }

    /// Where `skip` lands: the row group holding the first row it leaves, past the row groups it
    /// drops whole, reading the footers of the files it reaches on the caller's thread; past every
    /// file where it leaves no row.
    private static SkipLanding land(FileMetadataCache files, FileSchema schema, List<RowGroup> first,
                                    ProjectedSchema decoded, long skip, int start) throws IOException {
        long left = skip;
        int file = 0;
        for (; file < files.inputFiles().size() && left > 0; file++) {
            List<RowGroup> rowGroups = file == 0 ? first : files.getFileMetaData(file).rowGroups();
            for (int rowGroup = 0; rowGroup < rowGroups.size(); rowGroup++) {
                RowGroup rg = rowGroups.get(rowGroup);
                if (left < rg.numRows()) {
                    return new SkipLanding(file, start + rowGroup, left, file == 0 && takesMask(schema, decoded, rg));
                }
                left -= rg.numRows();
            }
        }
        return new SkipLanding(file, start, 0, false);
    }

    /// Whether the plan of `rg`, a row group of the first file, can mask out the rows before the
    /// skip's end ([UnitPlan#takesMask]).
    private static boolean takesMask(FileSchema schema, ProjectedSchema decoded, RowGroup rg) {
        ColumnSchema[] columns = new ColumnSchema[decoded.getProjectedColumnCount()];
        ColumnChunk[] chunks = new ColumnChunk[columns.length];
        for (int c = 0; c < columns.length; c++) {
            columns[c] = schema.getColumn(decoded.toOriginalIndex(c));
            chunks[c] = rg.columns().get(columns[c].columnIndex());
        }
        return UnitPlan.takesMask(columns, chunks);
    }

    /// The leading rows the reader drops itself before it returns a row: those of the row group the
    /// skip lands in that precede it, where its plan cannot mask them out; `0` otherwise. The read
    /// returns them, and counts them against its limit.
    public long leadingRows() {
        return landing.masked() ? 0 : landing.leading();
    }

    /// First-file groups in the physical range, before any statistics pruning.
    public List<RowGroup> sizingGroups() {
        return sizingGroups;
    }

    public String referenceFileName() {
        return files.inputFiles().getFirst().name();
    }

    /// Starts the read's decoded columns, and the reader tracks its engine until it closes.
    ///
    /// @param layers the layers of each decoded column decoded through levels, `null` for a flat
    ///        one, in decoded order
    /// @param budgetRows the rows of the read's batch byte budget, which bound its look-ahead
    /// @param holders the holders each decoded column fills its batches in, in decoded order: a flat
    ///        column's of [FlatColumnBatch], one decoded through levels of
    ///        [dev.hardwood.internal.reader.batch.NestedColumnBatch]; `null` for a column read's holders
    /// @param filters the filter fragment of each flat decoded column, `null` for a column without
    ///        one; `null` for none
    /// @throws IllegalStateException if the read has started already
    /// @throws IOException if the first file cannot be read as its row groups are listed
    public ReadEngine start(List<NestedLevelComputer.Layers> layers,
                            boolean fixedListFastPathEnabled,
                            int batchSize, long budgetRows, List<BatchHolders> holders,
                            ColumnBatchMatcher[] filters)
            throws IOException {
        if (started) {
            throw new IllegalStateException("The read has started already");
        }
        started = true;
        ReadEngine engine = new ReadEngine(this, layers, fixedListFastPathEnabled, batchSize,
                budgetRows, holders, filters, () -> tracking.closed(this));
        tracking.started(this, engine);
        return engine;
    }

    FileMetadataCache files() {
        return files;
    }

    HardwoodContextImpl context() {
        return context;
    }

    FileSchema schema() {
        return schema;
    }

    InputFile file() {
        return file;
    }

    ReadProjection projection() {
        return projection;
    }

    ResolvedPredicate filter() {
        return filter;
    }

    long limit() {
        return limit;
    }

    SkipLanding landing() {
        return landing;
    }

    public RowGroupPruning.DecodedBounds decodedBounds() {
        return pruning.decodedBounds();
    }

    RowGroupPruning pruning() {
        return pruning;
    }

    SchemaCompatibility compatibility() {
        return compatibility;
    }

    FileColumnOrdinals firstOrdinals() {
        return firstOrdinals;
    }

    RowGroupPruning.FilteredRowGroups firstKept() {
        return firstKept;
    }

    /// Where a read's skip lands: the row group holding the first row the skip leaves, the rows of
    /// it before that row, and whether that row group's plan masks them out; where it cannot, the
    /// reader drops them ([#leadingRows]). A read without a skip lands at the first row group of
    /// the first file, with no leading rows.
    ///
    /// @param file the index of the row group's file in the read
    /// @param rowGroup the row group's index among its file's row groups the read lists
    /// @param leading the rows of the row group before the skip's end
    /// @param masked whether the row group's plan masks out `leading`
    record SkipLanding(int file, int rowGroup, long leading, boolean masked) {

        /// The rows the row group's plan masks out before the skip's end, `0` where it masks none.
        long maskedRows() {
            return masked ? leading : 0;
        }
    }
}
