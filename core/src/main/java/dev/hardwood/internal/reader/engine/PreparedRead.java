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
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.reader.plan.RowGroupPruning;
import dev.hardwood.internal.reader.plan.RowOptions;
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
    /// whether the read reports the index of each row in its file
    private final RowOptions rowOptions;
    private boolean started;

    private PreparedRead(FileMetadataCache files, HardwoodContextImpl context, Tracking tracking, FileSchema schema,
                         InputFile file, ReadProjection projection, ResolvedPredicate filter, long limit,
                         RowGroupPruning pruning, SchemaCompatibility compatibility, FileColumnOrdinals firstOrdinals,
                         List<RowGroup> sizingGroups, RowGroupPruning.FilteredRowGroups firstKept, SkipLanding landing,
                         RowOptions rowOptions) {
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
        this.rowOptions = rowOptions;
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
    /// @param rowOptions what the read does with the indexes of the rows in their file
    /// @throws IOException the failure of a footer of a file the skip reaches, read on the caller's
    ///         thread
    /// @throws UnsupportedOperationException if the read leaves rows out of a repeated column without
    ///         an OffsetIndex
    /// @throws IllegalStateException on a thread of `context`'s own pool, whose read would wait for
    ///         the jobs it holds up
    public static PreparedRead prepare(FileMetadataCache files, HardwoodContextImpl context, Tracking tracking,
                                       FileSchema schema, List<RowGroup> rowGroups, ReadProjection projection,
                                       ResolvedPredicate filter, boolean metadataFiltering, long limit, long skip,
                                       RowOptions rowOptions)
            throws IOException {
        context.requireOffPool();
        List<RowGroup> first = rowGroups != null ? rowGroups : files.getFileMetaData(0).rowGroups();
        InputFile file = files.preparedInputFile(0);
        FileMetadataCache.PreparedFile firstFile = files.getFile(0);
        // Only an unfiltered read counts physical rows. Locate its window by row counts before
        // walking any chunks. A multi-file skip still has to carry across footer boundaries.
        int start = 0;
        if (filter == null && limit > 0 && files.inputFiles().size() == 1) {
            while (start < first.size() && skip >= first.get(start).numRows()) {
                skip -= first.get(start).numRows();
                start++;
            }
            int end = start;
            long remaining = limit;
            while (end < first.size() && remaining > 0) {
                remaining -= first.get(end).numRows() - (end == start ? skip : 0);
                end++;
            }
            if (start != 0 || end != first.size()) {
                first = first.subList(start, end);
            }
        }
        SchemaCompatibility.validateFirstFile(file, schema, firstFile.unreadableGroups(),
                projection.decoded(), first, start);
        if (rowOptions.excluded() != null) {
            if (!takesMasks(schema, projection.decoded(), first)) {
                throw new UnsupportedOperationException(ExceptionContext.filePrefix(file.name())
                        + "excludeRows needs an offset index for every repeated column it reads");
            }
        }
        RowGroupPruning pruning = new RowGroupPruning(context, filter, metadataFiltering);
        SchemaCompatibility compatibility = new SchemaCompatibility(projection.decoded(), filter);
        FileColumnOrdinals firstOrdinals = FileColumnOrdinals.identity(schema.getColumnCount(), filter,
                firstFile.boundsReadability());
        RowGroupPruning.FilteredRowGroups firstKept = pruning.filterRowGroups(first, file, firstOrdinals, start);
        return new PreparedRead(files, context, tracking, schema, file, projection, filter, limit, pruning,
                compatibility, firstOrdinals, first, firstKept,
                land(files, schema, first, projection.decoded(), skip, start), rowOptions);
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

    /// Whether the plan of `rg`, a row group of the first file, can mask out rows
    /// ([UnitPlan#takesMask]).
    private static boolean takesMask(FileSchema schema, ProjectedSchema decoded, RowGroup rg) {
        ColumnSchema[] columns = new ColumnSchema[decoded.getProjectedColumnCount()];
        ColumnChunk[] chunks = new ColumnChunk[columns.length];
        for (int c = 0; c < columns.length; c++) {
            columns[c] = schema.getColumn(decoded.toOriginalIndex(c));
            chunks[c] = rg.columns().get(columns[c].columnIndex());
        }
        return UnitPlan.takesMask(columns, chunks);
    }

    /// Whether the plan of each of `rowGroups`, of the first file, can mask out rows, as a read that
    /// leaves rows out needs. A row group without rows is not planned.
    public static boolean takesMasks(FileSchema schema, ProjectedSchema decoded, List<RowGroup> rowGroups) {
        for (RowGroup rowGroup : rowGroups) {
            if (rowGroup.numRows() > 0 && !takesMask(schema, decoded, rowGroup)) {
                return false;
            }
        }
        return true;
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

    /// Whether the read reports the index of each row in its file.
    public boolean rowIndexes() {
        return rowOptions.reported();
    }

    RowOptions rowOptions() {
        return rowOptions;
    }

    SkipLanding landing() {
        return landing;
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
