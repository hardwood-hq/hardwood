/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.NestedBatch;
import dev.hardwood.internal.reader.batch.NestedIndexMode;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Row reader for nested schemas.
///
/// Consumes [NestedBatch] objects with nested fields (definition levels,
/// repetition levels, record offsets) and delegates typed accessors to
/// [NestedBatchDataView]. Index structures are computed as each column's cell completes
/// ([dev.hardwood.internal.reader.pipeline.NestedFill]), before it is published.
public final class NestedRowReader implements FileAwareRowReader {

    /// The read this reader consumes, whose steps' selections it serves. No column reader owns
    /// the read, so this reader closes it, which is also what stops the owning
    /// [dev.hardwood.reader.ParquetFileReader] tracking it.
    private final ColumnScan scan;
    /// Backs the accessors. It spans the payload projection alone, so a predicate column
    /// outside the projection is not reachable through it at any depth.
    private final NestedBatchDataView dataView;
    /// The payload columns' schemas and current batches: the leading
    /// [ReadProjection#payloadColumnCount()] of the decoded ones.
    private final ColumnSchema[] payloadSchemas;
    private final NestedBatch[] payloadBatches;

    /// File name from the current batch — used for exception enrichment
    private String currentFileName;
    private int rowIndex = -1;
    /// The exclusive end of the rows the plain cursor serves: the end of the current step's
    /// selection while every record of it is selected, the end of the current run of selected
    /// rows while a filter's bitmap selects them, and `0` once the read is exhausted, as on
    /// [FlatRowReader].
    private int plainLimit;
    private boolean exhausted;
    /// The bitmap of the current step's selection ([ColumnScan#selectionWords()]), `null`
    /// where it selects every row of its range.
    private long[] selectionWords;
    /// The exclusive end of the current step's selection.
    private int selectionTo;
    /// The next selected row, which [#hasNextSlow] found and [#nextSlow] moves to; `-1` for none.
    private int pendingRowIndex = -1;
    /// The exclusive end of the run of selected rows that starts at [#pendingRowIndex].
    private int pendingRunEnd;

    private NestedRowReader(ColumnScan scan, FileSchema fileSchema, ProjectedSchema payload,
                            NestedBatchDataView dataView) {
        this.scan = scan;
        this.dataView = dataView;
        int payloadCount = payload.getProjectedColumnCount();
        this.payloadSchemas = new ColumnSchema[payloadCount];
        this.payloadBatches = new NestedBatch[payloadCount];
        for (int i = 0; i < payloadCount; i++) {
            payloadSchemas[i] = fileSchema.getColumn(payload.toOriginalIndex(i));
        }
    }

    /// Eagerly loads the first batch. Must be called after construction.
    void initialize() throws IOException {
        loadNextBatch();
    }

    // ==================== Factory ====================

    /// Creates a [RowReader] over a read the [ReadEngine] drives: the read's columns, each decoded
    /// through levels, publish into the reader's recycling exchanges, and the reader is
    /// initialized. When a filter is present, the scan's selection evaluates it a record at a
    /// time over each batch.
    ///
    /// @param read the prepared read, which this starts
    /// @param schema the file schema
    /// @param layers the layers of each of `schema`'s columns ([NestedLevelComputer#computeLayers])
    /// @param projection the exposed and decoded columns
    /// @param context the hardwood context
    /// @param fixedListFastPathEnabled whether the fixed-size-list read fast path may engage
    /// @param filter resolved predicate, or `null` for no filtering
    /// @param maxRows maximum rows (0 = unlimited). Without a filter this caps scanned
    ///                rows in the read's batch plan. With a filter it caps *matching*
    ///                rows (SQL LIMIT): the plan holds it over the row groups statistics
    ///                prove match in full, and the scan counts matches from the first
    ///                row group they do not.
    /// @param batchSize records per batch, already resolved by the caller
    /// @param budgetRows the rows of the read's batch byte budget
    ///         ([dev.hardwood.internal.reader.plan.BatchSizing#readAheadBudgetRows])
    /// @return a [NestedRowReader]
    public static RowReader create(PreparedRead read,
                            FileSchema schema,
                            NestedLevelComputer.Layers[] layers,
                            ReadProjection projection,
                            HardwoodContextImpl context,
                            boolean fixedListFastPathEnabled,
                            ResolvedPredicate filter,
                            long maxRows,
                            int batchSize,
                            long budgetRows) throws IOException {
        ProjectedSchema decoded = projection.decoded();
        int projectedColumnCount = decoded.getProjectedColumnCount();

        // The views and the matcher are built from the schema alone, and the views reject
        // what the reader cannot assemble (a shredded Variant `typed_value` of a type the
        // shredding spec does not allow), so they are built before any column starts: a failure
        // here leaves no column running.
        NestedBatchDataView dataView;
        SelectionEngine selection;
        try {
            dataView = new NestedBatchDataView(schema, projection.payload());
            // The matcher is tested against a view of the predicate columns rather than the
            // reader itself, whose accessors reach the projected columns alone; the batches
            // carry their element validity.
            selection = filter != null
                    ? SelectionEngine.create(schema, decoded, filter, null, p -> true, false, batchSize)
                    : null;
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(read.referenceFileName(), e);
        }

        // With a row-level filter, `maxRows` caps *matching* rows (SQL LIMIT). The
        // batch plan still takes it — it holds it only while statistics prove every row
        // of the row groups it reaches matches, and drops it at the first row group that
        // is not proven, from where the scan counts matches instead.
        //
        // Nothing here asks a question about the read as a whole, so nothing here plans
        // beyond the first file: statistics reach the scan per row group, on
        // NestedBatch.filterAlwaysMatches (see #1107).
        BatchExchange[] buffers = new BatchExchange[projectedColumnCount];
        List<NestedLevelComputer.Layers> columnLayers = new ArrayList<>(projectedColumnCount);
        for (int i = 0; i < projectedColumnCount; i++) {
            int originalIndex = decoded.toOriginalIndex(i);
            // A batch's arrays are allocated for it when it is filled, so a holder comes without any.
            buffers[i] = BatchExchange.recycling(schema.getColumn(originalIndex).name(), NestedBatch::new);
            columnLayers.add(NestedLevelComputer.layersOf(layers, schema.getColumn(originalIndex),
                    read.referenceFileName()));
        }
        ReadEngine engine = read.start(decoded, columnLayers, NestedIndexMode.ALL_ITEMS, fixedListFastPathEnabled,
                true, batchSize, budgetRows, new ArrayList<>(Arrays.asList(buffers)), null);
        // a build that fails once the read has started, its first batch's included, closes the read
        try {
            ColumnCursor[] cursors = new ColumnCursor[buffers.length];
            for (int i = 0; i < buffers.length; i++) {
                cursors[i] = ColumnCursor.of(buffers[i], true);
            }
            long limit = filter != null && maxRows != FlatRowReader.UNLIMITED ? maxRows : Long.MAX_VALUE;
            ColumnScan scan = new ColumnScan(cursors, projection.payloadColumnCount(), selection, engine, true, 0, limit);
            NestedRowReader reader = new NestedRowReader(scan, schema, projection.payload(), dataView);
            reader.initialize();
            return reader;
        }
        catch (IOException | RuntimeException | Error e) {
            engine.closeAfter(e);
            throw e;
        }
    }

    // ==================== Iteration ====================

    @Override
    public boolean hasNext() throws IOException {
        if (rowIndex + 1 < plainLimit) {
            return true;
        }
        return hasNextSlow();
    }

    /// Everything [#hasNext] does past the plain cursor: the next run of a filter's selection,
    /// and the next step once the current one is served.
    private boolean hasNextSlow() throws IOException {
        if (exhausted) {
            return false;
        }
        while (true) {
            if (selectionWords != null) {
                if (pendingRowIndex >= 0) {
                    return true;
                }
                int next = BitmapWords.nextSetBit(selectionWords, rowIndex + 1, selectionTo);
                if (next >= 0) {
                    pendingRowIndex = next;
                    pendingRunEnd = BitmapWords.runEnd(selectionWords, next, selectionTo);
                    return true;
                }
            }
            if (!loadNextBatch()) {
                return false;
            }
            if (selectionWords == null) {
                // every step the scan holds returns a record
                return true;
            }
        }
    }

    @Override
    public void next() throws IOException {
        int next = rowIndex + 1;
        if (next < plainLimit) {
            rowIndex = next;
            dataView.setRowIndex(next);
            return;
        }
        nextSlow();
    }

    /// Moves to the row [#hasNextSlow] found, and hands the rest of its run to the plain cursor.
    /// Fails early on an unguarded `next()` past the rows served rather than letting `rowIndex`
    /// point at a row the selection left out, or into the capacity tail and expose phantom or
    /// stale rows.
    private void nextSlow() {
        if (pendingRowIndex < 0) {
            throw new NoSuchElementException(selectionWords != null
                    ? "No matching row available. Call hasNext() first."
                    : "No row available. Call hasNext() first.");
        }
        rowIndex = pendingRowIndex;
        plainLimit = pendingRunEnd;
        pendingRowIndex = -1;
        dataView.setRowIndex(rowIndex);
    }

    // ==================== Batch Loading ====================

    /// Advances the scan to its next step and points the accessors at its payload batches. The
    /// scan hands the previous step's batches back to their exchanges first.
    ///
    /// @return `false` at the end of the read
    /// @throws java.io.InterruptedIOException if the thread is interrupted while it waits for a batch
    /// @throws IllegalStateException if the read is closed, or the columns' batches do not follow
    ///         one batch plan
    private boolean loadNextBatch() throws IOException {
        // A failed advance leaves no selection to walk, so a retried hasNext() reaches the scan,
        // which raises the failure again, rather than walk a bitmap the scan has recycled.
        plainLimit = 0;
        pendingRowIndex = -1;
        selectionWords = null;
        selectionTo = 0;
        if (exhausted) {
            return false;
        }
        if (payloadBatches.length == 0 || !scan.advance()) {
            // A projection of groups without a column reads as no rows, as one without a
            // field does on the flat path
            exhausted = true;
            return false;
        }
        for (int i = 0; i < payloadBatches.length; i++) {
            payloadBatches[i] = scan.cursor(i).nestedBatch();
        }
        // Index structures are pre-computed by the cells' fill — just assemble the view
        currentFileName = payloadBatches[0].fileName;
        dataView.setBatchData(payloadBatches, payloadSchemas, currentFileName);
        selectionWords = scan.selectionWords();
        selectionTo = scan.selectionTo();
        rowIndex = scan.selectionFrom() - 1;
        plainLimit = selectionWords == null ? selectionTo : 0;
        return true;
    }

    // ==================== Accessors (delegate to NestedBatchDataView) ====================

    @Override public String currentFileName() { return currentFileName; }

    @Override public boolean isNull(int i) { return dataView.isNull(i); }
    @Override public boolean isNull(String name) { return dataView.isNull(name); }

    @Override public int getInt(int i) { return dataView.getInt(i); }
    @Override public int getInt(String name) { return dataView.getInt(name); }
    @Override public long getLong(int i) { return dataView.getLong(i); }
    @Override public long getLong(String name) { return dataView.getLong(name); }
    @Override public float getFloat(int i) { return dataView.getFloat(i); }
    @Override public float getFloat(String name) { return dataView.getFloat(name); }
    @Override public double getDouble(int i) { return dataView.getDouble(i); }
    @Override public double getDouble(String name) { return dataView.getDouble(name); }
    @Override public boolean getBoolean(int i) { return dataView.getBoolean(i); }
    @Override public boolean getBoolean(String name) { return dataView.getBoolean(name); }

    @Override public String getString(int i) { return dataView.getString(i); }
    @Override public String getString(String name) { return dataView.getString(name); }
    @Override public byte[] getBinary(int i) { return dataView.getBinary(i); }
    @Override public byte[] getBinary(String name) { return dataView.getBinary(name); }
    @Override public LocalDate getDate(int i) { return dataView.getDate(i); }
    @Override public LocalDate getDate(String name) { return dataView.getDate(name); }
    @Override public LocalTime getTime(int i) { return dataView.getTime(i); }
    @Override public LocalTime getTime(String name) { return dataView.getTime(name); }
    @Override public Instant getTimestamp(int i) { return dataView.getTimestamp(i); }
    @Override public Instant getTimestamp(String name) { return dataView.getTimestamp(name); }
    @Override public LocalDateTime getLocalTimestamp(int i) { return dataView.getLocalTimestamp(i); }
    @Override public LocalDateTime getLocalTimestamp(String name) { return dataView.getLocalTimestamp(name); }
    @Override public BigDecimal getDecimal(int i) { return dataView.getDecimal(i); }
    @Override public BigDecimal getDecimal(String name) { return dataView.getDecimal(name); }
    @Override public UUID getUuid(int i) { return dataView.getUuid(i); }
    @Override public UUID getUuid(String name) { return dataView.getUuid(name); }

    @Override public PqInterval getInterval(int i) { return dataView.getInterval(i); }
    @Override public PqInterval getInterval(String name) { return dataView.getInterval(name); }

    @Override public Object getValue(int i) { return dataView.getValue(i); }
    @Override public Object getValue(String name) { return dataView.getValue(name); }
    @Override public Object getRawValue(int i) { return dataView.getRawValue(i); }
    @Override public Object getRawValue(String name) { return dataView.getRawValue(name); }

    @Override public PqStruct getStruct(String name) { return dataView.getStruct(name); }
    @Override public PqStruct getStruct(int i) { return dataView.getStruct(i); }
    @Override public PqList getList(String name) { return dataView.getList(name); }
    @Override public PqList getList(int i) { return dataView.getList(i); }
    @Override public PqMap getMap(String name) { return dataView.getMap(name); }
    @Override public PqMap getMap(int i) { return dataView.getMap(i); }
    @Override public PqVariant getVariant(String name) { return dataView.getVariant(name); }
    @Override public PqVariant getVariant(int i) { return dataView.getVariant(i); }
    @Override public PqFile getFile(String name) { return dataView.getFile(name); }
    @Override public PqFile getFile(int i) { return dataView.getFile(i); }

    // ==================== Metadata ====================

    @Override
    public int getFieldCount() {
        return dataView.getFieldCount();
    }

    @Override
    public String getFieldName(int index) {
        return dataView.getFieldName(index);
    }

    // ==================== Close ====================

    /// Closes the scan, which closes the read. Idempotent.
    @Override
    public void close() throws IOException {
        scan.close();
    }

}
