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
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.reader.plan.BatchSizing;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.internal.util.InternedNameMap;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// The row reader, for every projection.
///
/// This is a `final` class with all hot-path methods defined directly (not inherited),
/// giving the JIT a single concrete class with monomorphic call sites. Supports all
/// primitive types, logical type conversions (date, time, timestamp, decimal, UUID,
/// string), and both name-based and index-based access.
///
/// Each column is decoded as its own repetition asks: a column without repetition flat, one value
/// per row, and one with repetition through levels. Accessors address the projection's top-level
/// fields. A primitive that does not repeat holds one value per row and is read from its
/// column's batch arrays at the row index. Every other field (a struct, a `FILE` group, a
/// Variant, a list, a map or a repeated field) is read through [FlyweightFields], over the
/// current batch's columns as the flyweights read them: a non-repeated column at the row and a
/// repeated one through its real view. Such a field's own nullness, the validity of its layer,
/// sits in the same slot a primitive's validity takes, so [#isNull(int)] reads both the same
/// way.
public final class RowReaderImpl implements FileAwareRowReader {

    /// Sentinel for "every leaf in the batch is present" — replaces the
    /// nullable validity reference on the hot path so the per-row check
    /// stays a single word load + mask. Sized for the largest batch
    /// [BatchSizing] will produce, so any in-range row index reads as
    /// present. Set-bit-= -present polarity, matching [FlatColumnBatch#validity].
    static final long[] ALL_PRESENT = allOnes();

    private static long[] allOnes() {
        long[] words = new long[(BatchSizing.MAX_BATCH + 63) >>> 6];
        Arrays.fill(words, ~0L);
        return words;
    }

    /// The read this reader consumes, whose batches' selections it serves. No column reader owns
    /// the read, so this reader closes it, which is also what stops the owning
    /// [dev.hardwood.reader.ParquetFileReader] tracking it.
    private final BatchCursor cursor;
    private final int payloadCount;

    /// The field position of each column of the caller's projection (see
    /// [ReadProjection#payload()]) that is a top-level primitive, by decoded index; `-1` for a
    /// column below a struct. The payload's columns lead the decoded ones, and the accessor state
    /// below spans them alone, so no accessor reaches a column a predicate added.
    private final int[] fieldOfColumn;
    private final InternedNameMap nameToIndex;
    private final String[] fieldNames;
    private final ColumnSchema[] columnSchemas;
    /// The form each primitive field's values take in the read's batches, `null` for a struct
    /// field: which typed slot holds them.
    private final BatchValueForm[] forms;
    /// The [LeafKind] of each field, classified once from its column's physical type and
    /// annotation, which [#getValue(int)] decodes by; [LeafKind#GROUP] for a group field.
    private final LeafKind[] kinds;
    /// The object accessors each field answers ([LogicalAccessorKind#objectReads]), `0` for a group
    /// field, classified once from its column's physical type and annotation as [#kinds] is: the
    /// test every object accessor makes ahead of its null test.
    private final int[] objectReads;

    // Hot fields — directly owned, no inheritance, indexed by field position.
    // `flatValidity[field]` is a packed bitmap (set bit = present); the
    // per-row check is `(flatValidity[field][row >>> 6] & (1L << row)) != 0L`.
    // When every value of the field in the current batch is present, the
    // slot points to [#ALL_PRESENT] so the per-row check needs no null guard.
    private final long[][] flatValidity;
    // Each primitive field's batch values sit in the slot of their own type, and the other slots
    // are `null`; a struct field leaves every slot `null`. The primitive accessors read through
    // these without a cast, and fail on the `null`; the rest reach them through [#valuesOf].
    private final int[][] intValues;
    private final long[][] longValues;
    private final float[][] floatValues;
    private final double[][] doubleValues;
    private final boolean[][] booleanValues;
    private final BinaryBatchValues[] binaryValues;
    /// Each primitive field's values in the current batch, whichever array holds them, `null` for a
    /// struct field: what the generic and raw reads start from.
    private final Object[] fieldValues;

    /// Reads every top-level field that is not a primitive read at the row index (a struct, a
    /// `FILE` group, a Variant, a list, a map or a repeated field) through flyweights, over the
    /// current batch's column batches; `null` when the projection holds none.
    private final FlyweightFields flyweightFields;
    /// Per field, its descriptor where [#flyweightFields] reads it, else `null`. Such a field's
    /// validity slot holds the validity of its layer over the batch's rows, which the batch
    /// carries.
    private final TopLevelFieldMap.FieldDesc[] groupDescs;
    /// The current batch as the flyweights read it, `null` without a group field; what
    /// [#getStruct(int)] builds a struct's flyweight over directly.
    private HeldBatch heldBatch;
    /// Per payload column, whether it does not repeat and lies below a group field, so a value
    /// held past `next()` reads its arrays: they are taken off the holder before it is handed
    /// back.
    private final boolean[] heldFlat;
    private final ColumnSchema[] payloadSchemas;
    private final DecodedColumnBatch[] payloadBatches;
    /// The current row's place in the batch, not its index in the file ([#getRowIndex]); `-1` while
    /// there is no current row: before the first `next()`, from the moment
    /// `hasNext()` moves to another batch, and once the read is exhausted. A batch the plain loop
    /// serves from its first row starts at `-1` anyway; one whose first row is past it (a skip, a
    /// filter's selection) parks that row for [#nextSlow]. The primitive accessors test it against
    /// `0`, the group accessors once their type test has passed ([#flyweightFieldsAtRow]).
    /// [#isNull(int)], which the object accessors go through, makes no test of its own: at `-1` its
    /// validity read is out of bounds, since `-1 >>> 6` lies past every validity array.
    private int rowIndex = -1;
    /// The exclusive end of the rows the plain loop serves: the end of the current batch's
    /// selection while every record of it is selected, the end of the current run of selected
    /// rows while a filter's bitmap selects them (between runs, the end of the last one, which
    /// the row index has reached), and `0` once the read is exhausted. [#hasNext] and [#next]
    /// compare against it and nothing else, so the row loop of an unfiltered read, of a batch
    /// statistics proved, or of a run of matches compiles to a bound check: every per-batch
    /// and per-run decision stays out of line in [#hasNextSlow] and [#nextSlow], which run
    /// once per run rather than once per row.
    private int plainLimit;
    private boolean exhausted;
    /// The bitmap of the current batch's selection ([ColumnBatches#selectionWords()]), `null`
    /// where it selects every row of its range, which the plain loop then serves whole.
    private long[] selectionWords;
    /// The exclusive end of the current batch's selection.
    private int selectionTo;
    /// The next selected row, which [#hasNextSlow] found and [#nextSlow] moves to; `-1` for none.
    private int pendingRowIndex = -1;
    /// The exclusive end of the run of selected rows in [#selectionWords] that starts at
    /// [#pendingRowIndex]; [#nextSlow] hands the run to the plain loop.
    private int pendingRunEnd;

    // File name from the current batch — used for exception enrichment
    private String currentFileName;

    private RowReaderImpl(BatchCursor cursor, FileSchema fileSchema, ProjectedSchema payload,
                          FlyweightFields flyweightFields, boolean[] heldFlat) {
        this.cursor = cursor;
        this.flyweightFields = flyweightFields;
        this.heldFlat = heldFlat;
        this.currentFileName = cursor.fileName();

        // Cache each field's name and metadata, for the exposed fields only
        int[] fieldIndices = payload.getProjectedFieldIndices();
        List<SchemaNode> rootChildren = fileSchema.getRootNode().children();
        int fieldCount = fieldIndices.length;
        this.intValues = new int[fieldCount][];
        this.longValues = new long[fieldCount][];
        this.floatValues = new float[fieldCount][];
        this.doubleValues = new double[fieldCount][];
        this.booleanValues = new boolean[fieldCount][];
        this.binaryValues = new BinaryBatchValues[fieldCount];
        this.fieldValues = new Object[fieldCount];
        this.flatValidity = new long[fieldCount][];
        this.payloadCount = payload.getProjectedColumnCount();
        this.fieldOfColumn = new int[payloadCount];
        Arrays.fill(fieldOfColumn, -1);
        this.fieldNames = new String[fieldCount];
        this.columnSchemas = new ColumnSchema[fieldCount];
        this.forms = new BatchValueForm[fieldCount];
        this.kinds = new LeafKind[fieldCount];
        this.objectReads = new int[fieldCount];
        this.groupDescs = new TopLevelFieldMap.FieldDesc[fieldCount];
        this.payloadSchemas = new ColumnSchema[payloadCount];
        this.payloadBatches = new DecodedColumnBatch[payloadCount];
        for (int i = 0; i < payloadCount; i++) {
            payloadSchemas[i] = fileSchema.getColumn(payload.toOriginalIndex(i));
        }
        for (int field = 0; field < fieldCount; field++) {
            SchemaNode node = rootChildren.get(fieldIndices[field]);
            fieldNames[field] = node.name();
            if (readsAtRow(node)) {
                SchemaNode.PrimitiveNode primitive = (SchemaNode.PrimitiveNode) node;
                ColumnSchema col = fileSchema.getColumn(primitive.columnIndex());
                fieldOfColumn[payload.toProjectedIndex(primitive.columnIndex())] = field;
                columnSchemas[field] = col;
                forms[field] = BatchValueForm.ofRead(col);
                kinds[field] = LeafKind.of(col);
                objectReads[field] = LogicalAccessorKind.objectReads(col.type(), col.logicalType());
            }
            else {
                kinds[field] = LeafKind.GROUP;
                groupDescs[field] = flyweightFields.fieldDesc(field);
            }
            // a validity array before the first batch too, so that isNull fails on the row index
            flatValidity[field] = ALL_PRESENT;
        }
        this.nameToIndex = new InternedNameMap(fieldNames);
    }

    /// Eagerly loads the first batch. Must be called after construction.
    public void initialize() throws IOException {
        loadNextBatch();
    }

    // ==================== Factory ====================

    /// Creates a [RowReader] over a read the [ReadEngine] drives, set up as a column read is
    /// ([BatchCursor#open]) but for the reader it serves: its columns fill batches of holders
    /// the reader hands every flat batch back to, each decoded as its own repetition asks, and run their filter fragments, and the
    /// reader is initialized. A filter is installed on whichever path can carry it — per batch by
    /// the batch matchers, per record otherwise — which is decided by the predicate's shape alone,
    /// never by what a file holds.
    ///
    /// @param read the prepared read, which this starts
    /// @param schema the file schema
    /// @param layers the layers of each of `schema`'s columns ([NestedLevelComputer#computeLayers])
    /// @param projection the exposed and decoded columns
    /// @param fixedListFastPathEnabled whether the fixed-size-list read fast path may engage
    /// @param filter resolved predicate, or `null` for no filtering
    /// @param drop the rows after the filter the reader drops before the first it returns
    /// @param limit the rows after the drop the reader returns at most, `Long.MAX_VALUE` for no
    ///        limit; the read's batch plan holds the row limit too, over the row groups statistics
    ///        prove match in full where the read is filtered
    /// @param batchSize the read's batch capacity
    /// @param budgetRows the rows of the read's batch byte budget, which bound its read-ahead
    ///                   ([BatchSizing#readAheadBudgetRows])
    /// @return a [RowReaderImpl]
    public static RowReader create(PreparedRead read,
                                   FileSchema schema,
                                   NestedLevelComputer.Layers[] layers,
                                   ReadProjection projection,
                                   boolean fixedListFastPathEnabled,
                                   ResolvedPredicate filter,
                                   long drop,
                                   long limit,
                                   int batchSize,
                                   long budgetRows) throws IOException {
        ProjectedSchema decoded = projection.decoded();
        ProjectedSchema payload = projection.payload();
        FlyweightFields flyweightFields;
        // The group fields are built from the schema alone, and they reject what the reader
        // cannot assemble (a shredded Variant `typed_value` of a type the shredding spec does not
        // allow), so they are built before any column starts: a failure here leaves no column
        // running.
        try {
            flyweightFields = hasGroupField(schema, payload) ? new FlyweightFields(schema, layers, payload) : null;
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(read.referenceFileName(), e);
        }
        int columnCount = decoded.getProjectedColumnCount();
        boolean[] carriesLayers = new boolean[columnCount];
        boolean[] heldFlat = new boolean[payload.getProjectedColumnCount()];
        for (int i = 0; i < columnCount; i++) {
            ColumnSchema column = schema.getColumn(decoded.toOriginalIndex(i));
            if (ColumnCursor.repeats(column)) {
                continue;
            }
            // A column below a top-level group is read by a flyweight; a filter-only column lies
            // past the payload, and no field reaches it
            if (i >= heldFlat.length || column.fieldPath().elements().size() == 1) {
                continue;
            }
            heldFlat[i] = true;
            // The leaves a flyweight reads a layer's validity from carry it, which the task
            // completing a batch derives from their definition levels
            carriesLayers[i] = ColumnCursor.keepsDefinitionLevels(column) && flyweightFields.carriesLayers(i);
        }
        BatchCursor cursor = BatchCursor.open(read, BatchCursor.Reader.ROWS, fixedListFastPathEnabled, schema, layers,
                projection, carriesLayers, heldFlat, filter, batchSize, budgetRows,
                drop, limit);
        // a build that fails once the read has started, its first batch's included, closes the read
        try {
            RowReaderImpl reader = new RowReaderImpl(cursor, schema, payload, flyweightFields, heldFlat);
            reader.initialize();
            return reader;
        }
        catch (IOException | RuntimeException | Error e) {
            cursor.closeAfter(e);
            throw e;
        }
    }

    /// Whether the top-level field `node` is read at the row index from the reader's own slots: a
    /// primitive that does not repeat, which holds one value per row. Every other field (a
    /// struct, a `FILE` group, a Variant, a list, a map or a repeated field) is read through
    /// [FlyweightFields].
    private static boolean readsAtRow(SchemaNode node) {
        return node instanceof SchemaNode.PrimitiveNode primitive
                && primitive.repetitionType() != RepetitionType.REPEATED;
    }

    /// Whether some top-level field of `payload` is read through [FlyweightFields].
    private static boolean hasGroupField(FileSchema schema, ProjectedSchema payload) {
        List<SchemaNode> rootChildren = schema.getRootNode().children();
        for (int fieldIndex : payload.getProjectedFieldIndices()) {
            if (!readsAtRow(rootChildren.get(fieldIndex))) {
                return true;
            }
        }
        return false;
    }

    // ==================== Iteration ====================

    @Override
    public boolean hasNext() throws IOException {
        if (rowIndex + 1 < plainLimit) {
            return true;
        }
        return hasNextSlow();
    }

    /// Everything [#hasNext] does past the plain loop: the row a batch parks for [#nextSlow], the
    /// next run of a filter's selection, and the next batch once the current one is served.
    private boolean hasNextSlow() throws IOException {
        if (exhausted) {
            return false;
        }
        while (true) {
            if (pendingRowIndex >= 0) {
                return true;
            }
            if (selectionWords != null) {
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
                // every batch the cursor holds returns a record
                return true;
            }
        }
    }

    @Override
    public void next() throws IOException {
        int next = rowIndex + 1;
        if (next < plainLimit) {
            rowIndex = next;
            return;
        }
        nextSlow();
    }

    /// Moves to the row [#hasNextSlow] found, and hands the rest of its run to the plain loop.
    /// Fails early on an unguarded `next()` past the rows served: without this bound `rowIndex`
    /// would walk into rows the selection left out, or into the capacity tail, where an
    /// all-present column's [#ALL_PRESENT] sentinel lets the accessor return phantom or stale
    /// values instead of throwing.
    private void nextSlow() {
        if (pendingRowIndex < 0) {
            throw new NoSuchElementException(selectionWords != null
                    ? "No matching row available. Call hasNext() first."
                    : "No row available. Call hasNext() first.");
        }
        rowIndex = pendingRowIndex;
        plainLimit = pendingRunEnd;
        pendingRowIndex = -1;
    }

    // ==================== Null Check ====================

    @Override
    public boolean isNull(int fieldIndex) {
        return (flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L;
    }

    @Override
    public boolean isNull(String name) {
        return isNull(resolveIndex(name));
    }

    // ==================== Primitive Accessors by Index ====================

    @Override
    public int getInt(int fieldIndex) {
        int[] values = intValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "an int");
        }
        if (rowIndex < 0) {
            throw noCurrentRow(fieldIndex);
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    @Override
    public long getLong(int fieldIndex) {
        long[] values = longValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "a long");
        }
        if (rowIndex < 0) {
            throw noCurrentRow(fieldIndex);
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    @Override
    public float getFloat(int fieldIndex) {
        float[] values = floatValues[fieldIndex];
        if (values != null) {
            if (rowIndex < 0) {
                throw noCurrentRow(fieldIndex);
            }
            if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
                throwNull(fieldIndex);
            }
            return values[rowIndex];
        }
        // A FLOAT16 is held widened to floats as a FLOAT is, so a column without floats is one the
        // caller has asked for a float it does not hold, or one read before the first row.
        ColumnSchema col = leaf(fieldIndex, "a float");
        if (col.type() != PhysicalType.FLOAT) {
            LogicalAccessorKind.requireFloat16(currentFileName, col.name(), col.type(), col.logicalType(),
                    LogicalAccessorKind.Surface.FIELD);
        }
        throw typeMismatch(fieldIndex, "a float");
    }

    @Override
    public double getDouble(int fieldIndex) {
        double[] values = doubleValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "a double");
        }
        if (rowIndex < 0) {
            throw noCurrentRow(fieldIndex);
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    @Override
    public boolean getBoolean(int fieldIndex) {
        boolean[] values = booleanValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "a boolean");
        }
        if (rowIndex < 0) {
            throw noCurrentRow(fieldIndex);
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    // ==================== Primitive Accessors by Name ====================

    @Override
    public int getInt(String name) {
        return getInt(resolveIndex(name));
    }

    @Override
    public long getLong(String name) {
        return getLong(resolveIndex(name));
    }

    @Override
    public float getFloat(String name) {
        return getFloat(resolveIndex(name));
    }

    @Override
    public double getDouble(String name) {
        return getDouble(resolveIndex(name));
    }

    @Override
    public boolean getBoolean(String name) {
        return getBoolean(resolveIndex(name));
    }

    // ==================== String / Binary ====================

    @Override
    public String getString(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_STRING, "a string");
        if (isNull(fieldIndex)) {
            return null;
        }
        return binaryValues[fieldIndex].stringAt(rowIndex);
    }

    @Override
    public String getString(String name) {
        return getString(resolveIndex(name));
    }

    @Override
    public byte[] getBinary(int fieldIndex) {
        // The bytes slot is the type test, as a primitive accessor's typed slot is: empty for a
        // column of another type, and for a FLOAT16, held widened to floats
        BinaryBatchValues values = binaryValues[fieldIndex];
        if (values == null) {
            return float16Bytes(fieldIndex);
        }
        if (isNull(fieldIndex)) {
            return null;
        }
        return values.byteArrayAt(rowIndex);
    }

    /// [#getBinary] of a field with no bytes slot, which only a `FLOAT16` answers.
    private byte[] float16Bytes(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_BYTES, "bytes");
        return isNull(fieldIndex) ? null : LeafDecoder.float16Bytes(floatValues[fieldIndex][rowIndex]);
    }

    @Override
    public byte[] getBinary(String name) {
        return getBinary(resolveIndex(name));
    }

    // ==================== Logical Type Accessors ====================

    @Override
    public LocalDate getDate(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_DATE, "a date");
        if (isNull(fieldIndex)) {
            return null;
        }
        return LeafDecoder.dateAt(intValues[fieldIndex], rowIndex);
    }

    @Override
    public LocalDate getDate(String name) {
        return getDate(resolveIndex(name));
    }

    @Override
    public LocalTime getTime(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_TIME, "a time");
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = columnSchemas[fieldIndex];
        try {
            return LeafDecoder.timeAt(valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public LocalTime getTime(String name) {
        return getTime(resolveIndex(name));
    }

    @Override
    public Instant getTimestamp(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_TIMESTAMP, "a timestamp");
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = columnSchemas[fieldIndex];
        try {
            return LeafDecoder.timestampAt(valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public Instant getTimestamp(String name) {
        return getTimestamp(resolveIndex(name));
    }

    @Override
    public LocalDateTime getLocalTimestamp(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_LOCAL_TIMESTAMP, "a local timestamp");
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = columnSchemas[fieldIndex];
        try {
            return LeafDecoder.localTimestampAt(valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public LocalDateTime getLocalTimestamp(String name) {
        return getLocalTimestamp(resolveIndex(name));
    }

    @Override
    public BigDecimal getDecimal(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_DECIMAL, "a decimal");
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = columnSchemas[fieldIndex];
        try {
            return LeafDecoder.decimalAt(valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public BigDecimal getDecimal(String name) {
        return getDecimal(resolveIndex(name));
    }

    @Override
    public UUID getUuid(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_UUID, "a UUID");
        if (isNull(fieldIndex)) {
            return null;
        }
        try {
            return binaryValues[fieldIndex].uuidAt(rowIndex);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public UUID getUuid(String name) {
        return getUuid(resolveIndex(name));
    }

    @Override
    public String currentFileName() {
        return currentFileName;
    }

    @Override
    public PqInterval getInterval(int fieldIndex) {
        requireObjectRead(fieldIndex, LogicalAccessorKind.AS_INTERVAL, "an interval");
        if (isNull(fieldIndex)) {
            return null;
        }
        try {
            return binaryValues[fieldIndex].intervalAt(rowIndex);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public PqInterval getInterval(String name) {
        return getInterval(resolveIndex(name));
    }

    // ==================== Generic Value ====================

    @Override
    public Object getValue(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        return switch (kinds[fieldIndex]) {
            // Dictionary-encoded UTF8/ENUM/JSON: return the interned String (one per chunk).
            case STRING -> binaryValues[fieldIndex].stringAt(rowIndex);
            case RAW -> rawValueUnchecked(fieldIndex);
            case GROUP -> groupAt(fieldIndex, true);
            case INT96_TIMESTAMP, DATE, TIME, INSTANT, LOCAL_TIMESTAMP, DECIMAL, UUID, INTERVAL, FLOAT16,
                 NARROW_INT, UNKNOWN -> decodedValue(fieldIndex);
        };
    }

    /// The decoded value of a leaf. A stored value its annotation does not admit fails naming the
    /// file and the column it was read from.
    private Object decodedValue(int fieldIndex) {
        try {
            return LeafDecoder.decode(kinds[fieldIndex], fieldValues[fieldIndex], rowIndex,
                    columnSchemas[fieldIndex]);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addReadContext(currentFileName, ExceptionContext.UNKNOWN_ROW_GROUP,
                    columnSchemas[fieldIndex].fieldPath().toString(), e);
        }
    }

    @Override
    public Object getValue(String name) {
        return getValue(resolveIndex(name));
    }

    @Override
    public Object getRawValue(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        return kinds[fieldIndex] == LeafKind.GROUP ? groupAt(fieldIndex, false) : rawValueUnchecked(fieldIndex);
    }

    /// Reads the raw column value at the current row, assuming the caller has
    /// already established the value is present (`!isNull(fieldIndex)`); the
    /// returned value is never `null`.
    private Object rawValueUnchecked(int fieldIndex) {
        return switch (forms[fieldIndex]) {
            case INT -> intValues[fieldIndex][rowIndex];
            case LONG -> longValues[fieldIndex][rowIndex];
            case FLOAT -> LeafDecoder.storedFloat(floatValues[fieldIndex][rowIndex], columnSchemas[fieldIndex]);
            case DOUBLE -> doubleValues[fieldIndex][rowIndex];
            case BOOLEAN -> booleanValues[fieldIndex][rowIndex];
            case BINARY -> binaryValues[fieldIndex].byteArrayAt(rowIndex);
        };
    }

    @Override
    public Object getRawValue(String name) {
        return getRawValue(resolveIndex(name));
    }

    // ==================== Nested ====================

    /// The value of the group field at `fieldIndex` in the current row, which the caller has
    /// established is present, decoded or raw.
    private Object groupAt(int fieldIndex, boolean decode) {
        return decode ? flyweightFields().getValue(fieldIndex) : flyweightFields().getRawValue(fieldIndex);
    }

    /// The group fields at the current row, for the list, map, Variant or `FILE` accessor of the
    /// field at `fieldIndex`, which has passed its type test. These accessors test the row index
    /// here, since their flyweights do not all fail at `-1` on their own (a Variant whose columns
    /// are all pruned reads as null), and here rather than in the accessor, which keeps each of
    /// them small enough for a caller to inline it.
    ///
    /// @throws IllegalStateException if there is no current row
    private FlyweightFields flyweightFieldsAtRow(int fieldIndex) {
        if (rowIndex < 0) {
            throw noCurrentRow(fieldIndex);
        }
        return flyweightFields();
    }

    /// The group fields at the current row.
    private FlyweightFields flyweightFields() {
        flyweightFields.setRowIndex(rowIndex);
        return flyweightFields;
    }

    @Override
    public PqStruct getStruct(String name) {
        return getStruct(resolveIndex(name));
    }

    @Override
    public PqStruct getStruct(int fieldIndex) {
        if (!(groupDescs[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.Struct struct)) {
            throw typeMismatch(fieldIndex, "a struct");
        }
        // built here rather than through the group fields: a struct read is the hot group read
        return isNull(fieldIndex) ? null : new PqStructImpl(heldBatch, struct, rowIndex);
    }

    @Override public PqList getList(String name) { return getList(resolveIndex(name)); }
    @Override public PqMap getMap(String name) { return getMap(resolveIndex(name)); }
    @Override public PqVariant getVariant(String name) { return getVariant(resolveIndex(name)); }
    @Override public PqFile getFile(String name) { return getFile(resolveIndex(name)); }

    @Override
    public PqList getList(int fieldIndex) {
        if (!(groupDescs[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.ListOf)) {
            throw typeMismatch(fieldIndex, "a list");
        }
        return flyweightFieldsAtRow(fieldIndex).getList(fieldIndex);
    }

    @Override
    public PqMap getMap(int fieldIndex) {
        if (!(groupDescs[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.MapOf)) {
            throw typeMismatch(fieldIndex, "a map");
        }
        return flyweightFieldsAtRow(fieldIndex).getMap(fieldIndex);
    }

    @Override
    public PqVariant getVariant(int fieldIndex) {
        if (!(groupDescs[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.Variant)) {
            throw typeMismatch(fieldIndex, "a variant");
        }
        return flyweightFieldsAtRow(fieldIndex).getVariant(fieldIndex);
    }

    @Override
    public PqFile getFile(int fieldIndex) {
        if (!(groupDescs[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.Struct struct)
                || !struct.schema().isFile()) {
            throw typeMismatch(fieldIndex, "a file");
        }
        return flyweightFieldsAtRow(fieldIndex).getFile(fieldIndex);
    }

    /// The leaf column of the primitive field at `fieldIndex`, for an accessor about to decode
    /// its value as `wanted`.
    ///
    /// @throws IllegalArgumentException if the field is a struct
    private ColumnSchema leaf(int fieldIndex, String wanted) {
        ColumnSchema col = columnSchemas[fieldIndex];
        if (col == null) {
            throw structMismatch(fieldIndex, wanted);
        }
        return col;
    }

    /// Refuses an object accessor reading `wanted`, one of the [LogicalAccessorKind] `AS_` bits
    /// `reads`, on a field that does not answer it, ahead of the null test: a leaf of another type, or a
    /// group, whose bits are none.
    private void requireObjectRead(int fieldIndex, int reads, String wanted) {
        if ((objectReads[fieldIndex] & reads) == 0) {
            throw objectMismatch(fieldIndex, wanted);
        }
    }

    private IllegalArgumentException objectMismatch(int fieldIndex, String wanted) {
        ColumnSchema col = columnSchemas[fieldIndex];
        if (col == null) {
            return structMismatch(fieldIndex, wanted);
        }
        return LogicalAccessorKind.mismatch(currentFileName, col.name(), col.type(), col.logicalType(), wanted,
                LogicalAccessorKind.Surface.FIELD);
    }

    private IllegalArgumentException structMismatch(int fieldIndex, String wanted) {
        return LogicalAccessorKind.fieldRejection(currentFileName, groupDescs[fieldIndex], wanted);
    }

    // ==================== Metadata ====================

    @Override
    public int getFieldCount() {
        return fieldNames.length;
    }

    @Override
    public String getFieldName(int index) {
        return fieldNames[checkedField(index)];
    }

    @Override
    public long getRowIndex() {
        long[] indexes = cursor.rowIndexes();
        if (rowIndex < 0) {
            throw RowMistakes.noCurrentRowFor(currentFileName, "getRowIndex()");
        }
        return indexes[rowIndex];
    }

    @Override
    public int getFileIndex() {
        if (rowIndex < 0) {
            throw RowMistakes.noCurrentRowFor(currentFileName, "getFileIndex()");
        }
        return cursor.fileIndex();
    }

    /// The failure of an accessor of the field at `fieldIndex` with no current row.
    private IllegalStateException noCurrentRow(int fieldIndex) {
        return RowMistakes.noCurrentRow(currentFileName, fieldNames[fieldIndex]);
    }

    /// Returns `index` once it is known to address a field of the projection.
    ///
    /// @throws IndexOutOfBoundsException if it does not
    private int checkedField(int index) {
        if (index < 0 || index >= fieldNames.length) {
            throw RowMistakes.projectionIndex(currentFileName, index, fieldNames.length);
        }
        return index;
    }

    // ==================== Batch Loading ====================

    /// Advances the cursor to its next batch, which this reader takes up ([#takeUp]).
    ///
    /// @return `false` at the end of the read
    /// @throws java.io.InterruptedIOException if the thread is interrupted while it waits for a batch
    /// @throws IllegalStateException if the read is closed, or the columns' batches do not follow
    ///         one batch plan
    private boolean loadNextBatch() throws IOException {
        dropBatch();
        if (!cursor.advance()) {
            exhausted = true;
            return false;
        }
        try {
            takeUp(cursor.batch());
        }
        catch (RuntimeException | Error e) {
            cursor.fail(e);
            throw e;
        }
        return true;
    }

    /// Points the accessors at the column batches of `batch`: the payload columns' arrays, and the
    /// struct state over them.
    ///
    /// @throws dev.hardwood.reader.ParquetReadException if two columns disagree on the structure of a list or map both
    ///         lie below
    private void takeUp(ColumnBatches batch) {
        currentFileName = batch.fileName();
        for (int i = 0; i < payloadCount; i++) {
            int field = fieldOfColumn[i];
            if (field >= 0) {
                // a top-level primitive at the position the projection requested it in; a leaf
                // below a struct is reached through the struct's flyweight
                FlatColumnBatch columnBatch = batch.flatBatch(i);
                installValues(field, columnBatch.values);
                flatValidity[field] = columnBatch.validity != null ? columnBatch.validity : ALL_PRESENT;
            }
        }
        if (flyweightFields != null) {
            for (int i = 0; i < payloadCount; i++) {
                payloadBatches[i] = batch.columnBatch(i);
            }
            flyweightFields.setBatchData(payloadBatches, payloadSchemas, currentFileName);
            heldBatch = flyweightFields.batch();
            for (int field = 0; field < groupDescs.length; field++) {
                if (groupDescs[field] != null) {
                    long[] validity = flyweightFields.validity(field);
                    flatValidity[field] = validity != null ? validity : ALL_PRESENT;
                }
            }
        }
        selectionWords = batch.selectionWords();
        selectionTo = batch.selectionTo();
        int from = batch.selectionFrom();
        if (selectionWords == null && from == 0) {
            // the plain loop serves the batch from its first row; until next() there is no current row
            plainLimit = selectionTo;
        }
        else {
            // the first row waits for next() in the slow path, so the row index stays -1 until then
            int first = selectionWords == null
                    ? (from < selectionTo ? from : -1)
                    : BitmapWords.nextSetBit(selectionWords, from, selectionTo);
            if (first < 0) {
                // the cursor hands over no batch that returns no record
                throw new IllegalStateException(prefix() + "A batch of the read selects no row");
            }
            pendingRowIndex = first;
            pendingRunEnd = selectionWords == null ? selectionTo : BitmapWords.runEnd(selectionWords, first, selectionTo);
        }
    }

    /// Leaves no current row and no selection to walk, so that a `hasNext()` after a failed advance
    /// reaches the cursor, which raises the failure again. The cursor then hands the batch's column
    /// batches back to their holders, so a held struct's leaves are taken off them here.
    private void dropBatch() {
        plainLimit = 0;
        pendingRowIndex = -1;
        selectionWords = null;
        selectionTo = 0;
        rowIndex = -1;
        ColumnBatches previous = cursor.batch();
        if (previous != null) {
            detachHeld(previous);
        }
    }

    /// Takes the arrays a held value reads off `batch`'s column batches, ahead of their holders
    /// going back to their holders: the values and kept levels of every flat leaf below a group
    /// field. A nested column batch's arrays are its own already.
    private void detachHeld(ColumnBatches batch) {
        for (int i = 0; i < heldFlat.length; i++) {
            if (heldFlat[i]) {
                FlatColumnBatch columnBatch = batch.flatBatch(i);
                if (columnBatch != null) {
                    columnBatch.values = null;
                    columnBatch.definitionLevels = null;
                    columnBatch.layerValidity = null;
                }
            }
        }
    }

    // ==================== Close ====================

    /// Closes the cursor, which closes the read. Idempotent.
    @Override
    public void close() throws IOException {
        cursor.close();
    }

    // ==================== Internal ====================

    /// Points the typed slot of the field's type at `values`, leaving the others `null`.
    private void installValues(int fieldIndex, Object values) {
        fieldValues[fieldIndex] = values;
        intValues[fieldIndex] = values instanceof int[] ints ? ints : null;
        longValues[fieldIndex] = values instanceof long[] longs ? longs : null;
        floatValues[fieldIndex] = values instanceof float[] floats ? floats : null;
        doubleValues[fieldIndex] = values instanceof double[] doubles ? doubles : null;
        booleanValues[fieldIndex] = values instanceof boolean[] booleans ? booleans : null;
        binaryValues[fieldIndex] = values instanceof BinaryBatchValues binary ? binary : null;
    }

    /// The primitive field's batch values, whichever array the batch holds them in, for the decodes
    /// in [LeafDecoder] that take the array of whichever type the column holds.
    private Object valuesOf(int fieldIndex) {
        return fieldValues[fieldIndex];
    }

    /// The form a primitive accessor reading `wanted` reads its column's values in, `null` for
    /// any other accessor.
    private static BatchValueForm primitiveForm(String wanted) {
        return switch (wanted) {
            case "an int" -> BatchValueForm.INT;
            case "a long" -> BatchValueForm.LONG;
            case "a float" -> BatchValueForm.FLOAT;
            case "a double" -> BatchValueForm.DOUBLE;
            case "a boolean" -> BatchValueForm.BOOLEAN;
            default -> null;
        };
    }

    /// The failure of a primitive accessor for a type the field at `fieldIndex` does not hold,
    /// worded as [LogicalAccessorKind] words its rejections, and naming the accessor that reads
    /// the field. Before the first batch every typed slot of a primitive is `null`, so a call made
    /// then by the accessor of the column's own form is reported as one with no current row instead.
    private RuntimeException typeMismatch(int fieldIndex, String wanted) {
        ColumnSchema col = columnSchemas[fieldIndex];
        if (col == null) {
            return structMismatch(fieldIndex, wanted);
        }
        // Before the first batch every typed slot is empty: the call is one with no current row if
        // the column's values take the form the accessor reads, a type mismatch otherwise
        if (fieldValues[fieldIndex] == null && forms[fieldIndex] == primitiveForm(wanted)) {
            return RowMistakes.noCurrentRow(currentFileName, fieldNames[fieldIndex]);
        }
        return LogicalAccessorKind.mismatch(currentFileName, col.name(), col.type(), col.logicalType(), wanted,
                LogicalAccessorKind.Surface.FIELD);
    }

    private String prefix() {
        return ExceptionContext.filePrefix(currentFileName);
    }

    private int resolveIndex(String name) {
        int index = nameToIndex.get(name);
        if (index < 0) {
            throw RowMistakes.unknownName(currentFileName, name, index);
        }
        return index;
    }

    private void throwNull(int fieldIndex) {
        throw RowMistakes.nullField(currentFileName, getFieldName(fieldIndex));
    }

}
