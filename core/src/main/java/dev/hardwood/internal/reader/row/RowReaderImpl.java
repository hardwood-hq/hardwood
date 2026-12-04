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
import java.util.BitSet;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.function.Supplier;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.predicate.BatchFilterCompiler;
import dev.hardwood.internal.predicate.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.CompiledBatchFilter;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedIndexMode;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.reader.plan.BatchSizing;
import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.internal.util.InternedNameMap;
import dev.hardwood.internal.util.StringToIntMap;
import dev.hardwood.metadata.LogicalType;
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
/// fields. A top-level primitive repeats nothing, so it is read from its column's batch arrays at
/// the row index. A struct whose every leaf is flat is read through a [PqStructImpl] over the
/// batches of those leaves, which the row index addresses as well; its own nullness, the validity
/// of its `STRUCT` layer, sits in the same slot a primitive's validity takes, so [#isNull(int)]
/// reads both the same way. Any other field (a list, a map, a variant, a file, or a struct holding
/// one of them) is read through a [NestedBatchDataView] over the batches of every payload column,
/// which reads a flat column at the row and a nested one through its real view; such a field's
/// slot holds the validity of its layer.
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

    /// The read this reader consumes, whose steps' selections it serves. No column reader owns
    /// the read, so this reader closes it, which is also what stops the owning
    /// [dev.hardwood.reader.ParquetFileReader] tracking it.
    private final ColumnScan scan;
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
    /// Per-field decode strategy for [#getValue(int)], precomputed once from each
    /// column's fixed `(physicalType, logicalType)` so the hot path is a single
    /// table lookup instead of re-deriving the branch on every value. [LeafKind#GROUP]
    /// for a struct field.
    private final LeafKind[] kinds;
    /// Whether [#getString(int)] reads each field, precomputed on the same terms as
    /// [#kinds]: the answer is the column's alone, and [TextColumns] derives it from a
    /// switch too wide to run per value on the accessor the read path leans on most.
    private final boolean[] textColumns;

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
    /// Each primitive field's current values, whichever array they are held in, `null` for a
    /// struct field: what the generic and raw reads start from.
    private final Object[] heldValues;

    /// The struct state, or `null` when no top-level field is a struct whose leaves are all flat.
    private final FlatStructs structs;
    /// Reads the fields that hold a column with repetition, a variant or a file, over the current
    /// batches of every payload column; `null` when the projection holds none.
    private final NestedBatchDataView view;
    /// Per field, its descriptor where [#view] reads it, else `null`. Such a field's validity slot
    /// holds the validity of its layer over the batch's rows, which the batch carries.
    private final TopLevelFieldMap.FieldDesc[] viewFields;
    /// Per payload column, whether its batch is flat and a field [#view] reads reaches it, so a
    /// value held past `next()` reads its arrays: they are taken off the holder before it is
    /// handed back.
    private final boolean[] heldFlat;
    private final ColumnSchema[] payloadSchemas;
    private final DecodedColumnBatch[] payloadBatches;
    private int rowIndex = -1;
    /// The exclusive end of the rows the plain cursor serves: the end of the current step's
    /// selection while every record of it is selected, the end of the current run of selected
    /// rows while a filter's bitmap selects them (between runs, the end of the last one, which
    /// the row index has reached), and `0` once the read is exhausted. [#hasNext] and [#next]
    /// compare against it and nothing else, so the row loop of an unfiltered read, of a batch
    /// statistics proved, or of a run of matches compiles to a bound check: every per-batch
    /// and per-run decision stays out of line in [#hasNextSlow] and [#nextSlow], which run
    /// once per run rather than once per row.
    private int plainLimit;
    private boolean exhausted;
    /// The bitmap of the current step's selection ([ColumnScan#selectionWords()]), `null`
    /// where it selects every row of its range, which the plain cursor then serves whole.
    private long[] selectionWords;
    /// The exclusive end of the current step's selection.
    private int selectionTo;
    /// The next selected row, which [#hasNextSlow] found and [#nextSlow] moves to; `-1` for none.
    private int pendingRowIndex = -1;
    /// The exclusive end of the run of selected rows in [#selectionWords] that starts at
    /// [#pendingRowIndex]; [#nextSlow] hands the run to the plain cursor.
    private int pendingRunEnd;

    // File name from the current batch — used for exception enrichment
    private String currentFileName;

    private RowReaderImpl(ColumnScan scan, FileSchema fileSchema, ProjectedSchema payload, FlatStructs structs,
                          NestedBatchDataView view, boolean[] heldFlat) {
        this.scan = scan;
        this.structs = structs;
        this.view = view;
        this.heldFlat = heldFlat;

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
        this.heldValues = new Object[fieldCount];
        this.flatValidity = new long[fieldCount][];
        this.payloadCount = payload.getProjectedColumnCount();
        this.fieldOfColumn = new int[payloadCount];
        Arrays.fill(fieldOfColumn, -1);
        this.fieldNames = new String[fieldCount];
        this.columnSchemas = new ColumnSchema[fieldCount];
        this.forms = new BatchValueForm[fieldCount];
        this.kinds = new LeafKind[fieldCount];
        this.textColumns = new boolean[fieldCount];
        this.viewFields = new TopLevelFieldMap.FieldDesc[fieldCount];
        this.payloadSchemas = new ColumnSchema[payloadCount];
        this.payloadBatches = new DecodedColumnBatch[payloadCount];
        for (int i = 0; i < payloadCount; i++) {
            payloadSchemas[i] = fileSchema.getColumn(payload.toOriginalIndex(i));
        }
        for (int field = 0; field < fieldCount; field++) {
            SchemaNode node = rootChildren.get(fieldIndices[field]);
            fieldNames[field] = node.name();
            if (!isFlatField(node, payload)) {
                kinds[field] = LeafKind.GROUP;
                viewFields[field] = view.fieldDesc(field);
            }
            else if (node instanceof SchemaNode.PrimitiveNode primitive) {
                ColumnSchema col = fileSchema.getColumn(primitive.columnIndex());
                fieldOfColumn[payload.toProjectedIndex(primitive.columnIndex())] = field;
                columnSchemas[field] = col;
                forms[field] = BatchValueForm.of(col, true);
                kinds[field] = LeafKind.of(col.type(), col.logicalType());
                textColumns[field] = TextColumns.holdsText(col.type(), col.logicalType());
            }
            else {
                kinds[field] = LeafKind.GROUP;
                flatValidity[field] = ALL_PRESENT;
            }
        }
        this.nameToIndex = new InternedNameMap(fieldNames);
    }

    /// Eagerly loads the first batch. Must be called after construction.
    public void initialize() throws IOException {
        loadNextBatch();
    }

    // ==================== Factory ====================

    /// Creates a [RowReader] over a read the [ReadEngine] drives: the read's columns publish
    /// into the reader's recycling exchanges, each decoded as its own repetition asks (a column
    /// without repetition flat, one with it through levels), and run their filter fragments, and
    /// the reader is initialized. A filter is installed on whichever path can carry it — per batch
    /// by the batch matchers, per record otherwise — which is decided by the predicate's shape
    /// alone, never by what a file holds.
    ///
    /// @param read the prepared read, which this starts
    /// @param schema the file schema
    /// @param layers the layers of each of `schema`'s columns ([NestedLevelComputer#computeLayers]),
    ///        asked for only when a decoded column repeats
    /// @param projection the exposed and decoded columns
    /// @param context the hardwood context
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
                                   Supplier<NestedLevelComputer.Layers[]> layers,
                                   ReadProjection projection,
                                   HardwoodContextImpl context,
                                   boolean fixedListFastPathEnabled,
                                   ResolvedPredicate filter,
                                   long drop,
                                   long limit,
                                   int batchSize,
                                   long budgetRows) throws IOException {
        ProjectedSchema decoded = projection.decoded();
        ProjectedSchema payload = projection.payload();
        int projectedColumnCount = decoded.getProjectedColumnCount();
        boolean[] nested = new boolean[projectedColumnCount];
        boolean anyNested = false;
        for (int i = 0; i < projectedColumnCount; i++) {
            nested[i] = ColumnCursor.isNested(schema.getColumn(decoded.toOriginalIndex(i)));
            anyNested |= nested[i];
        }
        // Each payload column a field the view reads reaches, by decoded index
        boolean[] belowView = viewColumns(schema, payload);

        FlatStructs structs;
        NestedBatchDataView view;
        SelectionEngine selection;
        CompiledBatchFilter compiledFilter;
        // The views and the matcher are built from the schema alone, and the views reject what the
        // reader cannot assemble (a shredded Variant `typed_value` of a type the shredding spec
        // does not allow), so they are built before any column starts: a failure here leaves no
        // column running.
        try {
            structs = FlatStructs.create(schema, payload);
            view = hasViewField(schema, payload) ? new NestedBatchDataView(schema, payload) : null;
            // A leaf without repetition reaches this reader as a flat batch whose validity is clear
            // wherever the leaf or a group above it is absent, and the read holds FLOAT16 values as
            // floats. tryCompile returns null for any predicate the batch matchers cannot carry,
            // which the selection then evaluates a record at a time, against a view of the
            // predicate columns rather than the reader itself, whose accessors reach the projected
            // columns alone. Which path a filter takes is decided by its shape alone, never by what
            // a file holds; statistics reach both per row group, on filterAlwaysMatches.
            compiledFilter = filter == null
                    ? null
                    : BatchFilterCompiler.tryCompile(filter, schema, decoded::toProjectedIndex, true, true);
            selection = filter == null
                    ? null
                    : SelectionEngine.create(schema, decoded, filter, compiledFilter, p -> nested[p], batchSize);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(read.referenceFileName(), e);
        }
        ColumnBatchMatcher[] columnBatchMatchers = compiledFilter != null ? compiledFilter.columnMatchers() : null;
        BitSet groupNullTests = filter == null ? new BitSet() : ResolvedPredicate.groupNullTestColumns(filter);
        final boolean batchMatchers = compiledFilter != null;
        final int wordsLen = (batchSize + 63) >>> 6;
        NestedLevelComputer.Layers[] schemaLayers = anyNested ? layers.get() : null;

        // Every column closes its batches where the read's batch plan does, so the columns
        // stay row-aligned. Under a filter the plan holds the cap only while statistics prove
        // every row of the row groups it reaches matches.
        BatchExchange[] buffers = new BatchExchange[projectedColumnCount];
        ColumnBatchMatcher[] columnFilters = new ColumnBatchMatcher[projectedColumnCount];
        List<NestedLevelComputer.Layers> columnLayers = new ArrayList<>(projectedColumnCount);
        boolean[] heldFlat = new boolean[payload.getProjectedColumnCount()];

        for (int i = 0; i < projectedColumnCount; i++) {
            int originalIndex = decoded.toOriginalIndex(i);
            ColumnSchema columnSchema = schema.getColumn(originalIndex);
            if (nested[i]) {
                // A batch's arrays are allocated for it when it is filled, so a holder comes without any.
                buffers[i] = BatchExchange.recycling(columnSchema.name(), NestedColumnBatch::new);
                columnLayers.add(NestedLevelComputer.layersOf(schemaLayers, columnSchema, read.referenceFileName()));
                continue;
            }
            columnLayers.add(null);
            boolean viewLeaf = i < belowView.length && belowView[i];
            if (viewLeaf) {
                heldFlat[i] = true;
            }
            // Allocate matches[] only when this column actually has a filter installed.
            // Other columns leave FlatColumnBatch.matches null; the merger reads only the columns its plan references.
            final boolean allocateMatches =
                    batchMatchers && i < columnBatchMatchers.length && columnBatchMatchers[i] != null;
            // The leaves this read reads a group's nullness from carry their layers' validity, which
            // the task completing a batch derives from their definition levels: each flat struct's
            // witness, and any leaf the view reads whose levels tell more than its validity. The
            // leaf a filter's null test on a struct names keeps its levels for the filter.
            final boolean carriesLayers = (structs != null && structs.carriesLayers(i))
                    || (viewLeaf && ColumnCursor.keepsDefinitionLevels(columnSchema));
            final boolean keepsLevels = carriesLayers || groupNullTests.get(originalIndex);
            final int[] layerThresholds = carriesLayers
                    ? NestedLevelComputer.layersOf(layers.get(), columnSchema, read.referenceFileName()).defThresholds()
                    : null;
            buffers[i] = BatchExchange.recyclingEveryHolder(
                    columnSchema.name(), () -> {
                        FlatColumnBatch b = new FlatColumnBatch();
                        b.values = BatchValueForm.of(columnSchema, true).allocate(batchSize);
                        if (b.values instanceof BinaryBatchValues binary) {
                            binary.keepChunks();
                        }
                        b.capacity = batchSize;
                        if (allocateMatches) {
                            b.matches = new long[wordsLen];
                        }
                        b.keepsDefinitionLevels = keepsLevels;
                        b.layerThresholds = layerThresholds;
                        return b;
                    });
            columnFilters[i] = allocateMatches ? columnBatchMatchers[i] : null;
        }
        ReadEngine engine = read.start(decoded, columnLayers, NestedIndexMode.REAL_VIEW, fixedListFastPathEnabled,
                true, batchSize, budgetRows, new ArrayList<>(Arrays.asList(buffers)), columnFilters);
        // a build that fails once the read has started, its first batch's included, closes the read
        try {
            ColumnCursor[] cursors = new ColumnCursor[buffers.length];
            for (int i = 0; i < buffers.length; i++) {
                cursors[i] = ColumnCursor.of(buffers[i], nested[i]);
            }
            ColumnScan scan = new ColumnScan(cursors, projection.payloadColumnCount(), selection, engine, true, drop,
                    limit);
            RowReaderImpl reader = new RowReaderImpl(scan, schema, payload, structs, view, heldFlat);
            reader.initialize();
            return reader;
        }
        catch (IOException | RuntimeException | Error e) {
            engine.closeAfter(e);
            throw e;
        }
    }

    /// Whether the top-level field `node` is read by the row index alone: a primitive that does not
    /// repeat, or a plain struct whose projected fields are such fields in turn. Any other field
    /// (one holding a column with repetition, a variant or a file) is read through the view.
    static boolean isFlatField(SchemaNode node, ProjectedSchema payload) {
        return switch (node) {
            case SchemaNode.PrimitiveNode primitive -> primitive.repetitionType() != RepetitionType.REPEATED;
            case SchemaNode.GroupNode group -> {
                if (!group.isStruct() || group.isFile() || group.repetitionType() == RepetitionType.REPEATED) {
                    yield false;
                }
                for (SchemaNode child : payload.projectedChildren(group)) {
                    if (!isFlatField(child, payload)) {
                        yield false;
                    }
                }
                yield true;
            }
        };
    }

    /// Whether some top-level field of `payload` is read through the view.
    private static boolean hasViewField(FileSchema schema, ProjectedSchema payload) {
        List<SchemaNode> rootChildren = schema.getRootNode().children();
        for (int fieldIndex : payload.getProjectedFieldIndices()) {
            if (!isFlatField(rootChildren.get(fieldIndex), payload)) {
                return true;
            }
        }
        return false;
    }

    /// Per payload column, by decoded index, whether a top-level field read through the view
    /// reaches it.
    private static boolean[] viewColumns(FileSchema schema, ProjectedSchema payload) {
        boolean[] below = new boolean[payload.getProjectedColumnCount()];
        List<SchemaNode> rootChildren = schema.getRootNode().children();
        for (int fieldIndex : payload.getProjectedFieldIndices()) {
            SchemaNode node = rootChildren.get(fieldIndex);
            if (!isFlatField(node, payload)) {
                markLeaves(node, payload, below);
            }
        }
        return below;
    }

    private static void markLeaves(SchemaNode node, ProjectedSchema payload, boolean[] below) {
        switch (node) {
            case SchemaNode.PrimitiveNode primitive -> {
                int column = payload.toProjectedIndex(primitive.columnIndex());
                if (column >= 0) {
                    below[column] = true;
                }
            }
            case SchemaNode.GroupNode group -> {
                for (SchemaNode child : group.children()) {
                    markLeaves(child, payload, below);
                }
            }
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
            return;
        }
        nextSlow();
    }

    /// Moves to the row [#hasNextSlow] found, and hands the rest of its run to the plain cursor.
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
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    @Override
    public float getFloat(int fieldIndex) {
        float[] values = floatValues[fieldIndex];
        if (values != null) {
            if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
                throwNull(fieldIndex);
            }
            return values[rowIndex];
        }
        // A FLOAT16 is held widened to floats as a FLOAT is, so a column without floats is one the
        // caller has asked for a float it does not hold, or one read before the first row.
        ColumnSchema col = leaf(fieldIndex, "a float");
        if (col.type() != PhysicalType.FLOAT) {
            LogicalAccessorKind.requireFloat16(currentFileName, col.name(), col.type(), col.logicalType());
        }
        throw typeMismatch(fieldIndex, "a float");
    }

    @Override
    public double getDouble(int fieldIndex) {
        double[] values = doubleValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "a double");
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
        if (isNull(fieldIndex)) {
            return null;
        }
        if (!textColumns[fieldIndex]) {
            ColumnSchema col = leaf(fieldIndex, "a string");
            throw LogicalAccessorKind.notText(currentFileName, col.name(), col.type(), col.logicalType());
        }
        return binaryValues[fieldIndex].stringAt(rowIndex);
    }

    @Override
    public String getString(String name) {
        return getString(resolveIndex(name));
    }

    @Override
    public byte[] getBinary(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        BinaryBatchValues values = binaryValues[fieldIndex];
        if (values != null) {
            return values.byteArrayAt(rowIndex);
        }
        if (floatValues[fieldIndex] != null && BatchValueForm.isFloat16(columnSchemas[fieldIndex])) {
            return LeafDecoder.float16Bytes(floatValues[fieldIndex][rowIndex]);
        }
        throw typeMismatch(fieldIndex, "bytes");
    }

    @Override
    public byte[] getBinary(String name) {
        return getBinary(resolveIndex(name));
    }

    // ==================== Logical Type Accessors ====================

    @Override
    public LocalDate getDate(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a date");
        LogicalAccessorKind.requireDate(currentFileName, col.name(), col.type(), col.logicalType());
        return LeafDecoder.dateAt(intValues[fieldIndex], rowIndex);
    }

    @Override
    public LocalDate getDate(String name) {
        return getDate(resolveIndex(name));
    }

    @Override
    public LocalTime getTime(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a time");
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
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a timestamp");
        try {
            TimestampAccessorKind.require(col.name(), col.type(), col.logicalType(), true);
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
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a local timestamp");
        try {
            TimestampAccessorKind.require(col.name(), col.type(), col.logicalType(), false);
            return LeafDecoder.localTimestampAt(
                    valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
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
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a decimal");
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
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a UUID");
        LogicalAccessorKind.requireUuid(currentFileName, col.name(), col.type(), col.logicalType());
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
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "an interval");
        LogicalAccessorKind.requireInterval(currentFileName, col.name(), col.type(), col.logicalType());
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
            case INT96_TIMESTAMP -> binaryValues[fieldIndex].int96InstantAt(rowIndex);
            case RAW -> rawValueUnchecked(fieldIndex);
            case CONVERT -> convertedValue(fieldIndex);
            case GROUP -> groupAt(fieldIndex, true);
        };
    }

    /// The decoded value of an annotated leaf. A stored value its annotation does not admit
    /// fails naming the file and the column it was read from.
    private Object convertedValue(int fieldIndex) {
        try {
            return LeafDecoder.convertAt(heldValues[fieldIndex], rowIndex, columnSchemas[fieldIndex]);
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
    /// established is present: a flat struct's flyweight, or what the view reads, decoded or raw.
    private Object groupAt(int fieldIndex, boolean decode) {
        if (viewFields[fieldIndex] == null) {
            return structs.at(fieldIndex, rowIndex);
        }
        return decode ? view().getValue(fieldIndex) : view().getRawValue(fieldIndex);
    }

    /// The view at the current row.
    private NestedBatchDataView view() {
        view.setRowIndex(rowIndex);
        return view;
    }

    @Override
    public PqStruct getStruct(String name) {
        return getStruct(resolveIndex(name));
    }

    @Override
    public PqStruct getStruct(int fieldIndex) {
        if (kinds[checkedField(fieldIndex)] != LeafKind.GROUP) {
            throw notA(fieldIndex, "struct");
        }
        TopLevelFieldMap.FieldDesc desc = viewFields[fieldIndex];
        if (desc == null) {
            return isNull(fieldIndex) ? null : structs.at(fieldIndex, rowIndex);
        }
        if (!(desc instanceof TopLevelFieldMap.FieldDesc.Struct)) {
            throw notA(fieldIndex, "struct");
        }
        return view().getStruct(fieldIndex);
    }

    @Override public PqList getList(String name) { return getList(resolveIndex(name)); }
    @Override public PqMap getMap(String name) { return getMap(resolveIndex(name)); }
    @Override public PqVariant getVariant(String name) { return getVariant(resolveIndex(name)); }
    @Override public PqFile getFile(String name) { return getFile(resolveIndex(name)); }

    @Override
    public PqList getList(int fieldIndex) {
        if (!(viewFields[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.ListOf)) {
            throw notA(fieldIndex, "list");
        }
        return view().getList(fieldIndex);
    }

    @Override
    public PqMap getMap(int fieldIndex) {
        if (!(viewFields[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.MapOf)) {
            throw notA(fieldIndex, "map");
        }
        return view().getMap(fieldIndex);
    }

    @Override
    public PqVariant getVariant(int fieldIndex) {
        if (!(viewFields[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.Variant)) {
            throw notA(fieldIndex, "variant");
        }
        return view().getVariant(fieldIndex);
    }

    @Override
    public PqFile getFile(int fieldIndex) {
        if (!(viewFields[checkedField(fieldIndex)] instanceof TopLevelFieldMap.FieldDesc.Struct struct)
                || !struct.schema().isFile()) {
            throw notFile(fieldIndex);
        }
        return view().getFile(fieldIndex);
    }

    /// The failure of an accessor for a kind of field that `fieldIndex` is not, which fails as
    /// the accessor of another primitive type does.
    private IllegalArgumentException notA(int fieldIndex, String kind) {
        return new IllegalArgumentException(prefix() + "Field '" + fieldNames[fieldIndex] + "' is not a " + kind);
    }

    private IllegalArgumentException notFile(int fieldIndex) {
        return new IllegalArgumentException(prefix() + "Field '" + fieldNames[fieldIndex]
                + "' is not annotated as FILE");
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

    /// The failure of an accessor that reads a primitive, called on the group field at
    /// `fieldIndex`.
    private IllegalArgumentException structMismatch(int fieldIndex, String wanted) {
        String kind = switch (viewFields[fieldIndex]) {
            case TopLevelFieldMap.FieldDesc.ListOf ignored -> "List";
            case TopLevelFieldMap.FieldDesc.MapOf ignored -> "Map";
            case TopLevelFieldMap.FieldDesc.Variant ignored -> "Variant";
            case null, default -> "Struct";
        };
        return new IllegalArgumentException(prefix() + "Field '" + fieldNames[fieldIndex] + "' is a "
                + kind.toLowerCase(Locale.ROOT) + ", which cannot be read as "
                + wanted + "; read it with get" + kind);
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

    /// Returns `index` once it is known to address a field of the projection.
    ///
    /// @throws IndexOutOfBoundsException if it does not
    private int checkedField(int index) {
        if (index < 0 || index >= fieldNames.length) {
            throw new IndexOutOfBoundsException(prefix() + "Field index " + index
                    + " is out of bounds for a projection of " + fieldNames.length + " fields");
        }
        return index;
    }

    // ==================== Batch Loading ====================

    /// Advances the scan to its next step and points the accessors at its batches: the payload
    /// columns' arrays, and the struct state over them. The scan hands the previous step's
    /// batches back to their exchanges first, so a held struct's leaves are taken off them
    /// before.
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
        if (scan.hasBatch()) {
            detachHeld();
        }
        if (payloadCount == 0 || !scan.advance()) {
            // A projection of groups without a column reads as no rows, as one without a field does
            exhausted = true;
            return false;
        }
        DecodedColumnBatch lead = scan.cursor(0).batch();
        currentFileName = lead.fileName;
        for (int i = 0; i < payloadCount; i++) {
            int field = fieldOfColumn[i];
            if (field >= 0) {
                // a top-level primitive at the position the projection requested it in; a leaf
                // below a struct is reached through the struct's flyweight
                FlatColumnBatch batch = scan.cursor(i).flatBatch();
                installValues(field, batch.values);
                flatValidity[field] = batch.validity != null ? batch.validity : ALL_PRESENT;
            }
        }
        if (structs != null) {
            structs.load(scan, currentFileName, flatValidity);
        }
        if (view != null) {
            for (int i = 0; i < payloadCount; i++) {
                payloadBatches[i] = scan.cursor(i).batch();
            }
            view.setBatchData(payloadBatches, payloadSchemas, currentFileName);
            for (int field = 0; field < viewFields.length; field++) {
                if (viewFields[field] != null) {
                    long[] validity = view.validity(field);
                    flatValidity[field] = validity != null ? validity : ALL_PRESENT;
                }
            }
        }
        selectionWords = scan.selectionWords();
        selectionTo = scan.selectionTo();
        rowIndex = scan.selectionFrom() - 1;
        plainLimit = selectionWords == null ? selectionTo : 0;
        return true;
    }

    /// Takes the arrays a held value reads off the current batches, ahead of their holders going
    /// back to their exchanges: the leaves below a flat struct's ([FlatStructs#detach]), and the
    /// values and kept levels of the flat leaves a field read through the view reaches. A nested
    /// batch's arrays are its own already.
    private void detachHeld() {
        if (structs != null) {
            structs.detach(scan);
        }
        for (int i = 0; i < heldFlat.length; i++) {
            if (heldFlat[i]) {
                FlatColumnBatch batch = scan.cursor(i).flatBatch();
                if (batch != null) {
                    batch.values = null;
                    batch.definitionLevels = null;
                    batch.layerValidity = null;
                }
            }
        }
    }

    // ==================== Close ====================

    /// Closes the scan, which closes the read. Idempotent.
    @Override
    public void close() throws IOException {
        scan.close();
    }

    // ==================== Internal ====================

    private String prefix() {
        return ExceptionContext.filePrefix(currentFileName);
    }

    /// Points the typed slot of the field's type at `values`, leaving the others `null`.
    private void installValues(int fieldIndex, Object values) {
        heldValues[fieldIndex] = values;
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
        return heldValues[fieldIndex];
    }

    /// The failure of a primitive accessor for a type the field at `fieldIndex` does not hold,
    /// worded as [LogicalAccessorKind] words its rejections, and naming the accessor that reads
    /// the field. Before the first batch every typed slot of a primitive is `null`, so a call made
    /// then is reported as one made with no current row instead.
    private RuntimeException typeMismatch(int fieldIndex, String wanted) {
        ColumnSchema col = columnSchemas[fieldIndex];
        if (col == null) {
            return structMismatch(fieldIndex, wanted);
        }
        if (flatValidity[fieldIndex] == null) {
            return new IllegalStateException(prefix() + "No current row; call next() before reading column '"
                    + col.name() + "'");
        }
        return new IllegalArgumentException(prefix() + "Column '" + col.name() + "' is " + col.type()
                + (col.logicalType() == null ? "" : " annotated " + col.logicalType())
                + ", which cannot be read as " + wanted + "; read it with " + fittingAccessor(fieldIndex));
    }

    /// The accessor that reads the primitive field at `fieldIndex` as what it holds: the one its
    /// annotation names, else the one its physical type names.
    private String fittingAccessor(int fieldIndex) {
        ColumnSchema col = columnSchemas[fieldIndex];
        LogicalType logicalType = col.logicalType();
        String annotated = logicalType == null ? null : AnnotationKind.of(logicalType).accessor(logicalType);
        if (annotated != null) {
            return annotated;
        }
        return switch (col.type()) {
            case BOOLEAN -> "getBoolean";
            case INT32 -> "getInt";
            case INT64 -> "getLong";
            case INT96 -> "getTimestamp";
            case FLOAT -> "getFloat";
            case DOUBLE -> "getDouble";
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> "getBinary";
        };
    }

    private int resolveIndex(String name) {
        int index = nameToIndex.get(name);
        if (index < 0) {
            throw new IllegalArgumentException(prefix() + (index == InternedNameMap.AMBIGUOUS
                    ? StringToIntMap.ambiguousFieldMessage(name)
                    : "Field '" + name + "' not in projection"));
        }
        return index;
    }

    private void throwNull(int fieldIndex) {
        String name = getFieldName(fieldIndex);
        throw new NullPointerException(prefix() + "Column '" + name + "' is null at row " + rowIndex);
    }

}
