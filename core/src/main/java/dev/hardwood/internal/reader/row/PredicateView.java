/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.IntPredicate;

import dev.hardwood.internal.predicate.GroupNullness;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.batch.BinaryValueTest;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.schema.ColumnRequests;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.internal.util.StringToIntMap;
import dev.hardwood.internal.variant.ShredLevel;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.row.StructAccessor;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// The [StructAccessor] a compiled [dev.hardwood.internal.predicate.RowMatcher] is tested
/// against: a view over the current batches of the predicate's columns, positioned at one
/// record, and over nothing else.
///
/// Readers expose their payload columns through accessors of their own, which never reach a
/// predicate column outside the projection. The matcher reaches the predicate columns through
/// this view instead, so the one accessor surface a caller sees is bounded by the projection.
/// See `_designs/RECORD_FILTERING.md`.
///
/// Flat predicate columns are served from their typed arrays, nested ones through a
/// [NestedBatchDataView] over a projection of the predicate paths. Only the accessors the
/// compiled matcher calls are implemented; the rest throw.
///
/// Indexed access uses the view's own index space, which [#indexOf] maps a file leaf column
/// into: the flat predicate columns occupy `[0, flatCount)`, the top-level fields of the
/// nested projection follow, and the nested leaves below a `VARIANT` group come last. No name
/// walk reaches into a variant, so those leaves answer [#isNull(int)] from their own column.
public final class PredicateView implements InPlaceBinaryAccessor, GroupNullness {

    /// Decoded column index of each flat predicate column, by slot.
    private final int[] flatProjected;
    /// per flat slot, its column's schema
    private final ColumnSchema[] flatSchemas;
    private final StringToIntMap flatSlotByName;
    private final Object[] flatValues;
    /// Per-slot validity (set bit = present), or `null` when every value of the batch is present.
    private final long[][] flatValidity;
    /// Per slot, the validity of its column's `STRUCT` layers, for a column whose batches carry
    /// them, `null` otherwise.
    private final long[][][] flatLayers;
    /// Per slot, its column's layers.
    private final NestedLevelComputer.Layers[] flatColumnLayers;
    /// Per group [#groupIndexOf] handed out, the slot of the column it is read from and its layer.
    private final List<int[]> groups = new ArrayList<>();

    /// `null` when every predicate column is flat.
    private final NestedBatchDataView nestedView;
    /// Decoded column index of each nested predicate column, in the nested projection's order.
    private final int[] nestedProjected;
    private final ColumnSchema[] nestedSchemas;
    private final NestedColumnBatch[] nestedBatches;

    /// View index by file leaf-column index, `-1` for a column indexed access does not reach.
    private final int[] indexByColumn;
    /// The first view index of a leaf below a `VARIANT` group.
    private final int variantLeafBase;
    /// Nested projected column of each leaf below a `VARIANT` group, by view index past
    /// [#variantLeafBase].
    private final int[] variantLeafCols;

    private int record;

    private PredicateView(int[] flatProjected, ColumnSchema[] flatSchemas,
                          NestedLevelComputer.Layers[] flatColumnLayers, StringToIntMap flatSlotByName,
                          NestedBatchDataView nestedView, int[] nestedProjected, ColumnSchema[] nestedSchemas,
                          int[] indexByColumn,
                          int variantLeafBase, int[] variantLeafCols) {
        this.flatProjected = flatProjected;
        this.flatSchemas = flatSchemas;
        this.flatColumnLayers = flatColumnLayers;
        this.flatSlotByName = flatSlotByName;
        this.flatValues = new Object[flatProjected.length];
        this.flatValidity = new long[flatProjected.length][];
        this.flatLayers = new long[flatProjected.length][][];
        this.nestedView = nestedView;
        this.nestedProjected = nestedProjected;
        this.nestedSchemas = nestedSchemas;
        this.nestedBatches = new NestedColumnBatch[nestedProjected.length];
        this.indexByColumn = indexByColumn;
        this.variantLeafBase = variantLeafBase;
        this.variantLeafCols = variantLeafCols;
    }

    /// Builds a view over the columns `resolved` references.
    ///
    /// @param schema the file schema
    /// @param decoded the columns the reader decodes, predicate columns included ([dev.hardwood.internal.schema.ReadProjection#decoded()])
    /// @param layers the layers of every column of `schema`, by column index
    /// @param resolved the predicate
    /// @param nestedAt whether the column at an decoded column index arrives as a
    ///        [NestedColumnBatch] rather than a flat [FlatColumnBatch]
    public static PredicateView create(FileSchema schema, NestedLevelComputer.Layers[] layers,
                                       ProjectedSchema decoded, ResolvedPredicate resolved, IntPredicate nestedAt) {
        int[] columns = predicateColumns(resolved);

        List<Integer> flatColumns = new ArrayList<>();
        List<Integer> nestedColumns = new ArrayList<>();
        for (int columnIndex : columns) {
            if (nestedAt.test(decoded.toProjectedIndex(columnIndex))) {
                nestedColumns.add(columnIndex);
            }
            else {
                flatColumns.add(columnIndex);
            }
        }

        int[] indexByColumn = new int[schema.getColumnCount()];
        Arrays.fill(indexByColumn, -1);

        int flatCount = flatColumns.size();
        int[] flatProjected = new int[flatCount];
        ColumnSchema[] flatSchemas = new ColumnSchema[flatCount];
        NestedLevelComputer.Layers[] flatColumnLayers = new NestedLevelComputer.Layers[flatCount];
        StringToIntMap flatSlotByName = new StringToIntMap(Math.max(flatCount, 1));
        for (int slot = 0; slot < flatCount; slot++) {
            int columnIndex = flatColumns.get(slot);
            flatProjected[slot] = decoded.toProjectedIndex(columnIndex);
            flatSchemas[slot] = schema.getColumn(columnIndex);
            flatColumnLayers[slot] = layers[columnIndex];
            // A flat column below a struct is reached by index only; under its leaf name it would
            // shadow a top-level column of the same name.
            if (schema.getColumn(columnIndex).fieldPath().elements().size() == 1) {
                flatSlotByName.putOrMarkAmbiguous(schema.getColumn(columnIndex).name(), slot);
            }
            indexByColumn[columnIndex] = slot;
        }

        if (nestedColumns.isEmpty()) {
            return new PredicateView(flatProjected, flatSchemas, flatColumnLayers, flatSlotByName,
                    null, new int[0], new ColumnSchema[0], indexByColumn,
                    flatCount, new int[0]);
        }
        ProjectedSchema nestedProjection = ProjectedSchema.create(schema,
                ColumnRequests.ofColumns(nestedColumns.stream().mapToInt(Integer::intValue).toArray()), false);
        int q = nestedProjection.getProjectedColumnCount();
        int[] nestedProjected = new int[q];
        ColumnSchema[] nestedSchemas = new ColumnSchema[q];
        for (int j = 0; j < q; j++) {
            int originalIndex = nestedProjection.toOriginalIndex(j);
            nestedSchemas[j] = schema.getColumn(originalIndex);
            nestedProjected[j] = decoded.toProjectedIndex(originalIndex);
        }
        int[] topLevel = topLevelFieldIndexLookup(schema, nestedProjection);
        int variantLeafBase = flatCount + nestedProjection.getProjectedFieldIndices().length;
        int[] variantLeafCols = new int[nestedColumns.size()];
        int variantLeafCount = 0;
        for (int columnIndex : nestedColumns) {
            if (topLevel[columnIndex] >= 0) {
                indexByColumn[columnIndex] = flatCount + topLevel[columnIndex];
            }
            else if (isBelowVariant(schema, columnIndex)) {
                indexByColumn[columnIndex] = variantLeafBase + variantLeafCount;
                variantLeafCols[variantLeafCount++] = nestedProjection.toProjectedIndex(columnIndex);
            }
        }
        return new PredicateView(flatProjected, flatSchemas, flatColumnLayers, flatSlotByName,
                new NestedBatchDataView(schema, layers, nestedProjection), nestedProjected, nestedSchemas,
                indexByColumn,
                variantLeafBase, Arrays.copyOf(variantLeafCols, variantLeafCount));
    }

    private static boolean isBelowVariant(FileSchema schema, int columnIndex) {
        return enclosingVariant(schema, columnIndex) != null;
    }

    /// The outermost `VARIANT` group on `columnIndex`'s path, or `null` where there is none.
    private static SchemaNode.GroupNode enclosingVariant(FileSchema schema, int columnIndex) {
        for (SchemaNode node : SchemaPathResolver.nodesOnPath(schema, columnIndex)) {
            if (node instanceof SchemaNode.GroupNode group && group.isVariant()) {
                return group;
            }
        }
        return null;
    }

    /// Builds the shredding tree of each `VARIANT` group above a column `resolved` references and
    /// `nestedAt` does not hold nested, which rejects a `typed_value` the Variant shredding
    /// specification does not allow. Such a column is tested without assembling its Variant, by a
    /// batch matcher or through a flat slot, so nothing else checks the carriers; a nested one's are
    /// checked as the nested view is built.
    ///
    /// @throws ParquetReadException if a `typed_value`'s type is not one the specification lists
    static void requireSupportedShredding(FileSchema schema, ProjectedSchema decoded, ResolvedPredicate resolved,
                                          IntPredicate nestedAt) {
        Set<SchemaNode.GroupNode> checked = Collections.newSetFromMap(new IdentityHashMap<>());
        for (int columnIndex : predicateColumns(resolved)) {
            if (nestedAt.test(decoded.toProjectedIndex(columnIndex))) {
                continue;
            }
            SchemaNode.GroupNode variant = enclosingVariant(schema, columnIndex);
            if (variant != null && checked.add(variant)) {
                ShredLevel.build(variant, decoded);
            }
        }
    }

    /// The file leaf columns `resolved` references, in first-seen order.
    public static int[] predicateColumns(ResolvedPredicate resolved) {
        OrderedColumns columns = new OrderedColumns();
        collectColumnIndices(resolved, columns);
        return columns.toArray();
    }

    private static void collectColumnIndices(ResolvedPredicate p, OrderedColumns out) {
        switch (p) {
            case ResolvedPredicate.And a -> {
                for (ResolvedPredicate child : a.children()) {
                    collectColumnIndices(child, out);
                }
            }
            case ResolvedPredicate.Or o -> {
                for (ResolvedPredicate child : o.children()) {
                    collectColumnIndices(child, out);
                }
            }
            default -> out.add(leafColumnIndex(p));
        }
    }

    /// Distinct column indices in the order they were first added.
    private static final class OrderedColumns {
        private final BitSet seen = new BitSet();
        private int[] columns = new int[4];
        private int count;

        void add(int column) {
            if (seen.get(column)) {
                return;
            }
            seen.set(column);
            if (count == columns.length) {
                columns = Arrays.copyOf(columns, count * 2);
            }
            columns[count++] = column;
        }

        int[] toArray() {
            return Arrays.copyOf(columns, count);
        }
    }

    /// The column one leaf reads, as [ResolvedPredicate#leafColumnIndex] resolves it. `And` and
    /// `Or` never reach here — [#collectColumnIndices] peels them off first — so the `-1` that
    /// marks them is a compiler that grew a case this method did not.
    private static int leafColumnIndex(ResolvedPredicate p) {
        int columnIndex = ResolvedPredicate.leafColumnIndex(p);
        if (columnIndex < 0) {
            throw new IllegalStateException(p.getClass().getSimpleName() + " is not a leaf");
        }
        return columnIndex;
    }

    /// Builds a `fileLeafColumnIndex → projectedTopLevelFieldIndex` lookup, the index space of
    /// [NestedBatchDataView]'s indexed accessors. `-1` for any column whose path is not a single
    /// top-level element, or whose top-level field is not in the projection.
    private static int[] topLevelFieldIndexLookup(FileSchema schema, ProjectedSchema projectedSchema) {
        int columnCount = schema.getColumnCount();
        int[] lookup = new int[columnCount];
        Arrays.fill(lookup, -1);

        int[] projectedFieldIndices = projectedSchema.getProjectedFieldIndices();
        List<SchemaNode> children = schema.getRootNode().children();

        // A top-level primitive is its own column; matched by its column index, so that two
        // top-level fields of one name each map to their own position
        for (int i = 0; i < projectedFieldIndices.length; i++) {
            if (children.get(projectedFieldIndices[i]) instanceof SchemaNode.PrimitiveNode primitive) {
                lookup[primitive.columnIndex()] = i;
            }
        }
        return lookup;
    }

    /// The view index of a file leaf column for indexed access, or `-1` when the matcher must
    /// reach it by name. Passed to [dev.hardwood.internal.predicate.RecordFilterCompiler] as its
    /// `topLevelFieldIndex` callback.
    public int indexOf(int columnIndex) {
        return indexByColumn[columnIndex];
    }

    /// Re-points the view at the batches now current. Called once per batch the matcher
    /// evaluates, before [#setRecord].
    ///
    /// @param flatBatches the flat batches by decoded column index; only the flat
    ///        predicate columns' entries are read
    /// @param nestedBatches the nested batches by decoded column index; only the nested
    ///        predicate columns' entries are read
    /// @param fileName the file the batches came from
    public void refresh(FlatColumnBatch[] flatBatches, NestedColumnBatch[] nestedBatches, String fileName) {
        for (int slot = 0; slot < flatProjected.length; slot++) {
            FlatColumnBatch batch = flatBatches[flatProjected[slot]];
            flatValues[slot] = batch.values;
            flatValidity[slot] = batch.validity;
            flatLayers[slot] = batch.layerValidity;
        }
        if (nestedView != null) {
            for (int j = 0; j < nestedProjected.length; j++) {
                this.nestedBatches[j] = nestedBatches[nestedProjected[j]];
            }
            nestedView.setBatchData(this.nestedBatches, nestedSchemas, fileName);
        }
    }

    /// Positions the view at `record` of the current batches.
    public void setRecord(int record) {
        this.record = record;
        if (nestedView != null) {
            nestedView.setRowIndex(record);
        }
    }

    /// The flat slot `name` is held in, or `-1`. A view whose predicate columns are all nested,
    /// which is every view the nested row reader builds, answers without a lookup.
    ///
    /// @throws IllegalArgumentException if more than one flat column has the name
    private int flatSlot(String name) {
        if (flatProjected.length == 0) {
            return -1;
        }
        int slot = flatSlotByName.get(name);
        if (slot >= 0) {
            return slot;
        }
        if (slot == StringToIntMap.AMBIGUOUS) {
            throw new IllegalArgumentException(StringToIntMap.ambiguousFieldMessage(name));
        }
        return -1;
    }

    /// The group at definition level `definitionLevel` above a flat predicate column, whose
    /// batches carry the validity of its `STRUCT` layers; `-1` for a nested one, whose groups the
    /// matcher walks to. A required group has no layer of its own and is null where the nearest
    /// optional group above it is, whose layer sits at the same definition level.
    ///
    /// @throws IllegalStateException if the column has no `STRUCT` layer at that level
    @Override
    public int groupIndexOf(int columnIndex, int definitionLevel) {
        int slot = indexByColumn[columnIndex];
        if (slot < 0 || slot >= flatProjected.length) {
            return -1;
        }
        int layer = flatColumnLayers[slot].indexOf(LayerKind.STRUCT, definitionLevel);
        groups.add(new int[]{ slot, layer });
        return groups.size() - 1;
    }

    /// @throws IllegalStateException if the column's batch carries no validity of its layers
    @Override
    public boolean isGroupNull(int index) {
        int[] group = groups.get(index);
        long[][] layers = flatLayers[group[0]];
        if (layers == null) {
            throw new IllegalStateException("Column '" + flatSchemas[group[0]].name()
                    + "' is held without the validity of the groups a null test above it reads");
        }
        long[] validity = layers[group[1]];
        return (validity[record >>> 6] & (1L << record)) == 0L;
    }

    private boolean flatNull(int slot) {
        long[] validity = flatValidity[slot];
        return validity != null && (validity[record >>> 6] & (1L << record)) == 0L;
    }

    private float flatFloat(int slot) {
        // a FLOAT or a FLOAT16 column, the latter held as floats by a row read and as its stored
        // bytes by a column read
        return LeafDecoder.floatAt(flatValues[slot], record);
    }

    private boolean flatTestBinary(int slot, BinaryValueTest test) {
        if (flatNull(slot)) {
            throw new IllegalStateException("Flat predicate column " + flatProjected[slot] + " is null at record " + record);
        }
        return LeafDecoder.testBytesAt(flatValues[slot], record, flatSchemas[slot], test);
    }

    private int nestedIndex(int index) {
        return index - flatProjected.length;
    }

    // ==================== Name-keyed ====================

    @Override public boolean isNull(String name) {
        int slot = flatSlot(name);
        return slot >= 0 ? flatNull(slot) : nested(name).isNull(name);
    }

    @Override public int getInt(String name) {
        int slot = flatSlot(name);
        return slot >= 0 ? ((int[]) flatValues[slot])[record] : nested(name).getInt(name);
    }

    @Override public long getLong(String name) {
        int slot = flatSlot(name);
        return slot >= 0 ? ((long[]) flatValues[slot])[record] : nested(name).getLong(name);
    }

    @Override public float getFloat(String name) {
        int slot = flatSlot(name);
        return slot >= 0 ? flatFloat(slot) : nested(name).getFloat(name);
    }

    @Override public double getDouble(String name) {
        int slot = flatSlot(name);
        return slot >= 0 ? ((double[]) flatValues[slot])[record] : nested(name).getDouble(name);
    }

    @Override public boolean getBoolean(String name) {
        int slot = flatSlot(name);
        return slot >= 0 ? ((boolean[]) flatValues[slot])[record] : nested(name).getBoolean(name);
    }

    @Override public byte[] getBinary(String name) {
        int slot = flatSlot(name);
        return slot >= 0 ? LeafDecoder.bytesAt(flatValues[slot], record, flatSchemas[slot]) : nested(name).getBinary(name);
    }

    @Override public boolean testBinary(String name, BinaryValueTest test) {
        int slot = flatSlot(name);
        return slot >= 0 ? flatTestBinary(slot, test) : nested(name).testBinary(name, test);
    }

    @Override public PqStruct getStruct(String name) {
        return nested(name).getStruct(name);
    }

    /// The nested view, which serves every name the flat slots do not. A leaf below a
    /// struct that decodes as a flat column (every level of its path required) is not
    /// navigated by name: [#indexOf] maps it to its flat slot, and every leaf the matcher
    /// compiles for it reads by index.
    private NestedBatchDataView nested(String name) {
        if (nestedView == null) {
            throw new IllegalStateException("Predicate view has no nested column to serve field '"
                    + name + "'; a flat column below a struct is read by index");
        }
        return nestedView;
    }

    // ==================== Indexed ====================

    @Override public boolean isNull(int index) {
        if (index < flatProjected.length) {
            return flatNull(index);
        }
        return index < variantLeafBase
                ? nestedView.isNull(nestedIndex(index))
                : nestedView.isLeafNull(variantLeafCols[index - variantLeafBase]);
    }

    @Override public int getInt(int index) {
        return index < flatProjected.length
                ? ((int[]) flatValues[index])[record]
                : nestedView.getInt(nestedIndex(index));
    }

    @Override public long getLong(int index) {
        return index < flatProjected.length
                ? ((long[]) flatValues[index])[record]
                : nestedView.getLong(nestedIndex(index));
    }

    @Override public float getFloat(int index) {
        return index < flatProjected.length ? flatFloat(index) : nestedView.getFloat(nestedIndex(index));
    }

    @Override public double getDouble(int index) {
        return index < flatProjected.length
                ? ((double[]) flatValues[index])[record]
                : nestedView.getDouble(nestedIndex(index));
    }

    @Override public boolean getBoolean(int index) {
        return index < flatProjected.length
                ? ((boolean[]) flatValues[index])[record]
                : nestedView.getBoolean(nestedIndex(index));
    }

    @Override public byte[] getBinary(int index) {
        return index < flatProjected.length
                ? LeafDecoder.bytesAt(flatValues[index], record, flatSchemas[index])
                : nestedView.getBinary(nestedIndex(index));
    }

    @Override public boolean testBinary(int index, BinaryValueTest test) {
        return index < flatProjected.length
                ? flatTestBinary(index, test)
                : nestedView.testBinary(nestedIndex(index), test);
    }

    // ---- Never invoked by a compiled RowMatcher ----

    private static UnsupportedOperationException unsupported() {
        return new UnsupportedOperationException("Accessor not supported during predicate evaluation");
    }

    @Override public String getString(String name) { throw unsupported(); }
    @Override public LocalDate getDate(String name) { throw unsupported(); }
    @Override public LocalTime getTime(String name) { throw unsupported(); }
    @Override public Instant getTimestamp(String name) { throw unsupported(); }
    @Override public LocalDateTime getLocalTimestamp(String name) { throw unsupported(); }
    @Override public BigDecimal getDecimal(String name) { throw unsupported(); }
    @Override public UUID getUuid(String name) { throw unsupported(); }
    @Override public PqInterval getInterval(String name) { throw unsupported(); }
    @Override public Object getValue(String name) { throw unsupported(); }
    @Override public Object getRawValue(String name) { throw unsupported(); }
    @Override public PqList getList(String name) { throw unsupported(); }
    @Override public PqMap getMap(String name) { throw unsupported(); }
    @Override public PqVariant getVariant(String name) { throw unsupported(); }
    @Override public int getFieldCount() { throw unsupported(); }
    @Override public String getFieldName(int index) { throw unsupported(); }

    @Override public String getString(int index) { throw unsupported(); }
    @Override public LocalDate getDate(int index) { throw unsupported(); }
    @Override public LocalTime getTime(int index) { throw unsupported(); }
    @Override public Instant getTimestamp(int index) { throw unsupported(); }
    @Override public LocalDateTime getLocalTimestamp(int index) { throw unsupported(); }
    @Override public BigDecimal getDecimal(int index) { throw unsupported(); }
    @Override public UUID getUuid(int index) { throw unsupported(); }
    @Override public PqInterval getInterval(int index) { throw unsupported(); }
    @Override public PqVariant getVariant(int index) { throw unsupported(); }
    @Override public PqStruct getStruct(int index) { throw unsupported(); }
    @Override public PqFile getFile(String name) { throw unsupported(); }
    @Override public PqFile getFile(int index) { throw unsupported(); }
    @Override public PqList getList(int index) { throw unsupported(); }
    @Override public PqMap getMap(int index) { throw unsupported(); }
    @Override public Object getValue(int index) { throw unsupported(); }
    @Override public Object getRawValue(int index) { throw unsupported(); }
}
