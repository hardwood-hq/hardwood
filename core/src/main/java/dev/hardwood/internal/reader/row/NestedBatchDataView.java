/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BinaryValueTest;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.plan.BatchSizing;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.variant.PqVariantImpl;
import dev.hardwood.internal.variant.VariantMetadata;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// The top-level fields of a row read that are read through flyweights, and the nested predicate
/// columns of a per-record filter, over the column batches of the current batch: maps a field to
/// its descriptor ([TopLevelFieldMap]) and the current row to its position, and hands out
/// flyweights over the batch's [NestedBatchIndex], which it rebuilds for each batch.
final class NestedBatchDataView {

    private final ProjectedSchema projectedSchema;
    private final TopLevelFieldMap fieldMap;

    private NestedBatchIndex batchIndex;
    private int rowIndex;

    // File name from the current batch — used to enrich exception messages
    private String currentFileName;

    // Direct-access cache for by-index accessors (built once in constructor, arrays refreshed per batch)
    private final TopLevelFieldMap.FieldDesc[] fieldDescs;     // projFieldIdx → FieldDesc
    private final int[] fieldToProjCol;                        // projFieldIdx → projectedColumnIdx (-1 for non-primitives)
    private Object[] fieldValueArrays;                         // projFieldIdx → raw value array (int[], long[], etc.)
    /// Per projected field index → leaf validity bitmap (set bit = present).
    /// `null` means every leaf for that field in the current batch is present.
    private long[][] fieldElementValidity;

    /// The layers of each projected column.
    private final NestedLevelComputer.Layers[] columnLayers;

    /// @param layers the layers of every column of `schema`, by column index
    NestedBatchDataView(FileSchema schema, NestedLevelComputer.Layers[] layers,
                               ProjectedSchema projectedSchema) {
        this.projectedSchema = projectedSchema;
        this.fieldMap = TopLevelFieldMap.build(schema, layers, projectedSchema);
        this.columnLayers = NestedBatchIndex.layersOf(layers, projectedSchema);

        // Build direct-access mappings from projected field index
        int[] projectedFieldToOriginal = projectedSchema.getProjectedFieldIndices();
        int fieldCount = projectedFieldToOriginal.length;
        this.fieldDescs = new TopLevelFieldMap.FieldDesc[fieldCount];
        this.fieldToProjCol = new int[fieldCount];
        this.fieldValueArrays = new Object[fieldCount];
        this.fieldElementValidity = new long[fieldCount][];
        for (int f = 0; f < fieldCount; f++) {
            TopLevelFieldMap.FieldDesc desc = fieldMap.getByOriginalIndex(projectedFieldToOriginal[f]);
            fieldDescs[f] = desc;
            if (desc instanceof TopLevelFieldMap.FieldDesc.Primitive p) {
                fieldToProjCol[f] = p.projectedCol();
            } else {
                fieldToProjCol[f] = -1;
            }
        }
    }

    /// Install batch data from the columns' batches: [NestedColumnBatch] objects with the real view
    /// the cell's fill built before publish, and flat batches of columns without repetition, read
    /// at the row.
    void setBatchData(DecodedColumnBatch[] batches, ColumnSchema[] columnSchemas, String fileName) {
        this.batchIndex = NestedBatchIndex.buildFromBatches(batches, columnSchemas, columnLayers, projectedSchema,
                fieldMap.siblingChecks());
        this.currentFileName = fileName;
        cacheFieldArrays();
    }

    private String prefix() {
        return ExceptionContext.filePrefix(currentFileName);
    }

    /// Whether a flyweight reads a layer's validity from projected column `column`, which a flat
    /// column's batches must then carry.
    boolean carriesLayers(int column) {
        return fieldMap.carriesLayers(column);
    }

    /// The descriptor of the top-level field at `projectedIndex`.
    TopLevelFieldMap.FieldDesc fieldDesc(int projectedIndex) {
        return fieldDescs[projectedIndex];
    }

    /// The validity over the current batch's rows (set bit = present) of the top-level group field
    /// at `projectedIndex`: its layer's validity, `null` where every row holds it, or
    /// [#NONE_PRESENT] for a variant whose binary children are both pruned.
    long[] validity(int projectedIndex) {
        TopLevelFieldMap.FieldDesc desc = fieldDescs[projectedIndex];
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Struct s -> batchIndex.layerValidity(s.firstLeafProjCol(), s.layer());
            case TopLevelFieldMap.FieldDesc.ListOf l -> batchIndex.layerValidity(l.firstLeafProjCol(), l.layer());
            case TopLevelFieldMap.FieldDesc.MapOf m -> batchIndex.layerValidity(m.keyProjCol(), m.layer());
            case TopLevelFieldMap.FieldDesc.Variant v -> {
                int col = v.metadataCol() >= 0 ? v.metadataCol() : v.valueCol();
                yield col < 0 ? NONE_PRESENT : batchIndex.layerValidity(col, v.layer());
            }
            case TopLevelFieldMap.FieldDesc.Primitive p ->
                    throw new IllegalStateException("Field '" + p.name() + "' is a primitive, not a group");
        };
    }

    /// A validity in which no row of a batch is present.
    static final long[] NONE_PRESENT = new long[(BatchSizing.MAX_BATCH + 63) >>> 6];

    void setRowIndex(int rowIndex) {
        this.rowIndex = rowIndex;
    }

    // ==================== Index Lookup ====================

    private TopLevelFieldMap.FieldDesc.Primitive lookupPrimitiveByIndex(int projectedIndex) {
        return (TopLevelFieldMap.FieldDesc.Primitive) fieldDescs[projectedIndex];
    }

    boolean isNull(int projectedIndex) {
        int projCol = fieldToProjCol[projectedIndex];
        if (projCol >= 0) {
            int valueIdx = rowIndex;
            long[] validity = fieldElementValidity[projectedIndex];
            return validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L;
        }
        return isFieldNull(fieldDescs[projectedIndex]);
    }

    /// Whether the leaf at projected column `projCol` is null in the current row. The leaf must
    /// not be below a repeated field, so that it holds one entry per row.
    boolean isLeafNull(int projCol) {
        return batchIndex.isElementNull(projCol, rowIndex);
    }

    private boolean isFieldNull(TopLevelFieldMap.FieldDesc desc) {
        return batchIndex.isNull(desc, rowIndex);
    }

    private boolean isVariantNull(TopLevelFieldMap.FieldDesc.Variant desc) {
        return batchIndex.isNull(desc, rowIndex);
    }

    private boolean isStructNull(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        return batchIndex.isNull(structDesc, rowIndex);
    }

    // ==================== Primitive Type Accessors (by index) ====================

    int getInt(int projectedIndex) {
        int valueIdx = rowIndex;
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((int[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    long getLong(int projectedIndex) {
        int valueIdx = rowIndex;
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((long[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    float getFloat(int projectedIndex) {
        int valueIdx = rowIndex;
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitiveByIndex(projectedIndex);
        if (p.schema().type() != PhysicalType.FLOAT) {
            LogicalAccessorKind.requireFloat16(batchIndex.fileName, p.schema());
        }
        try {
            return LeafDecoder.floatAt(fieldValueArrays[projectedIndex], valueIdx);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    double getDouble(int projectedIndex) {
        int valueIdx = rowIndex;
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((double[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    boolean getBoolean(int projectedIndex) {
        int valueIdx = rowIndex;
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((boolean[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    // ==================== Object Type Accessors (by index) ====================

    byte[] getBinary(int projectedIndex) {
        int valueIdx = rowIndex;
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            return null;
        }
        Object values = fieldValueArrays[projectedIndex];
        if (values instanceof BinaryBatchValues binary) {
            return binary.byteArrayAt(valueIdx);
        }
        // a FLOAT16 held as floats, or a column that holds no bytes
        return LeafDecoder.bytesAt(values, valueIdx, lookupPrimitiveByIndex(projectedIndex).schema().column());
    }

    /// Tests the value of the binary field at `projectedIndex`; see
    /// [InPlaceBinaryAccessor#testBinary(int, BinaryValueTest)].
    boolean testBinary(int projectedIndex, BinaryValueTest test) {
        int valueIdx = rowIndex;
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new IllegalStateException("Field '" + lookupPrimitiveByIndex(projectedIndex).schema().name() + "' is null");
        }
        Object values = fieldValueArrays[projectedIndex];
        if (values instanceof BinaryBatchValues binary) {
            return binary.testAt(valueIdx, test);
        }
        // a FLOAT16 held as floats, or a column that holds no bytes
        return LeafDecoder.testBytesAt(values, valueIdx, lookupPrimitiveByIndex(projectedIndex).schema().column(),
                test);
    }

    // ==================== Nested Type Accessors (by index) ====================

    PqStruct getStruct(int projectedIndex) {
        TopLevelFieldMap.FieldDesc.Struct structDesc = (TopLevelFieldMap.FieldDesc.Struct) fieldDescs[projectedIndex];
        if (isStructNull(structDesc)) {
            return null;
        }
        return new PqStructImpl(batchIndex, structDesc, rowIndex);
    }

    PqList getList(int projectedIndex) {
        return createList((TopLevelFieldMap.FieldDesc.ListOf) fieldDescs[projectedIndex]);
    }

    PqMap getMap(int projectedIndex) {
        return createMap((TopLevelFieldMap.FieldDesc.MapOf) fieldDescs[projectedIndex]);
    }

    // ==================== Generic Value Access ====================

    Object getValue(int projectedIndex) {
        return readValueImpl(fieldDescs[projectedIndex], true);
    }

    Object getRawValue(int projectedIndex) {
        return readValueImpl(fieldDescs[projectedIndex], false);
    }

    // ==================== By name, for the per-record filter (PredicateView) ====================

    boolean isNull(String name) {
        TopLevelFieldMap.FieldDesc desc = lookupField(name);
        return isFieldNull(desc);
    }

    int getInt(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = rowIndex;
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((int[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    long getLong(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = rowIndex;
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((long[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    float getFloat(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = rowIndex;
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        if (p.schema().type() != PhysicalType.FLOAT) {
            LogicalAccessorKind.requireFloat16(batchIndex.fileName, p.schema());
        }
        try {
            return LeafDecoder.floatAt(batchIndex.valueArrays[projCol], valueIdx);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    double getDouble(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = rowIndex;
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((double[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    boolean getBoolean(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = rowIndex;
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((boolean[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    byte[] getBinary(String name) {
        return getBinary(lookupPrimitive(name));
    }

    /// Tests the value of the binary field `name`; see [InPlaceBinaryAccessor#testBinary(String, BinaryValueTest)].
    boolean testBinary(String name, BinaryValueTest test) {
        return testBinary(lookupPrimitive(name), test);
    }

    PqStruct getStruct(String name) {
        TopLevelFieldMap.FieldDesc.Struct structDesc = (TopLevelFieldMap.FieldDesc.Struct) lookupField(name);
        if (isStructNull(structDesc)) {
            return null;
        }
        return new PqStructImpl(batchIndex, structDesc, rowIndex);
    }

    private TopLevelFieldMap.FieldDesc lookupField(String name) {
        return fieldMap.getByName(name);
    }

    private TopLevelFieldMap.FieldDesc.Primitive lookupPrimitive(String name) {
        return (TopLevelFieldMap.FieldDesc.Primitive) lookupField(name);
    }

    private byte[] getBinary(TopLevelFieldMap.FieldDesc.Primitive p) {
        int projCol = p.projectedCol();
        int valueIdx = rowIndex;
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            return null;
        }
        return batchIndex.getBinary(projCol, valueIdx);
    }

    private boolean testBinary(TopLevelFieldMap.FieldDesc.Primitive p, BinaryValueTest test) {
        int projCol = p.projectedCol();
        int valueIdx = rowIndex;
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new IllegalStateException("Field '" + p.schema().name() + "' is null");
        }
        return batchIndex.testBinary(projCol, valueIdx, test);
    }

    // ==================== Internal Helpers ====================

    /// Populate per-field cached value arrays and null bitmaps from the current batch.
    /// Called once per setBatchData() to enable direct-access by-index primitive accessors.
    private void cacheFieldArrays() {
        for (int f = 0; f < fieldToProjCol.length; f++) {
            int projCol = fieldToProjCol[f];
            if (projCol >= 0) {
                fieldValueArrays[f] = batchIndex.valueArrays[projCol];
                fieldElementValidity[f] = batchIndex.elementValidity[projCol];
            }
        }
    }

    private PqList createList(TopLevelFieldMap.FieldDesc.ListOf listDesc) {
        return PqListImpl.createGenericList(batchIndex, listDesc, rowIndex);
    }

    private PqMap createMap(TopLevelFieldMap.FieldDesc.MapOf mapDesc) {
        return PqMapImpl.create(batchIndex, mapDesc, rowIndex);
    }

    private Object readValueImpl(TopLevelFieldMap.FieldDesc desc, boolean decode) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Primitive p -> {
                int valueIdx = rowIndex;
                if (batchIndex.isElementNull(p.projectedCol(), valueIdx)) {
                    yield null;
                }
                yield decode
                        ? batchIndex.decodeLeaf(p.projectedCol(), valueIdx, p.schema())
                        : batchIndex.getValue(p.projectedCol(), valueIdx);
            }
            case TopLevelFieldMap.FieldDesc.Struct s -> {
                if (isStructNull(s)) {
                    yield null;
                }
                yield decode && s.schema().isFile() ? createFile(s) : new PqStructImpl(batchIndex, s, rowIndex);
            }
            case TopLevelFieldMap.FieldDesc.ListOf l -> createList(l);
            case TopLevelFieldMap.FieldDesc.MapOf m -> createMap(m);
            case TopLevelFieldMap.FieldDesc.Variant v -> createVariant(v);
        };
    }

    // ==================== FILE accessor ====================

    PqFile getFile(int projectedIndex) {
        return readFile(fieldDescs[projectedIndex]);
    }

    private PqFile readFile(TopLevelFieldMap.FieldDesc desc) {
        TopLevelFieldMap.FieldDesc.Struct structDesc = FileValues.fileDesc(desc);
        return isStructNull(structDesc) ? null : createFile(structDesc);
    }

    private PqFile createFile(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        return FileValues.read(new PqStructImpl(batchIndex, structDesc, rowIndex), structDesc, batchIndex);
    }

    // ==================== Variant accessor ====================

    PqVariant getVariant(int projectedIndex) {
        return createVariant((TopLevelFieldMap.FieldDesc.Variant) fieldDescs[projectedIndex]);
    }

    private final VariantShredReassembler variantReassembler = new VariantShredReassembler();

    private PqVariant createVariant(TopLevelFieldMap.FieldDesc.Variant desc) {
        // A malformed `metadata` / `value` is the file's fault and names the
        // column as well (createVariantInternal), matching what the read
        // pipeline reports; any other failure gets the file name here.
        try {
            return createVariantInternal(desc);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private PqVariant createVariantInternal(TopLevelFieldMap.FieldDesc.Variant desc) {
        if (isVariantNull(desc)) {
            return null;
        }
        int metaIdx = rowIndex;
        byte[] metadataBytes = batchIndex.getBinary(desc.metadataCol(), metaIdx);

        // Shredded when the top-level ShredLevel has a typed_value component.
        boolean shredded = desc.root().typed() != null;
        int valueCol = desc.valueCol();
        try {
            if (shredded) {
                VariantMetadata meta = new VariantMetadata(metadataBytes);
                variantReassembler.setCurrentMetadata(meta);
                byte[] value = variantReassembler.reassemble(desc.root(), batchIndex, rowIndex);
                return new PqVariantImpl(meta, value, 0);
            }
            // Unshredded: the raw value bytes ARE the canonical value bytes.
            byte[] value = batchIndex.getBinary(valueCol, rowIndex);
            return new PqVariantImpl(metadataBytes, value);
        }
        catch (RuntimeException e) {
            throw desc.decodeFailure(currentFileName, e);
        }
    }
}
