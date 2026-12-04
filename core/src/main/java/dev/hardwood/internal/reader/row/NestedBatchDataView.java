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
import java.util.Arrays;
import java.util.UUID;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BinaryValueTest;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.variant.PqVariantImpl;
import dev.hardwood.internal.variant.VariantMetadata;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Batch data view for nested schemas.
///
/// Uses pre-computed [NestedBatchIndex] and flyweight cursor objects
/// to navigate directly over column arrays without per-row tree assembly.
public final class NestedBatchDataView {

    private final FileSchema schema;
    private final ProjectedSchema projectedSchema;
    private final TopLevelFieldMap fieldMap;

    // Maps projected field index -> original field index in root children
    private final int[] projectedFieldToOriginal;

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

    public NestedBatchDataView(FileSchema schema, ProjectedSchema projectedSchema) {
        this.schema = schema;
        this.projectedSchema = projectedSchema;
        this.fieldMap = TopLevelFieldMap.build(schema, projectedSchema);
        this.projectedFieldToOriginal = projectedSchema.getProjectedFieldIndices().clone();

        // Build direct-access mappings from projected field index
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

    /// Install batch data from the columns' batches: [NestedColumnBatch] objects whose index fields
    /// are already computed (by the cell's fill before publish, or, for the predicate columns of an
    /// exact-filtered `ColumnReader`, by the `SelectionEngine`), and flat batches of columns without
    /// repetition, read at the row.
    public void setBatchData(DecodedColumnBatch[] batches, ColumnSchema[] columnSchemas, String fileName) {
        this.batchIndex = NestedBatchIndex.buildFromBatches(
                batches, columnSchemas, schema, projectedSchema, fieldMap);
        this.currentFileName = fileName;
        cacheFieldArrays();
    }

    private String prefix() {
        return ExceptionContext.filePrefix(currentFileName);
    }

    /// The descriptor of the top-level field at `projectedIndex`.
    TopLevelFieldMap.FieldDesc fieldDesc(int projectedIndex) {
        return fieldDescs[projectedIndex];
    }

    /// A bitmap of the rows among the first `records` of the current batch in which the top-level
    /// group field at `projectedIndex` is present (set bit = present), written into `reuse` where
    /// it is large enough. A group is present where the definition level of its witness column at
    /// the record's first leaf (the column's record offset) reaches the group's threshold, as
    /// [#isNull(int)] tests it a row at a time.
    long[] presence(int projectedIndex, int records, long[] reuse) {
        int words = (records + 63) >>> 6;
        long[] bits = reuse != null && reuse.length >= words ? reuse : new long[words];
        int column;
        int threshold;
        switch (fieldDescs[projectedIndex]) {
            case TopLevelFieldMap.FieldDesc.Struct s -> {
                column = s.firstLeafProjCol();
                threshold = s.schema().maxDefinitionLevel();
            }
            case TopLevelFieldMap.FieldDesc.ListOf l -> {
                column = l.firstLeafProjCol();
                threshold = l.nullDefLevel();
            }
            case TopLevelFieldMap.FieldDesc.MapOf m -> {
                column = m.keyProjCol();
                threshold = m.nullDefLevel();
            }
            case TopLevelFieldMap.FieldDesc.Variant v -> {
                column = v.metadataCol() >= 0 ? v.metadataCol() : v.valueCol();
                threshold = v.nullDefLevel();
            }
            case TopLevelFieldMap.FieldDesc.Primitive p ->
                    throw new IllegalStateException("Field '" + p.name() + "' is a primitive, not a group");
        }
        if (column < 0) {
            // a struct with no projected leaf is present wherever its row is; a variant without
            // a projected binary child is absent
            Arrays.fill(bits, 0, words, fieldDescs[projectedIndex] instanceof TopLevelFieldMap.FieldDesc.Struct ? ~0L : 0L);
            return bits;
        }
        int[] recordOffsets = batchIndex.offsets[column];
        for (int w = 0; w < words; w++) {
            long word = 0L;
            int end = Math.min(records, (w + 1) << 6);
            for (int row = w << 6; row < end; row++) {
                int first = recordOffsets != null ? recordOffsets[row] : row;
                if (batchIndex.getDefLevel(column, first) >= threshold) {
                    word |= 1L << row;
                }
            }
            bits[w] = word;
        }
        return bits;
    }

    public void setRowIndex(int rowIndex) {
        this.rowIndex = rowIndex;
    }

    /// The position of the current row's first value in column `projCol`: through its record
    /// offsets, or the row itself for a column holding one value per row.
    private int valueIndex(int projCol) {
        int[] recordOffsets = batchIndex.offsets[projCol];
        return recordOffsets != null ? recordOffsets[rowIndex] : rowIndex;
    }

    // ==================== Index Lookup ====================

    private TopLevelFieldMap.FieldDesc lookupField(String name) {
        return fieldMap.getByName(name);
    }

    private TopLevelFieldMap.FieldDesc.Primitive lookupPrimitive(String name) {
        return (TopLevelFieldMap.FieldDesc.Primitive) lookupField(name);
    }

    private TopLevelFieldMap.FieldDesc.Primitive lookupPrimitiveByIndex(int projectedIndex) {
        return (TopLevelFieldMap.FieldDesc.Primitive) fieldDescs[projectedIndex];
    }

    public boolean isNull(String name) {
        TopLevelFieldMap.FieldDesc desc = lookupField(name);
        return isFieldNull(desc);
    }

    public boolean isNull(int projectedIndex) {
        int projCol = fieldToProjCol[projectedIndex];
        if (projCol >= 0) {
            int valueIdx = valueIndex(projCol);
            long[] validity = fieldElementValidity[projectedIndex];
            return validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L;
        }
        return isFieldNull(fieldDescs[projectedIndex]);
    }

    /// Whether the leaf at projected column `projCol` is null in the current row. The leaf must
    /// not be below a repeated field, so that it holds one entry per row.
    public boolean isLeafNull(int projCol) {
        return batchIndex.isElementNull(projCol, valueIndex(projCol));
    }

    private boolean isFieldNull(TopLevelFieldMap.FieldDesc desc) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Primitive p -> {
                int valueIdx = valueIndex(p.projectedCol());
                yield batchIndex.isElementNull(p.projectedCol(), valueIdx);
            }
            case TopLevelFieldMap.FieldDesc.Struct s -> isStructNull(s);
            case TopLevelFieldMap.FieldDesc.ListOf l ->
                    PqListImpl.isListNull(batchIndex, l, rowIndex, -1);
            case TopLevelFieldMap.FieldDesc.MapOf m ->
                    PqMapImpl.isMapNull(batchIndex, m, rowIndex, -1);
            case TopLevelFieldMap.FieldDesc.Variant v -> isVariantNull(v);
        };
    }

    private boolean isVariantNull(TopLevelFieldMap.FieldDesc.Variant desc) {
        // Variant nullness is determined by the def level of one of its binary
        // children — pick whichever is projected.
        int col = desc.metadataCol() >= 0 ? desc.metadataCol() : desc.valueCol();
        if (col < 0) {
            return true;
        }
        int valueIdx = valueIndex(col);
        int defLevel = batchIndex.getDefLevel(col, valueIdx);
        return defLevel < desc.nullDefLevel();
    }

    private boolean isStructNull(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        int col = structDesc.firstLeafProjCol();
        // the row's first leaf in every column, through its record offsets
        return col >= 0 && batchIndex.getDefLevel(col, valueIndex(col)) < structDesc.schema().maxDefinitionLevel();
    }

    // ==================== Primitive Type Accessors (by name) ====================

    public int getInt(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((int[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    public long getLong(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((long[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    public float getFloat(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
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

    public double getDouble(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((double[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    public boolean getBoolean(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new NullPointerException(prefix() + "Column '" + name + "' is null");
        }
        return ((boolean[]) batchIndex.valueArrays[projCol])[valueIdx];
    }

    // ==================== Primitive Type Accessors (by index) ====================

    public int getInt(int projectedIndex) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((int[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    public long getLong(int projectedIndex) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((long[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    public float getFloat(int projectedIndex) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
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

    public double getDouble(int projectedIndex) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((double[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    public boolean getBoolean(int projectedIndex) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            throw new NullPointerException(prefix() + "Column " + projectedIndex + " is null");
        }
        return ((boolean[]) fieldValueArrays[projectedIndex])[valueIdx];
    }

    // ==================== Object Type Accessors (by name) ====================

    public String getString(String name) {
        return getString(lookupPrimitive(name));
    }

    public byte[] getBinary(String name) {
        return getBinary(lookupPrimitive(name));
    }

    /// Tests the value of the binary field `name`; see [InPlaceBinaryAccessor#testBinary(String, BinaryValueTest)].
    public boolean testBinary(String name, BinaryValueTest test) {
        return testBinary(lookupPrimitive(name), test);
    }

    public LocalDate getDate(String name) {
        return readDate(lookupPrimitive(name));
    }

    public LocalTime getTime(String name) {
        return readTime(lookupPrimitive(name));
    }

    public Instant getTimestamp(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        TimestampAccessorKind.require(p.schema(), true);
        return readTimestamp(p);
    }

    public LocalDateTime getLocalTimestamp(String name) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitive(name);
        TimestampAccessorKind.require(p.schema(), false);
        return readLocalTimestamp(p);
    }

    public BigDecimal getDecimal(String name) {
        return readDecimal(lookupPrimitive(name));
    }

    public UUID getUuid(String name) {
        return readUuid(lookupPrimitive(name));
    }

    public PqInterval getInterval(String name) {
        return readInterval(lookupPrimitive(name));
    }

    // ==================== Object Type Accessors (by index) ====================

    public String getString(int projectedIndex) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
        long[] validity = fieldElementValidity[projectedIndex];
        if (validity != null && (validity[valueIdx >>> 6] & (1L << valueIdx)) == 0L) {
            return null;
        }
        LogicalAccessorKind.requireText(currentFileName, lookupPrimitiveByIndex(projectedIndex).schema());
        return ((BinaryBatchValues) fieldValueArrays[projectedIndex]).stringAt(valueIdx);
    }

    public byte[] getBinary(int projectedIndex) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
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
    public boolean testBinary(int projectedIndex, BinaryValueTest test) {
        int valueIdx = valueIndex(fieldToProjCol[projectedIndex]);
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

    public LocalDate getDate(int projectedIndex) {
        return readDate(lookupPrimitiveByIndex(projectedIndex));
    }

    public LocalTime getTime(int projectedIndex) {
        return readTime(lookupPrimitiveByIndex(projectedIndex));
    }

    public Instant getTimestamp(int projectedIndex) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitiveByIndex(projectedIndex);
        TimestampAccessorKind.require(p.schema(), true);
        return readTimestamp(p);
    }

    public LocalDateTime getLocalTimestamp(int projectedIndex) {
        TopLevelFieldMap.FieldDesc.Primitive p = lookupPrimitiveByIndex(projectedIndex);
        TimestampAccessorKind.require(p.schema(), false);
        return readLocalTimestamp(p);
    }

    public BigDecimal getDecimal(int projectedIndex) {
        return readDecimal(lookupPrimitiveByIndex(projectedIndex));
    }

    public UUID getUuid(int projectedIndex) {
        return readUuid(lookupPrimitiveByIndex(projectedIndex));
    }

    public PqInterval getInterval(int projectedIndex) {
        return readInterval(lookupPrimitiveByIndex(projectedIndex));
    }

    // ==================== Nested Type Accessors (by name) ====================

    public PqStruct getStruct(String name) {
        TopLevelFieldMap.FieldDesc.Struct structDesc = (TopLevelFieldMap.FieldDesc.Struct) lookupField(name);
        if (isStructNull(structDesc)) {
            return null;
        }
        return new PqStructImpl(batchIndex, structDesc, rowIndex);
    }

    public PqList getList(String name) {
        return createList((TopLevelFieldMap.FieldDesc.ListOf) lookupField(name));
    }

    public PqMap getMap(String name) {
        return createMap((TopLevelFieldMap.FieldDesc.MapOf) lookupField(name));
    }

    // ==================== Nested Type Accessors (by index) ====================

    public PqStruct getStruct(int projectedIndex) {
        TopLevelFieldMap.FieldDesc.Struct structDesc = (TopLevelFieldMap.FieldDesc.Struct) fieldDescs[projectedIndex];
        if (isStructNull(structDesc)) {
            return null;
        }
        return new PqStructImpl(batchIndex, structDesc, rowIndex);
    }

    public PqList getList(int projectedIndex) {
        return createList((TopLevelFieldMap.FieldDesc.ListOf) fieldDescs[projectedIndex]);
    }

    public PqMap getMap(int projectedIndex) {
        return createMap((TopLevelFieldMap.FieldDesc.MapOf) fieldDescs[projectedIndex]);
    }

    // ==================== Generic Value Access ====================

    public Object getValue(String name) {
        TopLevelFieldMap.FieldDesc desc = lookupField(name);
        return readValueImpl(desc, true);
    }

    public Object getValue(int projectedIndex) {
        return readValueImpl(fieldDescs[projectedIndex], true);
    }

    public Object getRawValue(String name) {
        TopLevelFieldMap.FieldDesc desc = lookupField(name);
        return readValueImpl(desc, false);
    }

    public Object getRawValue(int projectedIndex) {
        return readValueImpl(fieldDescs[projectedIndex], false);
    }

    // ==================== Metadata ====================

    public int getFieldCount() {
        return projectedFieldToOriginal.length;
    }

    public String getFieldName(int projectedIndex) {
        if (projectedIndex < 0 || projectedIndex >= projectedFieldToOriginal.length) {
            throw new IndexOutOfBoundsException(prefix() + "Field index " + projectedIndex
                    + " is out of bounds for a projection of " + projectedFieldToOriginal.length + " fields");
        }
        int originalFieldIndex = projectedFieldToOriginal[projectedIndex];
        return schema.getRootNode().children().get(originalFieldIndex).name();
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

    private String getString(TopLevelFieldMap.FieldDesc.Primitive p) {
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            return null;
        }
        return LeafDecoder.readString(batchIndex, projCol, valueIdx, p.schema());
    }

    private byte[] getBinary(TopLevelFieldMap.FieldDesc.Primitive p) {
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            return null;
        }
        return batchIndex.getBinary(projCol, valueIdx);
    }

    /// The value index of `p` in the current record, or -1 when the field is null.
    private int valueIndexOrNull(TopLevelFieldMap.FieldDesc.Primitive p) {
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        return batchIndex.isElementNull(projCol, valueIdx) ? -1 : valueIdx;
    }

    private boolean testBinary(TopLevelFieldMap.FieldDesc.Primitive p, BinaryValueTest test) {
        int projCol = p.projectedCol();
        int valueIdx = valueIndex(projCol);
        if (batchIndex.isElementNull(projCol, valueIdx)) {
            throw new IllegalStateException("Field '" + p.schema().name() + "' is null");
        }
        return batchIndex.testBinary(projCol, valueIdx, test);
    }

    private LocalDate readDate(TopLevelFieldMap.FieldDesc.Primitive p) {
        int valueIdx = valueIndexOrNull(p);
        if (valueIdx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readDate(batchIndex, p.projectedCol(), valueIdx, p.schema());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private LocalTime readTime(TopLevelFieldMap.FieldDesc.Primitive p) {
        int valueIdx = valueIndexOrNull(p);
        if (valueIdx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readTime(batchIndex, p.projectedCol(), valueIdx, p.schema());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    /// The [Instant] a UTC-adjusted `TIMESTAMP` field holds, or the one a legacy
    /// `INT96` field holds by convention. The caller has already established through
    /// [TimestampAccessorKind] that the field is the UTC-adjusted kind.
    private Instant readTimestamp(TopLevelFieldMap.FieldDesc.Primitive p) {
        int valueIdx = valueIndexOrNull(p);
        if (valueIdx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readTimestamp(batchIndex, p.projectedCol(), valueIdx, p.schema());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private LocalDateTime readLocalTimestamp(TopLevelFieldMap.FieldDesc.Primitive p) {
        int valueIdx = valueIndexOrNull(p);
        if (valueIdx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readLocalTimestamp(batchIndex, p.projectedCol(), valueIdx, p.schema());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private BigDecimal readDecimal(TopLevelFieldMap.FieldDesc.Primitive p) {
        int valueIdx = valueIndexOrNull(p);
        if (valueIdx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readDecimal(batchIndex, p.projectedCol(), valueIdx, p.schema());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private UUID readUuid(TopLevelFieldMap.FieldDesc.Primitive p) {
        int valueIdx = valueIndexOrNull(p);
        if (valueIdx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readUuid(batchIndex, p.projectedCol(), valueIdx, p.schema());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private PqInterval readInterval(TopLevelFieldMap.FieldDesc.Primitive p) {
        int valueIdx = valueIndexOrNull(p);
        if (valueIdx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readInterval(batchIndex, p.projectedCol(), valueIdx, p.schema());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private PqList createList(TopLevelFieldMap.FieldDesc.ListOf listDesc) {
        return PqListImpl.createGenericList(batchIndex, listDesc, rowIndex, -1);
    }

    private PqMap createMap(TopLevelFieldMap.FieldDesc.MapOf mapDesc) {
        return PqMapImpl.create(batchIndex, mapDesc, rowIndex, -1);
    }

    private Object readValueImpl(TopLevelFieldMap.FieldDesc desc, boolean decode) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Primitive p -> {
                int valueIdx = valueIndex(p.projectedCol());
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

    public PqFile getFile(String name) {
        return readFile(lookupField(name));
    }

    public PqFile getFile(int projectedIndex) {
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

    public PqVariant getVariant(String name) {
        return createVariant((TopLevelFieldMap.FieldDesc.Variant) lookupField(name));
    }

    public PqVariant getVariant(int projectedIndex) {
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
        int metaIdx = valueIndex(desc.metadataCol());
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
            byte[] value = batchIndex.getBinary(valueCol, valueIndex(valueCol));
            return new PqVariantImpl(metadataBytes, value);
        }
        catch (RuntimeException e) {
            throw desc.decodeFailure(currentFileName, e);
        }
    }
}
