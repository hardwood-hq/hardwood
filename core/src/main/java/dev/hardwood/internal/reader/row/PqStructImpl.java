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
import java.util.UUID;

import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BinaryValueTest;
import dev.hardwood.internal.util.InternedNameMap;
import dev.hardwood.internal.util.StringToIntMap;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.SchemaNode;

/// Flyweight [PqStruct] that navigates directly over column arrays, at one position: the struct's
/// index among the items of its layer, which every column below it shares. A top-level struct's
/// position is its row; a struct element of a list or map, its element's position.
final class PqStructImpl implements PqStruct, InPlaceBinaryAccessor, FieldSchemaAccessor {

    private final HeldBatch batch;
    private final TopLevelFieldMap.FieldDesc.Struct desc;
    private final int position;
    /// Per child, the projected column of a primitive one, `-1` for a group; held by the flyweight
    /// so that an accessor reaches a child's column in one load.
    private final int[] leafCols;

    PqStructImpl(HeldBatch batch, TopLevelFieldMap.FieldDesc.Struct desc, int position) {
        this.batch = batch;
        this.desc = desc;
        this.position = position;
        this.leafCols = desc.leafCols();
    }

    /// The projected column of the child at `fieldIndex`, `-1` for a group child.
    ///
    /// @throws IndexOutOfBoundsException for an index past the children
    private int leafCol(int fieldIndex) {
        int[] cols = leafCols;
        if (fieldIndex < 0 || fieldIndex >= cols.length) {
            childAt(fieldIndex);
        }
        return cols[fieldIndex];
    }

    /// Whether the value of primitive column `col` is null at this struct's position.
    private boolean absent(int col) {
        long[] present = batch.leafPresence[col];
        return (present[position >>> 6] & (1L << position)) == 0L;
    }

    /// The batch values of the binary field at `fieldIndex`, or `null` for a null value.
    /// [#binaryIndexAt] gives the value's position in them. For a reader that copies the value only
    /// when it is asked for, and reads its bytes in place until then.
    BinaryBatchValues binaryValuesAt(int fieldIndex) {
        int projCol = primitiveAt(fieldIndex, "bytes").projectedCol();
        if (batch.isLeafNull(projCol, position)) {
            return null;
        }
        return (BinaryBatchValues) batch.values[projCol];
    }

    /// The position of the binary field at `fieldIndex` in [#binaryValuesAt].
    int binaryIndexAt(int fieldIndex) {
        return position;
    }

    // ==================== Primitive Types ====================

    @Override
    public int getInt(String name) {
        int fieldIndex = indexOf(name);
        int col = leafCols[fieldIndex];
        int[] values = col >= 0 ? batch.ints[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "an int");
        }
        if (batch.isLeafNull(col, position)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public int getInt(int fieldIndex) {
        int col = leafCol(fieldIndex);
        int[] values = col >= 0 ? batch.ints[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "an int");
        }
        if (absent(col)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public long getLong(String name) {
        int fieldIndex = indexOf(name);
        int col = leafCols[fieldIndex];
        long[] values = col >= 0 ? batch.longs[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "a long");
        }
        if (batch.isLeafNull(col, position)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public long getLong(int fieldIndex) {
        int col = leafCol(fieldIndex);
        long[] values = col >= 0 ? batch.longs[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "a long");
        }
        if (absent(col)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public float getFloat(String name) {
        return readFloat(lookupPrimitive(name, "a float"));
    }

    @Override
    public float getFloat(int fieldIndex) {
        return readFloat(primitiveAt(fieldIndex, "a float"));
    }

    @Override
    public double getDouble(String name) {
        int fieldIndex = indexOf(name);
        int col = leafCols[fieldIndex];
        double[] values = col >= 0 ? batch.doubles[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "a double");
        }
        if (batch.isLeafNull(col, position)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public double getDouble(int fieldIndex) {
        int col = leafCol(fieldIndex);
        double[] values = col >= 0 ? batch.doubles[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "a double");
        }
        if (absent(col)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public boolean getBoolean(String name) {
        int fieldIndex = indexOf(name);
        int col = leafCols[fieldIndex];
        boolean[] values = col >= 0 ? batch.booleans[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "a boolean");
        }
        if (batch.isLeafNull(col, position)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public boolean getBoolean(int fieldIndex) {
        int col = leafCol(fieldIndex);
        boolean[] values = col >= 0 ? batch.booleans[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "a boolean");
        }
        if (absent(col)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    // ==================== Object Types ====================

    @Override
    public String getString(String name) {
        return readString(lookupPrimitive(name, "a string"));
    }

    @Override
    public String getString(int fieldIndex) {
        return readString(primitiveAt(fieldIndex, "a string"));
    }

    @Override
    public byte[] getBinary(String name) {
        return readBinary(lookupPrimitive(name, "bytes"));
    }

    @Override
    public byte[] getBinary(int fieldIndex) {
        return readBinary(primitiveAt(fieldIndex, "bytes"));
    }

    @Override
    public boolean testBinary(String name, BinaryValueTest test) {
        return testBinary(lookupPrimitive(name, "bytes"), test);
    }

    @Override
    public boolean testBinary(int fieldIndex, BinaryValueTest test) {
        return testBinary(primitiveAt(fieldIndex, "bytes"), test);
    }

    @Override
    public LocalDate getDate(String name) {
        return readDate(lookupPrimitive(name, "a date"));
    }

    @Override
    public LocalDate getDate(int fieldIndex) {
        return readDate(primitiveAt(fieldIndex, "a date"));
    }

    @Override
    public LocalTime getTime(String name) {
        return readTime(lookupPrimitive(name, "a time"));
    }

    @Override
    public LocalTime getTime(int fieldIndex) {
        return readTime(primitiveAt(fieldIndex, "a time"));
    }

    @Override
    public Instant getTimestamp(String name) {
        TopLevelFieldMap.FieldDesc.Primitive child = lookupPrimitive(name, "a timestamp");
        if (TimestampAccessorKind.isOtherKind(child.schema(), true)) {
            throw timestampKind(child, true);
        }
        return readTimestamp(child);
    }

    @Override
    public Instant getTimestamp(int fieldIndex) {
        TopLevelFieldMap.FieldDesc.Primitive child = primitiveAt(fieldIndex, "a timestamp");
        if (TimestampAccessorKind.isOtherKind(child.schema(), true)) {
            throw timestampKind(child, true);
        }
        return readTimestamp(child);
    }

    @Override
    public LocalDateTime getLocalTimestamp(String name) {
        TopLevelFieldMap.FieldDesc.Primitive child = lookupPrimitive(name, "a local timestamp");
        if (TimestampAccessorKind.isOtherKind(child.schema(), false)) {
            throw timestampKind(child, false);
        }
        return readLocalTimestamp(child);
    }

    @Override
    public LocalDateTime getLocalTimestamp(int fieldIndex) {
        TopLevelFieldMap.FieldDesc.Primitive child = primitiveAt(fieldIndex, "a local timestamp");
        if (TimestampAccessorKind.isOtherKind(child.schema(), false)) {
            throw timestampKind(child, false);
        }
        return readLocalTimestamp(child);
    }

    @Override
    public BigDecimal getDecimal(String name) {
        return readDecimal(lookupPrimitive(name, "a decimal"));
    }

    @Override
    public BigDecimal getDecimal(int fieldIndex) {
        return readDecimal(primitiveAt(fieldIndex, "a decimal"));
    }

    @Override
    public UUID getUuid(String name) {
        return readUuid(lookupPrimitive(name, "a UUID"));
    }

    @Override
    public UUID getUuid(int fieldIndex) {
        return readUuid(primitiveAt(fieldIndex, "a UUID"));
    }

    @Override
    public PqInterval getInterval(String name) {
        return readInterval(lookupPrimitive(name, "an interval"));
    }

    @Override
    public PqInterval getInterval(int fieldIndex) {
        return readInterval(primitiveAt(fieldIndex, "an interval"));
    }

    // ==================== Nested Types ====================

    @Override
    public PqStruct getStruct(String name) {
        return readStruct(structAt(lookupChild(name)));
    }

    @Override
    public PqStruct getStruct(int fieldIndex) {
        return readStruct(structAt(childAt(fieldIndex)));
    }

    @Override
    public PqList getList(String name) {
        return PqListImpl.createGenericList(batch, listAt(lookupChild(name)), position);
    }

    @Override
    public PqList getList(int fieldIndex) {
        return PqListImpl.createGenericList(batch, listAt(childAt(fieldIndex)), position);
    }

    @Override
    public PqMap getMap(String name) {
        return PqMapImpl.create(batch, mapAt(lookupChild(name)), position);
    }

    @Override
    public PqMap getMap(int fieldIndex) {
        return PqMapImpl.create(batch, mapAt(childAt(fieldIndex)), position);
    }

    @Override
    public PqFile getFile(String name) {
        return readFile(fileAt(lookupChild(name)));
    }

    @Override
    public PqFile getFile(int fieldIndex) {
        return readFile(fileAt(childAt(fieldIndex)));
    }

    @Override
    public PqVariant getVariant(String name) {
        return readVariant(variantAt(lookupChild(name)));
    }

    @Override
    public PqVariant getVariant(int fieldIndex) {
        return readVariant(variantAt(childAt(fieldIndex)));
    }

    // ==================== Generic Fallback ====================

    @Override
    public Object getValue(String name) {
        return readValueImpl(lookupChild(name), true);
    }

    @Override
    public Object getValue(int fieldIndex) {
        return readValueImpl(childAt(fieldIndex), true);
    }

    @Override
    public Object getRawValue(String name) {
        return readValueImpl(lookupChild(name), false);
    }

    @Override
    public Object getRawValue(int fieldIndex) {
        return readValueImpl(childAt(fieldIndex), false);
    }

    // ==================== Metadata ====================

    @Override
    public boolean isNull(String name) {
        return isFieldNull(lookupChild(name));
    }

    @Override
    public boolean isNull(int fieldIndex) {
        int col = leafCol(fieldIndex);
        return col >= 0 ? absent(col) : isFieldNull(childAt(fieldIndex));
    }

    @Override
    public int getFieldCount() {
        return desc.children().length;
    }

    @Override
    public String getFieldName(int index) {
        return childAt(index).name();
    }

    @Override
    public SchemaNode getFieldSchema(int fieldIndex) {
        return childAt(fieldIndex).field();
    }

    /// Resolves a field index against the struct's projected children.
    private TopLevelFieldMap.FieldDesc childAt(int fieldIndex) {
        TopLevelFieldMap.FieldDesc[] children = desc.children();
        if (fieldIndex < 0 || fieldIndex >= children.length) {
            throw new IndexOutOfBoundsException("Field index " + fieldIndex
                    + " is out of bounds for a struct of " + children.length + " fields");
        }
        return children[fieldIndex];
    }

    // ==================== Primitive Read Helpers ====================

    private float readFloat(TopLevelFieldMap.FieldDesc.Primitive child) {
        if (child.schema().type() != PhysicalType.FLOAT) {
            LogicalAccessorKind.requireFloat16(batch.fileName, child.schema(),
                    LogicalAccessorKind.Surface.FIELD);
        }
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isLeafNull(projCol, idx)) {
            throw new NullPointerException("Field '" + child.schema().name() + "' is null");
        }
        return LeafDecoder.floatAt(batch.values[projCol], idx);
    }

    private String readString(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isLeafNull(projCol, idx)) {
            return null;
        }
        return LeafDecoder.readString(batch, projCol, idx, child.schema(),
                LogicalAccessorKind.Surface.FIELD);
    }

    private byte[] readBinary(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isLeafNull(projCol, idx)) {
            return null;
        }
        if (batch.values[projCol] instanceof BinaryBatchValues values) {
            return values.byteArrayAt(idx);
        }
        if (!BatchValueForm.isFloat16(child.schema().logicalType())) {
            throw LogicalAccessorKind.mismatch(batch.fileName, child.schema(), "bytes",
                    LogicalAccessorKind.Surface.FIELD);
        }
        return batch.getBinary(projCol, idx);
    }

    private boolean testBinary(TopLevelFieldMap.FieldDesc.Primitive child, BinaryValueTest test) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isLeafNull(projCol, idx)) {
            throw new IllegalStateException("Field '" + child.schema().name() + "' is null");
        }
        return batch.testBinary(projCol, idx, test);
    }

    /// The value index of `child` in the current record, or -1 when the field is null.
    private int valueIndexOrNull(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        return batch.isLeafNull(projCol, idx) ? -1 : idx;
    }

    private LocalDate readDate(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readDate(batch, child.projectedCol(), idx, child.schema(),
                LogicalAccessorKind.Surface.FIELD);
    }

    private LocalTime readTime(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        if (idx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readTime(batch, child.projectedCol(), idx, child.schema());
        }
        catch (ClassCastException | NullPointerException e) {
            throw LogicalAccessorKind.restate(e, batch.fileName, child.schema(), LogicalType.TimeType.class,
                    "a time", LogicalAccessorKind.Surface.FIELD);
        }
    }

    private Instant readTimestamp(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        if (idx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readTimestamp(batch, child.projectedCol(), idx, child.schema());
        }
        catch (ClassCastException | NullPointerException e) {
            throw LogicalAccessorKind.restate(e, batch.fileName, child.schema(), LogicalType.TimestampType.class,
                    "a timestamp", LogicalAccessorKind.Surface.FIELD);
        }
    }

    private LocalDateTime readLocalTimestamp(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        if (idx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readLocalTimestamp(batch, child.projectedCol(), idx, child.schema());
        }
        catch (ClassCastException | NullPointerException e) {
            throw LogicalAccessorKind.restate(e, batch.fileName, child.schema(), LogicalType.TimestampType.class,
                    "a local timestamp", LogicalAccessorKind.Surface.FIELD);
        }
    }

    private BigDecimal readDecimal(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        if (idx < 0) {
            return null;
        }
        try {
            return LeafDecoder.readDecimal(batch, child.projectedCol(), idx, child.schema());
        }
        catch (ClassCastException | NullPointerException e) {
            throw LogicalAccessorKind.restate(e, batch.fileName, child.schema(), LogicalType.DecimalType.class,
                    "a decimal", LogicalAccessorKind.Surface.FIELD);
        }
    }

    private UUID readUuid(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readUuid(batch, child.projectedCol(), idx, child.schema(),
                LogicalAccessorKind.Surface.FIELD);
    }

    private PqInterval readInterval(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readInterval(batch, child.projectedCol(), idx, child.schema(),
                LogicalAccessorKind.Surface.FIELD);
    }

    private PqStruct readStruct(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        if (isStructNull(structDesc)) {
            return null;
        }
        return structFlyweight(structDesc);
    }

    private PqStructImpl structFlyweight(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        return new PqStructImpl(batch, structDesc, position);
    }

    private PqFile readFile(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        if (isStructNull(structDesc)) {
            return null;
        }
        return FileValues.read(structFlyweight(structDesc), structDesc, batch);
    }

    private PqVariant readVariant(TopLevelFieldMap.FieldDesc.Variant variantDesc) {
        if (batch.isLeafNull(variantDesc.metadataCol(), position)) {
            return null;
        }
        // The reassembler reads a variant at any position, but no fixture exercises a shredded
        // variant below a list or map yet (hardwood#467), so such a read is refused rather than
        // returned untested.
        if (variantDesc.root().typed() != null && variantDesc.schema().maxRepetitionLevel() > 0) {
            throw new UnsupportedOperationException(
                    "Shredded Variant inside a repeated context (list/map element) "
                            + "is not yet supported; field '" + variantDesc.name() + "'");
        }
        VariantShredReassembler reassembler = variantDesc.root().typed() != null ? new VariantShredReassembler() : null;
        return VariantValues.read(variantDesc, batch, position, reassembler, batch.fileName);
    }

    // ==================== Child Resolution ====================

    private TopLevelFieldMap.FieldDesc lookupChild(String name) {
        return desc.children()[indexOf(name)];
    }

    /// The ordinal of the child named `name`.
    ///
    /// @throws IllegalArgumentException if the struct has no child of that name, or more than one
    private int indexOf(String name) {
        int idx = desc.nameToIndex().get(name);
        if (idx < 0) {
            throw missingChild(name, idx);
        }
        return idx;
    }

    private static IllegalArgumentException missingChild(String name, int idx) {
        return new IllegalArgumentException(idx == InternedNameMap.AMBIGUOUS
                ? StringToIntMap.ambiguousFieldMessage(name)
                : "Field not found: " + name);
    }

    private TopLevelFieldMap.FieldDesc.Primitive lookupPrimitive(String name, String wanted) {
        return primitiveOf(lookupChild(name), wanted);
    }

    /// The rejection of a timestamp accessor on a field of the other `isAdjustedToUTC` kind, kept
    /// out of the accessor so that it passes nothing on every call that only the rejection needs.
    private IllegalArgumentException timestampKind(TopLevelFieldMap.FieldDesc.Primitive child, boolean wantUtcAdjusted) {
        return TimestampAccessorKind.otherKind(batch.fileName, child.schema(), wantUtcAdjusted,
                LogicalAccessorKind.Surface.FIELD);
    }

    /// The failure of a primitive accessor whose field at `fieldIndex` holds no `wanted`: a group
    /// child fails as one in [#primitiveAt], a primitive of another type as a rejection naming it.
    private IllegalArgumentException typeMismatch(int fieldIndex, String wanted) {
        return LogicalAccessorKind.mismatch(batch.fileName, primitiveAt(fieldIndex, wanted).schema(), wanted,
                LogicalAccessorKind.Surface.FIELD);
    }

    /// The failure of a primitive accessor whose field at `fieldIndex` is null.
    private NullPointerException nullField(int fieldIndex) {
        return new NullPointerException("Field '" + childAt(fieldIndex).name() + "' is null");
    }

    private TopLevelFieldMap.FieldDesc.Primitive primitiveAt(int fieldIndex, String wanted) {
        return primitiveOf(childAt(fieldIndex), wanted);
    }

    private TopLevelFieldMap.FieldDesc.Primitive primitiveOf(TopLevelFieldMap.FieldDesc child, String wanted) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.Primitive prim)) {
            throw LogicalAccessorKind.fieldRejection(batch.fileName, child, wanted);
        }
        return prim;
    }

    private TopLevelFieldMap.FieldDesc.Struct structAt(TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.Struct structDesc)) {
            throw LogicalAccessorKind.fieldRejection(batch.fileName, child, "a struct");
        }
        return structDesc;
    }

    private TopLevelFieldMap.FieldDesc.Struct fileAt(TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.Struct structDesc) || !structDesc.schema().isFile()) {
            throw LogicalAccessorKind.fieldRejection(batch.fileName, child, "a file");
        }
        return structDesc;
    }

    private TopLevelFieldMap.FieldDesc.ListOf listAt(TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.ListOf listDesc)) {
            throw LogicalAccessorKind.fieldRejection(batch.fileName, child, "a list");
        }
        return listDesc;
    }

    private TopLevelFieldMap.FieldDesc.MapOf mapAt(TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.MapOf mapDesc)) {
            throw LogicalAccessorKind.fieldRejection(batch.fileName, child, "a map");
        }
        return mapDesc;
    }

    private TopLevelFieldMap.FieldDesc.Variant variantAt(TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.Variant variantDesc)) {
            throw LogicalAccessorKind.fieldRejection(batch.fileName, child, "a variant");
        }
        return variantDesc;
    }

    // ==================== Null Checks ====================

    private boolean isFieldNull(TopLevelFieldMap.FieldDesc child) {
        return batch.isNull(child, position);
    }

    private boolean isStructNull(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        return batch.isNull(structDesc, position);
    }

    private Object readValueImpl(TopLevelFieldMap.FieldDesc child, boolean decode) {
        return switch (child) {
            case TopLevelFieldMap.FieldDesc.Primitive p -> {
                int idx = position;
                if (batch.isLeafNull(p.projectedCol(), idx)) {
                    yield null;
                }
                yield decode
                        ? batch.decodeLeaf(p.projectedCol(), idx)
                        : batch.getValue(p.projectedCol(), idx);
            }
            case TopLevelFieldMap.FieldDesc.Struct s -> {
                if (isStructNull(s)) {
                    yield null;
                }
                yield decode && s.schema().isFile()
                        ? FileValues.read(structFlyweight(s), s, batch)
                        : structFlyweight(s);
            }
            case TopLevelFieldMap.FieldDesc.ListOf l ->
                    PqListImpl.createGenericList(batch, l, position);
            case TopLevelFieldMap.FieldDesc.MapOf m ->
                    PqMapImpl.create(batch, m, position);
            // Variants are self-describing; there's no raw-vs-decoded split.
            case TopLevelFieldMap.FieldDesc.Variant v -> readVariant(v);
        };
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("PqStruct{");
        int n = getFieldCount();
        for (int i = 0; i < n; i++) {
            if (i > 0) sb.append(", ");
            sb.append(getFieldName(i)).append('=');
            // A FILE child renders as its stored fields, so an invalid reference does not throw.
            boolean file = childAt(i) instanceof TopLevelFieldMap.FieldDesc.Struct s && s.schema().isFile();
            FlyweightFormatter.appendValue(sb, file ? getRawValue(i) : getValue(i));
        }
        sb.append('}');
        return sb.toString();
    }
}
