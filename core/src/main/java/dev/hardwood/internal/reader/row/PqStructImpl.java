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

import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BinaryValueTest;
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
    /// Per child, a primitive one's projected column and the object accessors that read it, `-1` for
    /// a group (`FieldDesc.Struct.leafSlots`); held by the flyweight so that an accessor reaches a
    /// child's column and its type test in one load, the one its null test makes.
    private final long[] leafSlots;

    PqStructImpl(HeldBatch batch, TopLevelFieldMap.FieldDesc.Struct desc, int position) {
        this.batch = batch;
        this.desc = desc;
        this.position = position;
        this.leafSlots = desc.leafSlots();
    }

    /// The projected column of the child at `fieldIndex`, `-1` for a group child.
    ///
    /// @throws IndexOutOfBoundsException for an index past the children
    private int leafCol(int fieldIndex) {
        return (int) leafSlot(fieldIndex);
    }

    /// The child's slot of [#leafSlots].
    ///
    /// @throws IndexOutOfBoundsException for an index past the children
    private long leafSlot(int fieldIndex) {
        long[] slots = leafSlots;
        if (fieldIndex < 0 || fieldIndex >= slots.length) {
            childAt(fieldIndex);
        }
        return slots[fieldIndex];
    }

    /// The projected column of the child at `fieldIndex`, for an object accessor reading `wanted`,
    /// one of the [LogicalAccessorKind] `AS_` bits `reads`: refused, ahead of the null test, for a
    /// child that does not answer it, a group among them.
    ///
    /// @throws IndexOutOfBoundsException for an index past the children
    private int objectCol(int fieldIndex, int reads, String wanted) {
        long slot = leafSlot(fieldIndex);
        if (slot < 0 || (slot & (long) reads << 32) == 0) {
            throw LogicalAccessorKind.fieldRejection(batch.fileName, childAt(fieldIndex), wanted);
        }
        return (int) slot;
    }

    /// The schema of the primitive child at `fieldIndex`, which [#objectCol] has found to be one.
    private SchemaNode.PrimitiveNode leafAt(int fieldIndex) {
        return ((TopLevelFieldMap.FieldDesc.Primitive) desc.children()[fieldIndex]).schema();
    }

    /// The batch values of the binary field at `fieldIndex`, or `null` for a null value.
    /// [#binaryIndex] gives the value's position in them. For a reader that copies the value only
    /// when it is asked for, and reads its bytes in place until then.
    BinaryBatchValues binaryValuesAt(int fieldIndex) {
        int projCol = primitiveAt(fieldIndex, "bytes").projectedCol();
        if (batch.isLeafNull(projCol, position)) {
            return null;
        }
        return (BinaryBatchValues) batch.values[projCol];
    }

    /// The position, in [#binaryValuesAt], of the value of each of this struct's binary fields.
    int binaryIndex() {
        return position;
    }

    // ==================== Primitive Types ====================

    @Override
    public int getInt(String name) {
        return getInt(indexOf(name));
    }

    @Override
    public int getInt(int fieldIndex) {
        int col = leafCol(fieldIndex);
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
    public long getLong(String name) {
        return getLong(indexOf(name));
    }

    @Override
    public long getLong(int fieldIndex) {
        int col = leafCol(fieldIndex);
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
    public float getFloat(String name) {
        return getFloat(indexOf(name));
    }

    @Override
    public float getFloat(int fieldIndex) {
        int col = leafCol(fieldIndex);
        float[] values = col >= 0 ? batch.floats[col] : null;
        if (values == null) {
            return readFloat(primitiveAt(fieldIndex, "a float"));
        }
        if (batch.isLeafNull(col, position)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    @Override
    public double getDouble(String name) {
        return getDouble(indexOf(name));
    }

    @Override
    public double getDouble(int fieldIndex) {
        int col = leafCol(fieldIndex);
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
    public boolean getBoolean(String name) {
        return getBoolean(indexOf(name));
    }

    @Override
    public boolean getBoolean(int fieldIndex) {
        int col = leafCol(fieldIndex);
        boolean[] values = col >= 0 ? batch.booleans[col] : null;
        if (values == null) {
            throw typeMismatch(fieldIndex, "a boolean");
        }
        if (batch.isLeafNull(col, position)) {
            throw nullField(fieldIndex);
        }
        return values[position];
    }

    // ==================== Object Types ====================

    @Override
    public String getString(String name) {
        return getString(indexOf(name));
    }

    @Override
    public String getString(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_STRING, "a string");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return batch.getString(col, position);
    }

    @Override
    public byte[] getBinary(String name) {
        return getBinary(indexOf(name));
    }

    @Override
    public byte[] getBinary(int fieldIndex) {
        // The bytes slot is the type test, as a primitive accessor's typed slot is: empty for a
        // column of another type, and for a FLOAT16, held widened to floats
        int col = leafCol(fieldIndex);
        BinaryBatchValues values = col >= 0 ? batch.binaries[col] : null;
        if (values == null) {
            return float16Bytes(fieldIndex);
        }
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return values.byteArrayAt(position);
    }

    /// [#getBinary] of a child with no bytes slot, which only a `FLOAT16` answers.
    private byte[] float16Bytes(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_BYTES, "bytes");
        return batch.isLeafNull(col, position) ? null : batch.getBinary(col, position);
    }

    @Override
    public boolean testBinary(String name, BinaryValueTest test) {
        return testBinary(indexOf(name), test);
    }

    @Override
    public boolean testBinary(int fieldIndex, BinaryValueTest test) {
        int col = primitiveAt(fieldIndex, "bytes").projectedCol();
        if (batch.isLeafNull(col, position)) {
            throw nullField(fieldIndex);
        }
        return testBinaryAt(col, test);
    }

    @Override
    public LocalDate getDate(String name) {
        return getDate(indexOf(name));
    }

    @Override
    public LocalDate getDate(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_DATE, "a date");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return LeafDecoder.dateAt(batch.values[col], position);
    }

    @Override
    public LocalTime getTime(String name) {
        return getTime(indexOf(name));
    }

    @Override
    public LocalTime getTime(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_TIME, "a time");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return LeafDecoder.readTime(batch, col, position, leafAt(fieldIndex));
    }

    @Override
    public Instant getTimestamp(String name) {
        return getTimestamp(indexOf(name));
    }

    @Override
    public Instant getTimestamp(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_TIMESTAMP, "a timestamp");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return LeafDecoder.readTimestamp(batch, col, position, leafAt(fieldIndex));
    }

    @Override
    public LocalDateTime getLocalTimestamp(String name) {
        return getLocalTimestamp(indexOf(name));
    }

    @Override
    public LocalDateTime getLocalTimestamp(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_LOCAL_TIMESTAMP, "a local timestamp");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return LeafDecoder.readLocalTimestamp(batch, col, position, leafAt(fieldIndex));
    }

    @Override
    public BigDecimal getDecimal(String name) {
        return getDecimal(indexOf(name));
    }

    @Override
    public BigDecimal getDecimal(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_DECIMAL, "a decimal");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return LeafDecoder.readDecimal(batch, col, position, leafAt(fieldIndex));
    }

    @Override
    public UUID getUuid(String name) {
        return getUuid(indexOf(name));
    }

    @Override
    public UUID getUuid(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_UUID, "a UUID");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return LeafDecoder.uuidAt(batch.values[col], position);
    }

    @Override
    public PqInterval getInterval(String name) {
        return getInterval(indexOf(name));
    }

    @Override
    public PqInterval getInterval(int fieldIndex) {
        int col = objectCol(fieldIndex, LogicalAccessorKind.AS_INTERVAL, "an interval");
        if (batch.isLeafNull(col, position)) {
            return null;
        }
        return LeafDecoder.intervalAt(batch.values[col], position);
    }

    // ==================== Nested Types ====================

    @Override
    public PqStruct getStruct(String name) {
        return getStruct(indexOf(name));
    }

    @Override
    public PqStruct getStruct(int fieldIndex) {
        return readStruct(structAt(childAt(fieldIndex)));
    }

    @Override
    public PqList getList(String name) {
        return getList(indexOf(name));
    }

    @Override
    public PqList getList(int fieldIndex) {
        return PqListImpl.createGenericList(batch, listAt(childAt(fieldIndex)), position);
    }

    @Override
    public PqMap getMap(String name) {
        return getMap(indexOf(name));
    }

    @Override
    public PqMap getMap(int fieldIndex) {
        return PqMapImpl.create(batch, mapAt(childAt(fieldIndex)), position);
    }

    @Override
    public PqFile getFile(String name) {
        return getFile(indexOf(name));
    }

    @Override
    public PqFile getFile(int fieldIndex) {
        return readFile(fileAt(childAt(fieldIndex)));
    }

    @Override
    public PqVariant getVariant(String name) {
        return getVariant(indexOf(name));
    }

    @Override
    public PqVariant getVariant(int fieldIndex) {
        return readVariant(variantAt(childAt(fieldIndex)));
    }

    // ==================== Generic Fallback ====================

    @Override
    public Object getValue(String name) {
        return getValue(indexOf(name));
    }

    @Override
    public Object getValue(int fieldIndex) {
        return readValueImpl(childAt(fieldIndex), true);
    }

    @Override
    public Object getRawValue(String name) {
        return getRawValue(indexOf(name));
    }

    @Override
    public Object getRawValue(int fieldIndex) {
        return readValueImpl(childAt(fieldIndex), false);
    }

    // ==================== Metadata ====================

    @Override
    public boolean isNull(String name) {
        return isNull(indexOf(name));
    }

    @Override
    public boolean isNull(int fieldIndex) {
        int col = leafCol(fieldIndex);
        return col >= 0 ? batch.isLeafNull(col, position) : isFieldNull(childAt(fieldIndex));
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
            throw RowMistakes.fieldIndex(batch.fileName, fieldIndex, desc.path(), children.length);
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
            throw nullField(child);
        }
        return LeafDecoder.floatAt(batch.values[projCol], idx);
    }

    private boolean testBinaryAt(int col, BinaryValueTest test) {
        return batch.testBinary(col, position, test);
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

    /// The ordinal of the child named `name`, which the by-name accessors read through the
    /// accessor by index, so that both reach a child's column and nullness through the same loads.
    private int indexOf(String name) {
        int idx = desc.nameToIndex().get(name);
        if (idx < 0) {
            throw unknownName(name, idx);
        }
        return idx;
    }

    private IllegalArgumentException unknownName(String name, int lookup) {
        return RowMistakes.unknownName(batch.fileName, desc.path() + "." + name, lookup);
    }

    private NullPointerException nullField(int fieldIndex) {
        return RowMistakes.nullField(batch.fileName, childAt(fieldIndex).path());
    }

    private NullPointerException nullField(TopLevelFieldMap.FieldDesc.Primitive child) {
        return RowMistakes.nullField(batch.fileName, child.path());
    }

    /// The failure of a primitive accessor by index whose field holds no `wanted`: a group child
    /// fails as one in [#primitiveAt], a primitive of another type as a rejection naming it.
    private IllegalArgumentException typeMismatch(int fieldIndex, String wanted) {
        return LogicalAccessorKind.mismatch(batch.fileName, primitiveAt(fieldIndex, wanted).schema(), wanted,
                LogicalAccessorKind.Surface.FIELD);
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
