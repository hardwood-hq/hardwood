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
import dev.hardwood.internal.variant.PqVariantImpl;
import dev.hardwood.internal.variant.VariantMetadata;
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

    private final NestedBatchIndex batch;
    private final TopLevelFieldMap.FieldDesc.Struct desc;
    private final int position;
    /// Per child, the projected column of a primitive one, `-1` for a group; held by the flyweight
    /// so that an accessor reaches a child's column in one load.
    private final int[] leafCols;

    PqStructImpl(NestedBatchIndex batch, TopLevelFieldMap.FieldDesc.Struct desc, int position) {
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
        long[] present = batch.presence[col];
        return (present[position >>> 6] & (1L << position)) == 0L;
    }

    /// The batch values of the binary field at `fieldIndex`, or `null` for a null value.
    /// [#binaryIndexAt] gives the value's position in them. For a reader that copies the value only
    /// when it is asked for, and reads its bytes in place until then.
    BinaryBatchValues binaryValuesAt(int fieldIndex) {
        int projCol = primitiveAt(fieldIndex).projectedCol();
        if (batch.isElementNull(projCol, position)) {
            return null;
        }
        return (BinaryBatchValues) batch.valueArrays[projCol];
    }

    /// The position of the binary field at `fieldIndex` in [#binaryValuesAt].
    int binaryIndexAt(int fieldIndex) {
        return position;
    }

    // ==================== Primitive Types ====================

    @Override
    public int getInt(String name) {
        return readInt(lookupPrimitive(name));
    }

    @Override
    public int getInt(int fieldIndex) {
        int col = leafCol(fieldIndex);
        int[] values = col >= 0 ? batch.ints[col] : null;
        if (values == null || absent(col)) {
            // a group child, a column of another type or a null value fails as it always has
            return readInt(primitiveAt(fieldIndex));
        }
        return values[position];
    }

    @Override
    public long getLong(String name) {
        return readLong(lookupPrimitive(name));
    }

    @Override
    public long getLong(int fieldIndex) {
        int col = leafCol(fieldIndex);
        long[] values = col >= 0 ? batch.longs[col] : null;
        if (values == null || absent(col)) {
            // a group child, a column of another type or a null value fails as it always has
            return readLong(primitiveAt(fieldIndex));
        }
        return values[position];
    }

    @Override
    public float getFloat(String name) {
        return readFloat(lookupPrimitive(name));
    }

    @Override
    public float getFloat(int fieldIndex) {
        return readFloat(primitiveAt(fieldIndex));
    }

    @Override
    public double getDouble(String name) {
        return readDouble(lookupPrimitive(name));
    }

    @Override
    public double getDouble(int fieldIndex) {
        int col = leafCol(fieldIndex);
        double[] values = col >= 0 ? batch.doubles[col] : null;
        if (values == null || absent(col)) {
            // a group child, a column of another type or a null value fails as it always has
            return readDouble(primitiveAt(fieldIndex));
        }
        return values[position];
    }

    @Override
    public boolean getBoolean(String name) {
        return readBoolean(lookupPrimitive(name));
    }

    @Override
    public boolean getBoolean(int fieldIndex) {
        int col = leafCol(fieldIndex);
        boolean[] values = col >= 0 ? batch.booleans[col] : null;
        if (values == null || absent(col)) {
            // a group child, a column of another type or a null value fails as it always has
            return readBoolean(primitiveAt(fieldIndex));
        }
        return values[position];
    }

    // ==================== Object Types ====================

    @Override
    public String getString(String name) {
        return readString(lookupPrimitive(name));
    }

    @Override
    public String getString(int fieldIndex) {
        return readString(primitiveAt(fieldIndex));
    }

    @Override
    public byte[] getBinary(String name) {
        return readBinary(lookupPrimitive(name));
    }

    @Override
    public byte[] getBinary(int fieldIndex) {
        return readBinary(primitiveAt(fieldIndex));
    }

    @Override
    public boolean testBinary(String name, BinaryValueTest test) {
        return testBinary(lookupPrimitive(name), test);
    }

    @Override
    public boolean testBinary(int fieldIndex, BinaryValueTest test) {
        return testBinary(primitiveAt(fieldIndex), test);
    }

    @Override
    public LocalDate getDate(String name) {
        return readDate(lookupPrimitive(name));
    }

    @Override
    public LocalDate getDate(int fieldIndex) {
        return readDate(primitiveAt(fieldIndex));
    }

    @Override
    public LocalTime getTime(String name) {
        return readTime(lookupPrimitive(name));
    }

    @Override
    public LocalTime getTime(int fieldIndex) {
        return readTime(primitiveAt(fieldIndex));
    }

    @Override
    public Instant getTimestamp(String name) {
        TopLevelFieldMap.FieldDesc.Primitive child = lookupPrimitive(name);
        TimestampAccessorKind.require(child.schema(), true);
        return readTimestamp(child);
    }

    @Override
    public Instant getTimestamp(int fieldIndex) {
        TopLevelFieldMap.FieldDesc.Primitive child = primitiveAt(fieldIndex);
        TimestampAccessorKind.require(child.schema(), true);
        return readTimestamp(child);
    }

    @Override
    public LocalDateTime getLocalTimestamp(String name) {
        TopLevelFieldMap.FieldDesc.Primitive child = lookupPrimitive(name);
        TimestampAccessorKind.require(child.schema(), false);
        return readLocalTimestamp(child);
    }

    @Override
    public LocalDateTime getLocalTimestamp(int fieldIndex) {
        TopLevelFieldMap.FieldDesc.Primitive child = primitiveAt(fieldIndex);
        TimestampAccessorKind.require(child.schema(), false);
        return readLocalTimestamp(child);
    }

    @Override
    public BigDecimal getDecimal(String name) {
        return readDecimal(lookupPrimitive(name));
    }

    @Override
    public BigDecimal getDecimal(int fieldIndex) {
        return readDecimal(primitiveAt(fieldIndex));
    }

    @Override
    public UUID getUuid(String name) {
        return readUuid(lookupPrimitive(name));
    }

    @Override
    public UUID getUuid(int fieldIndex) {
        return readUuid(primitiveAt(fieldIndex));
    }

    @Override
    public PqInterval getInterval(String name) {
        return readInterval(lookupPrimitive(name));
    }

    @Override
    public PqInterval getInterval(int fieldIndex) {
        return readInterval(primitiveAt(fieldIndex));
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
        return readFile(FileValues.fileDesc(lookupChild(name)));
    }

    @Override
    public PqFile getFile(int fieldIndex) {
        return readFile(FileValues.fileDesc(childAt(fieldIndex)));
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

    private int readInt(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            throw new NullPointerException("Field '" + child.schema().name() + "' is null");
        }
        return ((int[]) batch.valueArrays[projCol])[idx];
    }

    private long readLong(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            throw new NullPointerException("Field '" + child.schema().name() + "' is null");
        }
        return ((long[]) batch.valueArrays[projCol])[idx];
    }

    private float readFloat(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            throw new NullPointerException("Field '" + child.schema().name() + "' is null");
        }
        if (child.schema().type() != PhysicalType.FLOAT) {
            LogicalAccessorKind.requireFloat16(batch.fileName, child.schema());
        }
        return LeafDecoder.floatAt(batch.valueArrays[projCol], idx);
    }

    private double readDouble(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            throw new NullPointerException("Field '" + child.schema().name() + "' is null");
        }
        return ((double[]) batch.valueArrays[projCol])[idx];
    }

    private boolean readBoolean(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            throw new NullPointerException("Field '" + child.schema().name() + "' is null");
        }
        return ((boolean[]) batch.valueArrays[projCol])[idx];
    }

    private String readString(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            return null;
        }
        return LeafDecoder.readString(batch, projCol, idx, child.schema());
    }

    private byte[] readBinary(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            return null;
        }
        return batch.getBinary(projCol, idx);
    }

    private boolean testBinary(TopLevelFieldMap.FieldDesc.Primitive child, BinaryValueTest test) {
        int projCol = child.projectedCol();
        int idx = position;
        if (batch.isElementNull(projCol, idx)) {
            throw new IllegalStateException("Field '" + child.schema().name() + "' is null");
        }
        return batch.testBinary(projCol, idx, test);
    }

    /// The value index of `child` in the current record, or -1 when the field is null.
    private int valueIndexOrNull(TopLevelFieldMap.FieldDesc.Primitive child) {
        int projCol = child.projectedCol();
        int idx = position;
        return batch.isElementNull(projCol, idx) ? -1 : idx;
    }

    private LocalDate readDate(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readDate(batch, child.projectedCol(), idx, child.schema());
    }

    private LocalTime readTime(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readTime(batch, child.projectedCol(), idx, child.schema());
    }

    private Instant readTimestamp(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readTimestamp(batch, child.projectedCol(), idx, child.schema());
    }

    private LocalDateTime readLocalTimestamp(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0
                ? null
                : LeafDecoder.readLocalTimestamp(batch, child.projectedCol(), idx, child.schema());
    }

    private BigDecimal readDecimal(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readDecimal(batch, child.projectedCol(), idx, child.schema());
    }

    private UUID readUuid(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readUuid(batch, child.projectedCol(), idx, child.schema());
    }

    private PqInterval readInterval(TopLevelFieldMap.FieldDesc.Primitive child) {
        int idx = valueIndexOrNull(child);
        return idx < 0 ? null : LeafDecoder.readInterval(batch, child.projectedCol(), idx, child.schema());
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
        int metaIdx = position;
        if (batch.isElementNull(variantDesc.metadataCol(), metaIdx)) {
            return null;
        }
        byte[] metadataBytes = batch.getBinary(variantDesc.metadataCol(), metaIdx);

        boolean shredded = variantDesc.root().typed() != null;
        if (shredded) {
            // The reassembler reads a variant at any position, but no fixture exercises a
            // shredded variant below a list or map yet (hardwood#467), so such a read is refused
            // rather than returned untested.
            if (variantDesc.schema().maxRepetitionLevel() > 0) {
                throw new UnsupportedOperationException(
                        "Shredded Variant inside a repeated context (list/map element) "
                                + "is not yet supported; field '" + variantDesc.name() + "'");
            }
        }
        int valueCol = variantDesc.valueCol();
        try {
            if (shredded) {
                VariantMetadata meta = new VariantMetadata(metadataBytes);
                VariantShredReassembler reassembler = new VariantShredReassembler();
                reassembler.setCurrentMetadata(meta);
                byte[] value = reassembler.reassemble(variantDesc.root(), batch, position);
                return new PqVariantImpl(meta, value, 0);
            }
            byte[] value = batch.getBinary(valueCol, position);
            return new PqVariantImpl(metadataBytes, value);
        }
        catch (RuntimeException e) {
            throw variantDesc.decodeFailure(batch.fileName, e);
        }
    }

    // ==================== Child Resolution ====================

    private TopLevelFieldMap.FieldDesc lookupChild(String name) {
        TopLevelFieldMap.FieldDesc child = desc.getChild(name);
        if (child == null) {
            throw new IllegalArgumentException("Field not found: " + name);
        }
        return child;
    }

    private TopLevelFieldMap.FieldDesc.Primitive lookupPrimitive(String name) {
        return primitiveOf(lookupChild(name));
    }

    private TopLevelFieldMap.FieldDesc.Primitive primitiveAt(int fieldIndex) {
        return primitiveOf(childAt(fieldIndex));
    }

    private static TopLevelFieldMap.FieldDesc.Primitive primitiveOf(
            TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.Primitive prim)) {
            throw new IllegalArgumentException("Field '" + child.name() + "' is not a primitive type");
        }
        return prim;
    }

    private static TopLevelFieldMap.FieldDesc.Struct structAt(
            TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.Struct structDesc)) {
            throw new IllegalArgumentException("Field '" + child.name() + "' is not a struct");
        }
        return structDesc;
    }

    private static TopLevelFieldMap.FieldDesc.ListOf listAt(
            TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.ListOf listDesc)) {
            throw new IllegalArgumentException("Field '" + child.name() + "' is not a list");
        }
        return listDesc;
    }

    private static TopLevelFieldMap.FieldDesc.MapOf mapAt(
            TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.MapOf mapDesc)) {
            throw new IllegalArgumentException("Field '" + child.name() + "' is not a map");
        }
        return mapDesc;
    }

    private static TopLevelFieldMap.FieldDesc.Variant variantAt(
            TopLevelFieldMap.FieldDesc child) {
        if (!(child instanceof TopLevelFieldMap.FieldDesc.Variant variantDesc)) {
            throw new IllegalArgumentException("Field '" + child.name() + "' is not annotated as VARIANT");
        }
        return variantDesc;
    }

    // ==================== Null Checks ====================

    private boolean isFieldNull(TopLevelFieldMap.FieldDesc child) {
        return batch.isNull(child, position);
    }

    private boolean isVariantNull(TopLevelFieldMap.FieldDesc.Variant desc) {
        return batch.isNull(desc, position);
    }

    private boolean isStructNull(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        return batch.isNull(structDesc, position);
    }

    private Object readValueImpl(TopLevelFieldMap.FieldDesc child, boolean decode) {
        return switch (child) {
            case TopLevelFieldMap.FieldDesc.Primitive p -> {
                int idx = position;
                if (batch.isElementNull(p.projectedCol(), idx)) {
                    yield null;
                }
                yield decode
                        ? batch.decodeLeaf(p.projectedCol(), idx, p.schema())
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
