/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.AbstractList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.internal.variant.PqVariantImpl;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.SchemaNode;

/// Flyweight [PqMap] that reads key-value entries directly from parallel column arrays.
final class PqMapImpl implements PqMap {

    private final NestedBatchIndex batch;
    private final TopLevelFieldMap.FieldDesc.MapOf mapDesc;
    private final int start;
    private final int end;
    private final SchemaNode keySchema;
    private final SchemaNode valueSchema;

    PqMapImpl(NestedBatchIndex batch, TopLevelFieldMap.FieldDesc.MapOf mapDesc,
                  int start, int end) {
        this.batch = batch;
        this.mapDesc = mapDesc;
        this.start = start;
        this.end = end;

        // Get key/value schemas from MAP -> key_value -> (key, value)
        SchemaNode.GroupNode mapNode = (SchemaNode.GroupNode) mapDesc.schema();
        this.keySchema = mapNode.getMapKey();
        this.valueSchema = mapNode.getMapValue();
    }

    // ==================== Factory Methods ====================

    static PqMap create(NestedBatchIndex batch, TopLevelFieldMap.FieldDesc.MapOf mapDesc,
                        int rowIndex, int valueIndex) {
        int keyProjCol = mapDesc.keyProjCol();
        int mlLevel = mapDesc.schema().maxRepetitionLevel();

        int start, end;
        if (valueIndex >= 0 && mlLevel > 0) {
            start = batch.getLevelStart(keyProjCol, mlLevel, valueIndex);
            end = batch.getLevelEnd(keyProjCol, mlLevel, valueIndex);
        } else {
            start = batch.getListStart(keyProjCol, rowIndex);
            end = batch.getListEnd(keyProjCol, rowIndex);
        }

        int defLevel = batch.getDefLevel(keyProjCol, leafIndex(batch, mapDesc, keyProjCol, start));
        if (defLevel < mapDesc.nullDefLevel()) {
            return null; // null map
        }
        if (defLevel < mapDesc.entryDefLevel()) {
            // Empty map
            return new PqMapImpl(batch, mapDesc, start, start);
        }
        return new PqMapImpl(batch, mapDesc, start, end);
    }

    static boolean isMapNull(NestedBatchIndex batch, TopLevelFieldMap.FieldDesc.MapOf mapDesc,
                             int rowIndex, int valueIndex) {
        int keyProjCol = mapDesc.keyProjCol();
        int mlLevel = mapDesc.schema().maxRepetitionLevel();

        int start;
        if (valueIndex >= 0 && mlLevel > 0) {
            start = batch.getLevelStart(keyProjCol, mlLevel, valueIndex);
        } else {
            start = batch.getListStart(keyProjCol, rowIndex);
        }

        int defLevel = batch.getDefLevel(keyProjCol, leafIndex(batch, mapDesc, keyProjCol, start));
        return defLevel < mapDesc.nullDefLevel();
    }

    /// The position in the values of column `projCol`, a leaf under the key or the value of
    /// `mapDesc`, of the first leaf of entry `entryIdx`.
    ///
    /// Entries are counted by the map's own repetition level: `entryIdx` indexes the items one
    /// level below the map's. A leaf with no repetition of its own inside the entry (a primitive
    /// key or value, or a field of a struct of them) holds one value per entry, at the entry's
    /// index. A leaf under a list or map inside the entry holds any number of them, and the
    /// entry's first is found by following the column's offsets down from the entry level.
    private static int leafIndex(NestedBatchIndex batch, TopLevelFieldMap.FieldDesc.MapOf mapDesc,
                                 int projCol, int entryIdx) {
        int[][] levels = batch.multiOffsets[projCol];
        int leafIdx = entryIdx;
        if (levels != null) {
            for (int level = mapDesc.schema().maxRepetitionLevel() + 1; level < levels.length; level++) {
                leafIdx = levels[level][leafIdx];
            }
        }
        return leafIdx;
    }

    // ==================== PqMap Interface ====================

    @Override
    public List<Entry> getEntries() {
        return new AbstractList<>() {
            @Override
            public Entry get(int index) {
                if (index < 0 || index >= size()) {
                    throw new IndexOutOfBoundsException(
                            "Index " + index + " out of range [0, " + size() + ")");
                }
                return new ColumnarEntry(start + index);
            }

            @Override
            public int size() {
                return end - start;
            }
        };
    }

    @Override
    public int size() {
        return end - start;
    }

    @Override
    public boolean isEmpty() {
        return start >= end;
    }

    // ==================== Key-Based Lookup ====================

    @Override
    public boolean containsKey(String key) {
        return indexOfStringKey(key) >= 0;
    }

    @Override
    public boolean containsKey(int key) {
        return indexOfIntKey(key) >= 0;
    }

    @Override
    public boolean containsKey(long key) {
        return indexOfLongKey(key) >= 0;
    }

    @Override
    public boolean containsKey(byte[] key) {
        return indexOfBinaryKey(key) >= 0;
    }

    @Override
    public Object getValue(String key) {
        int idx = indexOfStringKey(key);
        return idx < 0 ? null : valueAt(idx);
    }

    @Override
    public Object getValue(int key) {
        int idx = indexOfIntKey(key);
        return idx < 0 ? null : valueAt(idx);
    }

    @Override
    public Object getValue(long key) {
        int idx = indexOfLongKey(key);
        return idx < 0 ? null : valueAt(idx);
    }

    @Override
    public Object getValue(byte[] key) {
        int idx = indexOfBinaryKey(key);
        return idx < 0 ? null : valueAt(idx);
    }

    @Override
    public Object getRawValue(String key) {
        int idx = indexOfStringKey(key);
        return idx < 0 ? null : rawValueAt(idx);
    }

    @Override
    public Object getRawValue(int key) {
        int idx = indexOfIntKey(key);
        return idx < 0 ? null : rawValueAt(idx);
    }

    @Override
    public Object getRawValue(long key) {
        int idx = indexOfLongKey(key);
        return idx < 0 ? null : rawValueAt(idx);
    }

    @Override
    public Object getRawValue(byte[] key) {
        int idx = indexOfBinaryKey(key);
        return idx < 0 ? null : rawValueAt(idx);
    }

    private int indexOfStringKey(String key) {
        Objects.requireNonNull(key, "key");
        requireTextKey();
        int keyProjCol = mapDesc.keyProjCol();
        BinaryBatchValues keys = (BinaryBatchValues) batch.valueArrays[keyProjCol];
        byte[] needle = key.getBytes(StandardCharsets.UTF_8);
        for (int i = end - 1; i >= start; i--) {
            if (batch.isElementNull(keyProjCol, i)) {
                continue;
            }
            if (keys.equalsAt(i, needle)) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfIntKey(int key) {
        requireKeyType(PhysicalType.INT32, "an int");
        int keyProjCol = mapDesc.keyProjCol();
        int[] keys = (int[]) batch.valueArrays[keyProjCol];
        for (int i = end - 1; i >= start; i--) {
            if (batch.isElementNull(keyProjCol, i)) {
                continue;
            }
            if (keys[i] == key) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfLongKey(long key) {
        requireKeyType(PhysicalType.INT64, "a long");
        int keyProjCol = mapDesc.keyProjCol();
        long[] keys = (long[]) batch.valueArrays[keyProjCol];
        for (int i = end - 1; i >= start; i--) {
            if (batch.isElementNull(keyProjCol, i)) {
                continue;
            }
            if (keys[i] == key) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfBinaryKey(byte[] key) {
        Objects.requireNonNull(key, "key");
        requireBinaryKey("bytes");
        int keyProjCol = mapDesc.keyProjCol();
        if (batch.valueArrays[keyProjCol] instanceof float[] floats) {
            return indexOfFloat16Key(keyProjCol, floats, key);
        }
        BinaryBatchValues keys = (BinaryBatchValues) batch.valueArrays[keyProjCol];
        for (int i = end - 1; i >= start; i--) {
            if (batch.isElementNull(keyProjCol, i)) {
                continue;
            }
            if (keys.equalsAt(i, key)) {
                return i;
            }
        }
        return -1;
    }

    /// The index of the last entry whose `FLOAT16` key, held widened to floats, stores `key`, or
    /// `-1`. Widening is exact and one-to-one, so the stored bytes match where the floats' bits do.
    private int indexOfFloat16Key(int keyProjCol, float[] keys, byte[] key) {
        if (key.length != Short.BYTES) {
            return -1;
        }
        int bits = Float.floatToRawIntBits(LogicalTypeConverter.float16At(key, 0));
        for (int i = end - 1; i >= start; i--) {
            if (!batch.isElementNull(keyProjCol, i) && Float.floatToRawIntBits(keys[i]) == bits) {
                return i;
            }
        }
        return -1;
    }

    // ==================== Value Readers (by leaf index) ====================

    private Object valueAt(int valueIdx) {
        Object group = groupValueAt(valueIdx, true);
        if (group != null) {
            return group;
        }
        if (isValueNullAt(valueIdx)) {
            return null;
        }
        return batch.decodeLeaf(mapDesc.valueProjCol(), valueIdx, valueSchema);
    }

    private Object rawValueAt(int valueIdx) {
        Object group = groupValueAt(valueIdx, false);
        if (group != null) {
            return group;
        }
        if (isValueNullAt(valueIdx)) {
            return null;
        }
        return readValueAt(valueIdx);
    }

    /// The value of a group-valued map at `valueIdx`, `null` for a primitive value. A `FILE`
    /// value is read as a [PqFile] when `decode`, and as the struct of its children otherwise.
    private Object groupValueAt(int valueIdx, boolean decode) {
        return groupAt(mapDesc.valueDesc(), mapDesc.valueProjCol(), valueIdx, decode);
    }

    /// The key of a group-keyed map at `keyIdx`, `null` for a primitive key, on the terms of
    /// [#groupValueAt].
    private Object groupKeyAt(int keyIdx, boolean decode) {
        return groupAt(mapDesc.keyDesc(), mapDesc.keyProjCol(), keyIdx, decode);
    }

    /// The group `desc` describes, the key or the value of entry `entryIdx`, `null` when `desc`
    /// is `null` for a primitive.
    ///
    /// @param projCol the projected column of the group's first leaf
    private Object groupAt(TopLevelFieldMap.FieldDesc desc, int projCol, int entryIdx, boolean decode) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Struct structDesc -> decode && structDesc.schema().isFile()
                    ? fileAt(structDesc, projCol, entryIdx)
                    : structAt(structDesc, projCol, entryIdx);
            case TopLevelFieldMap.FieldDesc.ListOf listDesc -> PqListImpl.createGenericList(batch, listDesc, -1, entryIdx);
            case TopLevelFieldMap.FieldDesc.MapOf innerMapDesc -> PqMapImpl.create(batch, innerMapDesc, -1, entryIdx);
            case TopLevelFieldMap.FieldDesc.Variant variantDesc -> variantAt(variantDesc, entryIdx);
            case TopLevelFieldMap.FieldDesc.Primitive primitive -> null;
            case null -> null;
        };
    }

    private PqStructImpl structValueAt(int valueIdx) {
        if (!(mapDesc.valueDesc() instanceof TopLevelFieldMap.FieldDesc.Struct structDesc)) {
            throw new IllegalArgumentException("Value is not a struct");
        }
        return structAt(structDesc, mapDesc.valueProjCol(), valueIdx);
    }

    /// The struct `structDesc` describes at entry `entryIdx`, or `null` when it is null.
    ///
    /// @param projCol the projected column of the struct's first leaf, which may lie deeper than
    ///        the struct's own primitives (a leaf inside a list inside the struct); its def level
    ///        is read at the entry's first leaf in it
    private PqStructImpl structAt(TopLevelFieldMap.FieldDesc.Struct structDesc, int projCol, int entryIdx) {
        if (projCol >= 0) {
            int defLevel = batch.getDefLevel(projCol, leafIndex(batch, mapDesc, projCol, entryIdx));
            if (defLevel < structDesc.schema().maxDefinitionLevel()) {
                return null;
            }
        }
        return PqStructImpl.atPosition(batch, structDesc, entryIdx);
    }

    private boolean isFileValued() {
        return valueSchema instanceof SchemaNode.GroupNode group && group.isFile();
    }

    private PqFile fileValueAt(int valueIdx) {
        TopLevelFieldMap.FieldDesc.Struct desc =
                FileValues.fileDesc(mapDesc.valueDesc(), "The value of map '" + mapDesc.schema().name() + "'");
        return fileAt(desc, mapDesc.valueProjCol(), valueIdx);
    }

    private PqFile fileAt(TopLevelFieldMap.FieldDesc.Struct desc, int projCol, int entryIdx) {
        PqStructImpl group = structAt(desc, projCol, entryIdx);
        return group == null ? null : FileValues.read(group, desc, batch);
    }

    private PqList listValueAt(int valueIdx) {
        TopLevelFieldMap.FieldDesc vDesc = mapDesc.valueDesc();
        if (!(vDesc instanceof TopLevelFieldMap.FieldDesc.ListOf listDesc)) {
            throw new IllegalArgumentException("Value is not a list");
        }
        return PqListImpl.createGenericList(batch, listDesc, -1, valueIdx);
    }

    private PqMap mapValueAt(int valueIdx) {
        TopLevelFieldMap.FieldDesc vDesc = mapDesc.valueDesc();
        if (!(vDesc instanceof TopLevelFieldMap.FieldDesc.MapOf innerMapDesc)) {
            throw new IllegalArgumentException("Value is not a map");
        }
        return PqMapImpl.create(batch, innerMapDesc, -1, valueIdx);
    }

    private PqVariant variantValueAt(int valueIdx) {
        TopLevelFieldMap.FieldDesc vDesc = mapDesc.valueDesc();
        if (!(vDesc instanceof TopLevelFieldMap.FieldDesc.Variant variantDesc)) {
            throw new IllegalArgumentException("Value is not a variant");
        }
        return variantAt(variantDesc, valueIdx);
    }

    private PqVariant variantAt(TopLevelFieldMap.FieldDesc.Variant variantDesc, int valueIdx) {
        if (variantDesc.root().typed() != null) {
            // Shredded variants in repeated contexts need position-aware
            // reassembly (tracked in hardwood#467); the unshredded path
            // below works today.
            throw new UnsupportedOperationException(
                    "Shredded Variant inside a map value is not yet supported");
        }
        if (batch.isElementNull(variantDesc.metadataCol(), valueIdx)) {
            return null;
        }
        byte[] metadataBytes = ((BinaryBatchValues) batch.valueArrays[variantDesc.metadataCol()]).byteArrayAt(valueIdx);
        int valueCol = variantDesc.valueCol();
        byte[] value = ((BinaryBatchValues) batch.valueArrays[valueCol]).byteArrayAt(valueIdx);
        try {
            return new PqVariantImpl(metadataBytes, value);
        }
        catch (RuntimeException e) {
            throw variantDesc.decodeFailure(batch.fileName, e);
        }
    }

    private boolean isValueNullAt(int valueIdx) {
        int valueProjCol = mapDesc.valueProjCol();
        if (valueProjCol < 0) {
            return true;
        }
        // Compare against the value node's own max def level (not the leaf
        // primitive's), so a non-null complex value with null primitive
        // descendants is not misreported as null.
        int defLevel = batch.getDefLevel(valueProjCol, leafIndex(batch, mapDesc, valueProjCol, valueIdx));
        return valueSchema != null && defLevel < valueSchema.maxDefinitionLevel();
    }

    private Object readValueAt(int valueIdx) {
        int valueProjCol = mapDesc.valueProjCol();
        if (batch.isElementNull(valueProjCol, valueIdx)) {
            return null;
        }
        return batch.getValue(valueProjCol, valueIdx);
    }

    /// The value column's leaf schema, for the accessors that decode a logical type
    /// from it.
    ///
    /// A map whose values are a group has no such leaf, and every one of those
    /// accessors would otherwise read the group's first leaf column and decode
    /// whatever it holds. The cast is what stops that.
    private SchemaNode.PrimitiveNode requirePrimitiveValue() {
        return (SchemaNode.PrimitiveNode) valueSchema;
    }

    /// The key column's leaf schema, on the same terms as [#requirePrimitiveValue].
    ///
    /// @throws IllegalArgumentException if the key is a group
    private SchemaNode.PrimitiveNode requirePrimitiveKey(String wanted) {
        if (!(keySchema instanceof SchemaNode.PrimitiveNode leaf)) {
            throw keyMismatch(wanted);
        }
        return leaf;
    }

    /// Refuses a key that is not a primitive of physical type `type`, for an accessor about to
    /// read it out of the `type`'s value array as `wanted`.
    private void requireKeyType(PhysicalType type, String wanted) {
        if (requirePrimitiveKey(wanted).type() != type) {
            throw keyMismatch(wanted);
        }
    }

    /// Refuses a key that does not hold text, as `getString` judges a column, on the terms of
    /// [#requireKeyType].
    private void requireTextKey() {
        SchemaNode.PrimitiveNode leaf = requirePrimitiveKey("a string");
        if (!TextColumns.holdsText(leaf.type(), leaf.logicalType())) {
            throw keyMismatch("a string");
        }
    }

    /// Refuses a key that is not held as bytes, on the terms of [#requireKeyType].
    private void requireBinaryKey(String wanted) {
        PhysicalType type = requirePrimitiveKey(wanted).type();
        if (type != PhysicalType.BYTE_ARRAY && type != PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            throw keyMismatch(wanted);
        }
    }

    /// The failure of a typed key accessor for a type the key does not hold, worded as
    /// [LogicalAccessorKind] words its rejections, and naming the accessor that reads the key.
    private IllegalArgumentException keyMismatch(String wanted) {
        String subject = ExceptionContext.filePrefix(batch.fileName) + "Key of map '" + mapDesc.schema().name() + "' is ";
        if (!(keySchema instanceof SchemaNode.PrimitiveNode leaf)) {
            String kind = switch (mapDesc.keyDesc()) {
                case TopLevelFieldMap.FieldDesc.ListOf listDesc -> "a list";
                case TopLevelFieldMap.FieldDesc.MapOf innerMapDesc -> "a map";
                case TopLevelFieldMap.FieldDesc.Variant variantDesc -> "a variant";
                case null, default -> "a struct";
            };
            return new IllegalArgumentException(subject + kind + ", which cannot be read as " + wanted
                    + "; read it with getKey");
        }
        return new IllegalArgumentException(subject + leaf.type()
                + (leaf.logicalType() == null ? "" : " annotated " + leaf.logicalType())
                + ", which cannot be read as " + wanted + "; read it with " + fittingKeyAccessor(leaf));
    }

    /// The accessor that reads `leaf` as what it holds: `getStringKey` for a text annotation,
    /// `getKey` for any other annotation but an integer one, which decodes it, else the typed key
    /// accessor of its physical type, or `getKey` when there is none.
    private static String fittingKeyAccessor(SchemaNode.PrimitiveNode leaf) {
        LogicalType logicalType = leaf.logicalType();
        if (logicalType != null && !(logicalType instanceof LogicalType.IntType)) {
            return TextColumns.isAnnotatedText(leaf.type(), logicalType) ? "getStringKey" : "getKey";
        }
        return switch (leaf.type()) {
            case INT32 -> "getIntKey";
            case INT64 -> "getLongKey";
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> "getBinaryKey";
            default -> "getKey";
        };
    }

    /// `valueIdx` if the value at that position is present, -1 if it is null.
    private int valueIndexOrNull(int valueIdx) {
        return batch.isElementNull(mapDesc.valueProjCol(), valueIdx) ? -1 : valueIdx;
    }

    private LocalDate readDateValue(int valueIdx) {
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readDate(
                batch, mapDesc.valueProjCol(), idx, requirePrimitiveValue());
    }

    private LocalTime readTimeValue(int valueIdx) {
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readTime(
                batch, mapDesc.valueProjCol(), idx, requirePrimitiveValue());
    }

    /// The [Instant] a UTC-adjusted `TIMESTAMP` value holds, or the one a legacy
    /// `INT96` value holds by convention. The caller has already established through
    /// [TimestampAccessorKind] that the value column is the UTC-adjusted kind.
    private Instant readTimestampValue(int valueIdx) {
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readTimestamp(
                batch, mapDesc.valueProjCol(), idx, requirePrimitiveValue());
    }

    private LocalDateTime readLocalTimestampValue(int valueIdx) {
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readLocalTimestamp(
                batch, mapDesc.valueProjCol(), idx, requirePrimitiveValue());
    }

    private BigDecimal readDecimalValue(int valueIdx) {
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readDecimal(
                batch, mapDesc.valueProjCol(), idx, requirePrimitiveValue());
    }

    private UUID readUuidValue(int valueIdx) {
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readUuid(
                batch, mapDesc.valueProjCol(), idx, requirePrimitiveValue());
    }

    private PqInterval readIntervalValue(int valueIdx) {
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readInterval(
                batch, mapDesc.valueProjCol(), idx, requirePrimitiveValue());
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("{");
        boolean first = true;
        for (Entry e : getEntries()) {
            if (!first) {
				sb.append(", ");
			}
            first = false;
            FlyweightFormatter.appendValue(sb, e.getKey());
            sb.append('=');
            // A FILE value renders as its stored fields, so an invalid reference does not throw.
            FlyweightFormatter.appendValue(sb, isFileValued() ? e.getRawValue() : e.getValue());
        }
        sb.append('}');
        return sb.toString();
    }

    // ==================== Flyweight Entry ====================

    private class ColumnarEntry implements Entry {
        private final int valueIdx;

        ColumnarEntry(int valueIdx) {
            this.valueIdx = valueIdx;
        }

        // ==================== Key Accessors ====================

        @Override
        public int getIntKey() {
            requireKeyType(PhysicalType.INT32, "an int");
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isElementNull(keyProjCol, valueIdx)) {
                throw new NullPointerException("Key is null");
            }
            return ((int[]) batch.valueArrays[keyProjCol])[valueIdx];
        }

        @Override
        public long getLongKey() {
            requireKeyType(PhysicalType.INT64, "a long");
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isElementNull(keyProjCol, valueIdx)) {
                throw new NullPointerException("Key is null");
            }
            return ((long[]) batch.valueArrays[keyProjCol])[valueIdx];
        }

        @Override
        public String getStringKey() {
            requireTextKey();
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isElementNull(keyProjCol, valueIdx)) {
                return null;
            }
            return batch.getString(keyProjCol, valueIdx);
        }

        @Override
        public byte[] getBinaryKey() {
            requireBinaryKey("bytes");
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isElementNull(keyProjCol, valueIdx)) {
                return null;
            }
            return batch.getBinary(keyProjCol, valueIdx);
        }

        @Override
        public Object getKey() {
            if (mapDesc.keyDesc() != null) {
                return groupKeyAt(valueIdx, true);
            }
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isElementNull(keyProjCol, valueIdx)) {
                return null;
            }
            return batch.decodeLeaf(keyProjCol, valueIdx, keySchema);
        }

        @Override
        public Object getRawKey() {
            return readKey();
        }

        // ==================== Value Accessors ====================

        @Override
        public int getIntValue() {
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isElementNull(valueProjCol, valueIdx)) {
                throw new NullPointerException("Value is null");
            }
            return ((int[]) batch.valueArrays[valueProjCol])[valueIdx];
        }

        @Override
        public long getLongValue() {
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isElementNull(valueProjCol, valueIdx)) {
                throw new NullPointerException("Value is null");
            }
            return ((long[]) batch.valueArrays[valueProjCol])[valueIdx];
        }

        @Override
        public float getFloatValue() {
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isElementNull(valueProjCol, valueIdx)) {
                throw new NullPointerException("Value is null");
            }
            SchemaNode.PrimitiveNode primitive = requirePrimitiveValue();
            if (primitive.type() != PhysicalType.FLOAT) {
                // Ruling out FLOAT first lets the shared guard name a value that is
                // neither, rather than leaving it to the read below.
                LogicalAccessorKind.requireFloat16(batch.fileName, primitive);
            }
            return LeafDecoder.floatAt(batch.valueArrays[valueProjCol], valueIdx);
        }

        @Override
        public double getDoubleValue() {
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isElementNull(valueProjCol, valueIdx)) {
                throw new NullPointerException("Value is null");
            }
            return ((double[]) batch.valueArrays[valueProjCol])[valueIdx];
        }

        @Override
        public boolean getBooleanValue() {
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isElementNull(valueProjCol, valueIdx)) {
                throw new NullPointerException("Value is null");
            }
            return ((boolean[]) batch.valueArrays[valueProjCol])[valueIdx];
        }

        @Override
        public String getStringValue() {
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isElementNull(valueProjCol, valueIdx)) {
                return null;
            }
            return LeafDecoder.readString(batch, valueProjCol, valueIdx, requirePrimitiveValue());
        }

        @Override
        public byte[] getBinaryValue() {
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isElementNull(valueProjCol, valueIdx)) {
                return null;
            }
            return batch.getBinary(valueProjCol, valueIdx);
        }

        @Override
        public LocalDate getDateValue() {
            return readDateValue(valueIdx);
        }

        @Override
        public LocalTime getTimeValue() {
            return readTimeValue(valueIdx);
        }

        @Override
        public Instant getTimestampValue() {
            TimestampAccessorKind.require(valueSchema, true);
            return readTimestampValue(valueIdx);
        }

        @Override
        public LocalDateTime getLocalTimestampValue() {
            TimestampAccessorKind.require(valueSchema, false);
            return readLocalTimestampValue(valueIdx);
        }

        @Override
        public BigDecimal getDecimalValue() {
            return readDecimalValue(valueIdx);
        }

        @Override
        public UUID getUuidValue() {
            return readUuidValue(valueIdx);
        }

        @Override
        public PqInterval getIntervalValue() {
            return readIntervalValue(valueIdx);
        }

        @Override
        public PqStruct getStructValue() {
            return structValueAt(valueIdx);
        }

        @Override
        public PqList getListValue() {
            return listValueAt(valueIdx);
        }

        @Override
        public PqMap getMapValue() {
            return mapValueAt(valueIdx);
        }

        @Override
        public PqVariant getVariantValue() {
            return variantValueAt(valueIdx);
        }

        @Override
        public PqFile getFileValue() {
            return fileValueAt(valueIdx);
        }

        @Override
        public Object getValue() {
            return valueAt(valueIdx);
        }

        @Override
        public Object getRawValue() {
            return rawValueAt(valueIdx);
        }

        @Override
        public boolean isValueNull() {
            return isValueNullAt(valueIdx);
        }

        // ==================== Internal ====================

        private Object readKey() {
            if (mapDesc.keyDesc() != null) {
                return groupKeyAt(valueIdx, false);
            }
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isElementNull(keyProjCol, valueIdx)) {
                return null;
            }
            return batch.getValue(keyProjCol, valueIdx);
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            FlyweightFormatter.appendValue(sb, getKey());
            sb.append('=');
            FlyweightFormatter.appendValue(sb, isFileValued() ? getRawValue() : getValue());
            return sb.toString();
        }
    }
}
