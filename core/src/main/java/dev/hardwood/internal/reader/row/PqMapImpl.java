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
import java.time.ZoneOffset;
import java.util.AbstractList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import dev.hardwood.internal.conversion.Flba12Timestamps;
import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.internal.conversion.Utf8Text;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.schema.TextColumns;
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

    private final HeldBatch batch;
    private final TopLevelFieldMap.FieldDesc.MapOf mapDesc;
    private final int start;
    private final int end;
    private final SchemaNode keySchema;
    private final SchemaNode valueSchema;

    PqMapImpl(HeldBatch batch, TopLevelFieldMap.FieldDesc.MapOf mapDesc,
                  int start, int end) {
        this.batch = batch;
        this.mapDesc = mapDesc;
        this.start = start;
        this.end = end;

        this.keySchema = mapDesc.keySchema();
        this.valueSchema = mapDesc.valueSchema();
    }

    // ==================== Factory Methods ====================

    /// The map `mapDesc` describes at `position`, or `null` where it is null. Its entries are the
    /// positions its layer's offsets give, which the key's and the value's columns share.
    static PqMap create(HeldBatch batch, TopLevelFieldMap.FieldDesc.MapOf mapDesc, int position) {
        int keyProjCol = mapDesc.keyProjCol();
        int layer = mapDesc.layer();
        if (batch.isLayerNull(keyProjCol, layer, position)) {
            return null;
        }
        return new PqMapImpl(batch, mapDesc, batch.start(keyProjCol, layer, position),
                batch.end(keyProjCol, layer, position));
    }

    // ==================== PqMap Interface ====================

    @Override
    public List<Entry> getEntries() {
        return new AbstractList<>() {
            @Override
            public Entry get(int index) {
                if (index < 0 || index >= size()) {
                    throw outOfRange(index);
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
    public boolean containsKey(Object key) {
        return indexOfKey(key) >= 0;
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
    public Object getValue(Object key) {
        int idx = indexOfKey(key);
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
    public Object getRawValue(Object key) {
        int idx = indexOfKey(key);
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
    public Entry getEntry(Object key) {
        return entryOrNull(indexOfKey(key));
    }

    @Override
    public Entry getEntry(int key) {
        return entryOrNull(indexOfIntKey(key));
    }

    @Override
    public Entry getEntry(long key) {
        return entryOrNull(indexOfLongKey(key));
    }

    private Entry entryOrNull(int idx) {
        return idx < 0 ? null : new ColumnarEntry(idx);
    }

    /// The index of the last entry whose key matches `key`, or `-1`. An `Integer`, `Short`,
    /// `Byte` or `Character` is looked up as the `int` it boxes and a `Long` as the `long`, the
    /// overloads such a call bound to before the `Object` one existed. A `String` and a `byte[]`
    /// are compared with the stored bytes in place; any other argument is compared with each key
    /// as `getKey` decodes it, by the rules of [MapKeys].
    private int indexOfKey(Object key) {
        Objects.requireNonNull(key, "key must not be null");
        return switch (key) {
            case Integer i -> indexOfIntKey(i);
            case Long l -> indexOfLongKey(l);
            case Short s -> indexOfIntKey(s);
            case Byte b -> indexOfIntKey(b);
            case Character c -> indexOfIntKey(c);
            case String s -> indexOfStringKey(s);
            case byte[] bytes -> indexOfBinaryKey(bytes);
            default -> indexOfDecodedKey(key);
        };
    }

    private int indexOfDecodedKey(Object key) {
        MapKeys.requireForm(mapDesc.keyDesc(), keySchema, key, "", batch.fileName, mapDesc.path());
        if (keySchema instanceof SchemaNode.PrimitiveNode leaf) {
            int stored = indexOfStoredKey(leaf, key);
            if (stored != NOT_STORED_AS_PRIMITIVE) {
                return stored;
            }
        }
        for (int i = end - 1; i >= start; i--) {
            if (MapKeys.matches(keyAt(i), key)) {
                return i;
            }
        }
        return -1;
    }

    /// What [#indexOfStoredKey] returns for a key it leaves to the decoding scan.
    private static final int NOT_STORED_AS_PRIMITIVE = -2;

    /// The index of the last entry whose key matches `key`, already checked to be of the form
    /// [Entry#getKey] returns, comparing `key` converted once to the key column's stored
    /// primitive with the stored values in place; `-1` for a key the column cannot hold
    /// exactly, which no stored key equals, and [#NOT_STORED_AS_PRIMITIVE] for a key kept in
    /// another form. A float matches by [Float#floatToIntBits], as [Float#equals] does, and a
    /// double likewise.
    private int indexOfStoredKey(SchemaNode.PrimitiveNode leaf, Object key) {
        int keyProjCol = mapDesc.keyProjCol();
        Object keys = batch.values[keyProjCol];
        return switch (key) {
            case Boolean b when keys instanceof boolean[] booleans -> indexOfBooleanKey(keyProjCol, booleans, b);
            case Float f when keys instanceof float[] floats ->
                    indexOfFloatBits(keyProjCol, floats, Float.floatToIntBits(f));
            case Double d when keys instanceof double[] doubles ->
                    indexOfDoubleBits(keyProjCol, doubles, Double.doubleToLongBits(d));
            case LocalDate d when keys instanceof int[] ints -> MapKeys.int32HoldsDay(d)
                    ? indexOfInt(keyProjCol, ints, Math.toIntExact(d.toEpochDay()))
                    : -1;
            case LocalTime t -> indexOfTimeKey(keyProjCol, keys, (LogicalType.TimeType) leaf.logicalType(), t);
            case Instant t when isInt64Timestamp(leaf) && keys instanceof long[] longs ->
                    indexOfEpochKey(keyProjCol, longs, t.getEpochSecond(), t.getNano(), timestampUnit(leaf));
            case LocalDateTime t when isInt64Timestamp(leaf) && keys instanceof long[] longs ->
                    indexOfEpochKey(keyProjCol, longs, t.toEpochSecond(ZoneOffset.UTC), t.getNano(),
                            timestampUnit(leaf));
            default -> NOT_STORED_AS_PRIMITIVE;
        };
    }

    private int indexOfTimeKey(int keyProjCol, Object keys, LogicalType.TimeType timeType, LocalTime key) {
        if (!(keys instanceof int[]) && !(keys instanceof long[])) {
            return NOT_STORED_AS_PRIMITIVE;
        }
        if (!MapKeys.wholeUnits(key.toNanoOfDay(), timeType.unit())) {
            return -1;
        }
        long units = key.toNanoOfDay() / Flba12Timestamps.nanosPerUnit(timeType.unit());
        return keys instanceof int[] ints
                ? indexOfInt(keyProjCol, ints, Math.toIntExact(units))
                : indexOfLong(keyProjCol, (long[]) keys, units);
    }

    /// The index of the last entry whose `INT64` timestamp key stands for `seconds` and `nano`
    /// from the epoch, `-1` where the column cannot hold that instant.
    private int indexOfEpochKey(int keyProjCol, long[] keys, long seconds, int nano, LogicalType.TimeUnit unit) {
        if (!MapKeys.int64HoldsEpochOffset(seconds, nano, unit)) {
            return -1;
        }
        return indexOfLong(keyProjCol, keys, MapKeys.epochOffset(seconds, nano, unit));
    }

    /// Whether `leaf` is an `INT64` `TIMESTAMP`, which holds its offset from the epoch in a long;
    /// an `INT96` or `FIXED_LEN_BYTE_ARRAY(12)` one keeps its bytes.
    private static boolean isInt64Timestamp(SchemaNode.PrimitiveNode leaf) {
        return leaf.type() == PhysicalType.INT64 && leaf.logicalType() instanceof LogicalType.TimestampType;
    }

    private static LogicalType.TimeUnit timestampUnit(SchemaNode.PrimitiveNode leaf) {
        return ((LogicalType.TimestampType) leaf.logicalType()).unit();
    }

    private int indexOfStringKey(String key) {
        requireTextKey();
        int encodedLength = Utf8Text.encodedLength(key);
        if (encodedLength < 0) {
            // No UTF-8 encoding: encoding would replace the unpaired surrogate and match another key
            return -1;
        }
        int keyProjCol = mapDesc.keyProjCol();
        BinaryBatchValues keys = (BinaryBatchValues) batch.values[keyProjCol];
        // compared with each stored key where it sits, so the lookup encodes and allocates nothing
        for (int i = end - 1; i >= start; i--) {
            if (batch.isLeafNull(keyProjCol, i)) {
                continue;
            }
            if (keys.equalsAt(i, key, encodedLength)) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfIntKey(int key) {
        requireKeyType(PhysicalType.INT32, "an int");
        int keyProjCol = mapDesc.keyProjCol();
        return indexOfInt(keyProjCol, batch.ints[keyProjCol], key);
    }

    private int indexOfInt(int keyProjCol, int[] keys, int key) {
        for (int i = end - 1; i >= start; i--) {
            if (keys[i] == key && !batch.isLeafNull(keyProjCol, i)) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfLongKey(long key) {
        requireKeyType(PhysicalType.INT64, "a long");
        int keyProjCol = mapDesc.keyProjCol();
        return indexOfLong(keyProjCol, batch.longs[keyProjCol], key);
    }

    private int indexOfLong(int keyProjCol, long[] keys, long key) {
        for (int i = end - 1; i >= start; i--) {
            if (keys[i] == key && !batch.isLeafNull(keyProjCol, i)) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfBooleanKey(int keyProjCol, boolean[] keys, boolean key) {
        for (int i = end - 1; i >= start; i--) {
            if (keys[i] == key && !batch.isLeafNull(keyProjCol, i)) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfFloatBits(int keyProjCol, float[] keys, int bits) {
        for (int i = end - 1; i >= start; i--) {
            if (Float.floatToIntBits(keys[i]) == bits && !batch.isLeafNull(keyProjCol, i)) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfDoubleBits(int keyProjCol, double[] keys, long bits) {
        for (int i = end - 1; i >= start; i--) {
            if (Double.doubleToLongBits(keys[i]) == bits && !batch.isLeafNull(keyProjCol, i)) {
                return i;
            }
        }
        return -1;
    }

    private int indexOfBinaryKey(byte[] key) {
        requireStoredBytesKey();
        int keyProjCol = mapDesc.keyProjCol();
        if (batch.values[keyProjCol] instanceof float[] floats) {
            return indexOfFloat16Key(keyProjCol, floats, key);
        }
        BinaryBatchValues keys = (BinaryBatchValues) batch.values[keyProjCol];
        for (int i = end - 1; i >= start; i--) {
            if (batch.isLeafNull(keyProjCol, i)) {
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
            if (!batch.isLeafNull(keyProjCol, i) && Float.floatToRawIntBits(keys[i]) == bits) {
                return i;
            }
        }
        return -1;
    }

    /// The key of entry `keyIdx`, decoded as [Entry#getKey] returns it.
    private Object keyAt(int keyIdx) {
        if (mapDesc.keyDesc() != null) {
            return groupKeyAt(keyIdx, true);
        }
        int keyProjCol = mapDesc.keyProjCol();
        if (batch.isLeafNull(keyProjCol, keyIdx)) {
            return null;
        }
        return batch.decodeLeaf(keyProjCol, keyIdx);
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
        return batch.decodeLeaf(mapDesc.valueProjCol(), valueIdx);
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
        return groupAt(mapDesc.valueDesc(), valueIdx, decode);
    }

    /// The key of a group-keyed map at `keyIdx`, `null` for a primitive key, on the terms of
    /// [#groupValueAt].
    private Object groupKeyAt(int keyIdx, boolean decode) {
        return groupAt(mapDesc.keyDesc(), keyIdx, decode);
    }

    /// The group `desc` describes, the key or the value of entry `entryIdx`, `null` when `desc`
    /// is `null` for a primitive.
    private Object groupAt(TopLevelFieldMap.FieldDesc desc, int entryIdx, boolean decode) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Struct structDesc -> decode && structDesc.schema().isFile()
                    ? fileAt(structDesc, entryIdx)
                    : structAt(structDesc, entryIdx);
            case TopLevelFieldMap.FieldDesc.ListOf listDesc -> PqListImpl.createGenericList(batch, listDesc, entryIdx);
            case TopLevelFieldMap.FieldDesc.MapOf innerMapDesc -> PqMapImpl.create(batch, innerMapDesc, entryIdx);
            case TopLevelFieldMap.FieldDesc.Variant variantDesc -> variantAt(variantDesc, entryIdx);
            case TopLevelFieldMap.FieldDesc.Primitive primitive -> null;
            case null -> null;
        };
    }

    private PqStructImpl structValueAt(int valueIdx) {
        if (!(mapDesc.valueDesc() instanceof TopLevelFieldMap.FieldDesc.Struct structDesc)) {
            return absentValue("a struct");
        }
        return structAt(structDesc, valueIdx);
    }

    /// The struct `structDesc` describes at entry `entryIdx`, or `null` when it is null.
    private PqStructImpl structAt(TopLevelFieldMap.FieldDesc.Struct structDesc, int entryIdx) {
        return batch.isNull(structDesc, entryIdx) ? null : new PqStructImpl(batch, structDesc, entryIdx);
    }

    private boolean isFileValued() {
        return valueSchema instanceof SchemaNode.GroupNode group && group.isFile();
    }

    private PqFile fileValueAt(int valueIdx) {
        if (!(mapDesc.valueDesc() instanceof TopLevelFieldMap.FieldDesc.Struct desc) || !desc.schema().isFile()) {
            return absentValue("a file");
        }
        return fileAt(desc, valueIdx);
    }

    private PqFile fileAt(TopLevelFieldMap.FieldDesc.Struct desc, int entryIdx) {
        PqStructImpl group = structAt(desc, entryIdx);
        return group == null ? null : FileValues.read(group, desc, batch);
    }

    private PqList listValueAt(int valueIdx) {
        TopLevelFieldMap.FieldDesc vDesc = mapDesc.valueDesc();
        if (!(vDesc instanceof TopLevelFieldMap.FieldDesc.ListOf listDesc)) {
            return absentValue("a list");
        }
        return PqListImpl.createGenericList(batch, listDesc, valueIdx);
    }

    private PqMap mapValueAt(int valueIdx) {
        TopLevelFieldMap.FieldDesc vDesc = mapDesc.valueDesc();
        if (!(vDesc instanceof TopLevelFieldMap.FieldDesc.MapOf innerMapDesc)) {
            return absentValue("a map");
        }
        return PqMapImpl.create(batch, innerMapDesc, valueIdx);
    }

    private PqVariant variantValueAt(int valueIdx) {
        TopLevelFieldMap.FieldDesc vDesc = mapDesc.valueDesc();
        if (!(vDesc instanceof TopLevelFieldMap.FieldDesc.Variant variantDesc)) {
            return absentValue("a variant");
        }
        return variantAt(variantDesc, valueIdx);
    }

    private PqVariant variantAt(TopLevelFieldMap.FieldDesc.Variant variantDesc, int valueIdx) {
        if (variantDesc.root().typed() != null) {
            // No fixture exercises a shredded variant in a map yet (hardwood#467), so such a
            // read is refused rather than returned untested; the unshredded path below is read.
            throw new UnsupportedOperationException(
                    "Shredded Variant inside a map value is not yet supported");
        }
        if (batch.isLeafNull(variantDesc.metadataCol(), valueIdx)) {
            return null;
        }
        // unshredded, so no reassembler is needed
        return VariantValues.read(variantDesc, batch, valueIdx, null, batch.fileName);
    }

    private boolean isValueNullAt(int valueIdx) {
        int valueProjCol = mapDesc.valueProjCol();
        if (valueProjCol < 0) {
            if (valueSchema != null) {
                throw valueNotInProjection();
            }
            return true;
        }
        // A group value's nullness is its layer's, not its first leaf's
        TopLevelFieldMap.FieldDesc valueDesc = mapDesc.valueDesc();
        return valueDesc != null ? batch.isNull(valueDesc, valueIdx) : batch.isLeafNull(valueProjCol, valueIdx);
    }

    private Object readValueAt(int valueIdx) {
        int valueProjCol = mapDesc.valueProjCol();
        if (batch.isLeafNull(valueProjCol, valueIdx)) {
            return null;
        }
        return batch.getValue(valueProjCol, valueIdx);
    }

    private IndexOutOfBoundsException outOfRange(int index) {
        return RowMistakes.index(batch.fileName, index, size(), mapDesc.path());
    }

    private NullPointerException nullKey() {
        return RowMistakes.nullKey(batch.fileName, mapDesc.path());
    }

    /// The failure of a primitive value accessor on a value with no column to read: a null value,
    /// or one the projection left out.
    private RuntimeException nullValue() {
        return isValueUnprojected() ? valueNotInProjection() : RowMistakes.nullValue(batch.fileName, mapDesc.path());
    }

    /// Whether the map has a value the projection left out: a value schema without a projected
    /// column. A map without a value column has no value schema, and every value of it is null.
    boolean isValueUnprojected() {
        return valueSchema != null && mapDesc.valueProjCol() < 0;
    }

    /// The failure of a value accessor on a value the projection left out, worded as a struct
    /// child's is.
    private IllegalArgumentException valueNotInProjection() {
        String path = mapDesc.path() + "." + mapDesc.schema().children().get(0).name() + "." + valueSchema.name();
        return RowMistakes.unknownName(batch.fileName, path, -1);
    }

    /// The value of a group value accessor reading `wanted` on a value that is not that group:
    /// `null` in a map without a value column, whose every value is null, and a refusal otherwise.
    private <T> T absentValue(String wanted) {
        if (valueSchema == null) {
            return null;
        }
        throw valueMismatch(wanted);
    }

    /// The rejection of a value accessor asked for `wanted` on a value that does not hold it, built
    /// in a method of its own once the accessor's check has failed.
    private IllegalArgumentException valueMismatch(String wanted) {
        if (isValueUnprojected()) {
            return valueNotInProjection();
        }
        String subject = "The value of map '" + mapDesc.path() + "'";
        return LogicalAccessorKind.rejection(batch.fileName, subject, mapDesc.valueDesc(), valueSchema, wanted,
                LogicalAccessorKind.Surface.MAP_VALUE);
    }

    /// The value column's leaf schema, for a primitive value accessor that reads the value as
    /// `wanted`, or `null` for a map without a value column, whose every value is null.
    ///
    /// A map whose values are a group has no such leaf, and a primitive accessor would
    /// otherwise read the group's first leaf column and return whatever it holds, so it is
    /// refused ahead of the value's null test. The object accessors refuse it through
    /// [#requireValueRead].
    ///
    /// @throws IllegalArgumentException if the value is a group
    private SchemaNode.PrimitiveNode requirePrimitiveValue(String wanted) {
        if (valueSchema instanceof SchemaNode.PrimitiveNode leaf) {
            return leaf;
        }
        if (valueSchema == null) {
            return null;
        }
        throw valueMismatch(wanted);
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
    /// Refuses a key a `byte[]` lookup cannot compare with its stored bytes: one [#requireBinaryKey]
    /// refuses, except an `INT96`, whose twelve stored bytes a lookup takes as a predicate does.
    private void requireStoredBytesKey() {
        if (requirePrimitiveKey("bytes").type() != PhysicalType.INT96) {
            requireBinaryKey("bytes");
        }
    }

    private void requireBinaryKey(String wanted) {
        PhysicalType type = requirePrimitiveKey(wanted).type();
        if (type != PhysicalType.BYTE_ARRAY && type != PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            throw keyMismatch(wanted);
        }
    }

    /// The failure of a typed key accessor for a type the key does not hold, worded as
    /// [LogicalAccessorKind] words its rejections, and naming the accessor that reads the key.
    private IllegalArgumentException keyMismatch(String wanted) {
        return LogicalAccessorKind.rejection(batch.fileName, "The key of map '" + mapDesc.path() + "'",
                mapDesc.keyDesc(), keySchema, wanted, LogicalAccessorKind.Surface.MAP_KEY);
    }

    /// Refuses a value accessor reading `wanted`, one of the [LogicalAccessorKind] `AS_` bits
    /// `reads`, on a value that does not answer it, ahead of the null test: a leaf of another type, or a
    /// group, whose bits are none. A map without a value column has no value to refuse; its every
    /// value is null.
    private void requireValueRead(int reads, String wanted) {
        if ((mapDesc.valueReads() & reads) == 0 && valueSchema != null) {
            throw valueMismatch(wanted);
        }
    }

    /// The value column's leaf schema, which [#requireValueRead] has found to be one.
    private SchemaNode.PrimitiveNode valueLeaf() {
        return (SchemaNode.PrimitiveNode) valueSchema;
    }

    /// `valueIdx` if the value at that position is present, -1 if it is null.
    private int valueIndexOrNull(int valueIdx) {
        return batch.isLeafNull(mapDesc.valueProjCol(), valueIdx) ? -1 : valueIdx;
    }

    private LocalDate readDateValue(int valueIdx) {
        requireValueRead(LogicalAccessorKind.AS_DATE, "a date");
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.dateAt(batch.values[mapDesc.valueProjCol()], idx);
    }

    private LocalTime readTimeValue(int valueIdx) {
        requireValueRead(LogicalAccessorKind.AS_TIME, "a time");
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readTime(batch, mapDesc.valueProjCol(), idx, valueLeaf());
    }

    /// The [Instant] a UTC-adjusted `TIMESTAMP` value holds, or the one a legacy
    /// `INT96` value holds by convention.
    private Instant readTimestampValue(int valueIdx) {
        requireValueRead(LogicalAccessorKind.AS_TIMESTAMP, "a timestamp");
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readTimestamp(batch, mapDesc.valueProjCol(), idx, valueLeaf());
    }

    private LocalDateTime readLocalTimestampValue(int valueIdx) {
        requireValueRead(LogicalAccessorKind.AS_LOCAL_TIMESTAMP, "a local timestamp");
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readLocalTimestamp(batch, mapDesc.valueProjCol(), idx, valueLeaf());
    }

    private BigDecimal readDecimalValue(int valueIdx) {
        requireValueRead(LogicalAccessorKind.AS_DECIMAL, "a decimal");
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.readDecimal(batch, mapDesc.valueProjCol(), idx, valueLeaf());
    }

    private UUID readUuidValue(int valueIdx) {
        requireValueRead(LogicalAccessorKind.AS_UUID, "a UUID");
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.uuidAt(batch.values[mapDesc.valueProjCol()], idx);
    }

    private PqInterval readIntervalValue(int valueIdx) {
        requireValueRead(LogicalAccessorKind.AS_INTERVAL, "an interval");
        int idx = valueIndexOrNull(valueIdx);
        return idx < 0 ? null : LeafDecoder.intervalAt(batch.values[mapDesc.valueProjCol()], idx);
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
            if (isValueUnprojected()) {
                // a value the projection left out renders as absent rather than failing
                continue;
            }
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
            if (batch.isLeafNull(keyProjCol, valueIdx)) {
                throw nullKey();
            }
            return batch.ints[keyProjCol][valueIdx];
        }

        @Override
        public long getLongKey() {
            requireKeyType(PhysicalType.INT64, "a long");
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isLeafNull(keyProjCol, valueIdx)) {
                throw nullKey();
            }
            return batch.longs[keyProjCol][valueIdx];
        }

        @Override
        public String getStringKey() {
            requireTextKey();
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isLeafNull(keyProjCol, valueIdx)) {
                return null;
            }
            return batch.getString(keyProjCol, valueIdx);
        }

        @Override
        public byte[] getBinaryKey() {
            requireStoredBytesKey();
            int keyProjCol = mapDesc.keyProjCol();
            if (batch.isLeafNull(keyProjCol, valueIdx)) {
                return null;
            }
            return batch.getBinary(keyProjCol, valueIdx);
        }

        @Override
        public Object getKey() {
            return keyAt(valueIdx);
        }

        @Override
        public Object getRawKey() {
            return readKey();
        }

        // ==================== Value Accessors ====================

        @Override
        public int getIntValue() {
            requirePrimitiveValue("an int");
            int valueProjCol = mapDesc.valueProjCol();
            int[] values = valueProjCol < 0 ? null : batch.ints[valueProjCol];
            if (values == null) {
                throw valueProjCol < 0 ? nullValue() : valueMismatch("an int");
            }
            if (batch.isLeafNull(valueProjCol, valueIdx)) {
                throw nullValue();
            }
            return values[valueIdx];
        }

        @Override
        public long getLongValue() {
            requirePrimitiveValue("a long");
            int valueProjCol = mapDesc.valueProjCol();
            long[] values = valueProjCol < 0 ? null : batch.longs[valueProjCol];
            if (values == null) {
                throw valueProjCol < 0 ? nullValue() : valueMismatch("a long");
            }
            if (batch.isLeafNull(valueProjCol, valueIdx)) {
                throw nullValue();
            }
            return values[valueIdx];
        }

        @Override
        public float getFloatValue() {
            SchemaNode.PrimitiveNode leaf = requirePrimitiveValue("a float");
            if (leaf != null && leaf.type() != PhysicalType.FLOAT && !BatchValueForm.isFloat16(leaf.logicalType())) {
                throw valueMismatch("a float");
            }
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isLeafNull(valueProjCol, valueIdx)) {
                throw nullValue();
            }
            return LeafDecoder.floatAt(batch.values[valueProjCol], valueIdx);
        }

        @Override
        public double getDoubleValue() {
            requirePrimitiveValue("a double");
            int valueProjCol = mapDesc.valueProjCol();
            double[] values = valueProjCol < 0 ? null : batch.doubles[valueProjCol];
            if (values == null) {
                throw valueProjCol < 0 ? nullValue() : valueMismatch("a double");
            }
            if (batch.isLeafNull(valueProjCol, valueIdx)) {
                throw nullValue();
            }
            return values[valueIdx];
        }

        @Override
        public boolean getBooleanValue() {
            requirePrimitiveValue("a boolean");
            int valueProjCol = mapDesc.valueProjCol();
            boolean[] values = valueProjCol < 0 ? null : batch.booleans[valueProjCol];
            if (values == null) {
                throw valueProjCol < 0 ? nullValue() : valueMismatch("a boolean");
            }
            if (batch.isLeafNull(valueProjCol, valueIdx)) {
                throw nullValue();
            }
            return values[valueIdx];
        }

        @Override
        public String getStringValue() {
            requireValueRead(LogicalAccessorKind.AS_STRING, "a string");
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isLeafNull(valueProjCol, valueIdx)) {
                return null;
            }
            return batch.getString(valueProjCol, valueIdx);
        }

        @Override
        public byte[] getBinaryValue() {
            // Not the bytes slot as the type test: a group value's column is its first leaf's
            requireValueRead(LogicalAccessorKind.AS_BYTES, "bytes");
            int valueProjCol = mapDesc.valueProjCol();
            if (batch.isLeafNull(valueProjCol, valueIdx)) {
                return null;
            }
            BinaryBatchValues values = batch.binaries[valueProjCol];
            if (values != null) {
                return values.byteArrayAt(valueIdx);
            }
            // a FLOAT16, held widened to floats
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
            return readTimestampValue(valueIdx);
        }

        @Override
        public LocalDateTime getLocalTimestampValue() {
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
            if (batch.isLeafNull(keyProjCol, valueIdx)) {
                return null;
            }
            return batch.getValue(keyProjCol, valueIdx);
        }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            FlyweightFormatter.appendValue(sb, getKey());
            if (!isValueUnprojected()) {
                sb.append('=');
                FlyweightFormatter.appendValue(sb, isFileValued() ? getRawValue() : getValue());
            }
            return sb.toString();
        }
    }
}
