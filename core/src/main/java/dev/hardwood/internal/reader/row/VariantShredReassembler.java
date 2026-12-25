/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.internal.conversion.Utf8Text;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.variant.ShredLevel;
import dev.hardwood.internal.variant.ShredLevel.Typed;
import dev.hardwood.internal.variant.VariantBinary;
import dev.hardwood.internal.variant.VariantMetadata;
import dev.hardwood.internal.variant.VariantValueDecoder;
import dev.hardwood.internal.variant.VariantValueDecoder.ObjectLayout;
import dev.hardwood.internal.variant.VariantValueEncoder;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetReadException;

/// Reassembles the canonical Variant `value` bytes for a row whose Variant
/// column was shredded. Walks the [ShredLevel] tree built at schema-construction
/// time, reading `value` + `typed_value` columns per level and emitting Variant
/// binary via [VariantValueEncoder].
///
/// Follows the spec's per-level decision tree (see `VariantShredding.md`):
/// value null + typed_value null → missing (Variant NULL at the root and as an
/// array element, an omitted field inside an object), pass-through when value
/// is the only side populated, typed extraction when typed_value is the only
/// side, object merge when both are set at an object level; both set at a
/// primitive or array level is a malformed file and fails the read.
///
/// Not thread-safe: the internal scratch buffer is reused across calls.
/// [FlyweightFields] holds one instance for the top-level Variants of a
/// reader and reuses it across rows; [PqStructImpl] creates one per
/// struct-nested Variant read.
public final class VariantShredReassembler {

    private byte[] scratch = new byte[256];
    private int pos;

    /// Assemble the `value` bytes for the current row's Variant. The caller
    /// already established that the variant group itself is non-null; a null
    /// group is SQL NULL and never reaches here. When
    /// both `value` and `typed_value` are absent at the root level, the result
    /// is Variant NULL (the one-byte value `0x00`).
    ///
    /// @param position the variant's position among the items of its layer: its row, for a
    ///        top-level variant
    public byte[] reassemble(ShredLevel root, HeldBatch batch, int position) {
        pos = 0;
        int produced = writeLevel(root, batch, position);
        if (produced < 0) {
            pos = 0;
            ensureCapacity(1);
            pos = VariantValueEncoder.writeNull(scratch, pos);
        }
        byte[] out = new byte[pos];
        System.arraycopy(scratch, 0, out, 0, pos);
        return out;
    }

    // ==================== Level dispatch ====================

    /// Write the variant bytes for one shredded level at `position`: a row, an array element or
    /// an object field, which every column of the level shares. Returns the number of bytes
    /// appended, or `-1` if the level represents a missing variant (both `value` and
    /// `typed_value` absent).
    private int writeLevel(ShredLevel level, HeldBatch batch, int position) {
        int valueCol = level.valueCol();
        boolean valuePresent = valueCol >= 0 && !batch.isLeafNull(valueCol, position);

        if (level.typed() == null) {
            // Purely untyped level: only `value` carries data.
            return valuePresent
                    ? writeRawValue(batch, valueCol, position)
                    : -1;
        }

        return switch (level.typed()) {
            case Typed.Primitive p -> writePrimitiveLevel(p, batch, position, valueCol, valuePresent);
            case Typed.Array a -> writeArrayLevel(a, batch, position, valueCol, valuePresent);
            case Typed.Object o -> writeObjectLevel(o, batch, position, valueCol, valuePresent);
        };
    }

    // ==================== Primitive shredding ====================

    private int writePrimitiveLevel(Typed.Primitive typed, HeldBatch batch, int position,
                                    int valueCol, boolean valuePresent) {
        int before = pos;
        if (typed.col() >= 0 && !batch.isLeafNull(typed.col(), position)) {
            rejectValueAlongsideTypedValue(valuePresent);
            encodePrimitive(typed, batch, position);
            return pos - before;
        }
        if (valuePresent) {
            writeRawValue(batch, valueCol, position);
            return pos - before;
        }
        return -1;
    }

    private void encodePrimitive(Typed.Primitive typed, HeldBatch batch, int idx) {
        ensureCapacity(32);
        Object arr = batch.values[typed.col()];
        switch (typed.carrier()) {
            case BOOLEAN -> pos = VariantValueEncoder.writeBoolean(scratch, pos, ((boolean[]) arr)[idx]);
            case INT8 -> pos = VariantValueEncoder.writeInt8(scratch, pos, narrowInt(typed, ((int[]) arr)[idx]));
            case INT16 -> pos = VariantValueEncoder.writeInt16(scratch, pos, narrowInt(typed, ((int[]) arr)[idx]));
            case INT32 -> pos = VariantValueEncoder.writeInt32(scratch, pos, ((int[]) arr)[idx]);
            case INT64 -> pos = VariantValueEncoder.writeInt64(scratch, pos, ((long[]) arr)[idx]);
            case FLOAT -> pos = VariantValueEncoder.writeFloat(scratch, pos, ((float[]) arr)[idx]);
            case DOUBLE -> pos = VariantValueEncoder.writeDouble(scratch, pos, ((double[]) arr)[idx]);
            case DECIMAL4 -> pos = VariantValueEncoder.writeDecimal4(scratch, pos, ((int[]) arr)[idx], scale(typed));
            case DECIMAL8 -> pos = VariantValueEncoder.writeDecimal8(scratch, pos, ((long[]) arr)[idx], scale(typed));
            case DECIMAL_BYTE_ARRAY -> encodeDecimal16((BinaryBatchValues) arr, idx, scale(typed));
            case DECIMAL_FIXED_LEN_BYTE_ARRAY -> encodeFixedLenDecimal((BinaryBatchValues) arr, idx,
                    (LogicalType.DecimalType) typed.logicalType());
            case DATE -> pos = VariantValueEncoder.writeDate(scratch, pos, ((int[]) arr)[idx]);
            case TIME_MICROS -> pos = VariantValueEncoder.writeTimeMicros(scratch, pos, ((long[]) arr)[idx]);
            case TIMESTAMP_MICROS -> pos = VariantValueEncoder.writeTimestampMicros(scratch, pos,
                    ((long[]) arr)[idx], isAdjustedToUtc(typed));
            case TIMESTAMP_NANOS -> pos = VariantValueEncoder.writeTimestampNanos(scratch, pos,
                    ((long[]) arr)[idx], isAdjustedToUtc(typed));
            case BINARY -> encodeBinary(((BinaryBatchValues) arr).byteArrayAt(idx));
            case STRING -> encodeString(((BinaryBatchValues) arr).byteArrayAt(idx));
            case UUID -> encodeUuid(((BinaryBatchValues) arr).byteArrayAt(idx));
        }
    }

    /// An `INT(8)` or `INT(16)` typed_value, checked to fit the Variant `int8` or `int16` it is
    /// encoded as.
    private static int narrowInt(Typed.Primitive typed, int stored) {
        return LogicalTypeConverter.intWithinBitWidth(stored, (LogicalType.IntType) typed.logicalType());
    }

    private static int scale(Typed.Primitive typed) {
        return ((LogicalType.DecimalType) typed.logicalType()).scale();
    }

    private static boolean isAdjustedToUtc(Typed.Primitive typed) {
        return ((LogicalType.TimestampType) typed.logicalType()).isAdjustedToUTC();
    }

    private void encodeBinary(byte[] raw) {
        ensureCapacity(raw.length + 8);
        pos = VariantValueEncoder.writeBinary(scratch, pos, raw);
    }

    private void encodeString(byte[] raw) {
        ensureCapacity(raw.length + 8);
        pos = VariantValueEncoder.writeString(scratch, pos, raw);
    }

    /// Value `idx`'s `DECIMAL` payload as a 16-byte Variant decimal, read where it sits. A payload
    /// of no bytes is zero, as the column's accessors read it; one longer than 16 bytes is read
    /// through its shortest form, which the encoder refuses past 16 bytes.
    private void encodeDecimal16(BinaryBatchValues values, int idx, int scale) {
        ensureCapacity(DECIMAL16_SIZE);
        byte[] buffer = values.buffer(idx);
        int start = values.start(idx);
        int length = values.end(idx) - start;
        pos = length > 16
                ? VariantValueEncoder.writeDecimal16(scratch, pos, new BigInteger(buffer, start, length), scale)
                : VariantValueEncoder.writeDecimal16(scratch, pos, buffer, start, length, scale);
    }

    /// Value `idx`'s `FIXED_LEN_BYTE_ARRAY` `DECIMAL` payload in the narrowest Variant decimal its
    /// precision allows, read where it sits. A 4- or 8-byte decimal takes the payload's low 32 or
    /// 64 bits, which hold the whole value for a precision that fits them.
    private void encodeFixedLenDecimal(BinaryBatchValues values, int idx, LogicalType.DecimalType d) {
        int width = pickDecimalWidth(d.precision());
        if (width == 16) {
            encodeDecimal16(values, idx, d.scale());
            return;
        }
        ensureCapacity(DECIMAL8_SIZE);
        byte[] buffer = values.buffer(idx);
        int start = values.start(idx);
        int length = values.end(idx) - start;
        long low = length > Long.BYTES
                ? LogicalTypeConverter.unscaledLong(buffer, start + length - Long.BYTES, Long.BYTES)
                : LogicalTypeConverter.unscaledLong(buffer, start, length);
        pos = width == 4
                ? VariantValueEncoder.writeDecimal4(scratch, pos, (int) low, d.scale())
                : VariantValueEncoder.writeDecimal8(scratch, pos, low, d.scale());
    }

    /// The bytes a Variant decimal of 8 and of 16 bytes takes: header, scale and value.
    private static final int DECIMAL8_SIZE = 2 + 8;
    private static final int DECIMAL16_SIZE = 2 + 16;

    private void encodeUuid(byte[] raw) {
        ensureCapacity(raw.length + 8);
        long msb = bytesToLongBE(raw, 0);
        long lsb = bytesToLongBE(raw, 8);
        pos = VariantValueEncoder.writeUuid(scratch, pos, new UUID(msb, lsb));
    }

    private static int pickDecimalWidth(int precision) {
        if (precision <= 9) {
            return 4;
        }
        if (precision <= 18) {
            return 8;
        }
        return 16;
    }

    // ==================== Object shredding ====================

    private int writeObjectLevel(Typed.Object typed, HeldBatch batch, int position,
                                 int valueCol, boolean valuePresent) {
        int before = pos;
        boolean structPresent = isTypedValuePresent(typed.fields(), batch, position, typed.structDefLevel());

        if (!structPresent) {
            // Spec: if typed_value is null, fall through to `value` — which may
            // hold a non-object payload (writer chose not to shred this row).
            return valuePresent ? writeRawValue(batch, valueCol, position) : -1;
        }

        // Materialize each shredded field's bytes. Primitive-array-backed work
        // storage avoids the Integer[] boxing a Comparator-driven sort would
        // introduce in emitObject; allocation is per-call so recursion into
        // nested objects doesn't clobber our slots.
        int fieldCount = typed.fieldNames().length;
        byte[] raw = valuePresent ? rawBytes(batch, valueCol, position) : null;
        ObjectLayout unshredded = valuePresent ? parseUnshreddedObject(raw) : null;
        int extraFromMerge = valuePresent ? unshredded.numElements() : 0;
        String[] names = new String[fieldCount + extraFromMerge];
        // the dictionary id of each field, -1 for a shredded one, which emitObject looks up by name
        int[] ids = new int[fieldCount + extraFromMerge];
        byte[][] values = new byte[fieldCount + extraFromMerge][];
        int count = 0;
        for (int i = 0; i < fieldCount; i++) {
            int snap = pos;
            int produced = writeLevel(typed.fields()[i], batch, position);
            if (produced < 0) {
                pos = snap;
                continue;
            }
            byte[] fieldBytes = new byte[produced];
            System.arraycopy(scratch, snap, fieldBytes, 0, produced);
            pos = snap; // object-framing writer re-emits into scratch below
            names[count] = typed.fieldNames()[i];
            ids[count] = -1;
            values[count] = fieldBytes;
            count++;
        }

        if (valuePresent) {
            count = mergeUnshreddedObject(raw, unshredded, names, ids, values, count);
        }

        emitObject(names, ids, values, count);
        return pos - before;
    }

    /// Parse the `value` bytes of an object level whose `typed_value` struct is
    /// present. The spec allows both sides at an object level only for a
    /// partially shredded object, so a non-object `value` there is a malformed
    /// file: fail early rather than surface it as a Variant type mismatch.
    private static ObjectLayout parseUnshreddedObject(byte[] raw) {
        if (raw.length == 0 || VariantBinary.basicType(raw[0]) != VariantBinary.BASIC_TYPE_OBJECT) {
            throw new ParquetReadException(
                    "Malformed shredded Variant: typed_value holds shredded object fields but value is not an object");
        }
        return VariantValueDecoder.parseObject(raw, 0);
    }

    /// Decode the partial-unshredded object bytes in `raw`, appending each
    /// (name, field id, valueBytes) triple into `names` / `ids` / `values` starting at `count`.
    /// The spec requires these names to be disjoint from the shredded set
    /// (`names[0..count)`); a collision is a malformed file that would yield a
    /// Variant object with duplicate field ids, so we reject it via
    /// [#rejectFieldCollision] rather than append blindly. Field ids index into
    /// the top-level metadata dictionary (same for all nesting depths within a
    /// variant), resolved via `currentMetadata`. Returns the new count.
    private int mergeUnshreddedObject(byte[] raw, ObjectLayout layout, String[] names, int[] ids, byte[][] values,
                                      int count) {
        int shreddedCount = count;
        int n = layout.numElements();
        for (int i = 0; i < n; i++) {
            int fieldId = VariantValueDecoder.objectFieldId(raw, layout, i);
            String fieldName = currentMetadata.getField(fieldId);
            rejectFieldCollision(fieldName, names, shreddedCount);
            int valueStart = VariantValueDecoder.objectValueOffset(raw, layout, i);
            // The object's offset array has `numElements + 1` entries, so
            // offset[i+1] is always valid and points at the byte past element i.
            int valueEnd = VariantValueDecoder.objectValueOffset(raw, layout, i + 1);
            byte[] fieldBytes = new byte[valueEnd - valueStart];
            System.arraycopy(raw, valueStart, fieldBytes, 0, fieldBytes.length);
            names[count] = fieldName;
            // the field keeps the id it has, rather than the one its decoded name looks up
            ids[count] = fieldId;
            values[count] = fieldBytes;
            count++;
        }
        return count;
    }

    /// Enforce the shredding invariant that a partially-shredded object's
    /// `typed_value` struct and unshredded `value` object carry disjoint field
    /// names. `shreddedNames[0..shreddedCount)` holds the names already emitted
    /// from the shredded struct; an unshredded field that repeats one of them
    /// is a malformed file (the reassembled object would have duplicate field
    /// ids), so fail early rather than produce a corrupt Variant. Objects are
    /// typically tiny, so a linear scan is cheaper than allocating a set.
    private static void rejectFieldCollision(String fieldName, String[] shreddedNames, int shreddedCount) {
        for (int i = 0; i < shreddedCount; i++) {
            if (fieldName.equals(shreddedNames[i])) {
                throw new ParquetReadException(
                        "Malformed shredded Variant: field '" + fieldName + "' appears in both the "
                        + "shredded typed_value and the unshredded value object");
            }
        }
    }

    /// Emit the object framing with fields sorted alphabetically (spec
    /// requirement): an unshredded field with the id it has, and a shredded one, whose `ids`
    /// slot is `-1`, with the id its name looks up in the top-level metadata, which the caller
    /// sets via [#setCurrentMetadata] before invoking.
    ///
    /// Uses a primitive `int[]` index permutation + insertion sort to avoid
    /// the `Integer[]` boxing that a `Comparator<Integer>` sort would
    /// introduce. Insertion sort is chosen because Variant objects typically
    /// have small `n`.
    private void emitObject(String[] names, int[] ids, byte[][] values, int n) {
        int[] order = new int[n];
        for (int i = 0; i < n; i++) {
            order[i] = i;
        }
        insertionSortByName(order, names, n);

        int[] fieldIds = new int[n];
        int maxId = -1;
        int totalBytes = 0;
        byte[][] sortedValues = new byte[n][];
        for (int i = 0; i < n; i++) {
            int src = order[i];
            String name = names[src];
            int id = ids[src] >= 0 ? ids[src] : currentMetadata.findField(name);
            if (id < 0) {
                throw new ParquetReadException(
                        "Shredded Variant field '" + name + "' not present in metadata dictionary");
            }
            fieldIds[i] = id;
            if (id > maxId) {
                maxId = id;
            }
            byte[] v = values[src];
            sortedValues[i] = v;
            totalBytes += v.length;
        }

        // Estimate capacity: 1 header + up to 4 num + n*idSize + (n+1)*offSize + payload.
        ensureCapacity(16 + n * 8 + totalBytes);
        pos = VariantValueEncoder.writeObject(scratch, pos, fieldIds, sortedValues, maxId);
    }

    /// In-place insertion sort over `order[0..n)`, stable, using unsigned-lex
    /// ordering of the UTF-8 of `names[order[i]]`, compared without encoding them. Small `n`
    /// (Variant objects rarely have many fields) — O(n²) is fine.
    private static void insertionSortByName(int[] order, String[] names, int n) {
        for (int i = 1; i < n; i++) {
            int cur = order[i];
            String curName = names[cur];
            int j = i - 1;
            while (j >= 0) {
                if (Utf8Text.compare(names[order[j]], curName) <= 0) {
                    break;
                }
                order[j + 1] = order[j];
                j--;
            }
            order[j + 1] = cur;
        }
    }

    // ==================== Array shredding ====================

    private int writeArrayLevel(Typed.Array typed, HeldBatch batch, int position,
                                int valueCol, boolean valuePresent) {
        int before = pos;
        int leafCol = firstLeafCol(typed.element());
        if (leafCol < 0) {
            return valuePresent ? writeRawValue(batch, valueCol, position) : -1;
        }

        // typed_value null (the list group absent) is a clear bit of the list's layer; an empty
        // list is present and spans no element
        int layer = batch.layerOf(leafCol, LayerKind.REPEATED, typed.listDefLevel());
        if (batch.isLayerNull(leafCol, layer, position)) {
            return valuePresent ? writeRawValue(batch, valueCol, position) : -1;
        }
        rejectValueAlongsideTypedValue(valuePresent);

        int start = batch.start(leafCol, layer, position);
        int end = batch.end(leafCol, layer, position);
        List<byte[]> elements = new ArrayList<>(end - start);
        for (int i = start; i < end; i++) {
            int snap = pos;
            int produced = writeLevel(typed.element(), batch, i);
            if (produced < 0) {
                // Missing elements inside an array MUST be encoded as Variant
                // null (basic type 0, tag 0) per the spec; translate here.
                pos = snap;
                ensureCapacity(1);
                pos = VariantValueEncoder.writeNull(scratch, pos);
                produced = pos - snap;
            }
            byte[] bytes = new byte[produced];
            System.arraycopy(scratch, snap, bytes, 0, produced);
            pos = snap;
            elements.add(bytes);
        }
        emitArray(elements);
        return pos - before;
    }

    /// Whether a typed_value object struct at `position` is non-null: the validity of its
    /// `STRUCT` layer, read from a leaf column inside the subtree. Required because the level's
    /// `value` column reflects `value`'s nullness, not `typed_value`'s. A struct without a layer
    /// of its own (a required group) is present wherever its parent is.
    private static boolean isTypedValuePresent(ShredLevel[] children, HeldBatch batch, int position,
                                               int containerDefLevel) {
        for (ShredLevel child : children) {
            int leaf = firstLeafCol(child);
            if (leaf >= 0) {
                return !batch.isLayerNull(leaf, batch.layerOfOrNone(leaf, LayerKind.STRUCT, containerDefLevel),
                        position);
            }
        }
        return false;
    }

    private static int firstLeafCol(ShredLevel level) {
        if (level.valueCol() >= 0) {
            return level.valueCol();
        }
        if (level.typed() instanceof Typed.Primitive p && p.col() >= 0) {
            return p.col();
        }
        if (level.typed() instanceof Typed.Array a) {
            return firstLeafCol(a.element());
        }
        if (level.typed() instanceof Typed.Object o) {
            for (ShredLevel f : o.fields()) {
                int c = firstLeafCol(f);
                if (c >= 0) {
                    return c;
                }
            }
        }
        return -1;
    }

    private void emitArray(List<byte[]> elements) {
        byte[][] array = elements.toArray(new byte[0][]);
        ensureCapacity(VariantValueEncoder.arraySize(array));
        pos = VariantValueEncoder.writeArray(scratch, pos, array);
    }

    /// Enforce the shredding invariant that a non-object level (primitive or
    /// array) populates at most one of `value` and `typed_value`. The spec gives
    /// no meaning to both being set, so a reader preferring either side would
    /// misrepresent the file; called once `typed_value` is known to be present.
    private static void rejectValueAlongsideTypedValue(boolean valuePresent) {
        if (valuePresent) {
            throw new ParquetReadException(
                    "Malformed shredded Variant: both value and typed_value are set for a non-object value");
        }
    }

    // ==================== Raw value helpers ====================

    private int writeRawValue(HeldBatch batch, int valueCol, int valueIdx) {
        byte[] raw = rawBytes(batch, valueCol, valueIdx);
        ensureCapacity(raw.length);
        pos = VariantValueEncoder.writeRaw(scratch, pos, raw, 0, raw.length);
        return raw.length;
    }


    private static byte[] rawBytes(HeldBatch batch, int valueCol, int valueIdx) {
        return batch.getBinary(valueCol, valueIdx);
    }

    private static long bytesToLongBE(byte[] buf, int offset) {
        long result = 0L;
        for (int i = 0; i < 8; i++) {
            result = (result << 8) | (buf[offset + i] & 0xFFL);
        }
        return result;
    }

    // ==================== Metadata context ====================

    /// Set before each top-level [#reassemble] call so object-shredded fields
    /// can resolve their names to dictionary ids.
    private VariantMetadata currentMetadata;

    public void setCurrentMetadata(VariantMetadata metadata) {
        this.currentMetadata = metadata;
    }

    // ==================== Capacity ====================

    private void ensureCapacity(int extra) {
        int needed = pos + extra;
        if (needed <= scratch.length) {
            return;
        }
        int newCap = scratch.length;
        while (newCap < needed) {
            newCap *= 2;
        }
        byte[] grown = new byte[newCap];
        System.arraycopy(scratch, 0, grown, 0, pos);
        scratch = grown;
    }

}
