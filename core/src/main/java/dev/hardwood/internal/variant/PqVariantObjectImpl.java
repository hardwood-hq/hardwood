/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.variant;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Objects;
import java.util.UUID;

import dev.hardwood.internal.conversion.Utf8Text;
import dev.hardwood.internal.variant.VariantValueDecoder.ObjectLayout;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqVariant;
import dev.hardwood.row.PqVariantArray;
import dev.hardwood.row.PqVariantObject;
import dev.hardwood.row.VariantType;

/// [PqVariantObject] implementation. Caches the parsed [ObjectLayout] so
/// repeated field accesses don't re-walk the header. Field lookup resolves the
/// name to its dictionary id once, then scans the object's id array linearly:
/// the ids are ordered by field name (not numerically), so a numeric binary
/// search would be incorrect unless the metadata dictionary is itself sorted.
/// See [#indexOf(String)].
final class PqVariantObjectImpl implements PqVariantObject {

    private final VariantMetadata metadata;
    private final byte[] valueBuf;
    private final ObjectLayout layout;
    private final int depth;

    PqVariantObjectImpl(VariantMetadata metadata, byte[] valueBuf, int objectHeaderOffset, int depth) {
        this.metadata = metadata;
        this.valueBuf = valueBuf;
        this.layout = VariantValueDecoder.parseObject(valueBuf, objectHeaderOffset);
        this.depth = depth;
    }

    private int fieldIdAt(int index) {
        return metadata.checkFieldId(VariantValueDecoder.objectFieldId(valueBuf, layout, index));
    }

    /// Locate the child-array index for the given field name, or -1 if absent.
    ///
    /// The object's field_ids array is sorted by the **name** of each field
    /// (unsigned byte order per the Variant spec), but those ids are not
    /// necessarily sorted numerically unless the metadata dictionary itself is
    /// sorted. Rather than conditionally switching strategies, this looks up the
    /// target name's dictionary id once and then scans the object's id array
    /// linearly — simple and correct for both sorted and unsorted metadata.
    ///
    /// Complexity is O(n) in the object's field count. Acceptable for typical
    /// Variant objects with a handful of fields. If large-field-count objects
    /// become a hot path, a binary search by comparing `metadata.getField(id)`
    /// at each midpoint (bytes, not the decoded String) is the next step.
    private int indexOf(String name) {
        int dictId = metadata.findField(name);
        if (dictId >= 0) {
            int n = layout.numElements();
            for (int i = 0; i < n; i++) {
                if (fieldIdAt(i) == dictId) {
                    return i;
                }
            }
        }
        return indexOfByName(name);
    }

    /// The child-array index of the field named `name`, comparing each field's own name. The
    /// dictionary lookup of [#indexOf] misses a field the object holds where the dictionary
    /// holds its name twice, is flagged sorted but is not, or holds bytes that are not UTF-8,
    /// and [#getFieldName] still names that field.
    private int indexOfByName(String name) {
        int encodedLength = Utf8Text.encodedLength(name);
        if (encodedLength < 0) {
            // an unpaired surrogate is no field's decoded name
            return -1;
        }
        // a name holding \uFFFD may be the decoded form of a name that is not UTF-8
        boolean decoded = name.indexOf('\uFFFD') >= 0;
        int n = layout.numElements();
        for (int i = 0; i < n; i++) {
            int id = fieldIdAt(i);
            if (decoded ? name.equals(metadata.getField(id)) : metadata.fieldEquals(id, name, encodedLength)) {
                return i;
            }
        }
        return -1;
    }

    private int valueOffsetFor(String name) {
        int i = indexOf(name);
        if (i < 0) {
            throw new IllegalArgumentException("Field not found: " + name);
        }
        return VariantValueDecoder.objectValueOffset(valueBuf, layout, i);
    }

    /// The offset of the named field's value for a primitive getter, which has no `null` to
    /// return: a Variant `NULL` raises [NullPointerException], as [dev.hardwood.row.FieldAccessor]
    /// documents for a null field.
    private int nonNullOffsetFor(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            throw new NullPointerException("Field '" + name + "' is null");
        }
        return off;
    }

    private PqVariant wrap(int valueOffset) {
        return new PqVariantImpl(metadata, valueBuf, valueOffset, VariantValueDecoder.descend(depth));
    }

    // ==================== Metadata ====================

    @Override
    public int getFieldCount() {
        return layout.numElements();
    }

    @Override
    public String getFieldName(int index) {
        Objects.checkIndex(index, layout.numElements());
        return metadata.getField(fieldIdAt(index));
    }

    @Override
    public boolean isNull(String name) {
        int i = indexOf(name);
        if (i < 0) {
            throw new IllegalArgumentException("Field not found: " + name);
        }
        int off = VariantValueDecoder.objectValueOffset(valueBuf, layout, i);
        return VariantValueDecoder.type(valueBuf, off) == VariantType.NULL;
    }

    // ==================== Primitives ====================

    @Override
    public int getInt(String name) {
        return VariantValueDecoder.asInt(valueBuf, nonNullOffsetFor(name));
    }

    @Override
    public long getLong(String name) {
        return VariantValueDecoder.asLong(valueBuf, nonNullOffsetFor(name));
    }

    @Override
    public float getFloat(String name) {
        return VariantValueDecoder.asFloat(valueBuf, nonNullOffsetFor(name));
    }

    @Override
    public double getDouble(String name) {
        return VariantValueDecoder.asDouble(valueBuf, nonNullOffsetFor(name));
    }

    @Override
    public boolean getBoolean(String name) {
        return VariantValueDecoder.asBoolean(valueBuf, nonNullOffsetFor(name));
    }

    @Override
    public String getString(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asString(valueBuf, off);
    }

    @Override
    public byte[] getBinary(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asBinary(valueBuf, off);
    }

    @Override
    public LocalDate getDate(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asDate(valueBuf, off);
    }

    @Override
    public LocalTime getTime(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asTime(valueBuf, off);
    }

    @Override
    public Instant getTimestamp(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asTimestamp(valueBuf, off);
    }

    @Override
    public LocalDateTime getLocalTimestamp(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asLocalTimestamp(valueBuf, off);
    }

    @Override
    public BigDecimal getDecimal(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asDecimal(valueBuf, off);
    }

    @Override
    public UUID getUuid(String name) {
        int off = valueOffsetFor(name);
        if (VariantValueDecoder.type(valueBuf, off) == VariantType.NULL) {
            return null;
        }
        return VariantValueDecoder.asUuid(valueBuf, off);
    }

    @Override
    public PqInterval getInterval(String name) {
        throw new UnsupportedOperationException("INTERVAL is not a Variant-encoded type");
    }

    @Override
    public PqVariant getVariant(String name) {
        return wrap(valueOffsetFor(name));
    }

    // ==================== Variant complex types ====================

    @Override
    public PqVariantObject getObject(String name) {
        int off = valueOffsetFor(name);
        VariantType t = VariantValueDecoder.type(valueBuf, off);
        if (t == VariantType.NULL) {
            return null;
        }
        if (t != VariantType.OBJECT) {
            throw VariantErrors.expected(VariantType.OBJECT, t);
        }
        return new PqVariantObjectImpl(metadata, valueBuf, off, VariantValueDecoder.descend(depth));
    }

    @Override
    public PqVariantArray getArray(String name) {
        int off = valueOffsetFor(name);
        VariantType t = VariantValueDecoder.type(valueBuf, off);
        if (t == VariantType.NULL) {
            return null;
        }
        if (t != VariantType.ARRAY) {
            throw VariantErrors.expected(VariantType.ARRAY, t);
        }
        return new PqVariantArrayImpl(metadata, valueBuf, off, VariantValueDecoder.descend(depth));
    }

    @Override
    public Object getValue(String name) {
        return wrap(valueOffsetFor(name));
    }

    @Override
    public Object getRawValue(String name) {
        // Variant values are self-describing — there is no distinct physical
        // representation to surface beyond what `getValue` already returns.
        return getValue(name);
    }
}
