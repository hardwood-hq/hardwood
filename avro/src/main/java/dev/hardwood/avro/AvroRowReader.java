/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.avro;

import java.io.Closeable;
import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

import dev.hardwood.avro.internal.AvroPlanNode;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.row.FileAwareRowReader;
import dev.hardwood.internal.variant.PqVariantImpl;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.row.StructAccessor;

/// Reads Parquet rows as Avro [GenericRecord] instances.
///
/// Wraps a Hardwood [RowReader] and materializes each row into a
/// `GenericRecord` using the converted Avro schema. Values are stored
/// in Avro's raw representation (e.g. timestamps as `Long`, `bytes`-backed
/// decimals as `ByteBuffer`, `fixed`-typed columns as `GenericData.Fixed`).
/// parquet-java's `AvroReadSupport` uses the same representations, except that it
/// reads decimals over `INT32` and `INT64` as `Integer` and `Long`, and reads an
/// `INT96` as a `fixed` only when `parquet.avro.readInt96AsFixed` is set.
///
/// ```java
/// try (AvroRowReader reader = AvroReaders.rowReader(fileReader)) {
///     while (reader.hasNext()) {
///         GenericRecord record = reader.next();
///         long id = (Long) record.get("id");
///     }
/// }
/// ```
public class AvroRowReader implements Closeable {

    private enum LocationKind {
        ROOT_FIELD,
        STRUCT_FIELD,
        LIST_ELEMENT,
        MAP_VALUE
    }

    private final RowReader rowReader;

    /// Per-value accessor decisions, taken from the Parquet schema when the Avro
    /// schema was converted. Materialization switches on these rather than on the
    /// converted Avro shape, which no longer distinguishes a Variant group from an
    /// ordinary `{metadata, value}` struct.
    private final AvroPlanNode plan;

    /// True when `rowReader` and its nested `PqStruct`s share exact projected child order with
    /// `plan` (as built by [AvroReaders]), enabling direct positional [StructAccessor] calls
    /// without per-field name lookup or redundant `isNull` checks.
    private final boolean positional;

    AvroRowReader(RowReader rowReader, AvroPlanNode plan) {
        this(rowReader, plan, false);
    }

    AvroRowReader(RowReader rowReader, AvroPlanNode plan, boolean positional) {
        this.rowReader = rowReader;
        this.plan = plan;
        this.positional = positional;
    }

    /// Check if there are more rows to read.
    ///
    /// @return true if there are more rows
    public boolean hasNext() throws IOException {
        return rowReader.hasNext();
    }

    /// Advance to the next row and return it as a GenericRecord.
    ///
    /// @return the current row as a GenericRecord
    public GenericRecord next() throws IOException {
        rowReader.next();
        return materializeRecord(rowReader, plan, LocationKind.ROOT_FIELD);
    }

    /// Returns the Avro schema used for materialization.
    ///
    /// @return the Avro record schema
    public Schema getSchema() {
        return plan.avro();
    }

    @Override
    public void close() throws IOException {
        rowReader.close();
    }

    /// Materialize a row or a nested struct. [RowReader] and [PqStruct] are both
    /// [StructAccessor], so the two differ only in the plan node they are read with.
    private GenericRecord materializeRecord(StructAccessor accessor, AvroPlanNode node,
            LocationKind locationKind) {
        GenericRecord record = new GenericData.Record(node.avro());
        int fieldCount = node.childCount();
        if (positional) {
            for (int i = 0; i < fieldCount; i++) {
                AvroPlanNode child = node.child(i);
                Object value = materializeFieldByIndex(accessor, i, child, locationKind);
                if (value != null) {
                    record.put(i, value);
                }
            }
        }
        else {
            for (int i = 0; i < fieldCount; i++) {
                AvroPlanNode child = node.child(i);
                String parquetName = child.source().name();
                if (accessor.isNull(parquetName)) {
                    continue;
                }
                record.put(i, materializeFieldByName(accessor, parquetName, child, locationKind));
            }
        }
        return record;
    }

    private Object materializeFieldByIndex(StructAccessor accessor, int index, AvroPlanNode node,
            LocationKind locationKind) {
        return switch (node.kind()) {
            case BOOLEAN, INT, LONG, FLOAT, DOUBLE, UNSIGNED_INT32, BINARY, FIXED -> {
                Object raw = accessor.getRawValue(index);
                yield raw == null ? null : rawToAvro(raw, node, locationKind, node.source().name(), 0);
            }
            case STRING -> accessor.getString(index);
            case UUID -> {
                UUID uuid = accessor.getUuid(index);
                yield uuid == null ? null : uuidString(uuid);
            }
            case DECIMAL -> {
                Object raw = accessor.getRawValue(index);
                yield raw == null ? null : decimalBytes(raw, node, locationKind, node.source().name(), 0);
            }
            case STRUCT -> {
                PqStruct struct = accessor.getStruct(index);
                yield struct == null ? null : materializeRecord(struct, node, LocationKind.STRUCT_FIELD);
            }
            case VARIANT -> {
                PqVariant variant = accessor.getVariant(index);
                yield variant == null ? null : materializeVariant(variant, node.avro());
            }
            case LIST -> {
                PqList list = accessor.getList(index);
                yield list == null ? null : materializeList(list, node.listElement());
            }
            case MAP -> {
                PqMap map = accessor.getMap(index);
                yield map == null ? null : materializeMap(map, node.mapValue());
            }
            case NULL -> {
                if (accessor.isNull(index)) {
                    yield null;
                }
                throw materializationFailure(node, locationKind, node.source().name(), 0, accessor.getValue(index),
                        "NULL has no non-null materialization");
            }
        };
    }

    private Object materializeFieldByName(StructAccessor accessor, String name, AvroPlanNode node,
            LocationKind locationKind) {
        return switch (node.kind()) {
            case BOOLEAN, INT, LONG, FLOAT, DOUBLE, UNSIGNED_INT32, BINARY, FIXED ->
                    rawToAvro(accessor.getRawValue(name), node, locationKind, name, 0);
            case STRING -> requireValue(accessor.getString(name), node, locationKind, name, 0);
            case UUID -> uuidString(requireValue(accessor.getUuid(name), node, locationKind, name, 0));
            case DECIMAL -> decimalBytes(accessor.getRawValue(name), node, locationKind, name, 0);
            case STRUCT -> materializeRecord(requireValue(accessor.getStruct(name), node, locationKind, name, 0),
                    node, LocationKind.STRUCT_FIELD);
            case VARIANT -> materializeVariant(requireValue(accessor.getVariant(name), node, locationKind, name, 0),
                    node.avro());
            case LIST -> materializeList(requireValue(accessor.getList(name), node, locationKind, name, 0),
                    node.listElement());
            case MAP -> materializeMap(requireValue(accessor.getMap(name), node, locationKind, name, 0),
                    node.mapValue());
            case NULL -> throw materializationFailure(node, locationKind, name, 0, accessor.getValue(name),
                    "NULL has no non-null materialization");
        };
    }

    /// Represent a value read in its physical form as Avro expects it.
    ///
    /// These kinds take the same shape at every position — a field, a list element,
    /// a map value — because Avro types them as the physical type and leaves any
    /// logical type in the schema. Reading them through one helper is what keeps the
    /// three positions from drifting apart: a temporal column that materializes as a
    /// number in one place and a `java.time` object in another produces records that
    /// contradict their own schema.
    ///
    /// @param raw the value in its physical representation
    /// @param node the plan node for the value's position
    /// @return the value as its Avro schema requires
    private Object rawToAvro(Object raw, AvroPlanNode node, LocationKind locationKind,
            String locationName, int locationIndex) {
        return switch (node.kind()) {
            case UNSIGNED_INT32 -> Integer.toUnsignedLong(
                    requireValueType(raw, Integer.class, node, locationKind, locationName, locationIndex));
            case BINARY -> wrapBytes(
                    requireValueType(raw, byte[].class, node, locationKind, locationName, locationIndex));
            case FIXED -> wrapFixed(
                    requireValueType(raw, byte[].class, node, locationKind, locationName, locationIndex),
                    node, locationKind, locationName, locationIndex);
            // Already in their Avro representation as read.
            case BOOLEAN -> requireValueType(raw, Boolean.class, node, locationKind, locationName, locationIndex);
            case INT -> requireValueType(raw, Integer.class, node, locationKind, locationName, locationIndex);
            case LONG -> requireValueType(raw, Long.class, node, locationKind, locationName, locationIndex);
            case FLOAT -> requireValueType(raw, Float.class, node, locationKind, locationName, locationIndex);
            case DOUBLE -> requireValueType(raw, Double.class, node, locationKind, locationName, locationIndex);
            case STRING, UUID, DECIMAL, STRUCT, VARIANT, LIST, MAP, NULL -> throw new IllegalStateException(
                    "Not a physically represented kind: " + node.kind());
        };
    }

    /// The reader builds every variant over its own copy of the stored bytes, so the record
    /// wraps those arrays rather than copying them again.
    private static GenericRecord materializeVariant(PqVariant variant, Schema recordSchema) {
        PqVariantImpl owned = (PqVariantImpl) variant;
        GenericRecord record = new GenericData.Record(recordSchema);
        record.put(0, owned.wrapMetadata());
        record.put(1, owned.wrapValue());
        return record;
    }

    private List<Object> materializeList(PqList pqList, AvroPlanNode element) {
        int size = pqList.size();
        List<Object> result = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            if (pqList.isNull(i)) {
                result.add(null);
                continue;
            }
            result.add(materializeListElement(pqList, i, element));
        }
        return result;
    }

    /// Materialize one list element under its plan node.
    ///
    /// [PqList#getRaw] serves the physical value and [PqList#get] the decoded one, so
    /// each kind takes whichever its Avro representation is defined in terms of — the
    /// same split the field and map paths make between their raw and typed accessors.
    ///
    /// Each accessor result is validated against the planned representation. A mismatch
    /// throws an `IllegalArgumentException` naming the element index, Avro type, and
    /// actual Java value type.
    private Object materializeListElement(PqList pqList, int index, AvroPlanNode node) {
        return switch (node.kind()) {
            case BOOLEAN, INT, LONG, FLOAT, DOUBLE, UNSIGNED_INT32, BINARY, FIXED ->
                    rawToAvro(pqList.getRaw(index), node, LocationKind.LIST_ELEMENT, null, index);
            case DECIMAL -> decimalBytes(pqList.getRaw(index), node, LocationKind.LIST_ELEMENT, null, index);
            // Decoded value: the Avro representation is defined in terms of the logical
            // value, which the raw physical bytes or number do not carry.
            case UUID -> uuidString(requireValueType(pqList.get(index), UUID.class, node,
                    LocationKind.LIST_ELEMENT, null, index));
            case STRING -> requireValueType(pqList.get(index), String.class, node,
                    LocationKind.LIST_ELEMENT, null, index);
            // Raw: a FILE element is a record of its children, which only the raw route returns
            // as a struct.
            case STRUCT -> materializeRecord(requireValueType(pqList.getRaw(index), PqStruct.class, node,
                    LocationKind.LIST_ELEMENT, null, index), node, LocationKind.STRUCT_FIELD);
            case VARIANT -> materializeVariant(requireValueType(pqList.get(index), PqVariant.class, node,
                    LocationKind.LIST_ELEMENT, null, index), node.avro());
            case LIST -> materializeList(requireValueType(pqList.get(index), PqList.class, node,
                    LocationKind.LIST_ELEMENT, null, index), node.listElement());
            case MAP -> materializeMap(requireValueType(pqList.get(index), PqMap.class, node,
                    LocationKind.LIST_ELEMENT, null, index), node.mapValue());
            case NULL -> throw materializationFailure(node, LocationKind.LIST_ELEMENT, null, index,
                    pqList.get(index), "NULL has no non-null materialization");
        };
    }

    private Map<String, Object> materializeMap(PqMap pqMap, AvroPlanNode value) {
        Map<String, Object> result = new HashMap<>(pqMap.size());
        for (PqMap.Entry entry : pqMap.getEntries()) {
            String key = entry.getStringKey();
            if (entry.isValueNull()) {
                result.put(key, null);
                continue;
            }
            result.put(key, materializeMapValue(entry, key, value));
        }
        return result;
    }

    private Object materializeMapValue(PqMap.Entry entry, String key, AvroPlanNode node) {
        return switch (node.kind()) {
            case BOOLEAN, INT, LONG, FLOAT, DOUBLE, UNSIGNED_INT32, BINARY, FIXED ->
                    rawToAvro(entry.getRawValue(), node, LocationKind.MAP_VALUE, key, 0);
            case STRING -> requireValue(entry.getStringValue(), node, LocationKind.MAP_VALUE, key, 0);
            case UUID -> uuidString(requireValue(entry.getUuidValue(), node, LocationKind.MAP_VALUE, key, 0));
            case DECIMAL -> decimalBytes(entry.getRawValue(), node, LocationKind.MAP_VALUE, key, 0);
            case STRUCT -> materializeRecord(requireValue(entry.getStructValue(), node, LocationKind.MAP_VALUE, key, 0),
                    node, LocationKind.STRUCT_FIELD);
            case VARIANT -> materializeVariant(requireValue(entry.getVariantValue(), node, LocationKind.MAP_VALUE, key, 0),
                    node.avro());
            case LIST -> materializeList(requireValue(entry.getListValue(), node, LocationKind.MAP_VALUE, key, 0),
                    node.listElement());
            case MAP -> materializeMap(requireValue(entry.getMapValue(), node, LocationKind.MAP_VALUE, key, 0),
                    node.mapValue());
            case NULL -> throw materializationFailure(node, LocationKind.MAP_VALUE, key, 0, entry.getValue(),
                    "NULL has no non-null materialization");
        };
    }

    /// Encode a decimal as the two's-complement big-endian unscaled bytes Avro's
    /// `decimal` logical type expects on a `BYTES` schema. A `BYTE_ARRAY` column stores
    /// those bytes, which pass on as read, except that an empty value, which stands for
    /// zero, becomes the one byte Avro needs; an `INT32` or `INT64` column stores the
    /// unscaled value.
    private ByteBuffer decimalBytes(Object raw, AvroPlanNode node, LocationKind locationKind,
            String locationName, int locationIndex) {
        return switch (raw) {
            case byte[] bytes -> ByteBuffer.wrap(bytes.length == 0 ? new byte[1] : bytes);
            case Integer unscaled -> ByteBuffer.wrap(BigInteger.valueOf(unscaled).toByteArray());
            case Long unscaled -> ByteBuffer.wrap(BigInteger.valueOf(unscaled).toByteArray());
            case null, default -> throw materializationFailure(node, locationKind, locationName, locationIndex, raw,
                    "required byte[], java.lang.Integer or java.lang.Long");
        };
    }

    private static String uuidString(UUID value) {
        return value.toString();
    }

    private static ByteBuffer wrapBytes(byte[] bytes) {
        return ByteBuffer.wrap(bytes);
    }

    /// Wrap raw bytes as a [GenericData.Fixed] of the schema's declared size.
    ///
    /// Avro requires a `GenericFixed` for a `fixed`-typed field; a bare
    /// [ByteBuffer] is silently accepted by [GenericRecord#put] but fails when the
    /// record is serialized through a `GenericDatumWriter`. A `FIXED_LEN_BYTE_ARRAY`
    /// column stores exactly `type_length` bytes per value, so a payload whose width
    /// does not match the declared `fixed` size is malformed and rejected.
    private GenericData.Fixed wrapFixed(byte[] bytes, AvroPlanNode node, LocationKind locationKind,
            String locationName, int locationIndex) {
        Schema fixedSchema = node.avro();
        int size = fixedSchema.getFixedSize();
        if (bytes.length != size) {
            throw materializationFailure(node, locationKind, locationName, locationIndex, bytes,
                    "required fixed width " + size + " but received " + bytes.length);
        }
        return new GenericData.Fixed(fixedSchema, bytes);
    }

    private <T> T requireValue(T value, AvroPlanNode node, LocationKind locationKind,
            String locationName, int locationIndex) {
        if (value == null) {
            throw materializationFailure(node, locationKind, locationName, locationIndex, null,
                    "required non-null value");
        }
        return value;
    }

    private <T> T requireValueType(Object value, Class<T> expectedClass, AvroPlanNode node,
            LocationKind locationKind, String locationName, int locationIndex) {
        if (!expectedClass.isInstance(value)) {
            throw materializationFailure(node, locationKind, locationName, locationIndex, value,
                    "required " + expectedClass.getTypeName());
        }
        return expectedClass.cast(value);
    }

    private IllegalArgumentException materializationFailure(AvroPlanNode node, LocationKind locationKind,
            String locationName, int locationIndex, Object value, String detail) {
        String actualType = value == null ? "null" : value.getClass().getTypeName();
        return new IllegalArgumentException(filePrefix() + "Cannot materialize "
                + locationDescription(locationKind, locationName, locationIndex)
                + " as " + targetType(node) + ": actual Java value type " + actualType
                + " (" + detail + ")");
    }

    private static String locationDescription(LocationKind kind, String name, int index) {
        return switch (kind) {
            case ROOT_FIELD -> "field '" + name + "'";
            case STRUCT_FIELD -> "struct field '" + name + "'";
            case LIST_ELEMENT -> "list element " + index;
            case MAP_VALUE -> "map value for key '" + name + "'";
        };
    }

    /// Name the Avro type a value is being materialized as, adding the plan's kind
    /// where the two differ. A `UINT_32` column is Avro `LONG` but is read as an
    /// `Integer` and widened, so naming the Avro type alone makes the required Java
    /// type look like a contradiction.
    private static String targetType(AvroPlanNode node) {
        String avroType = node.avro().getType().name();
        String kind = node.kind().name();
        return kind.equals(avroType) ? "Avro " + avroType : "Avro " + avroType + " (" + kind + ")";
    }

    /// The `[fileName] ` prefix the core readers put on their own exceptions, so a
    /// failure in a multi-file read names the file the current row came from. Empty
    /// when the underlying reader cannot name one.
    private String filePrefix() {
        return rowReader instanceof FileAwareRowReader fileAware
                ? ExceptionContext.filePrefix(fileAware.currentFileName())
                : "";
    }
}
