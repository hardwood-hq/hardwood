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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.conversion.Flba12Timestamps;
import dev.hardwood.internal.schema.ValueForm;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.SchemaNode;

/// The rules by which a `PqMap` lookup by `Object` matches its argument against the map's
/// keys, apart from the `Integer`, `Long`, `String` and `byte[]` arguments `PqMapImpl`
/// compares in place.
///
/// The argument takes the form `Entry.getKey()` returns for the key's type. [#requireForm]
/// checks that once per lookup, against the key's schema, so a lookup whose argument cannot
/// match any key fails whatever the map holds; [#matches] then compares it with each key.
final class MapKeys {

    private MapKeys() {
    }

    /// Checks that `key` is in the form `getKey` returns for a value `desc` describes, recursing
    /// into the fields of a struct, the elements of a list and the entries of a map. A struct's
    /// fields are taken in the order of the read's projection, as the struct the map returns
    /// holds them. A `null` is in every form.
    ///
    /// @param desc the descriptor of a group, or `null` for a primitive
    /// @param node the schema of the value, the group `desc` describes or the primitive
    /// @param path the position of `node` within the map's key, empty for the key itself
    /// @throws IllegalArgumentException if `key` is of another type, or is a group of another shape
    static void requireForm(TopLevelFieldMap.FieldDesc desc, SchemaNode node, Object key, String path,
            String fileName, String mapName) {
        if (key == null) {
            return;
        }
        switch (desc) {
            case null -> requireLeaf((SchemaNode.PrimitiveNode) node, key, path, fileName, mapName);
            case TopLevelFieldMap.FieldDesc.Primitive primitive ->
                    requireLeaf(primitive.schema(), key, path, fileName, mapName);
            case TopLevelFieldMap.FieldDesc.Variant variant -> throw new IllegalArgumentException(
                    subject(fileName, mapName, path) + " is a variant, which a lookup cannot match;"
                            + " read the keys with getEntries");
            case TopLevelFieldMap.FieldDesc.Struct struct when struct.schema().isFile() ->
                    requireType(PqFile.class, "a FILE", key, fileName, mapName, path);
            case TopLevelFieldMap.FieldDesc.Struct struct -> requireStruct(struct, key, path, fileName, mapName);
            case TopLevelFieldMap.FieldDesc.ListOf listDesc -> {
                PqList list = requireType(PqList.class, "a list", key, fileName, mapName, path);
                SchemaNode element = listDesc.elementSchema();
                String elementPath = join(path, element.name());
                for (int i = 0; i < list.size(); i++) {
                    requireForm(listDesc.elementDesc(), element, list.get(i), elementPath, fileName, mapName);
                }
            }
            case TopLevelFieldMap.FieldDesc.MapOf mapDesc -> {
                PqMap map = requireType(PqMap.class, "a map", key, fileName, mapName, path);
                SchemaNode innerKey = mapDesc.schema().getMapKey();
                SchemaNode innerValue = mapDesc.schema().getMapValue();
                for (PqMap.Entry entry : map.getEntries()) {
                    requireForm(mapDesc.keyDesc(), innerKey, entry.getKey(), join(path, innerKey.name()),
                            fileName, mapName);
                    if (innerValue != null) {
                        requireForm(mapDesc.valueDesc(), innerValue, entry.getValue(),
                                join(path, innerValue.name()), fileName, mapName);
                    }
                }
            }
        }
    }

    /// Checks a primitive argument against the class `getKey` decodes `leaf` to: the
    /// [ValueForm] the writer takes, and an [Instant] for a legacy `INT96` timestamp.
    private static void requireLeaf(SchemaNode.PrimitiveNode leaf, Object key, String path, String fileName,
            String mapName) {
        Class<?> type = leaf.type() == PhysicalType.INT96
                ? Instant.class
                : ValueForm.of(leaf.type(), leaf.logicalType()).type();
        if (!type.isInstance(key)) {
            throw wrongForm(fileName, mapName, path, describe(leaf), type, key);
        }
    }

    /// Checks a struct argument: the projected field names of `desc`, in the same order, each
    /// field in the form of its own.
    private static void requireStruct(TopLevelFieldMap.FieldDesc.Struct desc, Object key, String path,
            String fileName, String mapName) {
        PqStruct struct = requireType(PqStruct.class, "a struct", key, fileName, mapName, path);
        TopLevelFieldMap.FieldDesc[] children = desc.children();
        List<String> declared = new ArrayList<>(children.length);
        for (TopLevelFieldMap.FieldDesc child : children) {
            declared.add(child.field().name());
        }
        List<String> given = new ArrayList<>(struct.getFieldCount());
        for (int c = 0; c < struct.getFieldCount(); c++) {
            given.add(struct.getFieldName(c));
        }
        if (!declared.equals(given)) {
            throw new IllegalArgumentException(subject(fileName, mapName, path) + " is read as a struct of fields "
                    + declared + "; a lookup was given a PqStruct of fields " + given);
        }
        for (int c = 0; c < children.length; c++) {
            TopLevelFieldMap.FieldDesc child = children[c];
            SchemaNode field = child.field();
            requireForm(child, field, struct.getValue(c), join(path, field.name()), fileName, mapName);
        }
    }

    private static <T> T requireType(Class<T> type, String kind, Object key, String fileName, String mapName,
            String path) {
        if (!type.isInstance(key)) {
            throw wrongForm(fileName, mapName, path, kind, type, key);
        }
        return type.cast(key);
    }

    /// Whether `stored`, a key as `getKey` returns it, matches `key`, which [#requireForm] has
    /// admitted for the key's schema: a `null` matches a `null`, bytes match by content, a
    /// `BigDecimal` by numeric value, and a group when each field, element or entry matches,
    /// in order. Every other value matches as its `equals` decides, so a `Float` or `Double`
    /// `NaN` matches `NaN`, and `0.0` does not match `-0.0`.
    static boolean matches(Object stored, Object key) {
        if (stored == null || key == null) {
            return stored == key;
        }
        return switch (stored) {
            case byte[] bytes -> Arrays.equals(bytes, (byte[]) key);
            case BigDecimal decimal -> decimal.compareTo((BigDecimal) key) == 0;
            case PqFile file -> file.equals(PqFileImpl.copyOf((PqFile) key));
            case PqStruct struct -> structMatches(struct, (PqStruct) key);
            case PqList list -> listMatches(list, (PqList) key);
            case PqMap map -> mapMatches(map, (PqMap) key);
            default -> stored.equals(key);
        };
    }

    private static boolean structMatches(PqStruct stored, PqStruct key) {
        for (int c = 0; c < stored.getFieldCount(); c++) {
            if (!matches(stored.getValue(c), key.getValue(c))) {
                return false;
            }
        }
        return true;
    }

    private static boolean listMatches(PqList stored, PqList key) {
        if (stored.size() != key.size()) {
            return false;
        }
        for (int i = 0; i < stored.size(); i++) {
            if (!matches(stored.get(i), key.get(i))) {
                return false;
            }
        }
        return true;
    }

    private static boolean mapMatches(PqMap stored, PqMap key) {
        if (stored.size() != key.size()) {
            return false;
        }
        List<PqMap.Entry> storedEntries = stored.getEntries();
        List<PqMap.Entry> keyEntries = key.getEntries();
        for (int i = 0; i < storedEntries.size(); i++) {
            PqMap.Entry storedEntry = storedEntries.get(i);
            PqMap.Entry keyEntry = keyEntries.get(i);
            if (!matches(storedEntry.getKey(), keyEntry.getKey())
                    || !matches(storedEntry.getValue(), keyEntry.getValue())) {
                return false;
            }
        }
        return true;
    }

    // ==================== What a key column holds ====================

    /// Whether `s` is well-formed UTF-16, holding no unpaired surrogate, and so has a UTF-8
    /// encoding.
    static boolean wellFormedUtf16(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (Character.isHighSurrogate(c) && i + 1 < s.length() && Character.isLowSurrogate(s.charAt(i + 1))) {
                i++;
            }
            else if (Character.isSurrogate(c)) {
                return false;
            }
        }
        return true;
    }

    /// Whether a `DATE` column's `INT32` holds the epoch day of `date`.
    static boolean int32HoldsDay(LocalDate date) {
        long epochDay = date.toEpochDay();
        return epochDay >= Integer.MIN_VALUE && epochDay <= Integer.MAX_VALUE;
    }

    /// Whether `nanos` is a whole count of `unit`, with no digits below it.
    static boolean wholeUnits(long nanos, LogicalType.TimeUnit unit) {
        return nanos % Flba12Timestamps.nanosPerUnit(unit) == 0;
    }

    /// Whether an `INT64` count of `unit` from the epoch holds the instant `seconds` and `nano`
    /// (`0 <= nano < 10^9`) stand for: a whole count of the unit within the long's range.
    static boolean int64HoldsEpochOffset(long seconds, int nano, LogicalType.TimeUnit unit) {
        if (!wholeUnits(nano, unit)) {
            return false;
        }
        long nanosPerUnit = Flba12Timestamps.nanosPerUnit(unit);
        long perSecond = NANOS_PER_SECOND / nanosPerUnit;
        long minSeconds = Math.floorDiv(Long.MIN_VALUE, perSecond);
        long maxSeconds = Math.floorDiv(Long.MAX_VALUE, perSecond);
        long minNano = Math.floorMod(Long.MIN_VALUE, perSecond) * nanosPerUnit;
        long maxNano = Math.floorMod(Long.MAX_VALUE, perSecond) * nanosPerUnit;
        boolean aboveMin = seconds > minSeconds || (seconds == minSeconds && nano >= minNano);
        boolean belowMax = seconds < maxSeconds || (seconds == maxSeconds && nano <= maxNano);
        return aboveMin && belowMax;
    }

    /// The count of `unit` from the epoch that `seconds` and `nano` stand for, which
    /// [#int64HoldsEpochOffset] has found the long holds. Before the epoch the count is taken from
    /// the next second, so that no step leaves the long's range on the way to a value inside it.
    static long epochOffset(long seconds, int nano, LogicalType.TimeUnit unit) {
        long nanosPerUnit = Flba12Timestamps.nanosPerUnit(unit);
        long perSecond = NANOS_PER_SECOND / nanosPerUnit;
        long units = nano / nanosPerUnit;
        return seconds < 0 && units > 0
                ? (seconds + 1) * perSecond + (units - perSecond)
                : seconds * perSecond + units;
    }

    private static final long NANOS_PER_SECOND = 1_000_000_000L;

    private static IllegalArgumentException wrongForm(String fileName, String mapName, String path,
            String description, Class<?> type, Object key) {
        return new IllegalArgumentException(subject(fileName, mapName, path) + " is " + description
                + ", which a lookup takes as " + type.getSimpleName() + "; it was given a value of type "
                + typeName(key));
    }

    /// The type of `key` as the caller knows it: the public interface of a flyweight, else the
    /// class's simple name.
    private static String typeName(Object key) {
        return switch (key) {
            case PqStruct struct -> "PqStruct";
            case PqList list -> "PqList";
            case PqMap map -> "PqMap";
            case PqFile file -> "PqFile";
            default -> key.getClass().getSimpleName();
        };
    }

    private static String subject(String fileName, String mapName, String path) {
        return ExceptionContext.filePrefix(fileName) + "Key of map '" + mapName + "'"
                + (path.isEmpty() ? "" : " at " + path);
    }

    private static String describe(SchemaNode.PrimitiveNode leaf) {
        return leaf.type() + (leaf.logicalType() == null ? "" : " annotated " + leaf.logicalType());
    }

    private static String join(String path, String name) {
        return path.isEmpty() ? name : path + "." + name;
    }
}
