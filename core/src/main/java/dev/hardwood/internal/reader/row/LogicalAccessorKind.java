/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.Locale;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.SchemaNode;

/// The rejection of an accessor asked for a type its column does not hold, worded alike on every
/// surface.
///
/// Validating ahead of every read would cost every accessor call (`_designs/EXCEPTION_MODEL.md`).
/// An accessor that decodes an annotation (`getTime`, `getTimestamp`, `getLocalTimestamp`,
/// `getDecimal`) casts it, so the failed cast, or the dereference of an annotation the column
/// lacks, is where the mismatch shows: [#restate] turns that failure into the rejection after it
/// has happened. A map value tests the annotation before its decode instead, and a list view once
/// for all its elements; both build their rejection with [#rejection(String, String, TopLevelFieldMap.FieldDesc, SchemaNode, String, Surface)].
///
/// The other `require` checks are for the accessors no cast can catch. A `DATE`, a bare
/// `INT32` and a `TIME(MILLIS)` are one `int[]`; every `FIXED_LEN_BYTE_ARRAY(16)` is one
/// [dev.hardwood.internal.reader.batch.BinaryBatchValues], as is every 12-byte payload including an
/// `INT96`. Each cast on the way to the value succeeds, and the accessor returns a decode of the
/// wrong bytes. `getString` is the widest of them: every column held as bytes decodes to *some*
/// text, so without a check it returns a `DECIMAL`'s or an `INT96`'s stored bytes as characters.
/// `getFloat` reads any byte-array column that is not a `FLOAT` as a `FLOAT16`, two bytes at a
/// time. There is no exception here to improve — only one to raise.
///
/// The rejection is a caller's error, so per `_designs/EXCEPTION_MODEL.md` it carries
/// the file name and nothing else of the read's position, and names the column in the
/// problem.
public final class LogicalAccessorKind {

    /// The accessors a rejection names the fitting one of: the family the rejected call belongs to.
    public enum Surface {
        /// `RowReader` and `PqStruct`: `getInt`, `getDate`, …
        FIELD,
        /// A `PqMap.Entry`'s value: `getIntValue`, `getDateValue`, …
        MAP_VALUE,
        /// A `PqMap.Entry`'s key: `getIntKey`, `getStringKey`, …, `getKey`
        MAP_KEY,
        /// A `PqList`'s views: `ints()`, `dates()`, …
        LIST_VIEW,
        /// `ColumnReader`: `getInts`, `getLongs`, …, `getBinaryValues`
        COLUMN,
        /// `BinaryDictionary`: `getBinary`
        DICTIONARY;

        /// The accessor of this family that reads a group whose `RowReader` accessor is
        /// `fieldAccessor`: `getStructValue` on a map value, `structs()` on a list view.
        String groupAccessor(String fieldAccessor) {
            return switch (this) {
                case MAP_VALUE -> fieldAccessor + "Value";
                case MAP_KEY -> "getKey";
                case LIST_VIEW -> listView(fieldAccessor);
                default -> fieldAccessor;
            };
        }

        /// The accessor of this family that reads a column of `type` annotated `logicalType` as
        /// what it holds.
        String accessor(PhysicalType type, LogicalType logicalType) {
            return switch (this) {
                case FIELD -> fieldAccessor(type, logicalType);
                case MAP_VALUE -> fieldAccessor(type, logicalType) + "Value";
                case MAP_KEY -> keyAccessor(type, logicalType);
                case LIST_VIEW -> listView(fieldAccessor(type, logicalType));
                case COLUMN -> BatchValueForm.isFloat16(logicalType) ? "getFloats" : columnAccessor(type);
                case DICTIONARY -> "getBinary";
            };
        }
    }

    private LogicalAccessorKind() {
    }

    /// The path of `leaf` from the schema root, which a rejection names. Built only once a check
    /// has failed: a check that passes runs on every read.
    static String pathOf(SchemaNode.PrimitiveNode leaf) {
        return leaf.column().fieldPath().toString();
    }

    static void requireDate(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        if (!(leaf.logicalType() instanceof LogicalType.DateType)) {
            throw rejection(fileName, pathOf(leaf), leaf.type(), leaf.logicalType(), "a date", surface);
        }
    }

    static void requireDate(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!(logicalType instanceof LogicalType.DateType)) {
            throw rejection(fileName, column, type, logicalType, "a date", surface);
        }
    }

    static void requireUuid(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        if (!(leaf.logicalType() instanceof LogicalType.UuidType)) {
            throw rejection(fileName, pathOf(leaf), leaf.type(), leaf.logicalType(), "a UUID", surface);
        }
    }

    static void requireUuid(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!(logicalType instanceof LogicalType.UuidType)) {
            throw rejection(fileName, column, type, logicalType, "a UUID", surface);
        }
    }

    static void requireInterval(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        if (!(leaf.logicalType() instanceof LogicalType.IntervalType)) {
            throw rejection(fileName, pathOf(leaf), leaf.type(), leaf.logicalType(), "an interval", surface);
        }
    }

    static void requireInterval(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!(logicalType instanceof LogicalType.IntervalType)) {
            throw rejection(fileName, column, type, logicalType, "an interval", surface);
        }
    }

    static void requireFloat16(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        if (!BatchValueForm.isFloat16(leaf.logicalType())) {
            throw rejection(fileName, pathOf(leaf), leaf.type(), leaf.logicalType(), "a float", surface);
        }
    }

    /// Refuses a column `getFloat` cannot read, once its `FLOAT` fast path has been ruled
    /// out: the one other column it reads is a `FLOAT16`. A column whose annotation its
    /// width cannot carry arrives unannotated, the annotation having been dropped where the
    /// schema was built, so it is refused as what it physically is.
    static void requireFloat16(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!BatchValueForm.isFloat16(logicalType)) {
            throw rejection(fileName, column, type, logicalType, "a float", surface);
        }
    }

    static void requireText(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        if (!TextColumns.holdsText(leaf.type(), leaf.logicalType())) {
            throw notText(fileName, pathOf(leaf), leaf.type(), leaf.logicalType(), surface);
        }
    }

    /// [#requireText(String, String, PhysicalType, LogicalType, Surface)] for `column`, naming it by its
    /// path from the schema root, which is built only once the check has failed.
    public static void requireText(String fileName, ColumnSchema column, Surface surface) {
        if (!TextColumns.holdsText(column.type(), column.logicalType())) {
            throw notText(fileName, column.fieldPath().toString(), column.type(), column.logicalType(), surface);
        }
    }

    /// Refuses a column whose stored bytes are not the UTF-8 encoding of a string.
    ///
    /// [TextColumns] answers for both this and the `String` filter literal, which is what
    /// keeps a value `getString` cannot read out of a column from being one a `String` can
    /// filter it by.
    public static void requireText(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!TextColumns.holdsText(type, logicalType)) {
            throw notText(fileName, column, type, logicalType, surface);
        }
    }

    /// The rejection [#requireText] raises, for a caller that has already established the
    /// column does not hold text: `RowReaderImpl` asks [TextColumns] once per column and
    /// keeps the question off the accessor itself.
    static IllegalArgumentException notText(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        return rejection(fileName, column, type, logicalType, "a string", surface);
    }

    /// The failure of a decode that casts the leaf's annotation to `expected`, restated: see
    /// [#restate(RuntimeException, String, String, PhysicalType, LogicalType, Class, String, Surface)].
    static RuntimeException restate(RuntimeException e, String fileName, SchemaNode.PrimitiveNode leaf,
                                    Class<? extends LogicalType> expected, String wanted, Surface surface) {
        return restate(e, fileName, pathOf(leaf), leaf.type(), leaf.logicalType(), expected, wanted, surface);
    }

    /// The failure of a decode that casts the column's annotation to `expected`, restated as the
    /// rejection of an accessor asked for `wanted` when the column carries no such annotation: the
    /// cast fails on another annotation and the dereference on a missing one. Any other failure,
    /// and any failure on a column that does carry the annotation, is returned unchanged.
    static RuntimeException restate(RuntimeException e, String fileName, String column, PhysicalType type,
                                    LogicalType logicalType, Class<? extends LogicalType> expected,
                                    String wanted, Surface surface) {
        if ((e instanceof ClassCastException || e instanceof NullPointerException)
                && !expected.isInstance(logicalType)) {
            return rejection(fileName, column, type, logicalType, wanted, surface);
        }
        return e;
    }

    /// The rejection of an accessor asked for `wanted` on a leaf that does not hold it.
    static IllegalArgumentException mismatch(String fileName, SchemaNode.PrimitiveNode leaf, String wanted,
                                             Surface surface) {
        return rejection(fileName, pathOf(leaf), leaf.type(), leaf.logicalType(), wanted, surface);
    }

    /// The rejection of an accessor asked for `wanted` on a column that does not hold it.
    public static IllegalArgumentException mismatch(String fileName, String column, PhysicalType type,
                                                    LogicalType logicalType, String wanted, Surface surface) {
        return rejection(fileName, column, type, logicalType, wanted, surface);
    }

    private static IllegalArgumentException rejection(String fileName, String column, PhysicalType type,
                                                      LogicalType logicalType, String wanted, Surface surface) {
        return new IllegalArgumentException(ExceptionContext.filePrefix(fileName)
                + "Column '" + column + "' is " + describe(type, logicalType)
                + ", which cannot be read as " + wanted
                + "; read it with " + surface.accessor(type, logicalType));
    }

    /// The rejection of an accessor of `surface` asked for `wanted` on `subject`, which `desc`
    /// describes, or the leaf `schema` where `desc` is `null` or a [TopLevelFieldMap.FieldDesc.Primitive]:
    /// what it holds, and the accessor of the family that reads it.
    ///
    /// @param subject what the rejected call read, as the message names it: `"Field 'g'"`,
    ///        `"The element of list 'l'"`, `"The value of map 'm'"`
    static IllegalArgumentException rejection(String fileName, String subject, TopLevelFieldMap.FieldDesc desc,
                                              SchemaNode schema, String wanted, Surface surface) {
        String holds;
        String accessor;
        if (desc == null || desc instanceof TopLevelFieldMap.FieldDesc.Primitive) {
            SchemaNode.PrimitiveNode leaf = desc instanceof TopLevelFieldMap.FieldDesc.Primitive primitive
                    ? primitive.schema()
                    : (SchemaNode.PrimitiveNode) schema;
            holds = describe(leaf.type(), leaf.logicalType());
            accessor = surface.accessor(leaf.type(), leaf.logicalType());
        }
        else {
            String kind = switch (desc) {
                case TopLevelFieldMap.FieldDesc.ListOf ignored -> "List";
                case TopLevelFieldMap.FieldDesc.MapOf ignored -> "Map";
                case TopLevelFieldMap.FieldDesc.Variant ignored -> "Variant";
                case TopLevelFieldMap.FieldDesc.Struct struct -> struct.schema().isFile() ? "File" : "Struct";
                default -> throw new IllegalStateException("Unexpected field descriptor " + desc);
            };
            holds = "a " + kind.toLowerCase(Locale.ROOT);
            accessor = surface.groupAccessor("get" + kind);
        }
        return new IllegalArgumentException(ExceptionContext.filePrefix(fileName) + subject + " is " + holds
                + ", which cannot be read as " + wanted + "; read it with " + accessor);
    }

    /// The rejection of a `RowReader` / `PqStruct` accessor asked for `wanted` on the field `desc`
    /// describes: a leaf is named as a column, a group as a field.
    static IllegalArgumentException fieldRejection(String fileName, TopLevelFieldMap.FieldDesc desc, String wanted) {
        String subject = (desc instanceof TopLevelFieldMap.FieldDesc.Primitive ? "Column '" : "Field '")
                + desc.path() + "'";
        return rejection(fileName, subject, desc, null, wanted, Surface.FIELD);
    }

    /// The `RowReader` / `PqStruct` accessor that reads a column of `type` annotated `logicalType`
    /// as what it holds: the one its annotation names, else the one its physical type names.
    static String fieldAccessor(PhysicalType type, LogicalType logicalType) {
        String annotated = logicalType == null ? null : AnnotationKind.of(logicalType).accessor(logicalType);
        if (annotated != null) {
            return annotated;
        }
        return switch (type) {
            case BOOLEAN -> "getBoolean";
            case INT32 -> "getInt";
            case INT64 -> "getLong";
            case INT96 -> "getTimestamp";
            case FLOAT -> "getFloat";
            case DOUBLE -> "getDouble";
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> "getBinary";
        };
    }

    /// The `PqList` view that reads the elements the field accessor `accessor` reads one of:
    /// `getInt` is read through `ints()`, `getBinary` through `binaries()`.
    private static String listView(String accessor) {
        if (accessor.equals("getBinary")) {
            return "binaries()";
        }
        String noun = accessor.substring("get".length());
        return Character.toLowerCase(noun.charAt(0)) + noun.substring(1) + "s()";
    }

    /// What a column of `type` annotated `logicalType` holds, as a rejection names it:
    /// `INT64`, `INT32 annotated DATE`.
    static String describe(PhysicalType type, LogicalType logicalType) {
        return type + (logicalType == null ? "" : " annotated " + logicalType);
    }

    /// The `PqMap.Entry` key accessor that reads a key of `type` annotated `logicalType` as what it
    /// holds: `getStringKey` for a text annotation, `getKey` for any other annotation but an integer
    /// one, which decodes it, else the typed key accessor of its physical type, or `getKey` when there
    /// is none.
    private static String keyAccessor(PhysicalType type, LogicalType logicalType) {
        if (logicalType != null && !(logicalType instanceof LogicalType.IntType)) {
            return TextColumns.isAnnotatedText(type, logicalType) ? "getStringKey" : "getKey";
        }
        return switch (type) {
            case INT32 -> "getIntKey";
            case INT64 -> "getLongKey";
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> "getBinaryKey";
            default -> "getKey";
        };
    }

    /// The `ColumnReader` accessor that reads the values of a column of physical type `type`.
    private static String columnAccessor(PhysicalType type) {
        return switch (type) {
            case BOOLEAN -> "getBooleans";
            case INT32 -> "getInts";
            case INT64 -> "getLongs";
            case FLOAT -> "getFloats";
            case DOUBLE -> "getDoubles";
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> "getBinaryValues";
        };
    }
}
