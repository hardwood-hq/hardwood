/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.SchemaNode;

/// The check `getDate`, `getUuid`, `getInterval`, `getString` and the `FLOAT16` branch of
/// `getFloat` need, and no other accessor does.
///
/// Asking a typed accessor for a type its column does not hold is normally caught by
/// a cast the decode already performs, and #971 is the sweep that gives that failure
/// a message; validating ahead of it would cost every accessor call
/// (`_designs/EXCEPTION_MODEL.md`), so nothing here duplicates it.
///
/// These are the accessors no cast can catch. A `DATE`, a bare `INT32` and a `TIME(MILLIS)` are one
/// `int[]`; every `FIXED_LEN_BYTE_ARRAY(16)` is one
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
        /// A `PqList`'s views: `ints()`, `dates()`, …
        LIST_VIEW,
        /// `ColumnReader`: `getInts`, `getLongs`, …, `getBinaryValues`
        COLUMN,
        /// `BinaryDictionary`: `getBinary`
        DICTIONARY;

        /// The accessor of this family that reads a column of `type` annotated `logicalType` as
        /// what it holds.
        String accessor(PhysicalType type, LogicalType logicalType) {
            return switch (this) {
                case FIELD -> fieldAccessor(type, logicalType);
                case MAP_VALUE -> fieldAccessor(type, logicalType) + "Value";
                case LIST_VIEW -> listView(fieldAccessor(type, logicalType));
                case COLUMN -> columnAccessor(type);
                case DICTIONARY -> "getBinary";
            };
        }
    }

    private LogicalAccessorKind() {
    }

    static void requireDate(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        requireDate(fileName, leaf.name(), leaf.type(), leaf.logicalType(), surface);
    }

    static void requireDate(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!(logicalType instanceof LogicalType.DateType)) {
            throw rejection(fileName, column, type, logicalType, "a date", surface);
        }
    }

    static void requireUuid(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        requireUuid(fileName, leaf.name(), leaf.type(), leaf.logicalType(), surface);
    }

    static void requireUuid(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!(logicalType instanceof LogicalType.UuidType)) {
            throw rejection(fileName, column, type, logicalType, "a UUID", surface);
        }
    }

    static void requireInterval(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        requireInterval(fileName, leaf.name(), leaf.type(), leaf.logicalType(), surface);
    }

    static void requireInterval(
            String fileName, String column, PhysicalType type, LogicalType logicalType, Surface surface) {
        if (!(logicalType instanceof LogicalType.IntervalType)) {
            throw rejection(fileName, column, type, logicalType, "an interval", surface);
        }
    }

    static void requireFloat16(String fileName, SchemaNode.PrimitiveNode leaf, Surface surface) {
        requireFloat16(fileName, leaf.name(), leaf.type(), leaf.logicalType(), surface);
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
        requireText(fileName, leaf.name(), leaf.type(), leaf.logicalType(), surface);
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

    private static IllegalArgumentException rejection(String fileName, String column, PhysicalType type,
                                                      LogicalType logicalType, String wanted, Surface surface) {
        return new IllegalArgumentException(ExceptionContext.filePrefix(fileName)
                + "Column '" + column + "' is " + type
                + (logicalType == null ? "" : " annotated " + logicalType)
                + ", which cannot be read as " + wanted
                + "; read it with " + surface.accessor(type, logicalType));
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
