/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.ColumnSchema;

/// The decode a leaf's value takes to the object a generic accessor hands back: the decode of the
/// typed accessor its annotation chooses, or none.
///
/// A reader classifies each column once, through [#of(PhysicalType, LogicalType)], and decodes
/// every value of it by its kind through [LeafDecoder#decode]; no code that runs per value
/// dispatches on the annotation. The classification is the one switch over the annotation on the generic
/// route, exhaustive over the sealed [LogicalType] hierarchy, so an annotation added later states
/// here how a generic accessor reads it.
///
/// Orthogonal to [dev.hardwood.internal.reader.batch.BatchValueForm], which tells how a column's
/// decoded values are held in a batch.
enum LeafKind {

    /// A `BYTE_ARRAY` annotated `STRING`, `ENUM` or `JSON`: served from the per-chunk interned
    /// `String` cache rather than decoded per value.
    ///
    /// `ENUM` carries a UTF-8 payload that the Parquet specification tells readers without a native
    /// enum type to interpret as a string, so it decodes exactly like `STRING`.
    STRING,

    /// An `INT96` carrying no annotation, which readers conventionally treat as a UTC timestamp.
    INT96_TIMESTAMP,

    /// A leaf whose stored value is the value to hand back: one carrying no annotation, an `INT`
    /// whose stored type holds every value of it, and a `BSON`, `GEOMETRY` or `GEOGRAPHY` payload,
    /// which no decoder reads.
    RAW,

    /// A `DATE`, read as `getDate` reads it.
    DATE,

    /// A `TIME`, read as `getTime` reads it.
    TIME,

    /// A UTC-adjusted `TIMESTAMP`, read as `getTimestamp` reads it.
    INSTANT,

    /// A local `TIMESTAMP`, read as `getLocalTimestamp` reads it.
    LOCAL_TIMESTAMP,

    /// A `DECIMAL`, read as `getDecimal` reads it.
    DECIMAL,

    /// A `UUID`, read as `getUuid` reads it.
    UUID,

    /// An `INTERVAL`, read as `getInterval` reads it.
    INTERVAL,

    /// A `FLOAT16`, read as `getFloat` reads it.
    FLOAT16,

    /// An `INT(8)` or `INT(16)` over an `INT32`: checked to lie inside its bit width and, where
    /// signed, narrowed to a `Byte` or `Short`.
    NARROW_INT,

    /// An `UNKNOWN` leaf, whose values are all null: a value of it is a fault of the file.
    UNKNOWN,

    /// Not a leaf at all: a struct, list or map, whose value the flyweights build themselves.
    /// Named rather than left as a `null` so a caller switching on the kind stays exhaustive.
    GROUP;

    /// The kind of every value of `column`.
    static LeafKind of(ColumnSchema column) {
        return of(column.type(), column.logicalType());
    }

    /// The kind of a leaf of this physical type and annotation.
    ///
    /// `FileSchema` has dropped every annotation its physical type cannot carry, so an annotation
    /// it would have dropped fails here rather than at a value.
    ///
    /// @throws IllegalStateException if `logicalType` cannot annotate a leaf of `type`
    static LeafKind of(PhysicalType type, LogicalType logicalType) {
        if (logicalType == null) {
            return type == PhysicalType.INT96 ? INT96_TIMESTAMP : RAW;
        }
        return switch (logicalType) {
            case LogicalType.StringType t -> text(type, logicalType);
            case LogicalType.EnumType t -> text(type, logicalType);
            case LogicalType.JsonType t -> text(type, logicalType);
            case LogicalType.DateType t -> DATE;
            case LogicalType.TimeType t -> TIME;
            case LogicalType.TimestampType tt -> tt.isAdjustedToUTC() ? INSTANT : LOCAL_TIMESTAMP;
            case LogicalType.DecimalType t -> DECIMAL;
            case LogicalType.UuidType t -> UUID;
            case LogicalType.IntervalType t -> INTERVAL;
            case LogicalType.Float16Type t -> FLOAT16;
            case LogicalType.IntType it -> type == PhysicalType.INT32 && it.bitWidth() < Integer.SIZE
                    ? NARROW_INT
                    : RAW;
            case LogicalType.NullType t -> UNKNOWN;
            case LogicalType.BsonType t -> RAW;
            case LogicalType.GeometryType t -> RAW;
            case LogicalType.GeographyType t -> RAW;
            case LogicalType.ListType t -> throw notOnALeaf(type, logicalType);
            case LogicalType.MapType t -> throw notOnALeaf(type, logicalType);
            case LogicalType.VariantType t -> throw notOnALeaf(type, logicalType);
            case LogicalType.FileType t -> throw notOnALeaf(type, logicalType);
            case LogicalType.FiniteVectorType t -> throw notOnALeaf(type, logicalType);
        };
    }

    /// A text annotation, which only a `BYTE_ARRAY` carries.
    private static LeafKind text(PhysicalType type, LogicalType logicalType) {
        if (!TextColumns.isAnnotatedText(type, logicalType)) {
            throw notOnALeaf(type, logicalType);
        }
        return STRING;
    }

    private static IllegalStateException notOnALeaf(PhysicalType type, LogicalType logicalType) {
        return new IllegalStateException(AnnotationKind.of(logicalType) + " annotation on a " + type
                + " leaf reached value decoding");
    }
}
