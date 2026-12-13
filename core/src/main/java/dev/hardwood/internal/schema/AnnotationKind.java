/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import dev.hardwood.internal.conversion.FixedWidths;
import dev.hardwood.metadata.ConvertedType;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;

/// The facts parquet-format states about each annotation, one constant per member of
/// [LogicalType]: its `LogicalType` union field, whether it annotates a group, whether its bytes
/// are text, the order its values sort in, the physical types and widths it is defined over, the
/// `FIXED_LEN_BYTE_ARRAY` width a column declared without one takes, the legacy `converted_type` a writer writes beside it, the literal a filter predicate takes on
/// its column, and the accessor that reads its column's values.
///
/// Each fact is a constructor argument, so a member added to [LogicalType] states all of them in
/// its constant, and [#of] is the one switch that maps a member to its constant. The facts that
/// depend on an annotation's parameters (a `TIME`'s unit, an `INT`'s width and sign, a
/// `TIMESTAMP`'s UTC flag, a `DECIMAL`'s digits) are functions of the record.
///
/// [AnnotationPairings] answers the questions that combine these facts with a column's physical
/// type, width or legacy converted type, and its pairing rules cite the specification: `LogicalTypes.md` and `parquet.thrift` at
/// parquet-format `bf099392`.
public enum AnnotationKind {

    STRING(1, Target.PRIMITIVE, Content.TEXT, ByteColumnOrder.BYTES),

    MAP(2, Target.GROUP, Content.OTHER, ByteColumnOrder.NONE),

    LIST(3, Target.GROUP, Content.OTHER, ByteColumnOrder.NONE),

    ENUM(4, Target.PRIMITIVE, Content.TEXT, ByteColumnOrder.BYTES),

    /// "DECIMAL - signed comparison of the represented value", its bytes big-endian.
    DECIMAL(5, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.SIGNED_BIG_ENDIAN),

    DATE(6, Target.PRIMITIVE, Content.OTHER, null),

    TIME(7, Target.PRIMITIVE, Content.OTHER, null),

    /// "signed two's-complement comparison of the represented value", which over a
    /// `FIXED_LEN_BYTE_ARRAY(12)` is a little-endian count.
    TIMESTAMP(8, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.SIGNED_LITTLE_ENDIAN),

    /// parquet.thrift reserves union field 9 for `INTERVAL` without ever defining the member
    /// struct, so the annotation is written as the legacy `converted_type` alone, and field 9 reads
    /// as an unrecognized member. The format defines no order over its values and states that no
    /// `min` / `max` should be written for it.
    INTERVAL(AnnotationKind.NO_UNION_FIELD, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.NONE),

    INT(10, Target.PRIMITIVE, Content.OTHER, null),

    /// The format's `UNKNOWN`, which names no order over a column holding only nulls.
    NULL(11, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.NONE),

    JSON(12, Target.PRIMITIVE, Content.TEXT, ByteColumnOrder.BYTES),

    BSON(13, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.BYTES),

    /// Not in `ColumnOrder`'s list, so the `FIXED_LEN_BYTE_ARRAY`'s own unsigned byte order.
    UUID(14, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.BYTES),

    /// "FLOAT16 - signed comparison of the represented value", compared as the half float.
    FLOAT16(15, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.HALF_FLOAT),

    /// "must annotate a group".
    VARIANT(16, Target.GROUP, Content.OTHER, ByteColumnOrder.NONE),

    GEOMETRY(17, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.NONE),

    GEOGRAPHY(18, Target.PRIMITIVE, Content.OTHER, ByteColumnOrder.NONE),

    /// "`FILE` annotates a group"; its children carry the statistics their own types define.
    FILE(19, Target.GROUP, Content.OTHER, ByteColumnOrder.NONE),

    /// Annotates the outer group of a `LIST` structure, beside the legacy `LIST`; the format
    /// defines no order over its values.
    FINITE_VECTOR(20, Target.GROUP, Content.OTHER, ByteColumnOrder.NONE);

    /// The [#unionField] of an annotation the `LogicalType` union has no member for.
    public static final int NO_UNION_FIELD = 0;

    /// The width an annotation that implies none answers for, as [#impliedFixedWidth] returns it.
    private static final int NO_IMPLIED_WIDTH = 0;

    private static final AnnotationKind[] BY_UNION_FIELD = byUnionField();

    /// What an annotation is defined over: a primitive column, or the group of a structure.
    private enum Target {
        PRIMITIVE,
        GROUP
    }

    /// Whether an annotation says its stored bytes are the UTF-8 encoding of a string.
    private enum Content {
        TEXT,
        OTHER
    }

    private final int unionField;
    private final Target target;
    private final Content content;
    private final ByteColumnOrder byteOrder;

    /// @param unionField the `LogicalType` union field id, [#NO_UNION_FIELD] where it has none
    /// @param target what the annotation is defined over
    /// @param content whether its bytes are text
    /// @param byteOrder the order its values sort in when stored as bytes: [ByteColumnOrder#NONE]
    ///        where the format names no order over them, `null` where the annotation is defined
    ///        over no byte-stored type and its values order as the integers that store them
    AnnotationKind(int unionField, Target target, Content content, ByteColumnOrder byteOrder) {
        this.unionField = unionField;
        this.target = target;
        this.content = content;
        this.byteOrder = byteOrder;
    }

    /// The constant of `annotation`'s member.
    ///
    /// @param annotation a non-null annotation
    public static AnnotationKind of(LogicalType annotation) {
        return switch (annotation) {
            case LogicalType.StringType ignored -> STRING;
            case LogicalType.MapType ignored -> MAP;
            case LogicalType.ListType ignored -> LIST;
            case LogicalType.EnumType ignored -> ENUM;
            case LogicalType.DecimalType ignored -> DECIMAL;
            case LogicalType.DateType ignored -> DATE;
            case LogicalType.TimeType ignored -> TIME;
            case LogicalType.TimestampType ignored -> TIMESTAMP;
            case LogicalType.IntervalType ignored -> INTERVAL;
            case LogicalType.IntType ignored -> INT;
            case LogicalType.NullType ignored -> NULL;
            case LogicalType.JsonType ignored -> JSON;
            case LogicalType.BsonType ignored -> BSON;
            case LogicalType.UuidType ignored -> UUID;
            case LogicalType.Float16Type ignored -> FLOAT16;
            case LogicalType.VariantType ignored -> VARIANT;
            case LogicalType.GeometryType ignored -> GEOMETRY;
            case LogicalType.GeographyType ignored -> GEOGRAPHY;
            case LogicalType.FileType ignored -> FILE;
            case LogicalType.FiniteVectorType ignored -> FINITE_VECTOR;
        };
    }

    /// The constant whose `LogicalType` union member is field `fieldId`, `null` for a field this
    /// release does not recognize, which includes the reserved field 9 of `INTERVAL`.
    public static AnnotationKind ofUnionField(int fieldId) {
        return fieldId > NO_UNION_FIELD && fieldId < BY_UNION_FIELD.length ? BY_UNION_FIELD[fieldId] : null;
    }

    /// Whether the `LogicalType` union has a member for this annotation.
    public boolean hasUnionMember() {
        return unionField != NO_UNION_FIELD;
    }

    /// The field id of this annotation's `LogicalType` union member.
    ///
    /// @throws IllegalStateException if the union has none, which [#hasUnionMember] answers
    public int unionField() {
        if (!hasUnionMember()) {
            throw new IllegalStateException(this + " has no LogicalType union member");
        }
        return unionField;
    }

    /// Whether the format defines this annotation over a group: `LIST`, `MAP` and `FINITE_VECTOR`
    /// annotate the outer group of their structure, `VARIANT` "must annotate a group" and `FILE`
    /// "annotates a group"; every other annotation is defined over a primitive alone.
    public boolean annotatesGroup() {
        return target == Target.GROUP;
    }

    /// Whether this annotation says the stored bytes are the UTF-8 encoding of a string.
    public boolean holdsText() {
        return content == Content.TEXT;
    }

    /// Whether parquet-format defines an order over the values of a column carrying this
    /// annotation. It defines none for `INTERVAL`, `UNKNOWN`, `VARIANT`, `GEOMETRY`, `GEOGRAPHY`,
    /// `FILE`, `FINITE_VECTOR`, `LIST` and `MAP`.
    public boolean namesAnOrder() {
        return byteOrder != ByteColumnOrder.NONE;
    }

    /// Whether parquet-format defines an order over the values of a column annotated
    /// `annotation`, as [#namesAnOrder()] states it per annotation.
    ///
    /// The writer records no bounds for a column without one and the reader reads none from one,
    /// since a bound in an order a reader cannot know would prune away live rows, and the ordered
    /// operators are refused on it. One answer serves all three, the format stating one rule.
    ///
    /// @param annotation the column's annotation, `null` for an unannotated column, whose physical
    ///        type names its order
    public static boolean namesAnOrder(LogicalType annotation) {
        return annotation == null || of(annotation).namesAnOrder();
    }

    /// Whether an integer column's values compare unsigned: only the unsigned `INT` annotations
    /// do. The narrower ones never diverge from the signed order over the values they hold, but
    /// take the unsigned form too, so the annotation alone decides.
    ///
    /// @param annotation the column's annotation, `null` for an unannotated column, which
    ///        compares signed
    public static boolean ordersUnsigned(LogicalType annotation) {
        return annotation instanceof LogicalType.IntType integer && !integer.isSigned();
    }

    /// The order this annotation's values sort in over a byte-stored column, as `parquet.thrift`'s
    /// `ColumnOrder` gives it; [ByteColumnOrder#NONE] where it names none, and `null` where the
    /// annotation is defined over no byte-stored type.
    ByteColumnOrder byteOrder() {
        return byteOrder;
    }

    /// The width a `FIXED_LEN_BYTE_ARRAY` column annotated `annotation` takes when its declaration
    /// gives none: the one width the format defines a `UUID`, `INTERVAL`, `FLOAT16` or `TIMESTAMP`
    /// over, and the narrowest that holds a `DECIMAL`'s precision
    /// ([AnnotationPairings#minDecimalWidth]). Any other annotation implies none.
    ///
    /// @param annotation the column's annotation, `null` for an unannotated column
    /// @return the width, `null` where the annotation implies none
    public static Integer impliedFixedWidth(LogicalType annotation) {
        if (annotation == null) {
            return null;
        }
        int width = switch (of(annotation)) {
            case DECIMAL -> AnnotationPairings.minDecimalWidth(((LogicalType.DecimalType) annotation).precision());
            case TIMESTAMP -> FixedWidths.FLBA12_TIMESTAMP;
            case INTERVAL -> FixedWidths.INTERVAL;
            case UUID -> FixedWidths.UUID;
            case FLOAT16 -> FixedWidths.FLOAT16;
            case STRING, MAP, LIST, ENUM, DATE, TIME, INT, NULL, JSON, BSON, VARIANT, GEOMETRY, GEOGRAPHY,
                    FILE, FINITE_VECTOR -> NO_IMPLIED_WIDTH;
        };
        return width == NO_IMPLIED_WIDTH ? null : width;
    }

    /// The physical type a primitive column annotated `annotation` takes when its declaration
    /// names none: the one type the format defines the annotation over; for `DECIMAL` the
    /// narrowest that holds its precision; for `TIMESTAMP` `INT64`, its usual carrier, a
    /// `FIXED_LEN_BYTE_ARRAY(12)` being declared explicitly.
    ///
    /// @param annotation a non-null annotation
    /// @return the type, `null` for `UNKNOWN`, which the format defines over every type, and for
    ///         an annotation of a group
    public static PhysicalType defaultPhysicalType(LogicalType annotation) {
        return switch (of(annotation)) {
            case STRING, ENUM, JSON, BSON, GEOMETRY, GEOGRAPHY -> PhysicalType.BYTE_ARRAY;
            case DATE -> PhysicalType.INT32;
            case TIME -> ((LogicalType.TimeType) annotation).unit() == LogicalType.TimeUnit.MILLIS
                    ? PhysicalType.INT32
                    : PhysicalType.INT64;
            case INT -> ((LogicalType.IntType) annotation).bitWidth() == Long.SIZE
                    ? PhysicalType.INT64
                    : PhysicalType.INT32;
            case DECIMAL -> decimalPhysicalType((LogicalType.DecimalType) annotation);
            case TIMESTAMP -> PhysicalType.INT64;
            case UUID, FLOAT16, INTERVAL -> PhysicalType.FIXED_LEN_BYTE_ARRAY;
            case NULL, LIST, MAP, FINITE_VECTOR, VARIANT, FILE -> null;
        };
    }

    /// Whether the format defines `annotation`, of this kind, over a column of this physical type
    /// and width, as [AnnotationPairings#check] answers it.
    ///
    /// @throws IllegalArgumentException if `annotation` is not of this kind
    Pairing pairing(PhysicalType type, Integer typeLength, LogicalType annotation) {
        LogicalType own = requireOwn(annotation);
        return switch (this) {
            case STRING, ENUM, JSON, BSON, GEOMETRY, GEOGRAPHY -> AnnotationPairings.byteArray(type);
            case MAP, LIST, VARIANT, FILE, FINITE_VECTOR -> AnnotationPairings.groupAnnotation();
            case DECIMAL -> AnnotationPairings.decimalPairing(type, typeLength, (LogicalType.DecimalType) own);
            case DATE -> AnnotationPairings.only(type, PhysicalType.INT32);
            case TIME -> ((LogicalType.TimeType) own).unit() == LogicalType.TimeUnit.MILLIS
                    ? AnnotationPairings.only(type, PhysicalType.INT32)
                    : AnnotationPairings.only(type, PhysicalType.INT64);
            case TIMESTAMP -> AnnotationPairings.timestampPairing(type, typeLength);
            case INTERVAL -> AnnotationPairings.fixedWidth(type, typeLength, FixedWidths.INTERVAL);
            case INT -> AnnotationPairings.integerPairing(type, (LogicalType.IntType) own);
            case NULL -> AnnotationPairings.LEGAL;
            case UUID -> AnnotationPairings.fixedWidth(type, typeLength, FixedWidths.UUID);
            case FLOAT16 -> AnnotationPairings.fixedWidth(type, typeLength, FixedWidths.FLOAT16);
        };
    }

    /// The legacy `converted_type` a writer writes beside `annotation`, of this kind, so that a
    /// reader predating the union still sees it; `null` where the annotation has none.
    ///
    /// `TIME` and `TIMESTAMP` derive it from the unit alone, ignoring `isAdjustedToUTC`: the
    /// legacy annotations denoted UTC-normalized values, but parquet-format requires writers to
    /// annotate local times with them too, for forward compatibility with the libraries that did
    /// so before the union existed. Nanosecond units have no legacy counterpart.
    ///
    /// @throws IllegalArgumentException if `annotation` is not of this kind
    public ConvertedType convertedType(LogicalType annotation) {
        LogicalType own = requireOwn(annotation);
        return switch (this) {
            case STRING -> ConvertedType.UTF8;
            case MAP -> ConvertedType.MAP;
            case LIST, FINITE_VECTOR -> ConvertedType.LIST;
            case ENUM -> ConvertedType.ENUM;
            case DECIMAL -> ConvertedType.DECIMAL;
            case DATE -> ConvertedType.DATE;
            case TIME -> switch (((LogicalType.TimeType) own).unit()) {
                case MILLIS -> ConvertedType.TIME_MILLIS;
                case MICROS -> ConvertedType.TIME_MICROS;
                case NANOS -> null;
            };
            case TIMESTAMP -> switch (((LogicalType.TimestampType) own).unit()) {
                case MILLIS -> ConvertedType.TIMESTAMP_MILLIS;
                case MICROS -> ConvertedType.TIMESTAMP_MICROS;
                case NANOS -> null;
            };
            case INTERVAL -> ConvertedType.INTERVAL;
            case INT -> intConvertedType((LogicalType.IntType) own);
            case JSON -> ConvertedType.JSON;
            case BSON -> ConvertedType.BSON;
            case NULL, UUID, FLOAT16, VARIANT, GEOMETRY, GEOGRAPHY, FILE -> null;
        };
    }

    /// The Java type of the value the logical accessor of a column carrying `annotation`, of this
    /// kind, returns, as a refusal names it; `null` where only the physical accessor reads the
    /// column.
    ///
    /// @throws IllegalArgumentException if `annotation` is not of this kind
    public String literal(LogicalType annotation) {
        LogicalType own = requireOwn(annotation);
        return switch (this) {
            case STRING, ENUM, JSON -> "String";
            case DECIMAL -> "BigDecimal";
            case DATE -> "LocalDate";
            case TIME -> "LocalTime";
            case TIMESTAMP -> ((LogicalType.TimestampType) own).isAdjustedToUTC() ? "Instant" : "LocalDateTime";
            case INTERVAL -> "PqInterval";
            case UUID -> "UUID";
            case FLOAT16 -> "float";
            case MAP, LIST, INT, NULL, BSON, VARIANT, GEOMETRY, GEOGRAPHY, FILE, FINITE_VECTOR -> null;
        };
    }

    /// The name of the accessor that reads the values of a column carrying `annotation`, of this
    /// kind, as the Java type [#literal] names; `null` where only the physical accessor reads the
    /// column.
    ///
    /// @throws IllegalArgumentException if `annotation` is not of this kind
    public String accessor(LogicalType annotation) {
        LogicalType own = requireOwn(annotation);
        return switch (this) {
            case STRING, ENUM, JSON -> "getString";
            case DECIMAL -> "getDecimal";
            case DATE -> "getDate";
            case TIME -> "getTime";
            case TIMESTAMP -> ((LogicalType.TimestampType) own).isAdjustedToUTC()
                    ? "getTimestamp" : "getLocalTimestamp";
            case INTERVAL -> "getInterval";
            case UUID -> "getUuid";
            case FLOAT16 -> "getFloat";
            case MAP, LIST, INT, NULL, BSON, VARIANT, GEOMETRY, GEOGRAPHY, FILE, FINITE_VECTOR -> null;
        };
    }

    /// `annotation`, checked to be of this kind, so that a fact of one kind is never read off
    /// the record of another.
    private LogicalType requireOwn(LogicalType annotation) {
        AnnotationKind kind = of(annotation);
        if (kind != this) {
            throw new IllegalArgumentException(annotation + " is of kind " + kind + ", not " + this);
        }
        return annotation;
    }

    /// `INT32` for a precision of up to 9 digits, `INT64` for up to 18, a `FIXED_LEN_BYTE_ARRAY`
    /// beyond.
    private static PhysicalType decimalPhysicalType(LogicalType.DecimalType decimal) {
        if (decimal.precision() <= AnnotationPairings.maxDecimalPrecision(PhysicalType.INT32)) {
            return PhysicalType.INT32;
        }
        if (decimal.precision() <= AnnotationPairings.maxDecimalPrecision(PhysicalType.INT64)) {
            return PhysicalType.INT64;
        }
        return PhysicalType.FIXED_LEN_BYTE_ARRAY;
    }

    private static ConvertedType intConvertedType(LogicalType.IntType integer) {
        boolean signed = integer.isSigned();
        return switch (integer.bitWidth()) {
            case 8 -> signed ? ConvertedType.INT_8 : ConvertedType.UINT_8;
            case 16 -> signed ? ConvertedType.INT_16 : ConvertedType.UINT_16;
            case 32 -> signed ? ConvertedType.INT_32 : ConvertedType.UINT_32;
            case 64 -> signed ? ConvertedType.INT_64 : ConvertedType.UINT_64;
            default -> throw new IllegalArgumentException("Invalid integer bit width: " + integer.bitWidth());
        };
    }

    private static AnnotationKind[] byUnionField() {
        int max = 0;
        for (AnnotationKind kind : values()) {
            max = Math.max(max, kind.unionField);
        }
        AnnotationKind[] byField = new AnnotationKind[max + 1];
        for (AnnotationKind kind : values()) {
            if (kind.hasUnionMember()) {
                if (byField[kind.unionField] != null) {
                    throw new IllegalStateException(byField[kind.unionField] + " and " + kind
                            + " both claim union field " + kind.unionField);
                }
                byField[kind.unionField] = kind;
            }
        }
        return byField;
    }
}
