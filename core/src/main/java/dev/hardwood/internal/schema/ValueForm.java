/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.row.PqInterval;

/// The Java type the reader's `getValue` returns for a leaf column, which is the type the
/// writer's `setValue` and `MapBuilder.addKey` take for it and the type a `PqMap` lookup
/// by `Object` takes for a key of it.
public enum ValueForm {
    BOOLEAN(Boolean.class), BYTE(Byte.class), SHORT(Short.class), INT(Integer.class), LONG(Long.class),
    FLOAT(Float.class), DOUBLE(Double.class), FLOAT16(Float.class), STRING(String.class), BINARY(byte[].class),
    DATE(LocalDate.class), TIME(LocalTime.class), TIMESTAMP(Instant.class),
    LOCAL_TIMESTAMP(LocalDateTime.class), DECIMAL(BigDecimal.class), UUID_VALUE(UUID.class),
    INTERVAL(PqInterval.class), NONE(Void.class);

    private final Class<?> type;

    ValueForm(Class<?> type) {
        this.type = type;
    }

    /// The class every value of this form is an instance of.
    public Class<?> type() {
        return type;
    }

    /// The form of a leaf of `physicalType` annotated `logicalType`, which may be `null`.
    ///
    /// @throws IllegalStateException if `logicalType` annotates a group
    public static ValueForm of(PhysicalType physicalType, LogicalType logicalType) {
        if (logicalType == null) {
            return switch (physicalType) {
                case BOOLEAN -> BOOLEAN;
                case INT32 -> INT;
                case INT64 -> LONG;
                case FLOAT -> FLOAT;
                case DOUBLE -> DOUBLE;
                default -> BINARY;
            };
        }
        return switch (logicalType) {
            case LogicalType.StringType t -> STRING;
            case LogicalType.EnumType t -> STRING;
            case LogicalType.JsonType t -> STRING;
            case LogicalType.DateType t -> DATE;
            case LogicalType.TimeType t -> TIME;
            case LogicalType.TimestampType t -> t.isAdjustedToUTC() ? TIMESTAMP : LOCAL_TIMESTAMP;
            case LogicalType.DecimalType t -> DECIMAL;
            case LogicalType.IntType t -> intForm(physicalType, t);
            case LogicalType.UuidType t -> UUID_VALUE;
            case LogicalType.IntervalType t -> INTERVAL;
            case LogicalType.Float16Type t -> FLOAT16;
            case LogicalType.NullType t -> NONE;
            case LogicalType.BsonType t -> BINARY;
            case LogicalType.GeometryType t -> BINARY;
            case LogicalType.GeographyType t -> BINARY;
            case LogicalType.ListType t -> throw notALeafAnnotation(logicalType);
            case LogicalType.MapType t -> throw notALeafAnnotation(logicalType);
            case LogicalType.VariantType t -> throw notALeafAnnotation(logicalType);
            case LogicalType.FileType t -> throw notALeafAnnotation(logicalType);
            case LogicalType.FiniteVectorType t -> throw notALeafAnnotation(logicalType);
        };
    }

    /// The reader narrows a signed `INT(8)` or `INT(16)` to `Byte` or `Short`; every other
    /// `INT` annotation keeps the physical type's box.
    private static ValueForm intForm(PhysicalType physicalType, LogicalType.IntType type) {
        if (physicalType == PhysicalType.INT64) {
            return LONG;
        }
        boolean signed = !AnnotationKind.ordersUnsigned(type);
        if (signed && type.bitWidth() == 8) {
            return BYTE;
        }
        if (signed && type.bitWidth() == 16) {
            return SHORT;
        }
        return INT;
    }

    private static IllegalStateException notALeafAnnotation(LogicalType logicalType) {
        return new IllegalStateException(logicalType + " annotates a group, not a leaf");
    }
}
