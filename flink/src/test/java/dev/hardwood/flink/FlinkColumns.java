/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.metadata.LogicalType.DateType;
import dev.hardwood.metadata.LogicalType.DecimalType;
import dev.hardwood.metadata.LogicalType.EnumType;
import dev.hardwood.metadata.LogicalType.IntType;
import dev.hardwood.metadata.LogicalType.JsonType;
import dev.hardwood.metadata.LogicalType.StringType;
import dev.hardwood.metadata.LogicalType.TimeType;
import dev.hardwood.metadata.LogicalType.TimestampType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.schema.SchemaNode.GroupNode;
import dev.hardwood.schema.SchemaNode.PrimitiveNode;

/// Derives a Flink row type from a Parquet schema: one field per top-level field of a type both
/// `parquet` and `hardwood-parquet` read. Fields of other types, and repeated names, are left out.
final class FlinkColumns {

    private FlinkColumns() {
    }

    static RowType of(FileSchema schema) {
        return row(schema.getRootNode().children(), false);
    }

    private static RowType row(List<SchemaNode> children, boolean strict) {
        List<RowType.RowField> fields = new ArrayList<>();
        Set<String> names = new HashSet<>();
        for (SchemaNode child : children) {
            LogicalType type = type(child);
            if (type == null || !names.add(child.name())) {
                if (strict) {
                    return null;
                }
                continue;
            }
            fields.add(new RowType.RowField(child.name(), type));
        }
        return fields.isEmpty() ? null : new RowType(fields);
    }

    private static LogicalType type(SchemaNode node) {
        if (node.repetitionType() == RepetitionType.REPEATED) {
            return null;
        }
        boolean nullable = node.repetitionType() == RepetitionType.OPTIONAL;
        LogicalType type = switch (node) {
            case PrimitiveNode primitive -> primitive(primitive);
            case GroupNode group when group.isList() -> group.getListElement() instanceof PrimitiveNode element
                    && primitive(element) != null ? new ArrayType(primitive(element)) : null;
            case GroupNode group when group.isMap() -> map(group);
            case GroupNode group when group.isStruct() -> row(group.children(), true);
            case GroupNode group -> null;
        };
        return type == null ? null : type.copy(nullable);
    }

    private static LogicalType map(GroupNode map) {
        if (!(map.getMapKey() instanceof PrimitiveNode key) || !(map.getMapValue() instanceof PrimitiveNode value)) {
            return null;
        }
        LogicalType keyType = primitive(key);
        LogicalType valueType = primitive(value);
        return keyType == null || valueType == null ? null : new MapType(keyType, valueType);
    }

    private static LogicalType primitive(PrimitiveNode node) {
        DataType type = switch (node.logicalType()) {
            case DecimalType d -> d.precision() <= 38 ? DataTypes.DECIMAL(d.precision(), d.scale()) : null;
            case null -> switch (node.type()) {
                case BOOLEAN -> DataTypes.BOOLEAN();
                case INT32 -> DataTypes.INT();
                case INT64 -> DataTypes.BIGINT();
                case INT96 -> DataTypes.TIMESTAMP(9);
                case FLOAT -> DataTypes.FLOAT();
                case DOUBLE -> DataTypes.DOUBLE();
                case BYTE_ARRAY -> DataTypes.BYTES();
                case FIXED_LEN_BYTE_ARRAY -> DataTypes.BINARY(node.typeLength());
            };
            case StringType s -> DataTypes.STRING();
            case EnumType e -> DataTypes.STRING();
            case JsonType j -> DataTypes.STRING();
            case IntType i when i.isSigned() -> switch (i.bitWidth()) {
                case 8 -> DataTypes.TINYINT();
                case 16 -> DataTypes.SMALLINT();
                case 32 -> DataTypes.INT();
                default -> DataTypes.BIGINT();
            };
            case DateType d -> DataTypes.DATE();
            case TimeType t -> DataTypes.TIME(3);
            case TimestampType t -> {
                int precision = switch (t.unit()) {
                    case MILLIS -> 3;
                    case MICROS -> 6;
                    case NANOS -> 9;
                };
                yield t.isAdjustedToUTC() ? DataTypes.TIMESTAMP_LTZ(precision) : DataTypes.TIMESTAMP(precision);
            }
            default -> null;
        };
        return type == null ? null : type.getLogicalType().copy(node.repetitionType() != RepetitionType.REQUIRED);
    }
}
