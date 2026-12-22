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
        return type(node, node.repetitionType());
    }

    /// The Flink type of `node` read with `repetition`: a repeated field outside a `LIST` or
    /// `MAP` group is a list of the field, and a list element or map member that is the
    /// collection's repeated field is read as required.
    private static LogicalType type(SchemaNode node, RepetitionType repetition) {
        if (repetition == RepetitionType.REPEATED) {
            LogicalType element = type(node, RepetitionType.REQUIRED);
            return element == null ? null : new ArrayType(false, element);
        }
        LogicalType type = switch (node) {
            case PrimitiveNode primitive -> primitive(primitive);
            case GroupNode group when group.isList() -> {
                LogicalType element = member(group.getListElement());
                yield element == null ? null : new ArrayType(element);
            }
            case GroupNode group when group.isMap() -> {
                LogicalType key = member(group.getMapKey());
                LogicalType value = member(group.getMapValue());
                yield key == null || value == null ? null : new MapType(key, value);
            }
            case GroupNode group when group.isStruct() -> row(group.children(), true);
            case GroupNode group -> null;
        };
        return type == null ? null : type.copy(repetition == RepetitionType.OPTIONAL);
    }

    private static LogicalType member(SchemaNode member) {
        if (member == null) {
            return null;
        }
        return type(member, member.repetitionType() == RepetitionType.REPEATED ? RepetitionType.REQUIRED : member.repetitionType());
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
        return type == null ? null : type.getLogicalType();
    }
}
