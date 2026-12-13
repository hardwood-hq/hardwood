/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package org.apache.parquet.example.data.simple;

import java.nio.charset.StandardCharsets;

import org.apache.parquet.example.data.Group;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.OriginalType;
import org.apache.parquet.schema.Type;

import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.StructAccessor;

/// SimpleGroup implementation that wraps Hardwood's RowReader.
///
/// This class provides parquet-java compatible Group access by capturing
/// a snapshot of the row data from Hardwood's RowReader API.
public class SimpleGroup extends Group {

    private static final Object INT32_TAG = new Object();
    private static final Object INT64_TAG = new Object();
    private static final Object FLOAT_TAG = new Object();
    private static final Object DOUBLE_TAG = new Object();

    private final GroupType schema;
    private final Object[] values;
    private final long[] primitives;

    /// Create a SimpleGroup by capturing data from a RowReader at its current position.
    ///
    /// @param rowReader the Hardwood RowReader positioned at the row to capture
    /// @param schema the GroupType schema
    public SimpleGroup(RowReader rowReader, GroupType schema) {
        this((StructAccessor) rowReader, schema);
    }

    /// Create a SimpleGroup wrapping a nested PqStruct.
    ///
    /// @param struct the Hardwood PqStruct
    /// @param schema the GroupType schema
    public SimpleGroup(PqStruct struct, GroupType schema) {
        this((StructAccessor) struct, schema);
    }

    private SimpleGroup(StructAccessor accessor, GroupType schema) {
        this.schema = schema;
        int fieldCount = schema.getFieldCount();
        this.values = new Object[fieldCount];
        this.primitives = captureData(accessor, fieldCount);
    }

    private long[] captureData(StructAccessor accessor, int fieldCount) {
        boolean aligned = accessor.getFieldCount() == fieldCount;
        long[] prims = null;
        for (int i = 0; i < fieldCount; i++) {
            Type fieldType = schema.getType(i);
            String fieldName = fieldType.getName();
            boolean useIndex = aligned && fieldName.equals(accessor.getFieldName(i));
            boolean isNull = useIndex ? accessor.isNull(i) : accessor.isNull(fieldName);
            if (isNull) {
                continue;
            }
            if (fieldType.getRepetition() == Type.Repetition.REPEATED) {
                values[i] = useIndex ? accessor.getList(i) : accessor.getList(fieldName);
            }
            else if (fieldType.isPrimitive()) {
                switch (fieldType.asPrimitiveType().getPrimitiveTypeName()) {
                    case INT32 -> {
                        if (prims == null) {
                            prims = new long[fieldCount];
                        }
                        prims[i] = useIndex ? accessor.getInt(i) : accessor.getInt(fieldName);
                        values[i] = INT32_TAG;
                    }
                    case INT64 -> {
                        if (prims == null) {
                            prims = new long[fieldCount];
                        }
                        prims[i] = useIndex ? accessor.getLong(i) : accessor.getLong(fieldName);
                        values[i] = INT64_TAG;
                    }
                    case FLOAT -> {
                        if (prims == null) {
                            prims = new long[fieldCount];
                        }
                        float v = useIndex ? accessor.getFloat(i) : accessor.getFloat(fieldName);
                        prims[i] = Float.floatToRawIntBits(v);
                        values[i] = FLOAT_TAG;
                    }
                    case DOUBLE -> {
                        if (prims == null) {
                            prims = new long[fieldCount];
                        }
                        double v = useIndex ? accessor.getDouble(i) : accessor.getDouble(fieldName);
                        prims[i] = Double.doubleToRawLongBits(v);
                        values[i] = DOUBLE_TAG;
                    }
                    case BOOLEAN -> {
                        boolean v = useIndex ? accessor.getBoolean(i) : accessor.getBoolean(fieldName);
                        values[i] = v ? Boolean.TRUE : Boolean.FALSE;
                    }
                    case BINARY, FIXED_LEN_BYTE_ARRAY, INT96 -> {
                        values[i] = useIndex ? accessor.getBinary(i) : accessor.getBinary(fieldName);
                    }
                }
            }
            else {
                GroupType groupType = fieldType.asGroupType();
                if (isListType(groupType)) {
                    values[i] = useIndex ? accessor.getList(i) : accessor.getList(fieldName);
                }
                else if (isMapType(groupType)) {
                    values[i] = useIndex ? accessor.getMap(i) : accessor.getMap(fieldName);
                }
                else {
                    values[i] = useIndex ? accessor.getStruct(i) : accessor.getStruct(fieldName);
                }
            }
        }
        return prims;
    }

    private static boolean isListType(GroupType groupType) {
        OriginalType originalType = groupType.getOriginalType();
        return originalType == OriginalType.LIST;
    }

    private static boolean isMapType(GroupType groupType) {
        OriginalType originalType = groupType.getOriginalType();
        return originalType == OriginalType.MAP || originalType == OriginalType.MAP_KEY_VALUE;
    }

    private static IndexOutOfBoundsException nonRepeatedIndexOutOfBounds(int index) {
        return new IndexOutOfBoundsException("Index must be 0 for non-repeated fields, got: " + index);
    }

    @Override
    public GroupType getType() {
        return schema;
    }

    @Override
    public int getFieldRepetitionCount(int fieldIndex) {
        Object value = values[fieldIndex];
        if (value == null) {
            return 0;
        }
        if (value instanceof PqList list && schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            return list.size();
        }
        return 1;
    }

    // ---- By-index accessors ----

    @Override
    public String getString(int fieldIndex, int index) {
        Object value = values[fieldIndex];
        if (value instanceof byte[] bytes) {
            if (index != 0) {
                throw nonRepeatedIndexOutOfBounds(index);
            }
            return new String(bytes, StandardCharsets.UTF_8);
        }
        if (schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return null;
            }
            return (String) list.get(index);
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        return (String) value;
    }

    @Override
    public int getInteger(int fieldIndex, int index) {
        Object value = values[fieldIndex];
        if (value == INT32_TAG) {
            if (index != 0) {
                throw nonRepeatedIndexOutOfBounds(index);
            }
            return (int) primitives[fieldIndex];
        }
        if (schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return 0;
            }
            Integer elem = (Integer) list.get(index);
            return elem != null ? elem : 0;
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        Integer boxed = (Integer) value;
        return boxed != null ? boxed : 0;
    }

    @Override
    public long getLong(int fieldIndex, int index) {
        Object value = values[fieldIndex];
        if (value == INT64_TAG) {
            if (index != 0) {
                throw nonRepeatedIndexOutOfBounds(index);
            }
            return primitives[fieldIndex];
        }
        if (schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return 0L;
            }
            Long elem = (Long) list.get(index);
            return elem != null ? elem : 0L;
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        Long boxed = (Long) value;
        return boxed != null ? boxed : 0L;
    }

    @Override
    public double getDouble(int fieldIndex, int index) {
        Object value = values[fieldIndex];
        if (value == DOUBLE_TAG) {
            if (index != 0) {
                throw nonRepeatedIndexOutOfBounds(index);
            }
            return Double.longBitsToDouble(primitives[fieldIndex]);
        }
        if (schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return 0.0;
            }
            Double elem = (Double) list.get(index);
            return elem != null ? elem : 0.0;
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        Double boxed = (Double) value;
        return boxed != null ? boxed : 0.0;
    }

    @Override
    public float getFloat(int fieldIndex, int index) {
        Object value = values[fieldIndex];
        if (value == FLOAT_TAG) {
            if (index != 0) {
                throw nonRepeatedIndexOutOfBounds(index);
            }
            return Float.intBitsToFloat((int) primitives[fieldIndex]);
        }
        if (schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return 0.0f;
            }
            Float elem = (Float) list.get(index);
            return elem != null ? elem : 0.0f;
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        Float boxed = (Float) value;
        return boxed != null ? boxed : 0.0f;
    }

    @Override
    public boolean getBoolean(int fieldIndex, int index) {
        Object value = values[fieldIndex];
        if (value instanceof Boolean b) {
            if (index != 0) {
                throw nonRepeatedIndexOutOfBounds(index);
            }
            return b;
        }
        if (schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return false;
            }
            Boolean elem = (Boolean) list.get(index);
            return elem != null ? elem : false;
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        Boolean boxed = (Boolean) value;
        return boxed != null ? boxed : false;
    }

    @Override
    public Binary getBinary(int fieldIndex, int index) {
        Object value = values[fieldIndex];
        if (value instanceof byte[] bytes) {
            if (index != 0) {
                throw nonRepeatedIndexOutOfBounds(index);
            }
            return Binary.fromConstantByteArray(bytes);
        }
        if (schema.getType(fieldIndex).getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return null;
            }
            byte[] bytes = (byte[]) list.get(index);
            return bytes != null ? Binary.fromConstantByteArray(bytes) : null;
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        byte[] bytes = (byte[]) value;
        return bytes != null ? Binary.fromConstantByteArray(bytes) : null;
    }

    @Override
    public Group getGroup(int fieldIndex, int index) {
        Type fieldType = schema.getType(fieldIndex);
        GroupType nestedType = fieldType.asGroupType();
        Object value = values[fieldIndex];

        if (fieldType.getRepetition() == Type.Repetition.REPEATED) {
            PqList list = (PqList) value;
            if (list == null || index >= list.size()) {
                return null;
            }
            PqStruct nestedStruct = (PqStruct) list.get(index);
            return nestedStruct != null ? new SimpleGroup(nestedStruct, nestedType) : null;
        }
        if (index != 0) {
            throw nonRepeatedIndexOutOfBounds(index);
        }
        PqStruct nestedStruct = (PqStruct) value;
        return nestedStruct != null ? new SimpleGroup(nestedStruct, nestedType) : null;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(schema.getName()).append(" {");
        for (int i = 0; i < schema.getFieldCount(); i++) {
            if (i > 0)
                sb.append(", ");
            Type fieldType = schema.getType(i);
            sb.append(fieldType.getName()).append("=");
            int count = getFieldRepetitionCount(i);
            if (count == 0) {
                sb.append("null");
            }
            else if (fieldType.getRepetition() == Type.Repetition.REPEATED) {
                sb.append("[").append(count).append(" values]");
            }
            else {
                sb.append("...");
            }
        }
        sb.append("}");
        return sb.toString();
    }
}
