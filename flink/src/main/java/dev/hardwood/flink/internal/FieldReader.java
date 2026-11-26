/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.util.ArrayList;
import java.util.List;

import org.apache.flink.table.data.columnar.vector.ColumnVector;
import org.apache.flink.table.data.columnar.vector.heap.AbstractHeapVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapArrayVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapBooleanVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapByteVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapBytesVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapDoubleVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapFloatVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapIntVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapLongVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapMapVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapRowVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapShortVector;
import org.apache.flink.table.data.columnar.vector.heap.HeapTimestampVector;
import org.apache.flink.table.data.columnar.vector.writable.WritableColumnVector;
import org.apache.flink.table.types.logical.ArrayType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.schema.SchemaNode.GroupNode;
import dev.hardwood.schema.SchemaNode.PrimitiveNode;

/// Reads one Flink field from the Hardwood column readers of the Parquet leaves beneath it,
/// one batch of records at a time, into a Flink vector.
///
/// Fields are a primitive (one leaf), an `ARRAY` of a primitive (one repeated leaf), a `MAP`
/// or `MULTISET` of primitives (a key and a value leaf), or a `ROW` of fields. A field the
/// file does not have reads as null.
public abstract sealed class FieldReader {

    private FieldReader() {
    }

    /// Creates a vector holding `capacity` records of this field.
    public abstract WritableColumnVector createVector(int capacity);

    /// Fills `vector`, created by [#createVector(int)] and reset, with the first `count`
    /// records of the column readers' current batch.
    public abstract void fill(WritableColumnVector vector, int count);

    /// Checks that this format reads fields of `type`.
    ///
    /// @throws UnsupportedOperationException if it does not
    public static void checkSupported(LogicalType type) {
        switch (type.getTypeRoot()) {
            case ARRAY -> checkPrimitive(((ArrayType) type).getElementType(), type);
            case MAP -> {
                checkPrimitive(((MapType) type).getKeyType(), type);
                checkPrimitive(((MapType) type).getValueType(), type);
            }
            case MULTISET -> checkPrimitive(((MultisetType) type).getElementType(), type);
            case ROW -> {
                for (RowType.RowField field : ((RowType) type).getFields()) {
                    checkSupported(field.getType());
                }
            }
            default -> checkPrimitive(type, type);
        }
    }

    private static void checkPrimitive(LogicalType type, LogicalType field) {
        switch (type.getTypeRoot()) {
            case BOOLEAN, TINYINT, SMALLINT, INTEGER, DATE, TIME_WITHOUT_TIME_ZONE, BIGINT, FLOAT, DOUBLE,
                    CHAR, VARCHAR, BINARY, VARBINARY, TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE,
                    DECIMAL -> {
            }
            default -> throw new UnsupportedOperationException("Flink type " + field + " is not supported");
        }
    }

    /// Creates the reader of the field of type `type` at `node`, or of a field the file does
    /// not have if `node` is `null`.
    ///
    /// @throws IllegalArgumentException if the Parquet field cannot be read as `type`
    /// @throws UnsupportedOperationException if `type` nests collections in one another
    public static FieldReader create(ColumnReaders readers, LogicalType type, SchemaNode node, boolean utcTimestamps) {
        return create(readers, type, node, 0, utcTimestamps);
    }

    /// @param enclosingLayers the layers Hardwood gives the groups enclosing `node`; the layer
    ///        of `node` itself, if it has one, has this index in its leaves' layer chain
    private static FieldReader create(ColumnReaders readers, LogicalType type, SchemaNode node,
                                      int enclosingLayers, boolean utcTimestamps) {
        if (node == null) {
            return new Missing(type);
        }
        if (node.repetitionType() == RepetitionType.REPEATED) {
            throw new IllegalArgumentException("Field " + node.name() + " is repeated and cannot be read as Flink type " + type);
        }
        return switch (type.getTypeRoot()) {
            case ARRAY -> {
                GroupNode list = group(node, type, node instanceof GroupNode g && g.isList());
                LogicalType elementType = ((ArrayType) type).getElementType();
                Leaf element = leaf(readers, elementType, collectionMember(list.getListElement(), node), utcTimestamps);
                yield new ListReader(element, enclosingLayers);
            }
            case MAP, MULTISET -> {
                GroupNode map = group(node, type, node instanceof GroupNode g && g.isMap());
                LogicalType keyType = type instanceof MapType m ? m.getKeyType() : ((MultisetType) type).getElementType();
                LogicalType valueType = type instanceof MapType m ? m.getValueType() : new IntType(false);
                Leaf key = leaf(readers, keyType, collectionMember(map.getMapKey(), node), utcTimestamps);
                Leaf value = leaf(readers, valueType, collectionMember(map.getMapValue(), node), utcTimestamps);
                yield new MapReader(key, value, enclosingLayers);
            }
            case ROW -> {
                GroupNode struct = group(node, type, node instanceof GroupNode g && g.isStruct());
                boolean nullable = struct.repetitionType() == RepetitionType.OPTIONAL;
                int childLayers = enclosingLayers + (nullable ? 1 : 0);
                List<FieldReader> fields = new ArrayList<>();
                for (RowType.RowField field : ((RowType) type).getFields()) {
                    SchemaNode child = child(struct, field.getName());
                    fields.add(create(readers, field.getType(), child, childLayers, utcTimestamps));
                }
                yield new StructReader(fields, nullable ? enclosingLayers : -1);
            }
            default -> {
                if (!(node instanceof PrimitiveNode)) {
                    throw new IllegalArgumentException("Field " + node.name() + " is a group and cannot be read as Flink type " + type);
                }
                yield new Primitive(leaf(readers, type, (PrimitiveNode) node, utcTimestamps));
            }
        };
    }

    private static GroupNode group(SchemaNode node, LogicalType type, boolean matches) {
        if (!matches) {
            throw new IllegalArgumentException("Field " + node.name() + " cannot be read as Flink type " + type);
        }
        return (GroupNode) node;
    }

    private static PrimitiveNode collectionMember(SchemaNode member, SchemaNode collection) {
        if (!(member instanceof PrimitiveNode primitive)) {
            throw new UnsupportedOperationException(
                    "Field " + collection.name() + " nests a group in a collection, which is not supported");
        }
        return primitive;
    }

    /// Returns the child of `struct` named `name`, or `null` if it has none.
    ///
    /// @throws IllegalArgumentException if more than one child has the name
    static SchemaNode child(GroupNode struct, String name) {
        SchemaNode match = null;
        for (SchemaNode child : struct.children()) {
            if (child.name().equals(name)) {
                if (match != null) {
                    throw new IllegalArgumentException(
                            "Field name '" + name + "' is ambiguous: more than one field of " + struct.name() + " has it");
                }
                match = child;
            }
        }
        return match;
    }

    private static Leaf leaf(ColumnReaders readers, LogicalType type, PrimitiveNode node, boolean utcTimestamps) {
        ColumnReader reader = readers.getColumnReader(node.column().fieldPath().toString());
        return new Leaf(reader, type, utcTimestamps);
    }

    /// Creates a vector of `capacity` records of `type` that holds nothing but nulls.
    static WritableColumnVector nullVector(LogicalType type, int capacity) {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> new HeapBooleanVector(capacity);
            case TINYINT -> new HeapByteVector(capacity);
            case SMALLINT -> new HeapShortVector(capacity);
            case INTEGER, DATE, TIME_WITHOUT_TIME_ZONE -> new HeapIntVector(capacity);
            case BIGINT -> new HeapLongVector(capacity);
            case FLOAT -> new HeapFloatVector(capacity);
            case DOUBLE -> new HeapDoubleVector(capacity);
            case CHAR, VARCHAR, BINARY, VARBINARY -> new HeapBytesVector(capacity);
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> new HeapTimestampVector(capacity);
            case DECIMAL -> new DecimalVector(new HeapBytesVector(capacity));
            case ARRAY -> new HeapArrayVector(capacity, nullVector(((ArrayType) type).getElementType(), 1));
            case MAP -> new HeapMapVector(capacity, nullVector(((MapType) type).getKeyType(), 1),
                    nullVector(((MapType) type).getValueType(), 1));
            case MULTISET -> new HeapMapVector(capacity, nullVector(((MultisetType) type).getElementType(), 1),
                    new HeapIntVector(1));
            case ROW -> {
                List<RowType.RowField> fields = ((RowType) type).getFields();
                WritableColumnVector[] vectors = new WritableColumnVector[fields.size()];
                for (int i = 0; i < vectors.length; i++) {
                    vectors[i] = nullVector(fields.get(i).getType(), capacity);
                }
                yield new HeapRowVector(capacity, vectors);
            }
            default -> throw new UnsupportedOperationException("Flink type " + type + " is not supported");
        };
    }

    /// A field backed by one leaf without repetition.
    private static final class Primitive extends FieldReader {

        private final Leaf leaf;

        private Primitive(Leaf leaf) {
            this.leaf = leaf;
        }

        @Override
        public WritableColumnVector createVector(int capacity) {
            return leaf.createVector(capacity);
        }

        @Override
        public void fill(WritableColumnVector vector, int count) {
            leaf.fill(vector, count, 0, leaf.reader().getLeafValidity());
        }
    }

    /// A field the file does not have.
    private static final class Missing extends FieldReader {

        private final LogicalType type;

        private Missing(LogicalType type) {
            this.type = type;
        }

        @Override
        public WritableColumnVector createVector(int capacity) {
            return nullVector(type, capacity);
        }

        @Override
        public void fill(WritableColumnVector vector, int count) {
            vector.fillWithNulls();
        }
    }

    /// An `ARRAY` of a primitive: one leaf whose values the field's repeated layer groups
    /// into records.
    private static final class ListReader extends FieldReader {

        private final Leaf element;
        private final int repeatedLayer;

        private ListReader(Leaf element, int repeatedLayer) {
            this.element = element;
            this.repeatedLayer = repeatedLayer;
        }

        @Override
        public WritableColumnVector createVector(int capacity) {
            return new HeapArrayVector(capacity, element.createVector(capacity));
        }

        @Override
        public void fill(WritableColumnVector vector, int count) {
            HeapArrayVector array = (HeapArrayVector) vector;
            ColumnReader reader = element.reader();
            int[] offsets = reader.getLayerOffsets(repeatedLayer);
            int values = offsets[count] - offsets[0];
            WritableColumnVector child = childWithCapacity((WritableColumnVector) array.getChild(), element, values);
            array.setChild(child);
            element.fill(child, values, offsets[0], reader.getLeafValidity());
            long[] starts = new long[count];
            long[] lengths = new long[count];
            fillOffsets(offsets, count, starts, lengths);
            array.setOffsets(starts);
            array.setLengths(lengths);
            array.setSize(values);
            Leaf.setNulls(array, count, 0, reader.getLayerValidity(repeatedLayer));
        }
    }

    /// A `MAP` or `MULTISET` of primitives: a key and a value leaf sharing the field's
    /// repeated layer.
    private static final class MapReader extends FieldReader {

        private final Leaf key;
        private final Leaf value;
        private final int repeatedLayer;

        private MapReader(Leaf key, Leaf value, int repeatedLayer) {
            this.key = key;
            this.value = value;
            this.repeatedLayer = repeatedLayer;
        }

        @Override
        public WritableColumnVector createVector(int capacity) {
            return new HeapMapVector(capacity, key.createVector(capacity), value.createVector(capacity));
        }

        @Override
        public void fill(WritableColumnVector vector, int count) {
            HeapMapVector map = (HeapMapVector) vector;
            ColumnReader keyReader = key.reader();
            int[] offsets = keyReader.getLayerOffsets(repeatedLayer);
            int entries = offsets[count] - offsets[0];
            WritableColumnVector keys = childWithCapacity((WritableColumnVector) map.getKeyColumnVector(), key, entries);
            WritableColumnVector values = childWithCapacity((WritableColumnVector) map.getValueColumnVector(), value, entries);
            map.setKeys(keys);
            map.setValues(values);
            key.fill(keys, entries, offsets[0], keyReader.getLeafValidity());
            value.fill(values, entries, offsets[0], value.reader().getLeafValidity());
            long[] starts = new long[count];
            long[] lengths = new long[count];
            fillOffsets(offsets, count, starts, lengths);
            map.setOffsets(starts);
            map.setLengths(lengths);
            map.setSize(entries);
            Leaf.setNulls(map, count, 0, keyReader.getLayerValidity(repeatedLayer));
        }
    }

    /// A `ROW`: one reader per field. An optional Parquet group has a struct layer holding the
    /// row's own nulls; a required one has none and is never null.
    private static final class StructReader extends FieldReader {

        private final List<FieldReader> fields;
        private final int structLayer;
        private final ColumnReader anyLeaf;

        private StructReader(List<FieldReader> fields, int structLayer) {
            this.fields = fields;
            this.structLayer = structLayer;
            this.anyLeaf = structLayer >= 0 ? firstLeaf(fields) : null;
        }

        private static ColumnReader firstLeaf(List<FieldReader> fields) {
            for (FieldReader field : fields) {
                ColumnReader leaf = switch (field) {
                    case Primitive p -> p.leaf.reader();
                    case ListReader l -> l.element.reader();
                    case MapReader m -> m.key.reader();
                    case StructReader s -> firstLeaf(s.fields);
                    case Missing missing -> null;
                };
                if (leaf != null) {
                    return leaf;
                }
            }
            return null;
        }

        @Override
        public WritableColumnVector createVector(int capacity) {
            WritableColumnVector[] vectors = new WritableColumnVector[fields.size()];
            for (int i = 0; i < vectors.length; i++) {
                vectors[i] = fields.get(i).createVector(capacity);
            }
            return new HeapRowVector(capacity, vectors);
        }

        @Override
        public void fill(WritableColumnVector vector, int count) {
            HeapRowVector row = (HeapRowVector) vector;
            WritableColumnVector[] vectors = row.getFields();
            for (int i = 0; i < vectors.length; i++) {
                vectors[i].reset();
                fields.get(i).fill(vectors[i], count);
            }
            if (anyLeaf != null) {
                Leaf.setNulls(row, count, 0, anyLeaf.getLayerValidity(structLayer));
            }
        }
    }

    private static void fillOffsets(int[] offsets, int count, long[] starts, long[] lengths) {
        int first = offsets[0];
        for (int r = 0; r < count; r++) {
            starts[r] = offsets[r] - first;
            lengths[r] = offsets[r + 1] - offsets[r];
        }
    }

    /// Returns `child`, reset, if it holds `values` values, else a new vector of `leaf` that does.
    private static WritableColumnVector childWithCapacity(WritableColumnVector child, Leaf leaf, int values) {
        if (capacity(child) >= values) {
            child.reset();
            return child;
        }
        return leaf.createVector(Math.max(values, capacity(child) * 2));
    }

    private static int capacity(ColumnVector vector) {
        if (vector instanceof DecimalVector decimal) {
            return capacity(decimal.unscaled());
        }
        return ((AbstractHeapVector) vector).getLen();
    }
}
