/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.util.ArrayList;
import java.util.Arrays;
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
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.MapType;
import org.apache.flink.table.types.logical.MultisetType;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.Validity;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.schema.SchemaNode.GroupNode;
import dev.hardwood.schema.SchemaNode.PrimitiveNode;

/// Reads one Flink field from the Hardwood column readers of the Parquet leaves beneath it,
/// one batch of records at a time, into a Flink vector.
///
/// Fields are a primitive (one leaf), or any tree of `ARRAY`, `MAP`, `MULTISET` and `ROW`
/// over primitives. A field the file does not have reads as null.
///
/// Each reader fills the items of one layer of its leaves' layer chain from the first: a
/// top-level field the batch's records, a collection's members all child items of the batch's
/// collections, which the collection's offsets divide among them.
public abstract sealed class FieldReader {

    private FieldReader() {
    }

    /// Creates a vector holding `capacity` records of this field.
    public abstract WritableColumnVector createVector(int capacity);

    /// Fills `vector`, created by [#createVector(int)] and reset, with the first `count` items
    /// of this reader's layer in the column readers' current batch: for a top-level field, the
    /// batch's records.
    public abstract void fill(WritableColumnVector vector, int count);

    /// Checks that this format reads fields of `type`.
    ///
    /// @throws UnsupportedOperationException if it does not
    public static void checkSupported(LogicalType type) {
        switch (type.getTypeRoot()) {
            case ARRAY -> checkSupported(((ArrayType) type).getElementType());
            case MAP -> {
                checkSupported(((MapType) type).getKeyType());
                checkSupported(((MapType) type).getValueType());
            }
            case MULTISET -> checkSupported(((MultisetType) type).getElementType());
            case ROW -> {
                for (RowType.RowField field : ((RowType) type).getFields()) {
                    checkSupported(field.getType());
                }
            }
            case BOOLEAN, TINYINT, SMALLINT, INTEGER, DATE, TIME_WITHOUT_TIME_ZONE, BIGINT, FLOAT, DOUBLE,
                    CHAR, VARCHAR, BINARY, VARBINARY, TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE,
                    DECIMAL -> {
            }
            default -> throw new UnsupportedOperationException("Flink type " + type + " is not supported");
        }
    }

    /// Creates the reader of the field of type `type` at `node`, or of a field the file does
    /// not have if `node` is `null`.
    ///
    /// @param fileName the name of the file read, for messages
    /// @throws IllegalArgumentException if the Parquet field cannot be read as `type`
    public static FieldReader create(ColumnReaders readers, LogicalType type, SchemaNode node, boolean utcTimestamps,
                                     String fileName) {
        return node == null
                ? new Missing(type)
                : create(readers, type, node, node.name(), node.repetitionType(), 0, utcTimestamps, fileName);
    }

    /// @param path `node`'s path in the file schema, for messages
    /// @param repetition `node`'s repetition as read here: `REQUIRED` for a repeated node whose
    ///        repetition an enclosing collection already reads
    /// @param layer the index, in the layer chain of the leaves beneath `node`, of the layer
    ///        `node` contributes if it contributes one; the reader fills the items of this layer
    private static FieldReader create(ColumnReaders readers, LogicalType type, SchemaNode node, String path,
                                      RepetitionType repetition, int layer, boolean utcTimestamps, String fileName) {
        if (repetition == RepetitionType.REPEATED) {
            // A repeated field outside a LIST or MAP group: a required list of the field.
            if (type.getTypeRoot() != LogicalTypeRoot.ARRAY) {
                throw new IllegalArgumentException("Field " + path + " is repeated and cannot be read as Flink type " + type);
            }
            FieldReader element = create(readers, ((ArrayType) type).getElementType(), node, path,
                    RepetitionType.REQUIRED, layer + 1, utcTimestamps, fileName);
            return new ListReader(element, new Structure(readers, node, path, layer, fileName));
        }
        return switch (type.getTypeRoot()) {
            case ARRAY -> {
                GroupNode list = group(node, path, type, node instanceof GroupNode g && g.isList());
                SchemaNode element = member(list.getListElement(), path, "LIST", "element");
                FieldReader elementReader = create(readers, ((ArrayType) type).getElementType(), element,
                        memberPath(path, list, element), memberRepetition(element), layer + 1, utcTimestamps, fileName);
                yield new ListReader(elementReader, new Structure(readers, list, path, layer, fileName));
            }
            case MAP, MULTISET -> {
                GroupNode map = group(node, path, type, node instanceof GroupNode g && g.isMap());
                LogicalType keyType = type instanceof MapType m ? m.getKeyType() : ((MultisetType) type).getElementType();
                LogicalType valueType = type instanceof MapType m ? m.getValueType() : new IntType(false);
                SchemaNode key = member(map.getMapKey(), path, "MAP", "key");
                SchemaNode value = map.getMapValue();
                FieldReader keyReader = create(readers, keyType, key, memberPath(path, map, key), memberRepetition(key),
                        layer + 1, utcTimestamps, fileName);
                FieldReader valueReader = value == null
                        ? new Missing(valueType)
                        : create(readers, valueType, value, memberPath(path, map, value), memberRepetition(value),
                                layer + 1, utcTimestamps, fileName);
                yield new MapReader(keyReader, valueReader, new Structure(readers, map, path, layer, fileName));
            }
            case ROW -> {
                GroupNode struct = group(node, path, type, node instanceof GroupNode g && g.isStruct());
                boolean nullable = repetition == RepetitionType.OPTIONAL;
                int fieldLayer = nullable ? layer + 1 : layer;
                List<FieldReader> fields = new ArrayList<>();
                for (RowType.RowField field : ((RowType) type).getFields()) {
                    SchemaNode child = child(struct, field.getName());
                    fields.add(child == null
                            ? new Missing(field.getType())
                            : create(readers, field.getType(), child, path + "." + child.name(), child.repetitionType(),
                                    fieldLayer, utcTimestamps, fileName));
                }
                yield new StructReader(fields, nullable ? anyLeaf(readers, struct) : null, layer);
            }
            default -> {
                if (!(node instanceof PrimitiveNode primitive)) {
                    throw new IllegalArgumentException("Field " + path + " is a group and cannot be read as Flink type " + type);
                }
                ColumnReader reader = readers.getColumnReader(primitive.column().fieldPath().toString());
                yield new Primitive(new Leaf(reader, type, utcTimestamps));
            }
        };
    }

    private static GroupNode group(SchemaNode node, String path, LogicalType type, boolean matches) {
        if (!matches) {
            throw new IllegalArgumentException("Field " + path + " cannot be read as Flink type " + type);
        }
        return (GroupNode) node;
    }

    private static SchemaNode member(SchemaNode member, String collectionPath, String kind, String role) {
        if (member == null) {
            throw new IllegalArgumentException("Field " + collectionPath + " is a " + kind + " group of no " + role);
        }
        return member;
    }

    /// The path of a list element or map member: beneath the collection's repeated field, or
    /// that field itself.
    private static String memberPath(String collectionPath, GroupNode collection, SchemaNode member) {
        SchemaNode repeated = collection.children().get(0);
        return repeated == member
                ? collectionPath + "." + member.name()
                : collectionPath + "." + repeated.name() + "." + member.name();
    }

    /// The repetition a list element or map member is read with: a repeated one is the
    /// collection's own repeated field, whose repetition the collection reads.
    private static RepetitionType memberRepetition(SchemaNode member) {
        return member.repetitionType() == RepetitionType.REPEATED ? RepetitionType.REQUIRED : member.repetitionType();
    }

    /// Returns the column reader of the first leaf beneath `node`. All leaves beneath a node
    /// are projected, as the read projects whole top-level fields, and share the node's layers.
    private static ColumnReader anyLeaf(ColumnReaders readers, SchemaNode node) {
        return readers.getColumnReader(leafPaths(node).get(0));
    }

    /// Returns the column paths of the leaves beneath `node`, in schema order.
    ///
    /// @throws IllegalArgumentException if a group beneath `node` has no fields
    private static List<String> leafPaths(SchemaNode node) {
        List<String> paths = new ArrayList<>();
        addLeafPaths(node, paths);
        return paths;
    }

    private static void addLeafPaths(SchemaNode node, List<String> paths) {
        if (node instanceof PrimitiveNode primitive) {
            paths.add(primitive.column().fieldPath().toString());
            return;
        }
        GroupNode group = (GroupNode) node;
        if (group.children().isEmpty()) {
            throw new IllegalArgumentException("Field " + group.name() + " is a group of no fields");
        }
        for (SchemaNode child : group.children()) {
            addLeafPaths(child, paths);
        }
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

    /// An `ARRAY`: the element reader fills the child items the list's repeated layer groups
    /// into lists.
    private static final class ListReader extends FieldReader {

        private final FieldReader element;
        private final Structure structure;

        private ListReader(FieldReader element, Structure structure) {
            this.element = element;
            this.structure = structure;
        }

        @Override
        public WritableColumnVector createVector(int capacity) {
            return new HeapArrayVector(capacity, element.createVector(capacity));
        }

        @Override
        public void fill(WritableColumnVector vector, int count) {
            HeapArrayVector array = (HeapArrayVector) vector;
            int[] offsets = structure.offsets(count);
            int values = offsets[count];
            WritableColumnVector child = childWithCapacity((WritableColumnVector) array.getChild(), element, values);
            array.setChild(child);
            element.fill(child, values);
            long[] starts = new long[count];
            long[] lengths = new long[count];
            setOffsets(offsets, count, starts, lengths);
            array.setOffsets(starts);
            array.setLengths(lengths);
            array.setSize(values);
            Leaf.setNulls(array, count, 0, structure.validity());
        }
    }

    /// A `MAP` or `MULTISET`: a key and a value reader filling the child items of the map's
    /// repeated layer.
    private static final class MapReader extends FieldReader {

        private final FieldReader key;
        private final FieldReader value;
        private final Structure structure;

        private MapReader(FieldReader key, FieldReader value, Structure structure) {
            this.key = key;
            this.value = value;
            this.structure = structure;
        }

        @Override
        public WritableColumnVector createVector(int capacity) {
            return new HeapMapVector(capacity, key.createVector(capacity), value.createVector(capacity));
        }

        @Override
        public void fill(WritableColumnVector vector, int count) {
            HeapMapVector map = (HeapMapVector) vector;
            int[] offsets = structure.offsets(count);
            int entries = offsets[count];
            WritableColumnVector keys = childWithCapacity((WritableColumnVector) map.getKeyColumnVector(), key, entries);
            WritableColumnVector values = childWithCapacity((WritableColumnVector) map.getValueColumnVector(), value, entries);
            map.setKeys(keys);
            map.setValues(values);
            key.fill(keys, entries);
            value.fill(values, entries);
            long[] starts = new long[count];
            long[] lengths = new long[count];
            setOffsets(offsets, count, starts, lengths);
            map.setOffsets(starts);
            map.setLengths(lengths);
            map.setSize(entries);
            Leaf.setNulls(map, count, 0, structure.validity());
        }
    }

    /// A `ROW`: one reader per field, filling the same items. An optional Parquet group has a
    /// struct layer holding the row's own nulls; a required one has none and is never null.
    private static final class StructReader extends FieldReader {

        private final List<FieldReader> fields;
        private final ColumnReader layers;
        private final int structLayer;

        /// @param layers a reader of the struct layer, or `null` if the group is required
        private StructReader(List<FieldReader> fields, ColumnReader layers, int structLayer) {
            this.fields = fields;
            this.layers = layers;
            this.structLayer = structLayer;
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
            if (layers != null) {
                Leaf.setNulls(row, count, 0, layers.getLayerValidity(structLayer));
            }
        }
    }

    /// The repeated layer of a list or map, read from the first leaf beneath it. A collection
    /// takes its structure from one leaf and its members' values from all of them, so every
    /// other leaf must split its values into the same collections, or values would land under
    /// the wrong members.
    private static final class Structure {

        private final ColumnReader witness;
        private final ColumnReader[] siblings;
        private final String[] paths;
        private final String group;
        private final int layer;
        private final String fileName;

        private Structure(ColumnReaders readers, SchemaNode node, String group, int layer, String fileName) {
            this.paths = leafPaths(node).toArray(new String[0]);
            this.witness = readers.getColumnReader(paths[0]);
            this.siblings = new ColumnReader[paths.length - 1];
            for (int i = 0; i < siblings.length; i++) {
                siblings[i] = readers.getColumnReader(paths[i + 1]);
            }
            this.group = group;
            this.layer = layer;
            this.fileName = fileName;
        }

        /// Returns the offsets of the `count` items of the layer in the current batch.
        ///
        /// @throws ParquetReadException if a leaf divides its values differently from the first
        int[] offsets(int count) {
            int[] offsets = witness.getLayerOffsets(layer);
            Validity validity = witness.getLayerValidity(layer);
            for (int i = 0; i < siblings.length; i++) {
                if (!Arrays.equals(offsets, 0, count + 1, siblings[i].getLayerOffsets(layer), 0, count + 1)
                        || !sameNulls(validity, siblings[i].getLayerValidity(layer), count)) {
                    throw new ParquetReadException("[" + fileName + "] Columns '" + paths[0] + "' and '" + paths[i + 1]
                            + "' disagree on the structure of '" + group + "'");
                }
            }
            return offsets;
        }

        Validity validity() {
            return witness.getLayerValidity(layer);
        }

        private static boolean sameNulls(Validity a, Validity b, int count) {
            if (!a.hasNulls() && !b.hasNulls()) {
                return true;
            }
            for (int i = 0; i < count; i++) {
                if (a.isNull(i) != b.isNull(i)) {
                    return false;
                }
            }
            return true;
        }
    }

    /// Sets the start and length of each of the `count` collections whose child items `offsets`
    /// divides.
    private static void setOffsets(int[] offsets, int count, long[] starts, long[] lengths) {
        for (int r = 0; r < count; r++) {
            starts[r] = offsets[r];
            lengths[r] = offsets[r + 1] - offsets[r];
        }
    }

    /// Returns `child`, reset, if it holds `values` values, else a new vector of `reader` that does.
    private static WritableColumnVector childWithCapacity(WritableColumnVector child, FieldReader reader, int values) {
        if (capacity(child) >= values) {
            child.reset();
            return child;
        }
        return reader.createVector(Math.max(values, capacity(child) * 2));
    }

    private static int capacity(ColumnVector vector) {
        if (vector instanceof DecimalVector decimal) {
            return capacity(decimal.unscaled());
        }
        return ((AbstractHeapVector) vector).getLen();
    }
}
