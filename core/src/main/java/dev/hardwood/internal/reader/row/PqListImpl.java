/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.AbstractList;
import java.util.List;
import java.util.UUID;
import java.util.function.IntFunction;

import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.row.TopLevelFieldMap.FieldDesc.ListOf;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.row.PqBooleanList;
import dev.hardwood.row.PqDoubleList;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqFloatList;
import dev.hardwood.row.PqIntList;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqLongList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.SchemaNode;

/// Flyweight [PqList] that reads list elements directly from column arrays: the positions
/// `[start, end)` among the items of the layer below the list's, which every column of the
/// element shares. A primitive element is the value at its position; a group element is a
/// flyweight at it.
final class PqListImpl implements PqList {

    private final HeldBatch batch;
    private final TopLevelFieldMap.FieldDesc.ListOf listDesc;
    private final SchemaNode elementSchema;
    private final int start;     // the first element's position
    private final int end;       // the position past the last element

    private PqListImpl(HeldBatch batch, TopLevelFieldMap.FieldDesc.ListOf listDesc, int start, int end) {
        this.batch = batch;
        this.listDesc = listDesc;
        this.elementSchema = listDesc.elementSchema();
        this.start = start;
        this.end = end;
    }

    // ==================== Factory Methods ====================

    /// The list `listDesc` describes at `position`, or `null` where it is null.
    static PqList createGenericList(HeldBatch batch, TopLevelFieldMap.FieldDesc.ListOf listDesc,
                                    int position) {
        int col = listDesc.firstLeafProjCol();
        int layer = listDesc.layer();
        if (batch.isLayerNull(col, layer, position)) {
            return null;
        }
        return new PqListImpl(batch, listDesc, batch.start(col, layer, position), batch.end(col, layer, position));
    }

    // ==================== PqList Interface ====================

    @Override
    public int size() {
        return end - start;
    }

    @Override
    public boolean isEmpty() {
        return start >= end;
    }

    @Override
    public Object get(int index) {
        checkBounds(index);
        if (elementSchema instanceof SchemaNode.GroupNode group) {
            return createInnerGroup(group, index, true);
        }
        return getLeafValue(index);
    }

    @Override
    public boolean isNull(int index) {
        checkBounds(index);
        // A group element's nullness is its layer's, not its first leaf's
        TopLevelFieldMap.FieldDesc elementDesc = listDesc.elementDesc();
        return elementDesc != null
                ? batch.isNull(elementDesc, start + index)
                : batch.isLeafNull(listDesc.firstLeafProjCol(), start + index);
    }

    @Override
    public List<Object> values() {
        if (elementSchema instanceof SchemaNode.GroupNode) {
            return new NestedList<>(this::get);
        }
        int projCol = listDesc.firstLeafProjCol();
        return new LeafList<>(pos -> batch.decodeLeaf(projCol, pos));
    }

    @Override
    public Object getRaw(int index) {
        checkBounds(index);
        if (elementSchema instanceof SchemaNode.GroupNode group) {
            return createInnerGroup(group, index, false);
        }
        int projCol = listDesc.firstLeafProjCol();
        int valueIdx = start + index;
        if (batch.isLeafNull(projCol, valueIdx)) {
            return null;
        }
        return batch.getValue(projCol, valueIdx);
    }

    @Override
    public List<Object> rawValues() {
        if (elementSchema instanceof SchemaNode.GroupNode) {
            return new NestedList<>(this::getRaw);
        }
        int projCol = listDesc.firstLeafProjCol();
        return new LeafList<>(pos -> batch.getValue(projCol, pos));
    }

    // ==================== Primitive Type Accessors ====================

    @Override
    public PqIntList ints() {
        int col = primitiveViewColumn(PhysicalType.INT32, "an int");
        return new PqIntListImpl(batch, col, start, end, listDesc.path());
    }

    @Override
    public PqLongList longs() {
        int col = primitiveViewColumn(PhysicalType.INT64, "a long");
        return new PqLongListImpl(batch, col, start, end, listDesc.path());
    }

    @Override
    public PqFloatList floats() {
        // A row read holds a FLOAT16 widened to floats, as it holds a FLOAT; any other element
        // is not a float.
        SchemaNode.PrimitiveNode leaf = primitiveViewElement("a float");
        if (leaf.type() != PhysicalType.FLOAT && !BatchValueForm.isFloat16(leaf.logicalType())) {
            throw elementMismatch("a float");
        }
        int col = listDesc.firstLeafProjCol();
        return new PqFloatListImpl(batch, col, start, end, listDesc.path());
    }

    @Override
    public PqDoubleList doubles() {
        int col = primitiveViewColumn(PhysicalType.DOUBLE, "a double");
        return new PqDoubleListImpl(batch, col, start, end, listDesc.path());
    }

    @Override
    public PqBooleanList booleans() {
        int col = primitiveViewColumn(PhysicalType.BOOLEAN, "a boolean");
        return new PqBooleanListImpl(batch, col, start, end, listDesc.path());
    }

    /// The element column of a primitive list view that reads `type`.
    ///
    /// The view indexes the element column's values by its own positions, which only a leaf
    /// element of that physical type stores: for a group element its positions count inner
    /// lists or structs rather than values, and the column is only the group's first leaf.
    private int primitiveViewColumn(PhysicalType type, String wanted) {
        SchemaNode.PrimitiveNode leaf = primitiveViewElement(wanted);
        if (leaf.type() != type) {
            throw elementMismatch(wanted);
        }
        return listDesc.firstLeafProjCol();
    }

    /// The element column's leaf schema, for a view that reads the element as `wanted`.
    ///
    /// A list whose elements are a group has no such leaf. A view reading it anyway would
    /// read the group's first leaf column, by positions that count the group's instances
    /// rather than that column's values.
    private SchemaNode.PrimitiveNode primitiveViewElement(String wanted) {
        if (!(elementSchema instanceof SchemaNode.PrimitiveNode leaf)) {
            throw elementMismatch(wanted);
        }
        return leaf;
    }

    /// The element's leaf schema, for a view that decodes the element's annotation, refused unless the
    /// annotation is an `expected` one.
    private SchemaNode.PrimitiveNode requireElementAnnotation(Class<? extends LogicalType> expected, String wanted) {
        SchemaNode.PrimitiveNode leaf = primitiveViewElement(wanted);
        if (!expected.isInstance(leaf.logicalType())) {
            throw elementMismatch(wanted);
        }
        return leaf;
    }

    /// The rejection of a view reading the element as `wanted`, which the element does not hold.
    private IllegalArgumentException elementMismatch(String wanted) {
        return LogicalAccessorKind.rejection(batch.fileName, "The element of list '" + listDesc.path() + "'",
                listDesc.elementDesc(), elementSchema, wanted, LogicalAccessorKind.Surface.LIST_VIEW);
    }

    // ==================== Object Type Accessors ====================

    @Override
    public List<String> strings() {
        int projCol = listDesc.firstLeafProjCol();
        SchemaNode.PrimitiveNode leaf = primitiveViewElement("a string");
        if (!TextColumns.holdsText(leaf.type(), leaf.logicalType())) {
            throw elementMismatch("a string");
        }
        return new LeafList<>(pos -> batch.getString(projCol, pos));
    }

    @Override
    public List<byte[]> binaries() {
        SchemaNode.PrimitiveNode leaf = primitiveViewElement("bytes");
        if (!BatchValueForm.of(leaf.type()).isBinary()) {
            throw elementMismatch("bytes");
        }
        int projCol = listDesc.firstLeafProjCol();
        return new LeafList<>(pos -> batch.getBinary(projCol, pos));
    }

    @Override
    public List<LocalDate> dates() {
        int projCol = listDesc.firstLeafProjCol();
        requireElementAnnotation(LogicalType.DateType.class, "a date");
        return new LeafList<>(pos -> LeafDecoder.dateAt(batch.values[projCol], pos));
    }

    @Override
    public List<LocalTime> times() {
        int projCol = listDesc.firstLeafProjCol();
        SchemaNode.PrimitiveNode leaf = requireElementAnnotation(LogicalType.TimeType.class, "a time");
        PhysicalType type = leaf.type();
        LogicalType.TimeUnit unit = ((LogicalType.TimeType) leaf.logicalType()).unit();
        return new LeafList<>(pos -> LeafDecoder.timeAt(batch.values[projCol], pos, type, unit));
    }

    @Override
    public List<Instant> timestamps() {
        if (TimestampAccessorKind.isOtherKind(elementSchema, true)) {
            throw elementMismatch("a timestamp");
        }
        int projCol = listDesc.firstLeafProjCol();
        SchemaNode.PrimitiveNode leaf = primitiveViewElement("a timestamp");
        if (LogicalTypeConverter.isLegacyInt96Timestamp(leaf.type(), leaf.logicalType())) {
            return new LeafList<>(pos -> LeafDecoder.int96TimestampAt(batch.values[projCol], pos));
        }
        if (!(leaf.logicalType() instanceof LogicalType.TimestampType)) {
            throw elementMismatch("a timestamp");
        }
        PhysicalType type = leaf.type();
        LogicalType.TimeUnit unit = ((LogicalType.TimestampType) leaf.logicalType()).unit();
        return new LeafList<>(pos -> LeafDecoder.timestampAt(batch.values[projCol], pos, type, unit));
    }

    @Override
    public List<LocalDateTime> localTimestamps() {
        if (TimestampAccessorKind.isOtherKind(elementSchema, false)) {
            throw elementMismatch("a local timestamp");
        }
        int projCol = listDesc.firstLeafProjCol();
        SchemaNode.PrimitiveNode leaf = requireElementAnnotation(LogicalType.TimestampType.class,
                "a local timestamp");
        PhysicalType type = leaf.type();
        LogicalType.TimeUnit unit = ((LogicalType.TimestampType) leaf.logicalType()).unit();
        return new LeafList<>(pos -> LeafDecoder.localTimestampAt(batch.values[projCol], pos, type, unit));
    }

    @Override
    public List<BigDecimal> decimals() {
        int projCol = listDesc.firstLeafProjCol();
        SchemaNode.PrimitiveNode leaf = requireElementAnnotation(LogicalType.DecimalType.class, "a decimal");
        PhysicalType type = leaf.type();
        int scale = ((LogicalType.DecimalType) leaf.logicalType()).scale();
        return new LeafList<>(pos -> LeafDecoder.decimalAt(batch.values[projCol], pos, type, scale));
    }

    @Override
    public List<UUID> uuids() {
        int projCol = listDesc.firstLeafProjCol();
        requireElementAnnotation(LogicalType.UuidType.class, "a UUID");
        return new LeafList<>(pos -> LeafDecoder.uuidAt(batch.values[projCol], pos));
    }

    @Override
    public List<PqInterval> intervals() {
        int projCol = listDesc.firstLeafProjCol();
        requireElementAnnotation(LogicalType.IntervalType.class, "an interval");
        return new LeafList<>(pos -> LeafDecoder.intervalAt(batch.values[projCol], pos));
    }

    // ==================== Nested Type Accessors ====================

    @Override
    public List<PqStruct> structs() {
        if (!(listDesc.elementDesc() instanceof TopLevelFieldMap.FieldDesc.Struct)) {
            throw elementMismatch("a struct");
        }
        return new NestedList<>(this::createInnerStruct);
    }

    @Override
    public List<PqList> lists() {
        if (!(listDesc.elementDesc() instanceof ListOf)) {
            throw elementMismatch("a list");
        }
        return new NestedList<>(this::createInnerGenericList);
    }

    @Override
    public List<PqMap> maps() {
        if (!(listDesc.elementDesc() instanceof TopLevelFieldMap.FieldDesc.MapOf)) {
            throw elementMismatch("a map");
        }
        return new NestedList<>(this::createInnerMap);
    }

    @Override
    public List<PqVariant> variants() {
        if (!(listDesc.elementDesc() instanceof TopLevelFieldMap.FieldDesc.Variant)) {
            throw elementMismatch("a variant");
        }
        return new NestedList<>(this::createInnerVariant);
    }

    @Override
    public List<PqFile> files() {
        if (!(listDesc.elementDesc() instanceof TopLevelFieldMap.FieldDesc.Struct struct) || !struct.schema().isFile()) {
            throw elementMismatch("a file");
        }
        return new NestedList<>(this::createInnerFile);
    }

    // ==================== Internal: Element Access ====================

    private Object getLeafValue(int index) {
        int projCol = listDesc.firstLeafProjCol();
        int valueIdx = start + index;
        if (batch.isLeafNull(projCol, valueIdx)) {
            return null;
        }
        return batch.decodeLeaf(projCol, valueIdx);
    }

    /// The element flyweight for a group element, chosen as [TopLevelFieldMap] chose the
    /// element's descriptor: a variant, list or map by the group's annotation, a [PqFile] for
    /// a `FILE` group when `decode`, and a struct for any other group.
    private Object createInnerGroup(SchemaNode.GroupNode group, int index, boolean decode) {
        if (decode && group.isFile()) {
            return createInnerFile(index);
        } else if (group.isVariant()) {
            return createInnerVariant(index);
        } else if (group.isList()) {
            return createInnerGenericList(index);
        } else if (group.isMap()) {
            return createInnerMap(index);
        }
        return createInnerStruct(index);
    }

    // ==================== Internal: Inner List/Struct Creation ====================

    private PqStructImpl createInnerStruct(int index) {
        int valueIdx = start + index;
        TopLevelFieldMap.FieldDesc elementDesc = listDesc.elementDesc();
        if (!(elementDesc instanceof TopLevelFieldMap.FieldDesc.Struct structDesc)) {
            throw elementMismatch("a struct");
        }
        if (batch.isNull(structDesc, valueIdx)) {
            return null;
        }
        return new PqStructImpl(batch, structDesc, valueIdx);
    }

    private boolean isFileElement() {
        return elementSchema instanceof SchemaNode.GroupNode group && group.isFile();
    }

    private PqFile createInnerFile(int index) {
        PqStructImpl group = createInnerStruct(index);
        return group == null ? null
                : FileValues.read(group, (TopLevelFieldMap.FieldDesc.Struct) listDesc.elementDesc(), batch);
    }

    private PqList createInnerGenericList(int index) {
        if (!(listDesc.elementDesc() instanceof ListOf innerListDesc)) {
            throw elementMismatch("a list");
        }
        return createGenericList(batch, innerListDesc, start + index);
    }

    private PqMap createInnerMap(int index) {
        if (!(listDesc.elementDesc() instanceof TopLevelFieldMap.FieldDesc.MapOf innerMapDesc)) {
            throw elementMismatch("a map");
        }
        return PqMapImpl.create(batch, innerMapDesc, start + index);
    }

    private PqVariant createInnerVariant(int index) {
        TopLevelFieldMap.FieldDesc elementDesc = listDesc.elementDesc();
        if (!(elementDesc instanceof TopLevelFieldMap.FieldDesc.Variant variantDesc)) {
            throw elementMismatch("a variant");
        }
        if (variantDesc.root().typed() != null) {
            // No fixture exercises a shredded variant in a list yet (hardwood#467), so such a
            // read is refused rather than returned untested.
            throw new UnsupportedOperationException(
                    "Shredded Variant inside a list element is not yet supported");
        }
        int valueIdx = start + index;
        if (batch.isLeafNull(variantDesc.metadataCol(), valueIdx)) {
            return null;
        }
        // unshredded, so no reassembler is needed
        return VariantValues.read(variantDesc, batch, valueIdx, null, batch.fileName);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("[");
        int n = size();
        for (int i = 0; i < n; i++) {
            if (i > 0) sb.append(", ");
            // A FILE element renders as its stored fields, so an invalid reference does not throw.
            FlyweightFormatter.appendValue(sb, isFileElement() ? getRaw(i) : get(i));
        }
        sb.append(']');
        return sb.toString();
    }

    // ==================== Internal: Bounds Check ====================

    private void checkBounds(int index) {
        if (index < 0 || index >= size()) {
            throw outOfRange(index);
        }
    }

    private IndexOutOfBoundsException outOfRange(int index) {
        return RowMistakes.index(batch.fileName, index, size(), listDesc.path());
    }

    // ==================== Internal: Lazy List Views ====================

    /// Lazy [List] view over a leaf column's elements. `reader` is handed the
    /// element's position in the leaf column and reads it out of the column array
    /// itself, so an accessor that returns a decoded type decodes straight from the
    /// stored primitive.
    private final class LeafList<T> extends AbstractList<T> {
        private final IntFunction<T> reader;

        LeafList(IntFunction<T> reader) {
            this.reader = reader;
        }

        @Override
        public int size() {
            return end - start;
        }

        @Override
        public T get(int index) {
            if (index < 0 || index >= end - start) {
                throw outOfRange(index);
            }
            int pos = start + index;
            if (batch.isLeafNull(listDesc.firstLeafProjCol(), pos)) {
                return null;
            }
            return reader.apply(pos);
        }
    }

    /// Lazy [List] view over nested elements (structs / inner lists / maps /
    /// variants). `get(int)` defers to a per-element flyweight factory.
    private final class NestedList<T> extends AbstractList<T> {
        private final IntFunction<T> creator;

        NestedList(IntFunction<T> creator) {
            this.creator = creator;
        }

        @Override
        public int size() {
            return end - start;
        }

        @Override
        public T get(int index) {
            if (index < 0 || index >= end - start) {
                throw outOfRange(index);
            }
            return creator.apply(index);
        }
    }
}
