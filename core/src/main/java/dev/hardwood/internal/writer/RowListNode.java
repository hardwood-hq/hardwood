/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

import dev.hardwood.Validity;
import dev.hardwood.internal.conversion.RejectedRecordException;
import dev.hardwood.internal.schema.FiniteVectors;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqVariant;
import dev.hardwood.writer.ColumnBatch;
import dev.hardwood.writer.ListBuilder;
import dev.hardwood.writer.MapBuilder;
import dev.hardwood.writer.StructBuilder;

/// A `LIST` group in the row-oriented layer's plan, and the [ListBuilder] its scope hands to
/// the caller. The element it appends to is the list's logical element — the child of the
/// synthetic `repeated` group — which the caller never names.
final class RowListNode extends RowRepeatedNode implements ListBuilder {

    private final RowNode element;

    /// The length of each vector of a `FINITE_VECTOR` group, [FiniteVectors#NONE] for a `LIST`.
    private final int vectorLength;

    RowListNode(String path, boolean optional, RowNode element, int vectorLength) {
        super(path, optional);
        this.element = element;
        this.vectorLength = vectorLength;
    }

    /// Rejects the record where a `FINITE_VECTOR` closes with another number of elements than its
    /// length, before the instance is staged, as a value the element refuses is.
    @Override
    void endScope() {
        if (vectorLength != FiniteVectors.NONE && pendingEntries() != vectorLength) {
            throw new RejectedRecordException(path, "FINITE_VECTOR group " + path + " holds " + pendingEntries()
                    + " elements; every non-null vector holds exactly " + vectorLength);
        }
        super.endScope();
    }

    @Override
    void truncateEntries(int mark) {
        element.truncate(mark);
    }

    @Override
    void collect(RowPlan.Nodes nodes, boolean beneathRepeated) {
        nodes.addRepeated(this, beneathRepeated);
        element.collect(nodes, true);
    }

    @Override
    void fill(ColumnBatch batch) {
        Validity validity = validity();
        if (validity == null) {
            batch.list(path, offsets());
        }
        else {
            batch.list(path, offsets(), validity);
        }
    }

    @Override
    String kind() {
        return "LIST group";
    }

    // ==================== ListBuilder ====================

    @Override
    public ListBuilder addInt(int value) {
        leaf("addInt").setInt("addInt", value);
        return counted();
    }

    @Override
    public ListBuilder addLong(long value) {
        leaf("addLong").setLong("addLong", value);
        return counted();
    }

    @Override
    public ListBuilder addFloat(float value) {
        leaf("addFloat").setFloat("addFloat", value);
        return counted();
    }

    @Override
    public ListBuilder addDouble(double value) {
        leaf("addDouble").setDouble("addDouble", value);
        return counted();
    }

    @Override
    public ListBuilder addBoolean(boolean value) {
        leaf("addBoolean").setBoolean("addBoolean", value);
        return counted();
    }

    @Override
    public ListBuilder addInts(int... values) {
        return addAll(leaf("addInts")::setInts, "addInts", requireArray(values, "addInts"), values.length);
    }

    @Override
    public ListBuilder addLongs(long... values) {
        return addAll(leaf("addLongs")::setLongs, "addLongs", requireArray(values, "addLongs"), values.length);
    }

    @Override
    public ListBuilder addFloats(float... values) {
        return addAll(leaf("addFloats")::setFloats, "addFloats", requireArray(values, "addFloats"), values.length);
    }

    @Override
    public ListBuilder addDoubles(double... values) {
        return addAll(leaf("addDoubles")::setDoubles, "addDoubles", requireArray(values, "addDoubles"), values.length);
    }

    @Override
    public ListBuilder addBooleans(boolean... values) {
        return addAll(leaf("addBooleans")::setBooleans, "addBooleans", requireArray(values, "addBooleans"), values.length);
    }

    @Override
    public ListBuilder addString(String value) {
        leaf("addString").setString("addString", value);
        return counted();
    }

    @Override
    public ListBuilder addBinary(byte[] value) {
        leaf("addBinary").setBinary("addBinary", value);
        return counted();
    }

    @Override
    public ListBuilder addDate(LocalDate value) {
        leaf("addDate").setDate("addDate", value);
        return counted();
    }

    @Override
    public ListBuilder addTime(LocalTime value) {
        leaf("addTime").setTime("addTime", value);
        return counted();
    }

    @Override
    public ListBuilder addTimestamp(Instant value) {
        leaf("addTimestamp").setTimestamp("addTimestamp", value);
        return counted();
    }

    @Override
    public ListBuilder addLocalTimestamp(LocalDateTime value) {
        leaf("addLocalTimestamp").setLocalTimestamp("addLocalTimestamp", value);
        return counted();
    }

    @Override
    public ListBuilder addDecimal(BigDecimal value) {
        leaf("addDecimal").setDecimal("addDecimal", value);
        return counted();
    }

    @Override
    public ListBuilder addUuid(UUID value) {
        leaf("addUuid").setUuid("addUuid", value);
        return counted();
    }

    @Override
    public ListBuilder addInterval(PqInterval value) {
        leaf("addInterval").setInterval("addInterval", value);
        return counted();
    }

    @Override
    public ListBuilder addNull() {
        ensureActive();
        element.appendNullInstance();
        return counted();
    }

    @Override
    public ListBuilder addStruct(Consumer<StructBuilder> filler) {
        ensureActive();
        if (!(element instanceof RowStructNode struct) || struct.isFile() || struct.isVariant()) {
            throw wrongVerb("addStruct", "a struct element");
        }
        struct.stageInstance(filler);
        return counted();
    }

    @Override
    public ListBuilder addFile(PqFile value) {
        ensureActive();
        if (!(element instanceof RowStructNode group) || !group.isFile()) {
            throw wrongVerb("addFile", "a FILE element");
        }
        if (value == null) {
            group.appendNullInstance();
        }
        else {
            group.writeFile(value);
        }
        return counted();
    }

    @Override
    public ListBuilder addVariant(PqVariant value) {
        ensureActive();
        if (!(element instanceof RowStructNode group) || !group.isVariant()) {
            throw wrongVerb("addVariant", "a VARIANT element");
        }
        if (value == null) {
            group.appendNullInstance();
        }
        else {
            group.writeVariant(value);
        }
        return counted();
    }

    @Override
    public ListBuilder addList(Consumer<ListBuilder> filler) {
        ensureActive();
        if (!(element instanceof RowListNode list)) {
            throw wrongVerb("addList", "a LIST element");
        }
        list.stageInstance(filler, list);
        return counted();
    }

    @Override
    public ListBuilder addMap(Consumer<MapBuilder> filler) {
        ensureActive();
        if (!(element instanceof RowMapNode map)) {
            throw wrongVerb("addMap", "a MAP element");
        }
        map.stageInstance(filler, map);
        return counted();
    }

    @Override
    public ListBuilder addValue(Object value) {
        ensureActive();
        element.writeValue("addValue", value);
        return counted();
    }

    /// A LIST group takes a [PqList], whose elements are copied in order, each written as the
    /// element its form names.
    @Override
    void writeValue(Object value) {
        if (value == null) {
            appendNullInstance();
            return;
        }
        if (!(value instanceof PqList source)) {
            throw wrongValue(value, "a PqList");
        }
        stageInstance(this::copyElements, source);
    }

    private void copyElements(PqList source) {
        for (int i = 0; i < source.size(); i++) {
            element.writeValue(source.get(i));
            countEntry();
        }
    }

    /// Stages the `count` elements of `values` through the leaf's bulk `setter`. If one of them is
    /// rejected, those before it are taken back.
    private <T> ListBuilder addAll(BiConsumer<String, T> setter, String verb, T values, int count) {
        int mark = element.instanceCount();
        try {
            setter.accept(verb, values);
        }
        catch (RejectedRecordException e) {
            element.truncate(mark);
            throw e;
        }
        countEntries(count);
        return this;
    }

    private ListBuilder counted() {
        countEntry();
        return this;
    }

    /// The array a bulk append was given, which must not be `null`: an array has no way to
    /// hold a null entry, and a null list is the list left unset.
    private <T> T requireArray(T values, String verb) {
        if (values == null) {
            throw new NullPointerException(verb + " on list " + path
                    + " was given a null array; append a null element with addNull");
        }
        return values;
    }

    private RowLeafNode leaf(String verb) {
        ensureActive();
        if (!(element instanceof RowLeafNode leafNode)) {
            throw wrongVerb(verb, "a leaf element");
        }
        return leafNode;
    }

    private IllegalArgumentException wrongVerb(String verb, String expected) {
        return new IllegalArgumentException("The element of list " + path + " is a " + element.kind()
                + "; " + verb + " applies to " + expected);
    }
}
