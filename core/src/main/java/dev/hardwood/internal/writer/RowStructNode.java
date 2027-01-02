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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

import dev.hardwood.Validity;
import dev.hardwood.internal.conversion.RejectedRecordException;
import dev.hardwood.internal.reader.row.PqFileImpl;
import dev.hardwood.internal.schema.FileReferences;
import dev.hardwood.internal.util.StringToIntMap;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.writer.ColumnBatch;
import dev.hardwood.writer.ListBuilder;
import dev.hardwood.writer.MapBuilder;
import dev.hardwood.writer.StructBuilder;

/// A struct group in the row-oriented layer's plan, and the [StructBuilder] its scope hands
/// to the caller. The record itself is one of these.
///
/// An `OPTIONAL` struct owns a [NullMaskStage] carrying one bit per instance; a `REQUIRED`
/// one has no bit to carry and owns none.
final class RowStructNode extends RowNode implements StructBuilder {

    private final RowNode[] children;

    /// The [#children] that are leaves, and those that are not. Closing a scope looks at every
    /// field of every instance, and keeping the leaves apart spares them the virtual call.
    private final RowLeafNode[] leaves;
    private final RowNode[] groups;

    /// The field name at each child index, in schema order: what the by-index setters address
    /// and [#byName] is built from.
    private final String[] fieldNames;

    /// Field name to child index. The by-name surface is a boundary that resolves to an index
    /// and then does exactly what the by-index one does, so the resolution runs once per field
    /// per record — which a `Map<String, Integer>` would make an unboxing per call. An
    /// open-addressed, primitive-valued map, which compares a name by equality and returns a
    /// negative index for a name the struct does not have.
    private final StringToIntMap byName;

    /// Per-instance nulls of an `OPTIONAL` struct, or `null` when the struct is `REQUIRED`.
    private final NullMaskStage nulls;

    /// Instances staged so far, the one whose scope is open included. A child holds an entry for
    /// each of them, but for the fields the open scope has not set, which hold one less.
    private int count;

    /// Whether this is a `FILE` group, which only [#setFile] fills.
    private final boolean file;

    /// Whether this is a `VARIANT` group, which [#setVariant] also fills from a [PqVariant].
    private final boolean variant;

    private boolean active;

    RowStructNode(String path, RowNode[] children, String[] fieldNames, boolean nullable, boolean file, boolean variant) {
        super(path);
        this.children = children;
        this.file = file;
        this.variant = variant;
        this.fieldNames = fieldNames;
        this.byName = new StringToIntMap(fieldNames.length);
        for (int i = 0; i < fieldNames.length; i++) {
            // Two fields of one name would make the by-name surface ambiguous, and the index
            // the loser resolves to unreachable. Caught while the map is built rather than by
            // a separate pass, because a collision is exactly what building it detects.
            if (byName.get(fieldNames[i]) >= 0) {
                throw new UnsupportedOperationException(
                        "Schema has two fields named '" + fieldNames[i] + "' under " + describe());
            }
            byName.put(fieldNames[i], i);
        }
        List<RowLeafNode> leafChildren = new ArrayList<>();
        List<RowNode> groupChildren = new ArrayList<>();
        for (RowNode child : children) {
            if (child instanceof RowLeafNode leaf) {
                leafChildren.add(leaf);
            }
            else {
                groupChildren.add(child);
            }
        }
        this.leaves = leafChildren.toArray(new RowLeafNode[0]);
        this.groups = groupChildren.toArray(new RowNode[0]);
        this.nulls = nullable ? new NullMaskStage() : null;
    }

    NullMaskStage nulls() {
        return nulls;
    }

    @Override
    int instanceCount() {
        return count;
    }

    /// Stages one present instance, whose fields `filler` sets. If the filler or the closing of
    /// the scope throws, nothing of the instance stays staged.
    void stageInstance(Consumer<StructBuilder> filler) {
        int mark = count;
        beginScope();
        try {
            filler.accept(this);
            endScope();
        }
        catch (Throwable t) {
            truncate(mark);
            throw t;
        }
    }

    /// Opens this struct's scope for one present instance.
    private void beginScope() {
        if (active) {
            throw reenteredScope();
        }
        active = true;
        appendInstance(false);
    }

    private void appendInstance(boolean isNull) {
        count++;
        if (nulls != null) {
            nulls.append(isNull);
        }
    }

    /// Closes the scope, resolving every field the caller left unset.
    private void endScope() {
        active = false;
        for (RowLeafNode leaf : leaves) {
            if (leaf.instanceCount() < count) {
                leaf.appendNullInstance();
            }
        }
        for (RowNode group : groups) {
            if (group.instanceCount() < count) {
                group.appendNullInstance();
            }
        }
    }

    @Override
    void truncate(int mark) {
        active = false;
        count = mark;
        if (nulls != null) {
            nulls.truncate(mark);
        }
        for (RowNode child : children) {
            child.truncate(mark);
        }
    }

    void reset() {
        count = 0;
        if (nulls != null) {
            nulls.reset();
        }
    }

    @Override
    void appendNullInstance() {
        if (active) {
            throw reenteredScope();
        }
        if (nulls == null) {
            throw requiredField();
        }
        appendAbsentInstance();
    }

    @Override
    void appendAbsentInstance() {
        appendInstance(true);
        for (RowNode child : children) {
            child.appendAbsentInstance();
        }
    }

    @Override
    void collect(RowPlan.Nodes nodes, boolean beneathRepeated) {
        nodes.structs().add(this);
        for (RowNode child : children) {
            child.collect(nodes, beneathRepeated);
        }
    }

    @Override
    void fill(ColumnBatch batch) {
        if (nulls == null) {
            return;
        }
        Validity validity = nulls.validity();
        if (validity != null) {
            batch.struct(path, validity);
        }
    }

    @Override
    String kind() {
        return file ? "FILE group" : variant ? "VARIANT group" : "struct group";
    }

    boolean isFile() {
        return file;
    }

    boolean isVariant() {
        return variant;
    }

    /// Writes one present instance of this `FILE` group: each field `value` sets to its child,
    /// every other child null. `value` may be any [PqFile] implementation, so it is checked
    /// against the format's rules here, and every child it needs is resolved before the scope
    /// opens, so a value this group cannot hold leaves nothing appended. Each accessor is read
    /// once, an empty string counting as not set.
    void writeFile(PqFile value) {
        String uriValue = textOrNull(value.uri());
        boolean offsetSet = value.hasOffset();
        long offsetValue = offsetSet ? value.offset() : 0;
        boolean sizeSet = value.hasSize();
        long sizeValue = sizeSet ? value.size() : 0;
        String contentTypeValue = textOrNull(value.contentType());
        String checksumValue = textOrNull(value.checksum());
        // The stage keeps a reference until the record is written; a PqFileImpl never modifies its
        // bytes, so they need no copy.
        byte[] inlineBytes = value instanceof PqFileImpl impl ? impl.sharedInline() : value.inline();
        String violation = FileReferences.violation(inlineBytes != null, uriValue != null, offsetSet, offsetValue,
                sizeSet, sizeValue);
        if (violation == null && checksumValue != null) {
            violation = FileReferences.checksumViolation(checksumValue);
        }
        if (violation != null) {
            throw new RejectedRecordException(path, "FILE group " + path + " value is invalid: " + violation);
        }
        int uri = fileChild(FileReferences.Child.URI, uriValue != null);
        int offset = fileChild(FileReferences.Child.OFFSET, offsetSet);
        int size = fileChild(FileReferences.Child.SIZE, sizeSet);
        int contentType = fileChild(FileReferences.Child.CONTENT_TYPE, contentTypeValue != null);
        int checksum = fileChild(FileReferences.Child.CHECKSUM, checksumValue != null);
        int inline = fileChild(FileReferences.Child.INLINE, inlineBytes != null);
        stageInstance(group -> {
            if (uri >= 0) {
                fileLeaf(uri).setString("setFile", uriValue);
            }
            if (offset >= 0) {
                fileLeaf(offset).setLong("setFile", offsetValue);
            }
            if (size >= 0) {
                fileLeaf(size).setLong("setFile", sizeValue);
            }
            if (contentType >= 0) {
                fileLeaf(contentType).setString("setFile", contentTypeValue);
            }
            if (checksum >= 0) {
                fileLeaf(checksum).setString("setFile", checksumValue);
            }
            if (inline >= 0) {
                fileLeaf(inline).setBinary("setFile", inlineBytes);
            }
        });
    }

    /// Writes one present instance of this `VARIANT` group: the Variant's `metadata()` bytes
    /// into the `metadata` child and its `value()` bytes into the `value` child, as they are.
    /// Both children are resolved before the scope opens, so a group missing either leaves
    /// nothing appended.
    void writeVariant(PqVariant val) {
        int metadataIdx = byName.get("metadata");
        if (metadataIdx < 0) {
            throw new RejectedRecordException(path, "VARIANT group " + path + " has no 'metadata' child");
        }
        int valueIdx = byName.get("value");
        if (valueIdx < 0) {
            throw new RejectedRecordException(path, "VARIANT group " + path + " has no 'value' child");
        }

        beginScope();
        fileLeaf(metadataIdx).setBinary("setVariant", val.metadata());
        fileLeaf(valueIdx).setBinary("setVariant", val.value());
        endScope();
    }

    private static String textOrNull(String value) {
        return value == null || value.isEmpty() ? null : value;
    }

    /// The index of the child holding `child`, `-1` when the value leaves it unset.
    private int fileChild(FileReferences.Child child, boolean valueSets) {
        if (!valueSets) {
            return -1;
        }
        int index = byName.get(child.fieldName());
        if (index < 0) {
            throw new RejectedRecordException(path, "FILE group " + path + " has no '" + child.fieldName()
                    + "' child, which the value sets");
        }
        return index;
    }

    private RowLeafNode fileLeaf(int childIndex) {
        return (RowLeafNode) children[childIndex];
    }

    // ==================== StructBuilder ====================

    @Override
    public StructBuilder setInt(String name, int value) {
        leaf(name, "setInt").setInt("setInt", value);
        return this;
    }

    @Override
    public StructBuilder setLong(String name, long value) {
        leaf(name, "setLong").setLong("setLong", value);
        return this;
    }

    @Override
    public StructBuilder setFloat(String name, float value) {
        leaf(name, "setFloat").setFloat("setFloat", value);
        return this;
    }

    @Override
    public StructBuilder setDouble(String name, double value) {
        leaf(name, "setDouble").setDouble("setDouble", value);
        return this;
    }

    @Override
    public StructBuilder setBoolean(String name, boolean value) {
        leaf(name, "setBoolean").setBoolean("setBoolean", value);
        return this;
    }

    @Override
    public StructBuilder setString(String name, String value) {
        leaf(name, "setString").setString("setString", value);
        return this;
    }

    @Override
    public StructBuilder setBinary(String name, byte[] value) {
        leaf(name, "setBinary").setBinary("setBinary", value);
        return this;
    }

    @Override
    public StructBuilder setDate(String name, LocalDate value) {
        leaf(name, "setDate").setDate("setDate", value);
        return this;
    }

    @Override
    public StructBuilder setTime(String name, LocalTime value) {
        leaf(name, "setTime").setTime("setTime", value);
        return this;
    }

    @Override
    public StructBuilder setTimestamp(String name, Instant value) {
        leaf(name, "setTimestamp").setTimestamp("setTimestamp", value);
        return this;
    }

    @Override
    public StructBuilder setLocalTimestamp(String name, LocalDateTime value) {
        leaf(name, "setLocalTimestamp").setLocalTimestamp("setLocalTimestamp", value);
        return this;
    }

    @Override
    public StructBuilder setDecimal(String name, BigDecimal value) {
        leaf(name, "setDecimal").setDecimal("setDecimal", value);
        return this;
    }

    @Override
    public StructBuilder setUuid(String name, UUID value) {
        leaf(name, "setUuid").setUuid("setUuid", value);
        return this;
    }

    @Override
    public StructBuilder setInterval(String name, PqInterval value) {
        leaf(name, "setInterval").setInterval("setInterval", value);
        return this;
    }

    @Override
    public StructBuilder setNull(String name) {
        unsetChild(indexOf(name)).appendNullInstance();
        return this;
    }

    @Override
    public StructBuilder setValue(String name, Object value) {
        unsetChild(indexOf(name)).writeValue(value);
        return this;
    }

    @Override
    public StructBuilder setStruct(String name, Consumer<StructBuilder> filler) {
        return fillStruct(unsetChild(indexOf(name)), filler);
    }

    @Override
    public StructBuilder setFile(String name, PqFile value) {
        return fillFile(unsetChild(indexOf(name)), value);
    }

    @Override
    public StructBuilder setVariant(String name, PqVariant value) {
        return fillVariant(unsetChild(indexOf(name)), value);
    }

    @Override
    public StructBuilder setList(String name, Consumer<ListBuilder> filler) {
        return fillList(unsetChild(indexOf(name)), filler);
    }

    @Override
    public StructBuilder setMap(String name, Consumer<MapBuilder> filler) {
        return fillMap(unsetChild(indexOf(name)), filler);
    }

    // ==================== StructBuilder, by index ====================

    @Override
    public int getFieldCount() {
        checkActive();
        return children.length;
    }

    @Override
    public String getFieldName(int fieldIndex) {
        checkActive();
        return fieldNames[checkIndex(fieldIndex)];
    }

    @Override
    public StructBuilder setInt(int fieldIndex, int value) {
        leaf(fieldIndex, "setInt").setInt("setInt", value);
        return this;
    }

    @Override
    public StructBuilder setLong(int fieldIndex, long value) {
        leaf(fieldIndex, "setLong").setLong("setLong", value);
        return this;
    }

    @Override
    public StructBuilder setFloat(int fieldIndex, float value) {
        leaf(fieldIndex, "setFloat").setFloat("setFloat", value);
        return this;
    }

    @Override
    public StructBuilder setDouble(int fieldIndex, double value) {
        leaf(fieldIndex, "setDouble").setDouble("setDouble", value);
        return this;
    }

    @Override
    public StructBuilder setBoolean(int fieldIndex, boolean value) {
        leaf(fieldIndex, "setBoolean").setBoolean("setBoolean", value);
        return this;
    }

    @Override
    public StructBuilder setString(int fieldIndex, String value) {
        leaf(fieldIndex, "setString").setString("setString", value);
        return this;
    }

    @Override
    public StructBuilder setBinary(int fieldIndex, byte[] value) {
        leaf(fieldIndex, "setBinary").setBinary("setBinary", value);
        return this;
    }

    @Override
    public StructBuilder setDate(int fieldIndex, LocalDate value) {
        leaf(fieldIndex, "setDate").setDate("setDate", value);
        return this;
    }

    @Override
    public StructBuilder setTime(int fieldIndex, LocalTime value) {
        leaf(fieldIndex, "setTime").setTime("setTime", value);
        return this;
    }

    @Override
    public StructBuilder setTimestamp(int fieldIndex, Instant value) {
        leaf(fieldIndex, "setTimestamp").setTimestamp("setTimestamp", value);
        return this;
    }

    @Override
    public StructBuilder setLocalTimestamp(int fieldIndex, LocalDateTime value) {
        leaf(fieldIndex, "setLocalTimestamp").setLocalTimestamp("setLocalTimestamp", value);
        return this;
    }

    @Override
    public StructBuilder setDecimal(int fieldIndex, BigDecimal value) {
        leaf(fieldIndex, "setDecimal").setDecimal("setDecimal", value);
        return this;
    }

    @Override
    public StructBuilder setUuid(int fieldIndex, UUID value) {
        leaf(fieldIndex, "setUuid").setUuid("setUuid", value);
        return this;
    }

    @Override
    public StructBuilder setInterval(int fieldIndex, PqInterval value) {
        leaf(fieldIndex, "setInterval").setInterval("setInterval", value);
        return this;
    }

    @Override
    public StructBuilder setNull(int fieldIndex) {
        unsetChild(indexOf(fieldIndex)).appendNullInstance();
        return this;
    }

    @Override
    public StructBuilder setValue(int fieldIndex, Object value) {
        unsetChild(indexOf(fieldIndex)).writeValue(value);
        return this;
    }

    @Override
    public StructBuilder setStruct(int fieldIndex, Consumer<StructBuilder> filler) {
        return fillStruct(unsetChild(indexOf(fieldIndex)), filler);
    }

    @Override
    public StructBuilder setFile(int fieldIndex, PqFile value) {
        return fillFile(unsetChild(indexOf(fieldIndex)), value);
    }

    @Override
    public StructBuilder setVariant(int fieldIndex, PqVariant value) {
        return fillVariant(unsetChild(indexOf(fieldIndex)), value);
    }

    @Override
    public StructBuilder setList(int fieldIndex, Consumer<ListBuilder> filler) {
        return fillList(unsetChild(indexOf(fieldIndex)), filler);
    }

    @Override
    public StructBuilder setMap(int fieldIndex, Consumer<MapBuilder> filler) {
        return fillMap(unsetChild(indexOf(fieldIndex)), filler);
    }

    // ==================== Runtime-typed values ====================

    /// A FILE group takes a [PqFile], a VARIANT group a [PqVariant]; any other struct a
    /// [PqStruct], whose fields are copied into this struct's by name.
    @Override
    void writeValue(Object value) {
        if (value == null) {
            appendNullInstance();
        }
        else if (variant) {
            if (!(value instanceof PqVariant pqVariant)) {
                throw wrongValue(value, "a PqVariant");
            }
            writeVariant(pqVariant);
        }
        else if (file) {
            if (!(value instanceof PqFile pqFile)) {
                throw wrongValue(value, "a PqFile");
            }
            writeFile(pqFile);
        }
        else {
            if (!(value instanceof PqStruct source)) {
                throw wrongValue(value, "a PqStruct");
            }
            stageInstance(struct -> copyFields(source));
        }
    }

    /// Sets each of this struct's fields from the field of `source` with the same name, leaving
    /// a field `source` does not have unset, so it is written as null or fails the record if it
    /// is `REQUIRED`. A field of `source` this struct does not declare is not written.
    ///
    /// @throws IllegalArgumentException if a field this struct declares is the name of more than
    ///         one field of `source`
    private void copyFields(PqStruct source) {
        if (declaresSameFields(source)) {
            // The row layer requires sibling names to be unique, so a source naming the same
            // fields in the same order holds each of them once, at this struct's position.
            for (int c = 0; c < children.length; c++) {
                setValue(c, source.getValue(c));
            }
            return;
        }
        Map<String, Integer> sourceFields = new HashMap<>();
        for (int i = 0; i < source.getFieldCount(); i++) {
            // A name that occurs twice maps to -1, which a lookup below rejects.
            sourceFields.merge(source.getFieldName(i), i, (first, second) -> -1);
        }
        for (int c = 0; c < children.length; c++) {
            Integer sourceIndex = sourceFields.get(fieldNames[c]);
            if (sourceIndex == null) {
                continue;
            }
            if (sourceIndex < 0) {
                throw new IllegalArgumentException("Field " + children[c].path + " cannot be copied: the struct "
                        + "it is copied from has more than one field named '" + fieldNames[c] + "'");
            }
            setValue(c, source.getValue(sourceIndex));
        }
    }

    /// Whether `source` has this struct's fields, by name, in this struct's order and no others:
    /// the case of a struct copied into the schema it was read from, which needs no lookup.
    private boolean declaresSameFields(PqStruct source) {
        if (source.getFieldCount() != children.length) {
            return false;
        }
        for (int c = 0; c < children.length; c++) {
            if (!fieldNames[c].equals(source.getFieldName(c))) {
                return false;
            }
        }
        return true;
    }

    // ==================== Nested scopes ====================

    private StructBuilder fillStruct(RowNode child, Consumer<StructBuilder> filler) {
        if (!(child instanceof RowStructNode struct) || struct.file) {
            throw wrongVerb(child, "setStruct", "a struct group");
        }
        struct.stageInstance(filler);
        return this;
    }

    private StructBuilder fillFile(RowNode child, PqFile value) {
        if (!(child instanceof RowStructNode group) || !group.file) {
            throw wrongVerb(child, "setFile", "a FILE group");
        }
        if (value == null) {
            group.appendNullInstance();
        }
        else {
            group.writeFile(value);
        }
        return this;
    }

    private StructBuilder fillVariant(RowNode child, PqVariant value) {
        if (!(child instanceof RowStructNode group) || !group.variant) {
            throw wrongVerb(child, "setVariant", "a VARIANT group");
        }

        if (value == null) {
            group.appendNullInstance();
        }
        else {
            group.writeVariant(value);
        }
        return this;
    }

    private StructBuilder fillList(RowNode child, Consumer<ListBuilder> filler) {
        if (!(child instanceof RowListNode list)) {
            throw wrongVerb(child, "setList", "a LIST group");
        }
        list.stageInstance(filler, list);
        return this;
    }

    private StructBuilder fillMap(RowNode child, Consumer<MapBuilder> filler) {
        if (!(child instanceof RowMapNode map)) {
            throw wrongVerb(child, "setMap", "a MAP group");
        }
        map.stageInstance(filler, map);
        return this;
    }

    // ==================== Resolution ====================

    private RowLeafNode leaf(String fieldName, String setter) {
        return leafAt(indexOf(fieldName), setter);
    }

    private RowLeafNode leaf(int fieldIndex, String setter) {
        return leafAt(indexOf(fieldIndex), setter);
    }

    private RowLeafNode leafAt(int childIndex, String setter) {
        RowNode child = children[childIndex];
        if (!(child instanceof RowLeafNode leafNode)) {
            throw wrongVerb(child, setter, "a leaf field");
        }
        if (leafNode.instanceCount() == count) {
            throw alreadySet(leafNode);
        }
        return leafNode;
    }

    /// The child at `childIndex`, rejecting one the active scope has already set. Whether a
    /// field is set is read off its staging, so a call that is rejected, and so stages nothing,
    /// leaves its field unset.
    private RowNode unsetChild(int childIndex) {
        RowNode child = children[childIndex];
        if (child.instanceCount() == count) {
            throw alreadySet(child);
        }
        return child;
    }

    private static IllegalArgumentException alreadySet(RowNode child) {
        return new IllegalArgumentException("Field " + child.path + " is already set in this record");
    }

    /// Resolves a field name against this struct, rejecting an unknown name and any use after
    /// the scope has ended.
    private int indexOf(String fieldName) {
        checkActive();
        if (fieldName == null) {
            throw new NullPointerException("Field name must not be null in " + describe());
        }
        int index = byName.get(fieldName);
        if (index < 0) {
            throw new IllegalArgumentException("No field named '" + fieldName + "' in " + describe()
                    + "; it has " + String.join(", ", fieldNames));
        }
        return index;
    }

    /// The by-index counterpart of [#indexOf(String)], rejecting an out-of-range position where
    /// that one rejects an unknown name.
    private int indexOf(int fieldIndex) {
        checkActive();
        return checkIndex(fieldIndex);
    }

    private int checkIndex(int fieldIndex) {
        if (fieldIndex < 0 || fieldIndex >= children.length) {
            throw new IndexOutOfBoundsException("Field index " + fieldIndex + " is out of bounds for "
                    + describe() + ", which has " + children.length + " fields");
        }
        return fieldIndex;
    }

    private void checkActive() {
        if (!active) {
            throw new IllegalStateException("This builder's scope has ended; a builder is only valid "
                    + "inside the lambda it was passed to");
        }
    }

    private IllegalArgumentException wrongVerb(RowNode child, String setter, String expected) {
        return new IllegalArgumentException("Field " + child.path + " is a " + child.kind()
                + "; " + setter + " applies to " + expected);
    }

    private String describe() {
        return path.isEmpty() ? "the record" : "struct " + path;
    }
}
