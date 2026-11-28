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
import java.util.function.Consumer;

import dev.hardwood.Validity;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqVariant;
import dev.hardwood.writer.ColumnBatch;
import dev.hardwood.writer.ListBuilder;
import dev.hardwood.writer.MapBuilder;
import dev.hardwood.writer.StructBuilder;

/// A `MAP` group in the row-oriented layer's plan, and both the [MapBuilder] its scope hands to
/// the caller and the [MapBuilder.ValueStage] an entry's key returns.
///
/// The key is the first field of the `key_value` group and the value the second, resolved by
/// position as the format and the reader resolve them. An entry is staged in two calls, so the
/// node carries whether a key awaits its value; being both builder and stage, it allocates
/// nothing per entry. The map's offsets drive both leaves, which is what the columnar API's
/// `map` setter records.
final class RowMapNode extends RowRepeatedNode implements MapBuilder, MapBuilder.ValueStage {

    private final RowNode key;

    /// The value field, or `null` for a map whose `key_value` group declares only a key.
    private final RowNode value;

    /// Whether a key has been staged whose value has not.
    private boolean valuePending;

    /// Whether a key's or value's filler is running, during which this builder takes no call.
    private boolean inEntryFiller;

    RowMapNode(String path, boolean optional, RowNode key, RowNode value) {
        super(path, optional);
        this.key = key;
        this.value = value;
    }

    @Override
    void truncateEntries(int mark) {
        valuePending = false;
        key.truncate(mark);
        if (value != null) {
            value.truncate(mark);
        }
    }

    @Override
    void collect(RowPlan.Nodes nodes, boolean beneathRepeated) {
        nodes.addRepeated(this, beneathRepeated);
        key.collect(nodes, true);
        if (value != null) {
            value.collect(nodes, true);
        }
    }

    @Override
    void fill(ColumnBatch batch) {
        Validity validity = validity();
        if (validity == null) {
            batch.map(path, offsets());
        }
        else {
            batch.map(path, offsets(), validity);
        }
    }

    @Override
    String kind() {
        return "MAP group";
    }

    @Override
    void beginScope() {
        super.beginScope();
        valuePending = false;
    }

    @Override
    void endScope() {
        if (valuePending) {
            throw new IllegalStateException("The last key of map " + path
                    + " has no value; every addXKey call takes exactly one value call, setNullValue for a null");
        }
        super.endScope();
    }

    /// A MAP group takes a [PqMap], whose entries are copied in order into the key and value.
    @Override
    void writeValue(Object source) {
        if (source == null) {
            appendNullInstance();
            return;
        }
        if (!(source instanceof PqMap map)) {
            throw wrongValue(source, "a PqMap");
        }
        stageInstance(this::copyEntries, map);
    }

    private void copyEntries(PqMap source) {
        for (PqMap.Entry entry : source.getEntries()) {
            key.writeValue(entry.getKey());
            if (value != null) {
                value.writeValue(entry.getValue());
            }
            countEntry();
        }
    }

    // ==================== MapBuilder ====================

    @Override
    public ValueStage addIntKey(int k) {
        keyLeaf("addIntKey").setInt("addIntKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addLongKey(long k) {
        keyLeaf("addLongKey").setLong("addLongKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addFloatKey(float k) {
        keyLeaf("addFloatKey").setFloat("addFloatKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addDoubleKey(double k) {
        keyLeaf("addDoubleKey").setDouble("addDoubleKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addBooleanKey(boolean k) {
        keyLeaf("addBooleanKey").setBoolean("addBooleanKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addStringKey(String k) {
        keyLeaf("addStringKey").setString("addStringKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addBinaryKey(byte[] k) {
        keyLeaf("addBinaryKey").setBinary("addBinaryKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addDateKey(LocalDate k) {
        keyLeaf("addDateKey").setDate("addDateKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addTimeKey(LocalTime k) {
        keyLeaf("addTimeKey").setTime("addTimeKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addTimestampKey(Instant k) {
        keyLeaf("addTimestampKey").setTimestamp("addTimestampKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addLocalTimestampKey(LocalDateTime k) {
        keyLeaf("addLocalTimestampKey").setLocalTimestamp("addLocalTimestampKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addDecimalKey(BigDecimal k) {
        keyLeaf("addDecimalKey").setDecimal("addDecimalKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addUuidKey(UUID k) {
        keyLeaf("addUuidKey").setUuid("addUuidKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addIntervalKey(PqInterval k) {
        keyLeaf("addIntervalKey").setInterval("addIntervalKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addFileKey(PqFile k) {
        startKey();
        writeFile(key, "addFileKey", k);
        return keyStaged();
    }

    @Override
    public ValueStage addStructKey(Consumer<StructBuilder> filler) {
        startKey();
        fillStruct(key, "addStructKey", filler);
        return keyStaged();
    }

    @Override
    public ValueStage addListKey(Consumer<ListBuilder> filler) {
        startKey();
        fillList(key, "addListKey", filler);
        return keyStaged();
    }

    @Override
    public ValueStage addMapKey(Consumer<MapBuilder> filler) {
        startKey();
        fillMap(key, "addMapKey", filler);
        return keyStaged();
    }

    @Override
    public ValueStage addKey(Object k) {
        startKey();
        key.writeValue("addKey", k);
        return keyStaged();
    }

    // ==================== ValueStage ====================

    @Override
    public MapBuilder setIntValue(int v) {
        valueLeaf("setIntValue").setInt("setIntValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setLongValue(long v) {
        valueLeaf("setLongValue").setLong("setLongValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setFloatValue(float v) {
        valueLeaf("setFloatValue").setFloat("setFloatValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setDoubleValue(double v) {
        valueLeaf("setDoubleValue").setDouble("setDoubleValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setBooleanValue(boolean v) {
        valueLeaf("setBooleanValue").setBoolean("setBooleanValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setStringValue(String v) {
        valueLeaf("setStringValue").setString("setStringValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setBinaryValue(byte[] v) {
        valueLeaf("setBinaryValue").setBinary("setBinaryValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setDateValue(LocalDate v) {
        valueLeaf("setDateValue").setDate("setDateValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setTimeValue(LocalTime v) {
        valueLeaf("setTimeValue").setTime("setTimeValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setTimestampValue(Instant v) {
        valueLeaf("setTimestampValue").setTimestamp("setTimestampValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setLocalTimestampValue(LocalDateTime v) {
        valueLeaf("setLocalTimestampValue").setLocalTimestamp("setLocalTimestampValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setDecimalValue(BigDecimal v) {
        valueLeaf("setDecimalValue").setDecimal("setDecimalValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setUuidValue(UUID v) {
        valueLeaf("setUuidValue").setUuid("setUuidValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setIntervalValue(PqInterval v) {
        valueLeaf("setIntervalValue").setInterval("setIntervalValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setFileValue(PqFile v) {
        writeFile(startValue("setFileValue"), "setFileValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setVariantValue(PqVariant v) {
        writeVariant(startValue("setVariantValue"), "setVariantValue", v);
        return valueStaged();
    }

    @Override
    public MapBuilder setNullValue() {
        startValue("setNullValue").appendNullInstance();
        return valueStaged();
    }

    @Override
    public MapBuilder setStructValue(Consumer<StructBuilder> filler) {
        fillStruct(startValue("setStructValue"), "setStructValue", filler);
        return valueStaged();
    }

    @Override
    public MapBuilder setListValue(Consumer<ListBuilder> filler) {
        fillList(startValue("setListValue"), "setListValue", filler);
        return valueStaged();
    }

    @Override
    public MapBuilder setMapValue(Consumer<MapBuilder> filler) {
        fillMap(startValue("setMapValue"), "setMapValue", filler);
        return valueStaged();
    }

    @Override
    public MapBuilder setValue(Object v) {
        startValue("setValue").writeValue("setValue", v);
        return valueStaged();
    }

    // ==================== Entry state ====================

    /// Checks that a key may be staged now: inside the map's scope, outside a key's or value's
    /// filler, and with no earlier key awaiting its value.
    private void startKey() {
        ensureCallable();
        if (valuePending) {
            throw new IllegalStateException("The previous key of map " + path
                    + " has no value; every addXKey call takes exactly one value call, setNullValue for a null");
        }
    }

    /// Completes the entry in a map without a value, and otherwise leaves it awaiting one.
    private ValueStage keyStaged() {
        if (value == null) {
            countEntry();
        }
        else {
            valuePending = true;
        }
        return this;
    }

    /// Returns the value node once a value may be staged now: the map declares one, the call is
    /// inside the map's scope and outside a key's or value's filler, and a key awaits it.
    private RowNode startValue(String verb) {
        ensureCallable();
        if (value == null) {
            throw new IllegalArgumentException("Map " + path + " declares no value; " + verb
                    + " does not apply, an entry is complete with its key");
        }
        if (!valuePending) {
            throw new IllegalStateException("No key of map " + path + " awaits a value; " + verb
                    + " must follow exactly one addXKey call");
        }
        return value;
    }

    private MapBuilder valueStaged() {
        valuePending = false;
        countEntry();
        return this;
    }

    private void ensureCallable() {
        ensureActive();
        if (inEntryFiller) {
            throw new IllegalStateException("Map " + path
                    + " cannot take an entry from within the filler of one of its keys or values");
        }
    }

    // ==================== Key and value nodes ====================

    private RowLeafNode keyLeaf(String verb) {
        startKey();
        return leaf(key, verb);
    }

    private RowLeafNode valueLeaf(String verb) {
        return leaf(startValue(verb), verb);
    }

    private static RowLeafNode leaf(RowNode node, String verb) {
        if (!(node instanceof RowLeafNode leafNode)) {
            throw wrongVerb(node, verb, "a leaf field");
        }
        return leafNode;
    }

    private static void writeFile(RowNode node, String verb, PqFile file) {
        if (!(node instanceof RowStructNode group) || !group.isFile()) {
            throw wrongVerb(node, verb, "a FILE group");
        }
        if (file == null) {
            group.appendNullInstance();
        }
        else {
            group.writeFile(file);
        }
    }

    private static void writeVariant(RowNode node, String verb, PqVariant variant) {
        if (!(node instanceof RowStructNode group) || !group.isVariant()) {
            throw wrongVerb(node, verb, "a VARIANT group");
        }
        if (variant == null) {
            group.appendNullInstance();
        }
        else {
            group.writeVariant(variant);
        }
    }

    private void fillStruct(RowNode node, String verb, Consumer<StructBuilder> filler) {
        if (!(node instanceof RowStructNode struct) || struct.isFile() || struct.isVariant()) {
            throw wrongVerb(node, verb, "a struct group");
        }
        inEntryFiller = true;
        try {
            struct.stageInstance(filler);
        }
        finally {
            inEntryFiller = false;
        }
    }

    private void fillList(RowNode node, String verb, Consumer<ListBuilder> filler) {
        if (!(node instanceof RowListNode list)) {
            throw wrongVerb(node, verb, "a LIST group");
        }
        fillRepeated(list, filler, list);
    }

    private void fillMap(RowNode node, String verb, Consumer<MapBuilder> filler) {
        if (!(node instanceof RowMapNode map)) {
            throw wrongVerb(node, verb, "a MAP group");
        }
        fillRepeated(map, filler, map);
    }

    /// Fills a list or map key or value, `builder` being `node` as its builder type.
    private <B> void fillRepeated(RowRepeatedNode node, Consumer<B> filler, B builder) {
        inEntryFiller = true;
        try {
            node.stageInstance(filler, builder);
        }
        finally {
            inEntryFiller = false;
        }
    }

    private static IllegalArgumentException wrongVerb(RowNode node, String verb, String expected) {
        return new IllegalArgumentException("Field " + node.path + " is a " + node.kind()
                + "; " + verb + " applies to " + expected);
    }
}
