/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.plan.BatchSizing;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// The top-level fields of a row read that are read through flyweights (every field but a
/// primitive that does not repeat), and the repeated predicate columns of a per-record filter,
/// over the column batches of the current batch: maps a field to its descriptor
/// ([TopLevelFieldMap]) and the current row to its position, gives a field's nullness over the
/// batch ([#validity]), and resolves a field at a row to a flyweight over the batch's
/// [HeldBatch], which it builds anew for each batch. The flyweights read the columns below
/// the field, primitive leaves at any depth included, such as a struct's `address.city`; this
/// class resolves top-level fields alone.
final class FlyweightFields {

    private final ProjectedSchema projectedSchema;
    private final TopLevelFieldMap fieldMap;

    private HeldBatch batch;
    private int rowIndex;

    // File name from the current batch — used to enrich exception messages
    private String currentFileName;

    /// Each projected field's descriptor, by projected field index.
    private final TopLevelFieldMap.FieldDesc[] fieldDescs;

    /// The layers of each projected column.
    private final NestedLevelComputer.Layers[] columnLayers;

    /// The [LeafKind] of each projected column, classified once for the read.
    private final LeafKind[] columnKinds;

    /// @param layers the layers of every column of `schema`, by column index
    FlyweightFields(FileSchema schema, NestedLevelComputer.Layers[] layers,
                               ProjectedSchema projectedSchema) {
        this.projectedSchema = projectedSchema;
        this.fieldMap = TopLevelFieldMap.build(schema, layers, projectedSchema);
        this.columnLayers = layersOf(layers, projectedSchema);
        this.columnKinds = kindsOf(schema, projectedSchema);

        int[] projectedFieldToOriginal = projectedSchema.getProjectedFieldIndices();
        this.fieldDescs = new TopLevelFieldMap.FieldDesc[projectedFieldToOriginal.length];
        for (int f = 0; f < fieldDescs.length; f++) {
            fieldDescs[f] = fieldMap.getByOriginalIndex(projectedFieldToOriginal[f]);
        }
    }

    /// Install batch data from the columns' batches: [NestedColumnBatch] objects with the real view
    /// the cell's fill built before publish, and flat batches of columns without repetition, read
    /// at the row.
    void setBatchData(DecodedColumnBatch[] batches, ColumnSchema[] columnSchemas, String fileName) {
        this.batch = HeldBatch.of(batches, columnSchemas, columnKinds, columnLayers, projectedSchema,
                fieldMap.siblingChecks());
        this.currentFileName = fileName;
    }

    /// The current batch as the flyweights read it, for a reader that builds a
    /// flyweight itself.
    HeldBatch batch() {
        return batch;
    }

    /// Whether a flyweight reads a layer's validity from projected column `column`, which a flat
    /// column's batches must then carry.
    boolean carriesLayers(int column) {
        return fieldMap.carriesLayers(column);
    }

    /// The descriptor of the top-level field at `projectedIndex`.
    TopLevelFieldMap.FieldDesc fieldDesc(int projectedIndex) {
        return fieldDescs[projectedIndex];
    }

    /// The validity over the current batch's rows (set bit = present) of the top-level group field
    /// at `projectedIndex`: its layer's validity, `null` where every row holds it, or
    /// [#NONE_PRESENT] for a variant whose binary children are both pruned.
    long[] validity(int projectedIndex) {
        TopLevelFieldMap.FieldDesc desc = fieldDescs[projectedIndex];
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Struct s -> batch.layerValidity(s.firstLeafProjCol(), s.layer());
            case TopLevelFieldMap.FieldDesc.ListOf l -> batch.layerValidity(l.firstLeafProjCol(), l.layer());
            case TopLevelFieldMap.FieldDesc.MapOf m -> batch.layerValidity(m.keyProjCol(), m.layer());
            case TopLevelFieldMap.FieldDesc.Variant v -> {
                int col = v.metadataCol() >= 0 ? v.metadataCol() : v.valueCol();
                yield col < 0 ? NONE_PRESENT : batch.layerValidity(col, v.layer());
            }
            case TopLevelFieldMap.FieldDesc.Primitive p ->
                    throw new IllegalStateException("Field '" + p.name() + "' is a primitive, not a group");
        };
    }

    /// A validity in which no row of a batch is present.
    static final long[] NONE_PRESENT = new long[(BatchSizing.MAX_BATCH + 63) >>> 6];

    void setRowIndex(int rowIndex) {
        this.rowIndex = rowIndex;
    }

    /// The [LeafKind] of each column of `projection`, by projected index.
    private static LeafKind[] kindsOf(FileSchema schema, ProjectedSchema projection) {
        LeafKind[] result = new LeafKind[projection.getProjectedColumnCount()];
        for (int c = 0; c < result.length; c++) {
            result[c] = LeafKind.of(schema.getColumn(projection.toOriginalIndex(c)));
        }
        return result;
    }

    /// The layers of each column of `projection`, by projected index, from `schemaLayers`, those
    /// of every column of the schema by column index.
    private static NestedLevelComputer.Layers[] layersOf(NestedLevelComputer.Layers[] schemaLayers,
                                                         ProjectedSchema projection) {
        NestedLevelComputer.Layers[] result = new NestedLevelComputer.Layers[projection.getProjectedColumnCount()];
        for (int c = 0; c < result.length; c++) {
            result[c] = schemaLayers[projection.toOriginalIndex(c)];
        }
        return result;
    }

    // ==================== Index Lookup ====================

    /// Whether the group field at `projectedIndex` is null in the current row.
    boolean isNull(int projectedIndex) {
        return isFieldNull(fieldDescs[projectedIndex]);
    }

    /// Whether the leaf at projected column `projCol` is null in the current row. The leaf must
    /// not be below a repeated field, so that it holds one entry per row.
    boolean isLeafNull(int projCol) {
        return batch.isLeafNull(projCol, rowIndex);
    }

    private boolean isFieldNull(TopLevelFieldMap.FieldDesc desc) {
        return batch.isNull(desc, rowIndex);
    }

    private boolean isVariantNull(TopLevelFieldMap.FieldDesc.Variant desc) {
        return batch.isNull(desc, rowIndex);
    }

    private boolean isStructNull(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        return batch.isNull(structDesc, rowIndex);
    }

    // ==================== Nested Type Accessors (by index) ====================

    PqList getList(int projectedIndex) {
        return createList((TopLevelFieldMap.FieldDesc.ListOf) fieldDescs[projectedIndex]);
    }

    PqMap getMap(int projectedIndex) {
        return createMap((TopLevelFieldMap.FieldDesc.MapOf) fieldDescs[projectedIndex]);
    }

    // ==================== Generic Value Access ====================

    Object getValue(int projectedIndex) {
        return readValueImpl(fieldDescs[projectedIndex], true);
    }

    Object getRawValue(int projectedIndex) {
        return readValueImpl(fieldDescs[projectedIndex], false);
    }

    // ==================== By name, for the per-record filter's struct walk (PredicateView) ====================

    boolean isNull(String name) {
        TopLevelFieldMap.FieldDesc desc = lookupField(name);
        return isFieldNull(desc);
    }

    PqStruct getStruct(String name) {
        TopLevelFieldMap.FieldDesc.Struct structDesc = (TopLevelFieldMap.FieldDesc.Struct) lookupField(name);
        if (isStructNull(structDesc)) {
            return null;
        }
        return new PqStructImpl(batch, structDesc, rowIndex);
    }

    private TopLevelFieldMap.FieldDesc lookupField(String name) {
        return fieldMap.getByName(name, currentFileName);
    }

    // ==================== Internal Helpers ====================

    private PqList createList(TopLevelFieldMap.FieldDesc.ListOf listDesc) {
        return PqListImpl.createGenericList(batch, listDesc, rowIndex);
    }

    private PqMap createMap(TopLevelFieldMap.FieldDesc.MapOf mapDesc) {
        return PqMapImpl.create(batch, mapDesc, rowIndex);
    }

    private Object readValueImpl(TopLevelFieldMap.FieldDesc desc, boolean decode) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Primitive p ->
                    throw new IllegalStateException("Field '" + p.name() + "' is a primitive, not a group");
            case TopLevelFieldMap.FieldDesc.Struct s -> {
                if (isStructNull(s)) {
                    yield null;
                }
                yield decode && s.schema().isFile() ? createFile(s) : new PqStructImpl(batch, s, rowIndex);
            }
            case TopLevelFieldMap.FieldDesc.ListOf l -> createList(l);
            case TopLevelFieldMap.FieldDesc.MapOf m -> createMap(m);
            case TopLevelFieldMap.FieldDesc.Variant v -> createVariant(v);
        };
    }

    // ==================== FILE accessor ====================

    PqFile getFile(int projectedIndex) {
        return readFile(fieldDescs[projectedIndex]);
    }

    private PqFile readFile(TopLevelFieldMap.FieldDesc desc) {
        // RowReaderImpl.getFile has established that the field is a FILE group
        TopLevelFieldMap.FieldDesc.Struct structDesc = (TopLevelFieldMap.FieldDesc.Struct) desc;
        return isStructNull(structDesc) ? null : createFile(structDesc);
    }

    private PqFile createFile(TopLevelFieldMap.FieldDesc.Struct structDesc) {
        return FileValues.read(new PqStructImpl(batch, structDesc, rowIndex), structDesc, batch);
    }

    // ==================== Variant accessor ====================

    PqVariant getVariant(int projectedIndex) {
        return createVariant((TopLevelFieldMap.FieldDesc.Variant) fieldDescs[projectedIndex]);
    }

    private final VariantShredReassembler variantReassembler = new VariantShredReassembler();

    private PqVariant createVariant(TopLevelFieldMap.FieldDesc.Variant desc) {
        // A malformed `metadata` / `value` is the file's fault and names the
        // column as well (createVariantInternal), matching what the read
        // pipeline reports; any other failure gets the file name here.
        try {
            return createVariantInternal(desc);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    private PqVariant createVariantInternal(TopLevelFieldMap.FieldDesc.Variant desc) {
        return isVariantNull(desc) ? null
                : VariantValues.read(desc, batch, rowIndex, variantReassembler, currentFileName);
    }
}
