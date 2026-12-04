/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.List;

import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// The top-level struct fields of a [RowReaderImpl]'s projection whose every leaf is flat.
///
/// No column below these structs repeats, so every leaf below one holds one value per row,
/// at the row's index in its batch. A struct is read through a [PqStructImpl] over a
/// [NestedBatchIndex] of the current batches, without offsets.
///
/// A flat batch reduces each leaf's definition levels to a present bit, which cannot tell a
/// null leaf from a null struct above it. For every struct that can be null, the leaf the
/// struct's nullness is read from (its first projected leaf, as [PqStructImpl] reads it) keeps
/// its definition levels, from which the task that completes each batch derives the validity of
/// each `STRUCT` layer above the leaf ([FlatColumnBatch#layerValidity]): the struct's nullness,
/// as a column read has it. The reader keeps a top-level struct's in the field's validity slot.
///
/// A struct the reader returns can be held past `next()`, and reads its batch's arrays on every
/// call. A flat column refills the arrays of the holders it is handed back, so before the reader
/// hands back the batch of a leaf below a struct, [#detach] takes the batch's arrays off its
/// holder: the next fill allocates new ones, as a nested batch's does, and a held struct keeps
/// reading its own.
final class FlatStructs {

    /// The descriptor of each field that is a struct, by field position; `null` for a primitive.
    private final TopLevelFieldMap.FieldDesc.Struct[] byField;
    /// Whether each payload column carries its layers' validity, by decoded index.
    private final boolean[] witnesses;
    /// Whether each payload column is a leaf below a struct, by decoded index.
    private final boolean[] belowStruct;
    private final ColumnSchema[] columnSchemas;
    /// The layers of each payload column, by decoded index.
    private final NestedLevelComputer.Layers[] layers;
    private final ProjectedSchema payload;
    private NestedBatchIndex batch;

    private FlatStructs(TopLevelFieldMap.FieldDesc.Struct[] byField, boolean[] witnesses,
                        NestedLevelComputer.Layers[] layers, ProjectedSchema payload) {
        this.byField = byField;
        this.witnesses = witnesses;
        this.columnSchemas = payload.getProjectedColumns().toArray(new ColumnSchema[0]);
        this.layers = layers;
        this.belowStruct = new boolean[columnSchemas.length];
        for (int column = 0; column < columnSchemas.length; column++) {
            belowStruct[column] = columnSchemas[column].fieldPath().elements().size() > 1;
        }
        this.payload = payload;
    }

    /// The struct fields of `payload` whose every leaf is flat ([RowReaderImpl#isFlatField]), or
    /// `null` when it projects none.
    ///
    /// @param layers the layers of every column of `schema`, by column index
    static FlatStructs create(FileSchema schema, NestedLevelComputer.Layers[] layers, ProjectedSchema payload) {
        int[] fieldIndices = payload.getProjectedFieldIndices();
        List<SchemaNode> rootChildren = schema.getRootNode().children();
        TopLevelFieldMap fieldMap = null;
        TopLevelFieldMap.FieldDesc.Struct[] byField = new TopLevelFieldMap.FieldDesc.Struct[fieldIndices.length];
        boolean[] witnesses = new boolean[payload.getProjectedColumnCount()];
        for (int field = 0; field < fieldIndices.length; field++) {
            SchemaNode node = rootChildren.get(fieldIndices[field]);
            if (node instanceof SchemaNode.PrimitiveNode || !RowReaderImpl.isFlatField(node, payload)) {
                continue;
            }
            if (fieldMap == null) {
                fieldMap = TopLevelFieldMap.build(schema, layers, payload);
            }
            TopLevelFieldMap.FieldDesc.Struct struct =
                    (TopLevelFieldMap.FieldDesc.Struct) fieldMap.getByOriginalIndex(fieldIndices[field]);
            byField[field] = struct;
            markWitnesses(struct, witnesses);
        }
        return fieldMap == null ? null : new FlatStructs(byField, witnesses, NestedBatchIndex.layersOf(layers, payload), payload);
    }

    /// Whether the payload column at decoded index `column` carries its layers' validity.
    boolean carriesLayers(int column) {
        return column < witnesses.length && witnesses[column];
    }

    /// Takes the current batches of the payload columns, and writes the validity of each struct
    /// field into `validity` at its position, [RowReaderImpl#ALL_PRESENT] for a struct no row
    /// leaves null.
    ///
    /// @param scan the scan whose current batches these are, the payload's columns first
    void load(ColumnScan scan, String fileName, long[][] validity) {
        int columnCount = columnSchemas.length;
        Object[] values = new Object[columnCount];
        long[][] columnValidity = new long[columnCount][];
        long[][][] layerValidity = new long[columnCount][][];
        for (int column = 0; column < columnCount; column++) {
            FlatColumnBatch columnBatch = scan.cursor(column).flatBatch();
            if (columnBatch != null) {
                values[column] = columnBatch.values;
                columnValidity[column] = columnBatch.validity;
                layerValidity[column] = columnBatch.layerValidity;
            }
        }
        batch = NestedBatchIndex.rowAligned(values, layerValidity, columnValidity, columnSchemas, layers, payload,
                fileName);
        for (int field = 0; field < byField.length; field++) {
            TopLevelFieldMap.FieldDesc.Struct struct = byField[field];
            if (struct != null) {
                long[] structValidity = batch.layerValidity(struct.firstLeafProjCol(), struct.layer());
                validity[field] = structValidity != null ? structValidity : RowReaderImpl.ALL_PRESENT;
            }
        }
    }

    /// Takes the arrays off the current batches of the leaves below a struct, ahead of their
    /// holders going back to their exchanges, so that no later fill writes into arrays a held
    /// struct reads. The validity bitmap is the batch's own already.
    ///
    /// @param scan the scan whose current batches these are, the payload's columns first
    void detach(ColumnScan scan) {
        for (int column = 0; column < belowStruct.length; column++) {
            FlatColumnBatch columnBatch = scan.cursor(column).flatBatch();
            if (belowStruct[column] && columnBatch != null) {
                columnBatch.values = null;
                columnBatch.definitionLevels = null;
                columnBatch.layerValidity = null;
            }
        }
    }

    /// The descriptor of each field that is a flat struct, by field position; `null` for any other.
    TopLevelFieldMap.FieldDesc.Struct[] descriptors() {
        return byField.clone();
    }

    /// The index over the current batches the struct fields read.
    NestedBatchIndex index() {
        return batch;
    }

    /// Marks the leaf each struct at or below `struct` reads its nullness from, for every one of
    /// them that can be null.
    private static void markWitnesses(TopLevelFieldMap.FieldDesc.Struct struct, boolean[] witnesses) {
        if (struct.layer() >= 0) {
            witnesses[struct.firstLeafProjCol()] = true;
        }
        for (TopLevelFieldMap.FieldDesc child : struct.children()) {
            if (child instanceof TopLevelFieldMap.FieldDesc.Struct childStruct) {
                markWitnesses(childStruct, witnesses);
            }
        }
    }
}
