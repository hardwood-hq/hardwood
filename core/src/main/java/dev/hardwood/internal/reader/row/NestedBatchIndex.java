/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.Arrays;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BinaryValueTest;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.LeafCompaction;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.SchemaNode;

/// The batches of one step of a row read, as the flyweights navigate them: each column's values
/// at its real leaf positions and its real view ([NestedLevelComputer.RealView]).
///
/// A position is an item's index among the real items of its layer. Sibling columns share it at
/// every layer they share, so a flyweight reads a group's structure from one column and its
/// leaves from others. A record is item `r` of a column's outermost layer, and every position of
/// a column without repetition is a record. A null list or map is a clear bit of its `REPEATED`
/// layer's validity, an empty one equal offsets; a null struct or variant is a clear bit of its
/// `STRUCT` layer's validity; a null value a clear bit of the leaf validity.
final class NestedBatchIndex {

    final Object[] valueArrays;    // [projectedCol] -> typed value array (int[], long[], etc.)
    /// `[projectedCol]`: the column's values where they are of the array's type, `null` otherwise,
    /// so a flyweight reads a primitive without a cast.
    final int[][] ints;
    final long[][] longs;
    final double[][] doubles;
    final boolean[][] booleans;
    /// `[projectedCol]`: the column's leaf validity, all set where every value is present
    /// ([RowReaderImpl#ALL_PRESENT] where the column's leaves fit it), so a flyweight tests a value
    /// without a check for a missing bitmap.
    final long[][] presence;
    final ColumnSchema[] columnSchemas; // [projectedCol] -> column schema
    /// `[projectedCol][layer]`: the sentinel-suffixed offsets of each `REPEATED` layer, `null`
    /// for a `STRUCT` layer; `null` for a column without repetition.
    private final int[][][] layerOffsets;
    /// `[projectedCol][layer]`: each layer's validity over its items (set bit = present), `null`
    /// where every item is present; `null` for a column whose layers no flyweight reads.
    private final long[][][] layerValidity;
    final long[][] elementValidity; // [projectedCol] -> leaf validity bitmap (set bit = present)
    /// `[projectedCol]`: the column's layers.
    private final NestedLevelComputer.Layers[] layers;
    final ProjectedSchema projectedSchema;
    /// The file these batches came from, for the failures that name one. Batches never
    /// straddle files.
    final String fileName;

    private NestedBatchIndex(Object[] valueArrays, ColumnSchema[] columnSchemas, int[][][] layerOffsets,
                             long[][][] layerValidity, long[][] elementValidity,
                             NestedLevelComputer.Layers[] layers, ProjectedSchema projectedSchema,
                             String fileName) {
        this.valueArrays = valueArrays;
        int columnCount = valueArrays.length;
        this.ints = new int[columnCount][];
        this.longs = new long[columnCount][];
        this.doubles = new double[columnCount][];
        this.booleans = new boolean[columnCount][];
        this.presence = new long[columnCount][];
        for (int col = 0; col < columnCount; col++) {
            switch (valueArrays[col]) {
                case int[] values -> ints[col] = values;
                case long[] values -> longs[col] = values;
                case double[] values -> doubles[col] = values;
                case boolean[] values -> booleans[col] = values;
                case null, default -> {
                }
            }
            presence[col] = elementValidity[col] != null ? elementValidity[col] : RowReaderImpl.ALL_PRESENT;
        }
        this.columnSchemas = columnSchemas;
        this.layerOffsets = layerOffsets;
        this.layerValidity = layerValidity;
        this.elementValidity = elementValidity;
        this.layers = layers;
        this.projectedSchema = projectedSchema;
        this.fileName = fileName;
    }

    /// The layers of each column of `projection`, by projected index, from `schemaLayers`, those
    /// of every column of the schema by column index.
    static NestedLevelComputer.Layers[] layersOf(NestedLevelComputer.Layers[] schemaLayers,
                                                 ProjectedSchema projection) {
        NestedLevelComputer.Layers[] result = new NestedLevelComputer.Layers[projection.getProjectedColumnCount()];
        for (int c = 0; c < result.length; c++) {
            result[c] = schemaLayers[projection.toOriginalIndex(c)];
        }
        return result;
    }

    /// Builds the batch index from the columns' batches: a [NestedColumnBatch] whose real view
    /// the cell's fill built, or a [FlatColumnBatch] of a column without repetition, which holds
    /// one value per record and the validity of the `STRUCT` layers a flyweight reads from it.
    /// A nested batch that keeps its raw levels instead, as a column read that compacts its
    /// batches has them, gets its real view built here, and its values gathered to its real leaf
    /// positions.
    ///
    /// @param layers the layers of each column, by projected column
    /// @param siblingChecks the pairs of columns whose structure at a shared layer must agree
    /// @throws ParquetReadException if two columns disagree on the structure of a list or map both
    ///         lie below
    static NestedBatchIndex buildFromBatches(DecodedColumnBatch[] batches, ColumnSchema[] columnSchemas,
                                             NestedLevelComputer.Layers[] layers, ProjectedSchema projectedSchema,
                                             TopLevelFieldMap.SiblingCheck[] siblingChecks) {
        int colCount = batches.length;
        Object[] valueArrays = new Object[colCount];
        int[][][] layerOffsets = new int[colCount][][];
        long[][][] layerValidity = new long[colCount][][];
        long[][] elementValidity = new long[colCount][];
        int[] leafCounts = new int[colCount];

        for (int col = 0; col < colCount; col++) {
            switch (batches[col]) {
                case NestedColumnBatch batch -> {
                    NestedLevelComputer.RealView view = batch.realView;
                    Object values = batch.values;
                    if (view == null) {
                        view = NestedLevelComputer.realView(batch.definitionLevels, batch.repetitionLevels,
                                batch.valueCount, batch.recordCount, batch.fixedListK, false,
                                columnSchemas[col].maxDefinitionLevel(), layers[col], true);
                        if (view.realToRawLeaf() != null) {
                            values = LeafCompaction.compact(values, view.realToRawLeaf());
                        }
                    }
                    valueArrays[col] = values;
                    leafCounts[col] = view.valueCount();
                    layerOffsets[col] = view.layerOffsets();
                    layerValidity[col] = view.layerValidity();
                    elementValidity[col] = view.leafValidity();
                }
                case FlatColumnBatch batch -> {
                    valueArrays[col] = batch.values;
                    layerValidity[col] = batch.layerValidity;
                    elementValidity[col] = batch.validity;
                }
            }
        }

        String fileName = colCount > 0 ? batches[0].fileName : null;
        for (TopLevelFieldMap.SiblingCheck check : siblingChecks) {
            int layer = check.layer();
            if (!Arrays.equals(layerOffsets[check.witness()][layer], layerOffsets[check.sibling()][layer])
                    || !Arrays.equals(layerValidity[check.witness()][layer], layerValidity[check.sibling()][layer])) {
                throw ExceptionContext.addFileContext(fileName, new ParquetReadException("Columns '"
                        + columnSchemas[check.witness()].fieldPath() + "' and '"
                        + columnSchemas[check.sibling()].fieldPath() + "' disagree on the structure of '"
                        + check.group() + "'"));
            }
        }
        NestedBatchIndex index = new NestedBatchIndex(valueArrays, columnSchemas, layerOffsets, layerValidity,
                elementValidity, layers, projectedSchema, fileName);
        for (int col = 0; col < colCount; col++) {
            // a nested column can hold more leaves than a batch has rows, past the sentinel
            if (elementValidity[col] == null && leafCounts[col] > RowReaderImpl.ALL_PRESENT.length << 6) {
                long[] present = new long[(leafCounts[col] + 63) >>> 6];
                Arrays.fill(present, ~0L);
                index.presence[col] = present;
            }
        }
        return index;
    }

    /// Builds the batch index over row-aligned batches, in which no column repeats: every column
    /// holds one value per record, at the record's index, so no column has offsets.
    ///
    /// @param valueArrays each column's values, by projected column
    /// @param layerValidity each column's `STRUCT` layers' validity, or `null` for a column whose
    ///        layers no reader of the index consults
    /// @param elementValidity each column's validity (set bit = present), or `null` for a
    ///        column every value of which is present
    static NestedBatchIndex rowAligned(Object[] valueArrays, long[][][] layerValidity, long[][] elementValidity,
                                       ColumnSchema[] columnSchemas, NestedLevelComputer.Layers[] layers,
                                       ProjectedSchema projectedSchema, String fileName) {
        return new NestedBatchIndex(valueArrays, columnSchemas, new int[valueArrays.length][][], layerValidity,
                elementValidity, layers, projectedSchema, fileName);
    }

    // ==================== Value Access ====================

    /// Get the boxed physical value at the given index (for generic access paths).
    /// For byte-array physical types this materialises a fresh `byte[]`
    /// copy out of [BinaryBatchValues], or, for a `FLOAT16` held widened to floats, the two bytes
    /// it stores.
    Object getValue(int projectedCol, int valueIndex) {
        return LeafDecoder.storedAt(valueArrays[projectedCol], valueIndex, column(projectedCol));
    }

    /// The schema of `projectedCol`, `null` for an index built without schemas.
    private ColumnSchema column(int projectedCol) {
        return columnSchemas != null ? columnSchemas[projectedCol] : null;
    }

    /// Get a fresh byte[] copy of value `valueIndex` for a varlength column.
    byte[] getBinary(int projectedCol, int valueIndex) {
        return LeafDecoder.bytesAt(valueArrays[projectedCol], valueIndex, column(projectedCol));
    }

    /// Tests value `valueIndex` of a varlength column with `test`, without a copy of it.
    boolean testBinary(int projectedCol, int valueIndex, BinaryValueTest test) {
        return LeafDecoder.testBytesAt(valueArrays[projectedCol], valueIndex, column(projectedCol), test);
    }

    /// Get a UTF-8 decoded string for value `valueIndex` of a varlength column.
    String getString(int projectedCol, int valueIndex) {
        return ((BinaryBatchValues) valueArrays[projectedCol]).stringAt(valueIndex);
    }

    /// Decode value `valueIndex` of `projectedCol` to its boxed Java value: an
    /// interned `String` for a `UTF8` / `ENUM` / `JSON` leaf, otherwise the converted raw
    /// value. The element must be known non-null.
    Object decodeLeaf(int projectedCol, int valueIndex, SchemaNode schema) {
        return switch (LeafKind.of(schema)) {
            case STRING -> getString(projectedCol, valueIndex);
            case INT96_TIMESTAMP -> LeafDecoder.int96TimestampAt(valueArrays[projectedCol], valueIndex);
            case CONVERT -> convertLeaf(projectedCol, valueIndex, schema);
            case GROUP, RAW -> getValue(projectedCol, valueIndex);
        };
    }

    /// The decoded value of an annotated leaf. A stored value its annotation does not admit
    /// fails naming the file and the column it was read from.
    private Object convertLeaf(int projectedCol, int valueIndex, SchemaNode schema) {
        try {
            // only a leaf is classified CONVERT
            return LeafDecoder.convertAt(valueArrays[projectedCol], valueIndex,
                    ((SchemaNode.PrimitiveNode) schema).column());
        }
        catch (RuntimeException e) {
            String column = columnSchemas != null ? columnSchemas[projectedCol].fieldPath().toString() : null;
            throw ExceptionContext.addReadContext(fileName, ExceptionContext.UNKNOWN_ROW_GROUP, column, e);
        }
    }

    // ==================== Index Navigation ====================

    /// The layer of `kind` at definition level `threshold` among the layers of `projCol`.
    ///
    /// @throws IllegalStateException if the column has no such layer
    int layerOf(int projCol, LayerKind kind, int threshold) {
        return layers[projCol].indexOf(kind, threshold);
    }

    /// [#layerOf], or `-1` where the column has no such layer: a group without a layer of its
    /// own, present wherever its parent is.
    int layerOfOrNone(int projCol, LayerKind kind, int threshold) {
        return layers[projCol].find(kind, threshold);
    }

    /// Whether item `position` of layer `layer` of column `projCol` is absent: a null list, map,
    /// struct or variant. A group without a layer of its own (`layer < 0`) is never null where
    /// its parent is present.
    boolean isLayerNull(int projCol, int layer, int position) {
        if (layer < 0) {
            return false;
        }
        long[][] columnLayers = layerValidity[projCol];
        if (columnLayers == null) {
            throw new IllegalStateException("Column '" + columnSchemas[projCol].fieldPath()
                    + "' was read without the validity of its layers");
        }
        long[] validity = columnLayers[layer];
        return validity != null && (validity[position >>> 6] & (1L << position)) == 0L;
    }

    /// Whether the field `desc` describes is null at `position`: a primitive by its leaf
    /// validity, a group by its layer's validity, read from the column the descriptor names.
    boolean isNull(TopLevelFieldMap.FieldDesc desc, int position) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Primitive p -> isElementNull(p.projectedCol(), position);
            case TopLevelFieldMap.FieldDesc.Struct s ->
                    s.firstLeafProjCol() >= 0 && isLayerNull(s.firstLeafProjCol(), s.layer(), position);
            case TopLevelFieldMap.FieldDesc.ListOf l -> isLayerNull(l.firstLeafProjCol(), l.layer(), position);
            case TopLevelFieldMap.FieldDesc.MapOf m ->
                    m.keyProjCol() >= 0 && isLayerNull(m.keyProjCol(), m.layer(), position);
            case TopLevelFieldMap.FieldDesc.Variant v -> {
                // a variant whose binary children are both pruned reads as null
                int col = v.metadataCol() >= 0 ? v.metadataCol() : v.valueCol();
                yield col < 0 || isLayerNull(col, v.layer(), position);
            }
        };
    }

    /// The validity of layer `layer` of column `projCol` over its items, `null` where every item
    /// is present or the group has no layer of its own (`layer < 0`).
    long[] layerValidity(int projCol, int layer) {
        return layer < 0 || projCol < 0 ? null : layerValidity[projCol][layer];
    }

    /// The first position, among the items of the next layer, of item `position` of `REPEATED`
    /// layer `layer` of column `projCol`.
    int start(int projCol, int layer, int position) {
        return layerOffsets[projCol][layer][position];
    }

    /// The position past the last, among the items of the next layer, of item `position` of
    /// `REPEATED` layer `layer` of column `projCol`. The offsets are sentinel-suffixed, so the
    /// next slot is always there.
    int end(int projCol, int layer, int position) {
        return layerOffsets[projCol][layer][position + 1];
    }

    /// Check if a value at the given position is null at the leaf level.
    /// Validity polarity is **set bit = present**, so a null leaf is
    /// indicated by a clear bit (or a `null` validity reference means every
    /// leaf in the batch is present).
    boolean isElementNull(int projectedCol, int valueIndex) {
        if (projectedCol < 0) {
            return true;
        }
        long[] validity = elementValidity[projectedCol];
        return validity != null && (validity[valueIndex >>> 6] & (1L << valueIndex)) == 0L;
    }
}
