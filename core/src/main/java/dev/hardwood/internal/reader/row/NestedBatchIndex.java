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
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// Pre-computed batch-level index for all projected columns.
///
/// Computed once per `setBatchData()` call. Holds multi-level offset arrays,
/// null bitmaps, and raw value arrays that enable flyweight cursors to
/// navigate directly over column data without per-row tree assembly.
final class NestedBatchIndex {

    final Object[] valueArrays;    // [projectedCol] -> typed value array (int[], long[], etc.)
    final int[][] defLevels;       // [projectedCol] -> definition levels
    final ColumnSchema[] columnSchemas; // [projectedCol] -> column schema
    final int[] valueCounts;       // [projectedCol] -> number of values
    final int[][] offsets;         // [projectedCol] -> record-level offsets
    /// `[projectedCol] -> int[repCount][]`, **rep-level-indexed** offsets
    /// compacted from the layer-indexed [NestedColumnBatch#multiLevelOffsets]
    /// produced by the cell's fill. `STRUCT`-layer slots (`null`) are dropped so
    /// the remaining `REPEATED`-layer offsets are addressable by the
    /// 0-indexed rep level used by internal consumers
    /// ([PqListImpl] / [PqMapImpl] / [PqStructImpl]). Each per-rep-level
    /// `int[]` is sentinel-suffixed (length `count + 1`).
    final int[][][] multiOffsets;
    final long[][] elementValidity; // [projectedCol] -> leaf validity bitmap (set bit = present)
    final ProjectedSchema projectedSchema;
    /// The file these batches came from, for the failures that name one. Batches never
    /// straddle files.
    final String fileName;

    private NestedBatchIndex(Object[] valueArrays, int[][] defLevels,
                             ColumnSchema[] columnSchemas, int[] valueCounts, int[][] offsets,
                             int[][][] multiOffsets,
                             long[][] elementValidity, ProjectedSchema projectedSchema,
                             String fileName) {
        this.valueArrays = valueArrays;
        this.defLevels = defLevels;
        this.columnSchemas = columnSchemas;
        this.valueCounts = valueCounts;
        this.offsets = offsets;
        this.multiOffsets = multiOffsets;
        this.elementValidity = elementValidity;
        this.projectedSchema = projectedSchema;
        this.fileName = fileName;
    }

    /// Build the batch index from the columns' batches: a [NestedColumnBatch] with its index
    /// fields pre-computed by the cell's fill before publish, or a [FlatColumnBatch] of a column
    /// without repetition, which holds one value per record and has no offsets.
    static NestedBatchIndex buildFromBatches(DecodedColumnBatch[] batches, ColumnSchema[] columnSchemas,
                                              FileSchema schema, ProjectedSchema projectedSchema,
                                              TopLevelFieldMap fieldMap) {
        int colCount = batches.length;
        Object[] valueArrays = new Object[colCount];
        int[][] defLevels = new int[colCount][];
        int[] valueCounts = new int[colCount];
        int[][] offsets = new int[colCount][];
        int[][][] multiOffsets = new int[colCount][][];
        long[][] elementValidity = new long[colCount][];

        for (int col = 0; col < colCount; col++) {
            switch (batches[col]) {
                case NestedColumnBatch batch -> {
                    valueArrays[col] = batch.values;
                    defLevels[col] = batch.definitionLevels;
                    valueCounts[col] = batch.valueCount;
                    offsets[col] = batch.recordOffsets;
                    multiOffsets[col] = batch.multiLevelOffsets;
                    elementValidity[col] = batch.elementValidity;
                }
                case FlatColumnBatch batch -> {
                    valueArrays[col] = batch.values;
                    defLevels[col] = batch.definitionLevels;
                    valueCounts[col] = batch.recordCount;
                    elementValidity[col] = batch.validity;
                }
            }
        }

        return new NestedBatchIndex(valueArrays, defLevels, columnSchemas,
                valueCounts, offsets, multiOffsets,
                elementValidity, projectedSchema,
                colCount > 0 ? batches[0].fileName : null);
    }

    /// Builds the batch index over row-aligned batches, in which no column repeats: every column
    /// holds one value per record, at the record's index, so no column has offsets.
    ///
    /// @param valueArrays each column's values, by projected column
    /// @param defLevels each column's definition levels, or `null` for a column whose levels no
    ///        reader of the index consults
    /// @param elementValidity each column's validity (set bit = present), or `null` for a
    ///        column every value of which is present
    /// @param recordCount the records every column holds
    static NestedBatchIndex rowAligned(Object[] valueArrays, int[][] defLevels, long[][] elementValidity,
                                       ColumnSchema[] columnSchemas, ProjectedSchema projectedSchema,
                                       String fileName, int recordCount) {
        int colCount = valueArrays.length;
        int[] counts = new int[colCount];
        Arrays.fill(counts, recordCount);
        return new NestedBatchIndex(valueArrays, defLevels, columnSchemas, counts,
                new int[colCount][], new int[colCount][][], elementValidity, projectedSchema, fileName);
    }

    // ==================== Value Access ====================

    /// Get the definition level at the given value index. A flat column keeps its levels only where
    /// they tell more than its validity; for any other column every group above the leaf is
    /// required, so a null value is one level below the column's maximum.
    int getDefLevel(int projectedCol, int valueIndex) {
        int[] dl = defLevels[projectedCol];
        if (dl != null) {
            return dl[valueIndex];
        }
        int max = columnSchemas[projectedCol].maxDefinitionLevel();
        return isElementNull(projectedCol, valueIndex) ? max - 1 : max;
    }

    /// Get the maximum repetition level for a column.
    int getMaxRepLevel(int projectedCol) {
        return columnSchemas[projectedCol].maxRepetitionLevel();
    }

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

    /// Get the value index for a non-repeated column at the given record.
    int getValueIndex(int projectedCol, int recordIndex) {
        int[] recordOffsets = offsets[projectedCol];
        return recordOffsets != null ? recordOffsets[recordIndex] : recordIndex;
    }

    /// Get the start value index for a repeated column's list at the given record.
    int getListStart(int projectedCol, int recordIndex) {
        int[][] ml = multiOffsets[projectedCol];
        if (ml == null) {
            int[] recordOffsets = offsets[projectedCol];
            return recordOffsets != null ? recordOffsets[recordIndex] : recordIndex;
        }
        return ml[0][recordIndex];
    }

    /// Get the end index (exclusive) for a repeated column's list at the given record. Both
    /// `multiOffsets[k]` and the record offsets are sentinel-suffixed (length `count + 1`), so the
    /// last record's end is the next slot.
    int getListEnd(int projectedCol, int recordIndex) {
        int[][] ml = multiOffsets[projectedCol];
        if (ml == null) {
            int[] recordOffsets = offsets[projectedCol];
            return recordOffsets != null ? recordOffsets[recordIndex + 1] : recordIndex + 1;
        }
        return ml[0][recordIndex + 1];
    }

    /// The position among column `projCol`'s values of the first leaf of item `index` at offsets
    /// level `fromLevel`: the column's offsets followed from that level inward to its values. An
    /// item at the column's own repetition level, or of a column without offsets, is its first
    /// leaf already.
    int firstLeaf(int projCol, int fromLevel, int index) {
        int[][] levels = multiOffsets[projCol];
        if (levels != null) {
            for (int level = fromLevel; level < levels.length; level++) {
                index = levels[level][index];
            }
        }
        return index;
    }

    /// Get the start index at a given multi-level offset level.
    int getLevelStart(int projectedCol, int level, int itemIndex) {
        return multiOffsets[projectedCol][level][itemIndex];
    }

    /// Get the end index (exclusive) at a given multi-level offset level.
    /// `multiOffsets[level]` is sentinel-suffixed (length `count + 1`), so
    /// the next slot is always available.
    int getLevelEnd(int projectedCol, int level, int itemIndex) {
        return multiOffsets[projectedCol][level][itemIndex + 1];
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
