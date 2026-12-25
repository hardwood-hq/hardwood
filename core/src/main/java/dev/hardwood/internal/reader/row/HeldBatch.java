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
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnSchema;

/// One batch of a row read as the flyweights navigate it: each column's values at its real leaf
/// positions and its real view ([NestedLevelComputer.RealView]), taken from the batch's column
/// batches.
///
/// A flyweight the reader returns may be held past `next()` and read on another thread, and keeps
/// the held batch it was built over. A held batch is therefore built anew for each batch and never
/// changes: [ColumnBatches] is re-pointed at every batch, and the holders of its flat column batches
/// are recycled once the values below a group field have been taken off them.
///
/// A position is an item's index among the real items of its layer. Sibling columns share it at
/// every layer they share, so a flyweight reads a group's structure from one column and its
/// leaves from others. A record is item `r` of a column's outermost layer, and every position of
/// a column without repetition is a record. A null list or map is a clear bit of its `REPEATED`
/// layer's validity, an empty one equal offsets; a null struct or variant is a clear bit of its
/// `STRUCT` layer's validity; a null value a clear bit of the leaf validity.
final class HeldBatch {

    /// `[projectedCol]`: the column's values, as its column batch holds them.
    final Object[] values;
    /// `[projectedCol]`: the column's values where they are of the array's type, `null` otherwise,
    /// so a flyweight reads a primitive without a cast.
    final int[][] ints;
    final long[][] longs;
    final float[][] floats;
    final double[][] doubles;
    final boolean[][] booleans;
    final BinaryBatchValues[] binaries;
    final ColumnSchema[] columnSchemas; // [projectedCol] -> column schema
    /// `[projectedCol]`: the [LeafKind] of the column, which [#decodeLeaf] decodes its values by.
    private final LeafKind[] kinds;
    /// `[projectedCol][layer]`: the sentinel-suffixed offsets of each `REPEATED` layer, `null`
    /// for a `STRUCT` layer; `null` for a column without repetition.
    private final int[][][] layerOffsets;
    /// `[projectedCol][layer]`: each layer's validity over its items (set bit = present), `null`
    /// where every item is present; `null` for a column whose layers no flyweight reads.
    private final long[][][] layerValidity;
    /// `[projectedCol]`: the column's leaf validity (set bit = present), `null` where every value is
    /// present.
    final long[][] leafValidity;
    /// `[projectedCol]`: the column's layers.
    private final NestedLevelComputer.Layers[] layers;
    final ProjectedSchema projectedSchema;
    /// The file these batches came from, for the failures that name one. Batches never
    /// straddle files.
    final String fileName;

    private HeldBatch(Object[] values, ColumnSchema[] columnSchemas, LeafKind[] kinds, int[][][] layerOffsets,
                      long[][][] layerValidity, long[][] leafValidity,
                      NestedLevelComputer.Layers[] layers, ProjectedSchema projectedSchema,
                      String fileName) {
        this.values = values;
        int columnCount = values.length;
        this.ints = new int[columnCount][];
        this.longs = new long[columnCount][];
        this.floats = new float[columnCount][];
        this.doubles = new double[columnCount][];
        this.booleans = new boolean[columnCount][];
        this.binaries = new BinaryBatchValues[columnCount];
        for (int col = 0; col < columnCount; col++) {
            switch (values[col]) {
                case int[] typed -> ints[col] = typed;
                case long[] typed -> longs[col] = typed;
                case float[] typed -> floats[col] = typed;
                case double[] typed -> doubles[col] = typed;
                case boolean[] typed -> booleans[col] = typed;
                case BinaryBatchValues typed -> binaries[col] = typed;
                case null, default -> {
                }
            }
        }
        this.columnSchemas = columnSchemas;
        this.kinds = kinds;
        this.layerOffsets = layerOffsets;
        this.layerValidity = layerValidity;
        this.leafValidity = leafValidity;
        this.layers = layers;
        this.projectedSchema = projectedSchema;
        this.fileName = fileName;
    }

    /// The held batch of the columns' batches: a [NestedColumnBatch] whose real view
    /// the cell's fill built, or a [FlatColumnBatch] of a column without repetition, which holds
    /// one value per record and the validity of the `STRUCT` layers a flyweight reads from it.
    ///
    /// @param kinds the [LeafKind] of each column, by projected column, classified once per read
    /// @param layers the layers of each column, by projected column
    /// @param siblingChecks the pairs of columns whose structure at a shared layer must agree
    /// @throws ParquetReadException if two columns disagree on the structure of a list or map both
    ///         lie below
    static HeldBatch of(DecodedColumnBatch[] batches, ColumnSchema[] columnSchemas, LeafKind[] kinds,
                        NestedLevelComputer.Layers[] layers, ProjectedSchema projectedSchema,
                        TopLevelFieldMap.SiblingCheck[] siblingChecks) {
        int colCount = batches.length;
        Object[] values = new Object[colCount];
        int[][][] layerOffsets = new int[colCount][][];
        long[][][] layerValidity = new long[colCount][][];
        long[][] leafValidity = new long[colCount][];

        for (int col = 0; col < colCount; col++) {
            switch (batches[col]) {
                case NestedColumnBatch batch -> {
                    NestedLevelComputer.RealView view = batch.realView;
                    values[col] = batch.values;
                    layerOffsets[col] = view.layerOffsets();
                    layerValidity[col] = view.layerValidity();
                    leafValidity[col] = view.leafValidity();
                }
                case FlatColumnBatch batch -> {
                    values[col] = batch.values;
                    layerValidity[col] = batch.layerValidity;
                    leafValidity[col] = batch.validity;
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
        return new HeldBatch(values, columnSchemas, kinds, layerOffsets, layerValidity,
                leafValidity, layers, projectedSchema, fileName);
    }

    // ==================== Value Access ====================

    /// Get the boxed physical value at the given index (for generic access paths).
    /// For byte-array physical types this materialises a fresh `byte[]`
    /// copy out of [BinaryBatchValues], or, for a `FLOAT16` held widened to floats, the two bytes
    /// it stores.
    Object getValue(int projectedCol, int valueIndex) {
        return LeafDecoder.storedAt(values[projectedCol], valueIndex, column(projectedCol));
    }

    /// The schema of `projectedCol`, `null` for a held batch built without schemas.
    private ColumnSchema column(int projectedCol) {
        return columnSchemas != null ? columnSchemas[projectedCol] : null;
    }

    /// Get a fresh byte[] copy of value `valueIndex` for a varlength column.
    byte[] getBinary(int projectedCol, int valueIndex) {
        return LeafDecoder.bytesAt(values[projectedCol], valueIndex, column(projectedCol));
    }

    /// Tests value `valueIndex` of a varlength column with `test`, without a copy of it.
    boolean testBinary(int projectedCol, int valueIndex, BinaryValueTest test) {
        return LeafDecoder.testBytesAt(values[projectedCol], valueIndex, column(projectedCol), test);
    }

    /// Get a UTF-8 decoded string for value `valueIndex` of a varlength column.
    String getString(int projectedCol, int valueIndex) {
        return binaries[projectedCol].stringAt(valueIndex);
    }

    /// Decode value `valueIndex` of `projectedCol` to the value a generic accessor hands back, by
    /// the column's [LeafKind]: an interned `String` for a `UTF8` / `ENUM` / `JSON` leaf, the
    /// stored value of an unannotated one, otherwise the value the typed accessor the kind names
    /// returns. The element must be known non-null. A stored value its annotation does not admit
    /// fails naming the file and the column it was read from.
    Object decodeLeaf(int projectedCol, int valueIndex) {
        LeafKind kind = kinds[projectedCol];
        return switch (kind) {
            case STRING -> getString(projectedCol, valueIndex);
            case RAW -> getValue(projectedCol, valueIndex);
            case INT96_TIMESTAMP, DATE, TIME, INSTANT, LOCAL_TIMESTAMP, DECIMAL, UUID, INTERVAL, FLOAT16,
                 NARROW_INT, UNKNOWN, GROUP -> decoded(kind, projectedCol, valueIndex);
        };
    }

    private Object decoded(LeafKind kind, int projectedCol, int valueIndex) {
        try {
            return LeafDecoder.decode(kind, values[projectedCol], valueIndex, columnSchemas[projectedCol]);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addReadContext(fileName, ExceptionContext.UNKNOWN_ROW_GROUP,
                    columnSchemas[projectedCol].fieldPath().toString(), e);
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
            case TopLevelFieldMap.FieldDesc.Primitive p -> isLeafNull(p.projectedCol(), position);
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

    /// The group `desc` describes at `position`, `null` where it is null: a struct, read as a
    /// [PqFile] when it is a `FILE` group and `decode` is set, a list, a map or a Variant.
    ///
    /// @param reassembler the reassembler a shredded Variant is read with, or `null` for one made
    ///        per read
    Object groupValue(TopLevelFieldMap.FieldDesc desc, int position, boolean decode,
                      VariantShredReassembler reassembler) {
        return switch (desc) {
            case TopLevelFieldMap.FieldDesc.Struct s -> decode && s.schema().isFile() ? file(s, position) : struct(s, position);
            case TopLevelFieldMap.FieldDesc.ListOf l -> PqListImpl.createGenericList(this, l, position);
            case TopLevelFieldMap.FieldDesc.MapOf m -> PqMapImpl.create(this, m, position);
            case TopLevelFieldMap.FieldDesc.Variant v -> variant(v, position, reassembler);
            case TopLevelFieldMap.FieldDesc.Primitive p ->
                    throw new IllegalStateException("Field '" + p.path() + "' is a primitive, not a group");
        };
    }

    /// The struct `desc` describes at `position`, `null` where it is null.
    PqStructImpl struct(TopLevelFieldMap.FieldDesc.Struct desc, int position) {
        return isNull(desc, position) ? null : new PqStructImpl(this, desc, position);
    }

    /// The `FILE` group `desc` describes at `position`, `null` where it is null.
    PqFile file(TopLevelFieldMap.FieldDesc.Struct desc, int position) {
        PqStructImpl group = struct(desc, position);
        return group == null ? null : FileValues.read(group, desc, this);
    }

    /// The Variant `desc` describes at `position`, `null` where it is null. A failure names the
    /// file.
    ///
    /// @param reassembler the reassembler a shredded Variant is read with, or `null` for one made
    ///        per read
    /// @throws UnsupportedOperationException if the Variant is shredded and below a list or map
    PqVariant variant(TopLevelFieldMap.FieldDesc.Variant desc, int position, VariantShredReassembler reassembler) {
        try {
            if (isNull(desc, position)) {
                return null;
            }
            return VariantValues.read(desc, this, position, shreddedReassembler(desc, reassembler), fileName);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(fileName, e);
        }
    }

    /// The reassembler to read the Variant `desc` describes with: `null` for an unshredded one,
    /// `reassembler` or a new one for a shredded one.
    private VariantShredReassembler shreddedReassembler(TopLevelFieldMap.FieldDesc.Variant desc,
                                                         VariantShredReassembler reassembler) {
        if (desc.root().typed() == null) {
            return null;
        }
        // The reassembler reads a variant at any position, but no fixture of a writer exercises a
        // shredded variant below a list or map yet (hardwood#467), so such a read is refused
        // rather than returned untested.
        if (desc.schema().maxRepetitionLevel() > 0) {
            throw new UnsupportedOperationException(ExceptionContext.filePrefix(fileName) + "Shredded Variant '"
                    + desc.path() + "' below a list or map is not yet supported");
        }
        return reassembler != null ? reassembler : new VariantShredReassembler();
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
    boolean isLeafNull(int projectedCol, int valueIndex) {
        if (projectedCol < 0) {
            return true;
        }
        return isNull(leafValidity[projectedCol], valueIndex);
    }

    /// Whether value `valueIndex` is null in `validity` (set bit = present), `null` where every value is
    /// present: the test [#isLeafNull] makes, for a view that holds a column's validity itself.
    static boolean isNull(long[] validity, int valueIndex) {
        return validity != null && (validity[valueIndex >>> 6] & (1L << valueIndex)) == 0L;
    }
}
