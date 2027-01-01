/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;

import dev.hardwood.Experimental;
import dev.hardwood.Validity;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.row.BatchCursor;
import dev.hardwood.internal.reader.row.ColumnBatches;
import dev.hardwood.internal.reader.row.LogicalAccessorKind;
import dev.hardwood.internal.reader.row.RowMistakes;
import dev.hardwood.schema.ColumnSchema;

/// Batch-oriented column reader for reading a single column across all row groups.
///
/// Exposes a column's batch as typed leaf values plus a layer-model view of
/// the schema chain between root and leaf. Each node along the chain
/// contributes zero or one [LayerKind] layer:
///
/// - `OPTIONAL` group → [LayerKind#STRUCT]
/// - `LIST` / `MAP`-annotated group → [LayerKind#REPEATED]
/// - unannotated `repeated` field (group or primitive leaf) outside a
///   `LIST` / `MAP` scaffold → [LayerKind#REPEATED]
/// - `REQUIRED` group / synthetic LIST scaffolding → no layer
///
/// Layers are numbered `0..getLayerCount() - 1` outermost-to-innermost. A flat
/// column (no enclosing nullable groups, no repetition) reports
/// `getLayerCount() == 0` and is queried solely through [#getLeafValidity()]
/// plus the typed value accessors.
///
/// **Polarity:** validity bitmaps carry **set bit = present** semantics.
/// [Validity#NO_NULLS] is the sparse representation of "every item at that
/// scope is present in the current batch."
///
/// **Real items only.** Layer offsets and the leaf array are sized to
/// real-items-only counts. Phantom positions for null/empty parents are
/// excluded; `getLayerOffsets(k)[i+1] - getLayerOffsets(k)[i] == 0`
/// distinguishes empty from null at REPEATED layers (validity carries the
/// null bit).
///
/// **Array ownership.** By default every array and [Validity] handed back by an
/// accessor ([#getInts()], [#getLongs()], [#getLayerOffsets(int)],
/// [#getLeafValidity()], and the rest) belongs to the current batch and is
/// freshly allocated by the call that produced it — [#nextBatch()], or
/// [ColumnReaders#nextBatch()] for a reader of a group — except
/// [Validity#NO_NULLS], a shared immutable singleton. [#getBinaryDictionary()]
/// returns an object whose entries never change, the same for every batch drawn
/// from one dictionary. A later advance never reuses or overwrites an array
/// returned for an earlier batch — so a
/// returned array may be kept and read after the reader has advanced,
/// including handed off to another thread for processing. The reader itself
/// is still a single-threaded cursor: only one consumer thread may advance it.
/// The [BinaryValues] from [#getBinaryValues()] and the arrays it reads from belong to
/// their batch the same way. Treat returned
/// arrays as read-only: the accessors of one batch share arrays (the dictionary ids,
/// for instance, back [#getStrings()]'s reuse of `String`s), so changing one can
/// change what another accessor of the batch returns.
///
/// **With `reuseArrays()`, do not keep a batch's arrays after advancing.** On a reader built with
/// that option, the arrays, [Validity], dictionary ids, and [BinaryValues] with its buffers are
/// valid only until the next advance or close. The reader can then overwrite them with values of
/// later batches, from other threads and at any time, so code that still reads them, on this
/// thread or another, can get wrong values **without an exception**. A [BinaryDictionary]
/// and the array of [#getRowIndexes()] are never overwritten and may be kept. Look up a batch's
/// ids in the dictionary of the same batch, as a later batch can have a different one.
///
/// **This API is [Experimental]:** the shape of the batch accessors and
/// layer representation may change in future releases without prior
/// deprecation.
@Experimental
public class ColumnReader implements Closeable {

    private final BatchCursor cursor;
    private final int payloadIndex;
    private final ColumnSchema column;
    private final boolean nested;
    private final NestedLevelComputer.Layers layers;

    /// Whether this view belongs to a [ColumnReaders] group, which advances and closes the
    /// cursor; otherwise this view is the cursor's only one and does both itself.
    private final boolean groupMember;

    // Current batch state, adopted from the payload column's column batch (flat uses
    // FlatColumnBatch, nested uses NestedColumnBatch)
    private FlatColumnBatch currentFlatBatch;
    private NestedColumnBatch currentNestedBatch;
    private int recordCount;

    // Real-items-only view, computed lazily and cached per batch: of a nested batch, or of the
    // struct layers above a flat leaf. Cleared when the batch is dropped.
    private NestedLevelComputer.RealView currentRealView;
    private boolean realViewComputed;

    // Cached real-items-only typed leaf arrays for nested batches. Allocated
    // on first access and cleared when the batch is dropped.
    private Object cachedRealValues;
    private BinaryValues cachedBinaryValues;
    private boolean dictionaryResolved;
    private int[] cachedDictionaryIds;
    private BinaryDictionary cachedBinaryDictionary;
    /// The last dictionary handed out, kept across batches so every batch drawn from the same
    /// chunk dictionary returns the same instance.
    private BinaryDictionary lastBinaryDictionary;
    private byte[][] cachedBinaries;
    private String[] cachedStrings;
    private BinaryBatchValues cachedFloat16Bytes;


    /// A view of payload column `payloadIndex` of `cursor`, advanced by a [ColumnReaders] group
    /// when `groupMember` is set and by its own [#nextBatch()] otherwise.
    ColumnReader(BatchCursor cursor, int payloadIndex, NestedLevelComputer.Layers layers, ColumnSchema column,
                 boolean groupMember) {
        this.cursor = cursor;
        this.payloadIndex = payloadIndex;
        this.groupMember = groupMember;
        this.column = column;
        this.layers = layers;
        this.nested = ColumnCursor.repeats(column);
    }

    // ==================== Batch Iteration ====================

    /// Advance to the next batch. A batch holds at least one record: under a filter, the
    /// batches the filter keeps no record of are passed over.
    ///
    /// **One reader advances only itself.** Readers built separately — each from its own
    /// [ParquetFileReader#buildColumnReader(String)] — are independent cursors, and the
    /// batch a reader hands out is sized for the columns *it* reads. A batch of a
    /// `BYTE_ARRAY` column therefore covers fewer rows than a batch of an `INT32` one over
    /// the same file, and a filtered reader is sized for its predicate's columns as well as
    /// its own. Two such readers reach different rows on their nth batch.
    ///
    /// So do not pair them: `while (a.nextBatch() & b.nextBatch())` ends when whichever
    /// reader has the larger batches runs out first, and the values it took from each on any
    /// given turn are from different rows. Neither reader reports anything wrong, because
    /// neither is wrong — each is a complete, correct read of its own column.
    ///
    /// To read several columns of the same rows, use [ColumnReaders], from
    /// [ParquetFileReader#buildColumnReaders(dev.hardwood.schema.ColumnProjection)]. Its
    /// readers share one decode pipeline and one batch size, and [ColumnReaders#nextBatch()]
    /// advances all of them. A reader obtained from a [ColumnReaders] shows the group's
    /// current batch and does not advance on its own: this method throws
    /// [IllegalStateException] for it.
    ///
    /// Once a call on a reader built on its own has thrown, that reader cannot go on: no batch is
    /// available, and every later call throws the same exception again, or an
    /// [IllegalStateException] after an [java.io.InterruptedIOException].
    ///
    /// @return true if a batch is available, false if exhausted
    /// @throws IOException if the bytes could not be read
    /// @throws java.io.InterruptedIOException if the calling thread is interrupted while it waits
    ///         for the next batch; its interrupt status stays set
    /// @throws dev.hardwood.reader.ParquetReadException if the file's bytes are not what a
    ///         Parquet file can say: a footer or a page index that will not parse, a
    ///         dictionary page the metadata places outside its column chunk, a page whose
    ///         checksum fails, values that do not decode under the encoding declared for
    ///         them. In a multi-file read this covers a later file that is not Parquet at
    ///         all, or whose schema cannot be reconciled with the first file's
    /// @throws IllegalStateException if this reader was closed, on this thread or on another
    ///         while it read, an earlier call was interrupted, or the reader was obtained from a
    ///         [ColumnReaders]
    public boolean nextBatch() throws IOException {
        if (groupMember) {
            throw new IllegalStateException(prefix() + "ColumnReader '" + column.fieldPath()
                    + "' belongs to a ColumnReaders group: advance the group with ColumnReaders.nextBatch()");
        }
        dropBatch();
        if (!cursor.advance()) {
            return false;
        }
        takeUpBatch();
        return true;
    }

    /// Leaves this view without a batch, and clears the lazily-computed, per-batch derived state
    /// (nested real view and the materialised binary/string views), so the accessors recompute it
    /// against the batch taken up next.
    void dropBatch() {
        currentFlatBatch = null;
        currentNestedBatch = null;
        realViewComputed = false;
        currentRealView = null;
        cachedRealValues = null;
        cachedBinaryValues = null;
        dictionaryResolved = false;
        cachedDictionaryIds = null;
        cachedBinaryDictionary = null;
        cachedBinaries = null;
        cachedStrings = null;
        cachedFloat16Bytes = null;
    }

    /// Points this view at its payload column's column batch of the cursor's current batch.
    void takeUpBatch() {
        ColumnBatches batch = cursor.batch();
        currentFlatBatch = batch.flatBatch(payloadIndex);
        currentNestedBatch = batch.nestedBatch(payloadIndex);
        recordCount = batch.columnBatch(payloadIndex).recordCount;
    }

    /// Number of top-level records in the current batch.
    public int getRecordCount() {
        checkBatchAvailable();
        return recordCount;
    }

    /// The index in its file of each record of the current batch: the rows of the file before
    /// it, counted from zero in file order, whether or not the read returns them. Ascending, with
    /// [#getRecordCount()] entries. The array belongs to the batch, also with `reuseArrays()`: the
    /// caller may keep it.
    ///
    /// @throws IllegalStateException if the reader was built without `rowIndexes()`, or no batch
    ///         is available
    public long[] getRowIndexes() {
        checkBatchAvailable();
        return cursor.rowIndexes();
    }

    /// Total number of leaf values in the current batch — sized to real items
    /// only (phantom slots from null/empty parents are excluded). For flat
    /// columns this equals [#getRecordCount()]. For a repeated column it is not
    /// bounded by the configured batch size — the batch size caps records, not
    /// leaf values — so a batch may carry more leaf values than records.
    public int getValueCount() {
        checkBatchAvailable();
        if (!nested) {
            return recordCount;
        }
        return ensureRealView().valueCount();
    }

    // ==================== Layer Metadata ====================

    /// Number of layers in this column's schema chain. `0` for a flat column.
    /// Stable for the lifetime of this reader and safe to call before the
    /// first [#nextBatch()] — useful for sizing consumer-side buffers.
    public int getLayerCount() {
        return layers.count();
    }

    /// Layer kind at `layer`. Stable for the lifetime of this reader and
    /// safe to call before the first [#nextBatch()].
    ///
    /// @throws IndexOutOfBoundsException if `layer` is outside `[0, getLayerCount())`
    public LayerKind getLayerKind(int layer) {
        checkLayer(layer);
        return layers.kinds()[layer];
    }

    // ==================== Per-Layer Buffers ====================

    /// Validity at `layer`. Returns [Validity#NO_NULLS] when no item at
    /// that layer is null in the current batch (the sparse fast path);
    /// otherwise returns a wrapper over the per-item null bitmap.
    ///
    /// @throws IndexOutOfBoundsException if `layer` is outside `[0, getLayerCount())`
    /// @throws IllegalStateException if no batch is available
    public Validity getLayerValidity(int layer) {
        checkBatchAvailable();
        checkLayer(layer);
        return Validity.of(ensureRealView().layerValidity()[layer]);
    }

    /// Offsets at `layer`. Length == count(layer) + 1, with `offsets[count(layer)]`
    /// equal to count(layer + 1) (or to [#getValueCount()] for the innermost layer).
    /// `offsets[i+1] - offsets[i] == 0` denotes an empty list/map.
    ///
    /// @throws IndexOutOfBoundsException if `layer` is outside `[0, getLayerCount())`
    /// @throws IllegalStateException if no batch is available, or the layer is not
    ///         [LayerKind#REPEATED]
    public int[] getLayerOffsets(int layer) {
        checkBatchAvailable();
        checkLayer(layer);
        if (layers.kinds()[layer] != LayerKind.REPEATED) {
            throw new IllegalStateException(ExceptionContext.readPrefix(cursor.fileName(),
                    ExceptionContext.UNKNOWN_ROW_GROUP, column.fieldPath().toString())
                    + "Layer " + layer + " is " + layers.kinds()[layer] + ", not REPEATED");
        }
        return ensureRealView().layerOffsets()[layer];
    }

    // ==================== Leaf Validity ====================

    /// Validity over the leaf-value array, indexed `0..getValueCount()`.
    /// Returns [Validity#NO_NULLS] when no leaf in the current batch is
    /// null.
    public Validity getLeafValidity() {
        checkBatchAvailable();
        long[] raw = nested
                ? ensureRealView().leafValidity()
                : currentFlatBatch.validity;
        return Validity.of(raw);
    }

    // ==================== Typed Value Arrays ====================

    /// The values of an `INT32` column.
    public int[] getInts() {
        checkBatchAvailable();
        Object values = realLeafValues();
        if (!(values instanceof int[] a)) {
            throw typeMismatch("an int");
        }
        return a;
    }

    /// The values of an `INT64` column.
    public long[] getLongs() {
        checkBatchAvailable();
        Object values = realLeafValues();
        if (!(values instanceof long[] a)) {
            throw typeMismatch("a long");
        }
        return a;
    }

    /// The values of a `FLOAT` column, or of a `FIXED_LEN_BYTE_ARRAY(2)` column annotated
    /// `FLOAT16`, each of whose values is widened to `float`.
    public float[] getFloats() {
        checkBatchAvailable();
        Object values = realLeafValues();
        if (!(values instanceof float[] a)) {
            throw typeMismatch("a float");
        }
        return a;
    }

    /// The values of a `DOUBLE` column.
    public double[] getDoubles() {
        checkBatchAvailable();
        Object values = realLeafValues();
        if (!(values instanceof double[] a)) {
            throw typeMismatch("a double");
        }
        return a;
    }

    /// The values of a `BOOLEAN` column.
    public boolean[] getBooleans() {
        checkBatchAvailable();
        Object values = realLeafValues();
        if (!(values instanceof boolean[] a)) {
            throw typeMismatch("a boolean");
        }
        return a;
    }

    // ==================== Varlength Leaf Buffers ====================

    /// The values of a varlength leaf, read by value index. See [BinaryValues] for how a value's
    /// bytes are read.
    public BinaryValues getBinaryValues() {
        checkBatchAvailable();
        ensureRealBinary();
        return cachedBinaryValues;
    }

    // ==================== Dictionary ====================

    /// Each value's entry in the batch's dictionary: value `i` is entry
    /// `getDictionaryIds()[i]` of [#getBinaryDictionary()], and `-1` at a null value.
    /// Length == `getValueCount()`.
    ///
    /// Returns `null` unless every non-null value of the batch was decoded from the
    /// column chunk's dictionary: for every batch of a column without a dictionary, and,
    /// where a writer switched to plain encoding after its dictionary filled up, for the
    /// batch holding the switch and the rest of that row group. Read such a batch through
    /// the value accessors. A batch never draws on two dictionaries: a read that includes
    /// a binary column ends its batches at row-group boundaries. Dictionary ids are exposed for `BYTE_ARRAY`,
    /// `FIXED_LEN_BYTE_ARRAY` and `INT96` columns; for any other column, a `FLOAT16` one included, which
    /// the read holds as floats, this returns `null`.
    public int[] getDictionaryIds() {
        checkBatchAvailable();
        if (!hasBinaryLeaf()) {
            return null;
        }
        ensureDictionary();
        return cachedDictionaryIds;
    }

    /// The dictionary [#getDictionaryIds()] refers to, or `null` for a binary column whose ids are
    /// `null`. Every batch drawn from the same dictionary returns the same instance, so
    /// comparing it with the previous batch's (`!=`) tells when the dictionary changed.
    public BinaryDictionary getBinaryDictionary() {
        checkBatchAvailable();
        ensureDictionary();
        return cachedBinaryDictionary;
    }

    // ==================== Convenience Accessors ====================

    /// Materialises one `byte[]` per leaf value, copying out of the binary
    /// buffer. Returns `null` at indexes where [#getLeafValidity()] is unset.
    /// Allocates one byte array per leaf — hot loops should consult
    /// each value's window in [#getBinaryValues()] directly.
    ///
    /// The returned array has length [#getValueCount()] — i.e. the **real
    /// leaf count**, not [#getRecordCount()]. For a flat column the two
    /// coincide; for `list<binary>` and similar nested chains they
    /// differ, and lookups must go through the appropriate layer offsets
    /// rather than indexing by record.
    public byte[][] getBinaries() {
        checkBatchAvailable();
        if (cachedBinaries != null) {
            return cachedBinaries;
        }
        // copied from the batch value by value, which takes no window and so raises no demand
        // for one in the column's later batches
        BinaryBatchValues values = realLeafBinary();
        int n = getValueCount();
        Validity validity = getLeafValidity();
        byte[][] result = new byte[n][];
        for (int i = 0; i < n; i++) {
            if (validity.isNull(i)) {
                result[i] = null;
                continue;
            }
            result[i] = values.byteArrayAt(i);
        }
        cachedBinaries = result;
        return result;
    }

    /// Convenience: materialises one `String` per leaf value by UTF-8 decoding
    /// each value of [#getBinaryValues()]. Returns `null` at
    /// indexes where [#getLeafValidity()] is unset.
    ///
    /// The column has to hold text: a `BYTE_ARRAY` annotated `STRING`, `ENUM` or
    /// `JSON`, or one carrying no annotation. Every other binary column — a
    /// `DECIMAL`, a `UUID`, a `BSON`, an `INT96` — stores bytes that stand for
    /// something other than characters, and reading them as text is refused; use
    /// [#getBinaries()] / [#getBinaryValues()] for those.
    ///
    /// The returned array has length [#getValueCount()] — i.e. the **real
    /// leaf count**, not [#getRecordCount()]. For a flat column the two
    /// coincide; for `list<string>` and similar nested chains they
    /// differ, and lookups must go through the appropriate layer offsets
    /// rather than indexing by record.
    public String[] getStrings() {
        checkBatchAvailable();
        if (cachedStrings != null) {
            return cachedStrings;
        }
        LogicalAccessorKind.requireText(cursor.fileName(), column, LogicalAccessorKind.Surface.COLUMN);
        BinaryBatchValues bbv = realLeafBinary();
        int n = getValueCount();
        Validity validity = getLeafValidity();
        String[] result = new String[n];
        for (int i = 0; i < n; i++) {
            // stringAt interns via the chunk dictionary when the batch kept it,
            // else decodes from bytes; nulls must be guarded (never interned).
            result[i] = validity.isNull(i) ? null : bbv.stringAt(i);
        }
        cachedStrings = result;
        return result;
    }

    // ==================== Metadata ====================

    public ColumnSchema getColumnSchema() {
        return column;
    }

    /// Releases the resources held by this reader. Idempotent: calling it more than once has
    /// no further effect, and a call on another thread while a close runs, such as the
    /// [ParquetFileReader]'s, returns once that close has completed. A [#nextBatch()] running on
    /// another thread when the reader closes fails with [IllegalStateException]. A reader
    /// obtained from a [ColumnReaders] holds no resources of its
    /// own, and closing it has no effect; [ColumnReaders#close()] releases the group.
    @Override
    public void close() throws IOException {
        if (!groupMember) {
            cursor.close();
        }
    }

    // ==================== Internal ====================

    private String prefix() {
        return ExceptionContext.filePrefix(cursor.fileName());
    }

    private NestedLevelComputer.RealView ensureRealView() {
        if (realViewComputed) {
            return currentRealView;
        }
        if (!nested) {
            // A leaf of non-repeated structs: each struct layer's validity as the task completing
            // the batch derived it, or none absent where no struct above the leaf can be
            FlatColumnBatch flat = currentFlatBatch;
            int layerCount = layers.count();
            long[][] layerValidity = new long[layerCount][];
            if (flat.layerValidity != null) {
                for (int k = 0; k < layerCount; k++) {
                    layerValidity[k] = nullWhereAllPresent(flat.layerValidity[k], recordCount);
                }
            }
            currentRealView = new NestedLevelComputer.RealView(new int[layerCount][], layerValidity, flat.validity,
                    recordCount);
        }
        else {
            // Computed as the cell was filled, and compacted with it where the cursor drops records
            currentRealView = currentNestedBatch.realView;
        }
        realViewComputed = true;
        return currentRealView;
    }

    /// `validity`, or `null` where each of its first `count` bits is set: the task completing a
    /// batch marks a layer's validity whether or not any struct is absent.
    private static long[] nullWhereAllPresent(long[] validity, int count) {
        if (validity == null) {
            return null;
        }
        int present = 0;
        int words = count >>> 6;
        for (int w = 0; w < words; w++) {
            present += Long.bitCount(validity[w]);
        }
        int tail = count & 63;
        if (tail != 0) {
            present += Long.bitCount(validity[words] & (-1L >>> (64 - tail)));
        }
        return present == count ? null : validity;
    }

    /// Returns the leaf-values backing array sized to [#getValueCount()]: the batch's values, which
    /// for a nested column the cell's fill wrote at the real leaf positions. Cached per batch.
    private Object realLeafValues() {
        if (cachedRealValues != null) {
            return cachedRealValues;
        }
        cachedRealValues = trimToValueCount(rawLeafValues());
        return cachedRealValues;
    }

    /// The untrimmed leaf-values backing store.
    private Object rawLeafValues() {
        return nested ? currentNestedBatch.values : currentFlatBatch.values;
    }

    /// Trims a primitive leaf array to exactly [#getValueCount()] entries so the
    /// capacity tail — stale or zero-filled values past the batch's real leaf
    /// count — is never exposed through the typed accessors. Already-exact arrays
    /// and non-array payloads ([BinaryBatchValues], which [BinaryValues] bounds to
    /// the leaf count) pass through untouched, so only the final short batch of a
    /// column ever pays a copy.
    private Object trimToValueCount(Object values) {
        int n = getValueCount();
        return switch (values) {
            case int[] a -> a.length == n ? a : Arrays.copyOf(a, n);
            case long[] a -> a.length == n ? a : Arrays.copyOf(a, n);
            case float[] a -> a.length == n ? a : Arrays.copyOf(a, n);
            case double[] a -> a.length == n ? a : Arrays.copyOf(a, n);
            case boolean[] a -> a.length == n ? a : Arrays.copyOf(a, n);
            default -> values;
        };
    }

    private void ensureRealBinary() {
        if (cachedBinaryValues != null) {
            return;
        }
        BinaryBatchValues.Window window = realLeafBinary().window(nested ? getValueCount() : recordCount);
        cachedBinaryValues = new BinaryValues(window.buffers(), window.bufferIds(), window.starts(), window.ends());
    }

    private boolean hasBinaryLeaf() {
        return BatchValueForm.ofRead(column).isBinary();
    }

    /// Resolves the dictionary view of the current batch: ids only when every non-null
    /// value has one.
    private void ensureDictionary() {
        if (dictionaryResolved) {
            return;
        }
        if (BatchValueForm.isFloat16(column)) {
            // held as floats: no dictionary view, and no need to rebuild the bytes to find that out
            dictionaryResolved = true;
            return;
        }
        BinaryBatchValues bbv = realLeafBinary();
        dictionaryResolved = true;
        if (bbv.dictionary == null) {
            return;
        }
        int leafCount = nested ? getValueCount() : recordCount;
        if (!bbv.idsComplete && lacksAnEntry(bbv.dictIndices, leafCount)) {
            return;
        }
        cachedDictionaryIds = trimToLeafCount(bbv.dictIndices, leafCount);
        if (lastBinaryDictionary == null || !lastBinaryDictionary.wraps(bbv.dictionary)) {
            lastBinaryDictionary = new BinaryDictionary(bbv.dictionary, column, cursor.fileName());
        }
        cachedBinaryDictionary = lastBinaryDictionary;
    }

    /// Whether a present value among the first `leafCount` has no entry id.
    private boolean lacksAnEntry(int[] ids, int leafCount) {
        Validity validity = getLeafValidity();
        boolean anyNull = validity.hasNulls();
        for (int i = 0; i < leafCount; i++) {
            if (ids[i] < 0 && (!anyNull || validity.isNotNull(i))) {
                return true;
            }
        }
        return false;
    }

    /// The current batch's varlength leaf values, after any nested compaction: of a `FLOAT16`
    /// column, which the batch holds widened to floats, the two bytes each value is stored as.
    private BinaryBatchValues realLeafBinary() {
        Object leaf = nested ? realLeafValues() : currentFlatBatch.values;
        if (leaf instanceof BinaryBatchValues bbv) {
            return bbv;
        }
        if (leaf instanceof float[] && BatchValueForm.isFloat16(column)) {
            return float16Bytes();
        }
        throw typeMismatch("bytes");
    }

    /// The stored bytes of the current batch's `FLOAT16` values, rebuilt once per batch from the
    /// floats they widen to, which give back each half's bits ([LogicalTypeConverter#float16Bits]).
    /// A null value's range is empty.
    private BinaryBatchValues float16Bytes() {
        if (cachedFloat16Bytes != null) {
            return cachedFloat16Bytes;
        }
        float[] floats = (float[]) realLeafValues();
        Validity validity = getLeafValidity();
        boolean anyNull = validity.hasNulls();
        byte[] bytes = new byte[floats.length * Short.BYTES];
        int[] starts = new int[floats.length];
        int[] ends = new int[floats.length];
        for (int i = 0; i < floats.length; i++) {
            int start = i * Short.BYTES;
            starts[i] = start;
            if (anyNull && validity.isNull(i)) {
                ends[i] = start;
                continue;
            }
            short bits = LogicalTypeConverter.float16Bits(floats[i]);
            bytes[start] = (byte) bits;
            bytes[start + 1] = (byte) (bits >> 8);
            ends[i] = start + Short.BYTES;
        }
        cachedFloat16Bytes = new BinaryBatchValues(bytes, starts, ends);
        return cachedFloat16Bytes;
    }

    /// The per-batch [BinaryBatchValues] is sized to the read's batch
    /// capacity; only the first `leafCount` dictionary ids are meaningful at the
    /// public-API surface. Trim if needed.
    private static int[] trimToLeafCount(int[] ids, int leafCount) {
        if (ids.length == leafCount) {
            return ids;
        }
        return Arrays.copyOf(ids, leafCount);
    }

    private void checkBatchAvailable() {
        if (currentFlatBatch == null && currentNestedBatch == null) {
            throw new IllegalStateException(prefix() + "No batch available. Call "
                    + (groupMember ? "ColumnReaders.nextBatch()" : "nextBatch()") + " first.");
        }
    }

    private void checkLayer(int layer) {
        if (layer < 0 || layer >= layers.count()) {
            throw RowMistakes.layerIndex(cursor.fileName(), layer, layers.count(), column.fieldPath().toString());
        }
    }

    private IllegalArgumentException typeMismatch(String wanted) {
        return LogicalAccessorKind.mismatch(cursor.fileName(), column.fieldPath().toString(), column.type(),
                column.logicalType(), wanted, LogicalAccessorKind.Surface.COLUMN);
    }
}
