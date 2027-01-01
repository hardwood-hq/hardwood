# Column reader

Describes what `ColumnReader` exposes and how a batch reaches it: the layer model of a column's schema chain, sentinel-suffixed layer offsets, the `Validity` bitmap, fixed-width and variable-length leaf values and dictionary ids, the real-items view that turns the pipeline's raw batches into that shape, the cursor, batch and view split that advances one or several readers over one decode pipeline, how a column read takes `head` and `skip`, and how the column and row readers report the index of each row in its file.

Related documents:

- [READ_PIPELINE.md](READ_PIPELINE.md): how pages become published batches (the read's `ReadEngine`, the decoded columns, `BatchExchange`, batch sizing, `ReaderConfig`)
- [NESTED_DECODE.md](NESTED_DECODE.md): how definition and repetition levels become nested batches (cells, index modes, the real view built before publish, the fixed-size-list fast path)
- [VALUE_DECODE.md](VALUE_DECODE.md): value decoders and dictionaries
- [RECORD_FILTERING.md](RECORD_FILTERING.md): exact filtering on the column readers (selection and compaction)
- [ROW_READER.md](ROW_READER.md): the row readers, whose `head` and `skip` the column readers share
- [docs/content/reference/column-reader.md](../docs/content/reference/column-reader.md): the accessors, batches, dictionary ids and validity as users see them
- [docs/content/how-to/column-reader.md](../docs/content/how-to/column-reader.md), [docs/content/concepts/nested-columns.md](../docs/content/concepts/nested-columns.md) and [docs/content/concepts/reader-models.md](../docs/content/concepts/reader-models.md): user-facing semantics

## Batch model and layers

A `ColumnReader` reads one leaf column. Each batch holds a number of top-level records (`getRecordCount()`) and the leaf values those records carry (`getValueCount()`). Between the root and the leaf, the column's schema chain surfaces as a sequence of **layers**, numbered `0..getLayerCount()-1` from outermost to innermost. The leaf itself is not a layer; it has its own accessors.

The model follows Apache Arrow's nested columnar layout: one validity bitmap per nullable scope, one offsets array per repeated scope, set bit meaning present, and an offsets-plus-bytes pair for variable-length values. The shared part is the model, not the bytes: validity is a packed `long[]`, offsets are `int[]`, value bytes are `byte[]`.

### Deriving layers

`NestedLevelComputer.computeLayers` derives each leaf's `Layers` descriptor: each node on a leaf's chain contributes zero or one layer, a `STRUCT` for an optional group and a `REPEATED` for a list, a map or an unannotated repeated field. The rules per node, and the definition-level thresholds that drive validity and item counting, are in [NESTED_DECODE.md](NESTED_DECODE.md#schema-to-layers).

A user's optional group keeps its `STRUCT` layer inside a list or map, so for `list<optional group customer { optional int32 age }>` the layers are `[REPEATED, STRUCT]` and customer-null stays distinct from age-null at every depth. A map reports `REPEATED`; `LayerKind` does not distinguish map from list, and a consumer that needs the distinction reads `getColumnSchema()`. `getLayerCount()` and `getLayerKind(k)` are fixed for the reader's lifetime and answer before the first `nextBatch()`.

### Items at a layer

Every per-layer buffer is sized to the number of items at that layer:

- `count(0) == getRecordCount()`.
- For `k > 0`: `count(k) == count(k-1)` when layer `k-1` is `STRUCT`, and `getLayerOffsets(k-1)[count(k-1)]` when it is `REPEATED`.
- `getValueCount() == count(getLayerCount())`.

Only `REPEATED` layers change cardinality. A column with only `STRUCT` layers above the leaf has `getValueCount() == getRecordCount()`. The batch size caps records, never leaf values, so a repeated column's `getValueCount()` can exceed it; a record is never split across batches.

Tests: `ColumnReaderLayerModelTest`, `UnannotatedRepeatedListTest`, `LegacyTwoLevelListOfListsTest`, `MapKeyOnlyTest`.

## Offsets and validity

### Offsets

`getLayerOffsets(k)` has length `count(k) + 1`. Entry `i` is the index of item `i`'s first child at layer `k+1` (or in the leaf array for the innermost layer), and the final entry is the sentinel `count(k+1)`, so `offsets[i+1]` is valid for every item and consumer loops need no last-item special case. Offsets are per batch and `int[]`.

`getLayerOffsets(k)` throws `IllegalStateException` on a `STRUCT` layer. `getLayerKind(k)`, `getLayerValidity(k)` and `getLayerOffsets(k)` throw `IndexOutOfBoundsException` for `k` outside `[0, getLayerCount())`, worded in `RowMistakes` as every index mistake is; the last two throw `IllegalStateException` before the first batch, ahead of the layer test.

### Real items only

Layer offsets and the leaf array count **real items only**. A null or empty container at a `REPEATED` layer contributes no child slot; there are no phantom positions. Consequences:

- `offsets[i+1] == offsets[i]` means container `i` has no entries. Whether it is null or present-and-empty is read from `getLayerValidity(k).isNull(i)`; there is no separate empty marker.
- `getInts()[j]` is the `j`-th real leaf of the batch, in record order.

Values at a position where the leaf or an enclosing scope is null are unspecified. A consumer checks validity before reading a value.

### Validity

`Validity` (`dev.hardwood`) is an interface with two internal implementations. It is shared vocabulary: the reader returns it and the writer accepts it as a column's null mask.

| Shape | Returned when | `hasNulls()` | `words()` |
|---|---|---|---|
| `Validity.NO_NULLS` (`NoNullsValidity`, identity-stable singleton) | no item at the scope is null in the batch | `false` | `null` |
| `BackedValidity` over a packed `long[]` | at least one item is null | `true` | the backing array, not copied |

`getLeafValidity()` covers `0..getValueCount()`, `getLayerValidity(k)` covers `0..count(k)`. There is no `null` return and no nullable bitmap for a consumer to forget.

**Bit layout.** Set bit means present. Word `w` covers items `[w*64, w*64+64)`, lowest bit lowest item. Bits at or past the scope's item count are undefined and never read. The accessors are named for nullability (`isNull`, `isNotNull`, `hasNulls`, `nullCount`, `nextNull`, `nextNotNull`), matching `RowReader.isNull`, while storage keeps Arrow's present polarity.

**The sparse "no nulls" signal.** Throughout the pipeline a `null` bitmap reference means every item at that scope is present: `FlatColumnBatch.validity` for a flat batch, and each slot of `RealView.layerValidity` / `RealView.leafValidity`. Producers allocate a bitmap lazily on the first absent item, back-filling the present bits before it, so an all-present batch allocates none. `Validity.of(long[])` maps `null` to `NO_NULLS`. The `hasNulls() == true` answer of the backed shape therefore relies on every internal producer publishing `null` rather than an all-set bitmap; `BackedValidity` does not inspect its words. Untested for producers.

**Caller-owned sizing.** `BackedValidity` carries no item count and performs no bounds check, so `isNull(i)` is one word load and mask. The count-taking methods take `count` because `NO_NULLS` has no intrinsic length. Whoever hands an array to `Validity.of` guarantees at least `(count + 63) >>> 6` words for every `count` and index later used, and does not mutate the array afterwards. Internal producers trim their bitmaps to exactly that word count.

`words()` gives consumers three loop shapes over one value: per item through `isNull(i)`, an inlined word/mask test, or a word-wise scan with `Long.numberOfTrailingZeros` that skips runs of nulls. The user-facing loop guidance, including hoisting `hasNulls()` out of the loop, is in [docs/content/how-to/column-reader.md](../docs/content/how-to/column-reader.md).

Tests: `ValidityTest`, `ColumnReaderLayerModelTest`, `ColumnReadersTest`.

## Leaf values

### Fixed-width

`getInts()`, `getLongs()`, `getFloats()`, `getDoubles()` and `getBooleans()` return the typed leaf array. The accessor matching the column's physical type is the only one that succeeds, a `FLOAT16` column reading through `getFloats()`, as the read decodes it into floats ([VALUE_DECODE.md](VALUE_DECODE.md#batch-value-forms)); any other throws the `IllegalArgumentException` `LogicalAccessorKind` words for every accessor surface, naming the column, its type and the accessor that reads it. The returned array has length exactly `getValueCount()`: a batch's array, sized to its capacity, is trimmed with a copy when the batch is short, so a capacity tail is never exposed. Physical values only, apart from a `FLOAT16` widened to `float`; no other logical-type conversion is applied.

### Variable-length

`BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` and `INT96` leaves are carried as `BinaryBatchValues` (`internal.reader.batch`) instead of one `byte[]` per value: a value from a dictionary page is its entry id in the batch's dictionary, a value from a plain page, or a null, is a view `[starts[i], ends[i])` into one of the batch's buffers (see **Dictionary values** and **The window** below). `getBinaryValues()` exposes the values as a `BinaryValues`, read by value index:

- **A per-value window.** Value `i` is `[start(i), end(i))` of `buffer(i)`, for `i` in `[0, size())` with `size() == getValueCount()`. A null value's range is empty. A caller reads a value's bytes from its own window; the window is the public shape so that the storage behind it stays the reader's to choose. `buffer(i)` promises no sharing between values, no identity across calls and no zero copy: storage the window cannot point into is served from a copy, and an off-heap accessor can be added beside it.
- **No per-byte accessor.** A per-byte read checked against the value's length keeps its check inside the caller's loop; an unchecked one reads past the value into its neighbour. A loop over the window compiles as one over a raw array.
- **No per-value string accessor.** Taking a batch's window lays out a view for every value (see **The window** below); `getStrings()` resolves strings through the dictionary without one and is the string accessor.
- **A final class.** Its call sites in a caller's loop stay monomorphic and inline. A callback API would put one call site inside the library, megamorphic across callers.
- Views are not contiguous or ordered, and may overlap. A dictionary value's view points at its entry in the dictionary's own bytes, so values naming one entry cover the same bytes; a value from a plain page is copied once, by its segment, into a chunk of the batch ([READ_PIPELINE.md](READ_PIPELINE.md#decoded-columns)).
- `getBinaryValues()`, `getBinaries()` and `getBinaryDictionary()` throw the same `IllegalArgumentException` on a fixed-width column.

No dictionary value is copied into a batch. A batch of binary values draws on at most one dictionary ([Dictionary ids](#dictionary-ids)), whose chunks of entry bytes are held once for the column chunk; a view into them records a buffer id and two `int`s and copies no bytes. Views must stay free to overlap and to leave value order: that freedom is what lets a dictionary value point at its entry instead of being copied.

**Bounded chunks.** A segment copies its plain values' bytes into chunks of the batch of at most 256 KB (`PlainBytes`, `BinaryBatchValues.CHUNK_BYTES`), a value never spanning two, so a batch allocates no array whose size grows with the batch. G1 allocates an array larger than half a heap region as a humongous object, in whole old-generation regions, and the smallest region is 1 MB; a humongous array per batch starts a concurrent cycle per batch. A value longer than a chunk gets a buffer of its own length, the one humongous allocation a read of such values cannot avoid. A dictionary's bytes are the column chunk's, held once for every batch drawing on it, in chunks within `ArrayBound.MAX_BYTES`, half of G1's smallest region less an array header ([VALUE_DECODE.md](VALUE_DECODE.md#dictionary-pages)). They are never buffers of a batch, only of a window, so a batch's buffers are the chunks its own fill wrote. A row read's recycled flat holder keeps the full chunks of its last fill for its next one (`BinaryBatchValues.keepChunks`), so a read allocates its chunks once per holder rather than once per batch: its batches are read before the holder is refilled. A leaf below a struct is the exception: a `PqStruct` held past `next()` reads its batch, so the reader takes the batch's values off the holder before handing it back ([ROW_READER.md](ROW_READER.md#values-and-nullness)), and such a leaf allocates its chunks per batch, as a nested cell does. A fill there takes a full chunk where at least half a chunk's bytes remain and an exact-size buffer otherwise, so a full chunk is at most half empty and a segment of few bytes holds no more than them. Such a batch shares no buffer with another: compacting it fails. A column reader with `reuseArrays()` can also keep full chunks when the cursor has no filter, offset or limit to apply. Otherwise a returned holder releases its chunks and dictionary because a compacted copy may share them.

**Dictionary values.** A batch holds each value in one form, fixed by its fill: a dictionary value as its entry id, every other value as its view. Reading one value's bytes (`BinaryBatchValues.buffer`, `start`, `end`, and the accessors that copy, decode, test or compare a value) goes through the entry where the value has one (`ByteArrayDictionary.entryBuffer`, `entryStart`, `entryEnd`) and through the view otherwise. That costs an offset lookup per value, small beside what such a read does with the bytes, and nothing for a consumer of the entry ids or of strings, which resolve through them. Only a segment of plain values allocates the view arrays, so a batch whose values all come from dictionary pages has none, nulls included: a null without a view reads as empty. A null writes its empty view only into view arrays already allocated (by another segment, or by an earlier fill of a recycled batch); arrays allocated after it start zeroed, which is the empty view. The cell completes the batch before publishing it. Its contents stay unchanged until the holder returns to the pool, so another thread can read the published batch without further synchronization during that interval.

**The window.** A loop over every value's bytes, the public `BinaryValues`, reads views laid out in value order: resolving each value through its entry there, at random offsets into the dictionary, is what such a loop cannot afford. The window (`BinaryBatchValues.Window`) is that layout, derived from the batch: a view for every value, and buffers that are the batch's own followed by the dictionary's chunks. It is built at most once per batch, never changes once built, and never changes the batch:

- **At completion**, by the thread that completes the cell, where the column's consumer has asked for a window before (`ViewDemand`, raised by `ColumnReader.getBinaryValues()`, one per column and read, never lowered), and published with the batch.
- **On demand**, by `getBinaryValues()` on the reading thread, for a batch completed before the first request, and held in the reader's per-batch caches. Only the batches in flight at the first request are read this way.

A column whose consumer never takes a window never builds one. `BinaryValues` holds the window's arrays, trimmed to the batch's values, so a caller's loop over it never branches on how a value was encoded. The binary batch matchers read a batch's own views directly, which cover every value only in a batch without a dictionary; every binary batch matcher sits behind the dictionary-space wrapper, which hands the delegate only such batches ([DICTIONARY_SPACE_EVALUATION.md](DICTIONARY_SPACE_EVALUATION.md)). Filtered compaction takes the kept values' entry ids and views, and shares the raw batch's buffers with the compacted one; no later fill writes them. Where the raw batch has a window, compaction takes the kept values' views from it as well, so a filtered read of a column whose consumer takes windows keeps getting them from the completing thread.

Layer offsets and binary views are orthogonal: layer offsets say which leaf values belong to a container, binary views say which bytes belong to a leaf value.

A view is `int`, which bounds one buffer, not the batch: a batch's bytes are spread over its buffers. Where a nested batch has phantom positions, the thread that fills it gathers the real values' views; the gathered batch shares the raw batch's buffers, which it never outlives.

`getBinaries()` and `getStrings()` materialise one `byte[]` or `String` per leaf, `null` at null positions, and cache the result per batch. `getStrings()` requires a text column (`BYTE_ARRAY` annotated `STRING`, `ENUM` or `JSON`, or unannotated) and throws `IllegalArgumentException` otherwise; on a dictionary-encoded `STRING`, `ENUM` or `JSON` column it returns one interned `String` per dictionary entry through the batch's dictionary indices (see [VALUE_DECODE.md](VALUE_DECODE.md)), and on an unannotated column one `String` per value. Both arrays have length `getValueCount()`, not `getRecordCount()`.

Tests: `ColumnReaderLayerModelTest`, `ColumnReadersTest`, `BinaryBatchValuesTest`, `FlatBinaryViewsTest`, `DictionaryNullViewsTest`, `BinaryFillChunksTest`.

### Dictionary ids

`getDictionaryIds()` gives each value's entry in the batch's dictionary, and `getBinaryDictionary()` the dictionary itself: a `BinaryDictionary` (`size()`, `getBinary(e)`, `getString(e)`) over the chunk's `ByteArrayDictionary`. `BinaryDictionary` is the one subtype so far of the sealed `ColumnDictionary`; a primitive dictionary would join it as its own subtype with a typed accessor (`getIntDictionary()` and so on), the way the leaf accessors are typed per physical storage, while `getDictionaryIds()` stays type-neutral. A consumer that works per entry (aggregating, grouping, mapping to its own keys) does that work once per dictionary instead of once per value.

- **One dictionary per batch.** A read that decodes a binary leaf ends every batch at a row-group boundary ([READ_PIPELINE.md](READ_PIPELINE.md#when-a-batch-closes)), so a batch never draws on two column chunks' dictionaries.
- **All or nothing.** The ids are returned only when every non-null value of the batch has one; a batch holding a value a writer stored plain after its dictionary filled up returns `null` from both accessors, and the consumer reads the binary views. The fill records whether every segment of the batch wrote ids (`BinaryBatchValues.idsComplete`), and a compacted batch inherits the record; `ColumnReader` checks the ids against the leaf validity only when it is unset, so a batch whose id-less segments hold only nulls still returns ids, and a filtered batch is judged by the values it kept. The id at a null is `-1`, which flat and nested cells both record, so a consumer that skips nulls by id, or forgets to, fails on index `-1` instead of counting nulls into entry 0.
- **One object per dictionary.** `ColumnReader` keeps the last `BinaryDictionary` it handed out and reuses it while the batch's `ByteArrayDictionary` is the same, so a consumer detects a new dictionary by identity. Its entries never change, and it hands out copies (`getBinary`) or the cached `String`s (`getString`). The dictionary's own bytes reach the caller through `BinaryValues.buffer(i)` instead: a dictionary-encoded value's view is the entry where it lies in the dictionary, so the chunk of the dictionary holding it is shared by every batch drawing on that dictionary. Nothing writes it once the dictionary is parsed, and the `BinaryValues` JavaDoc tells the caller not to, which makes it the one exception to the ownership rule below. The `String` cache is filled lazily with plain writes, shared with string reuse on the row readers; values are always correct, but two threads may decode the same entry once each, so the contract promises equal strings, not one instance. `getString` refuses a column that does not hold text, which is why the public type wraps the internal dictionary together with the column rather than exposing it.
- **Binary columns only.** A primitive dictionary's values are looked up into typed arrays as the cell is filled, and the batch keeps no ids; `getDictionaryIds()` returns `null` for them, so ids for a primitive column can be added later without changing documented behaviour, while `getBinaryDictionary()` throws on them like the other binary accessors.

Tests: `ColumnReaderDictionaryIdsTest`, `DictionaryFallbackNullsTest`.

## Real view

A nested column's levels are **raw-counting**: every position in the definition/repetition-level stream occupies a slot, including phantom positions for null or empty parents. Both readers navigate the real-items shape: `ColumnReader` exposes it, and the row reader's flyweights read it ([ROW_READER.md](ROW_READER.md#one-reader)). `NestedLevelComputer.RealView` is the translation: per-layer sentinel-suffixed offsets, per-layer and leaf validity (all over real-item indices, `null` when all present), and the real leaf count. The batch's values are the real leaf values alone: the fill writes each at its real position ([NESTED_DECODE.md](NESTED_DECODE.md#real-view)).

`NestedLevelComputer.computeRealView` builds it layer by layer over the raw levels, using the `Layers` item thresholds: a raw position is an item at layer `k` when its repetition level is at most the number of `REPEATED` layers before `k` and its definition level reaches layer `k`'s content; it is present when its definition level reaches layer `k`'s threshold. Each layer, and the leaf, is counted before it is filled, so its arrays are allocated at their exact size and a validity is allocated only when an item is absent. It takes the levels of a column with repetition. `ReferenceRealView` in the test sources is an independent formulation the view is checked against on random levels (`RealViewEquivalenceTest`).

The view is built on the thread that fills the batch, before publish, which keeps the per-batch level scan off the single consumer thread; record selection compacts the view itself ([NESTED_DECODE.md](NESTED_DECODE.md#real-view), [RECORD_FILTERING.md](RECORD_FILTERING.md#selection)).

**Routing.** A column with repetition is decoded through its levels (`ColumnCursor.repeats`, [NESTED_DECODE.md](NESTED_DECODE.md#which-columns-are-nested)); any other column publishes a `FlatColumnBatch` with a typed value array and one leaf bitmap, which are already real-items, and `ColumnReader` applies the same rule to choose its accessor path. A flat leaf below a struct a record can leave absent (`ColumnCursor.keepsDefinitionLevels`) keeps its definition levels in the fill, and the task completing a batch derives each struct layer's validity from them (`FlatColumnBatch.layerValidity`), as it does for a row read; `ColumnReader` exposes those bitmaps as the view of the leaf's struct layers, without offsets, and never reads the levels. A filtered read compacts the bitmaps with the values.

Tests: `ColumnReaderLayerModelTest`, `FixedSizeListFastPathReadTest`, `ColumnReaderExactFilterTest`.

## Access: cursors and batches

Every column-reader read (one `ColumnReader`, an unfiltered `ColumnReaders` group, a filtered group, a filtered single column) runs on one model:

- **`ColumnCursor`** (`internal.reader.batch`, shared with the row reader) owns the `BatchHolders` of one decoded column of the read and its current column batch, a `DecodedColumnBatch`. `ColumnCursor.advance(exchange, cursors)` takes the read's next batch from its `BatchExchange` and gives each cursor its column batch, as [ROW_READER.md](ROW_READER.md#iterating-batches-and-file-boundaries) describes for the row reader, and returns `-1` at end of stream. A column cursor holds no accessor or cache state; the read's close stops its column.
- **`BatchCursor`** (`internal.reader.row`, shared with the row reader, which opens it for rows: handing every flat column batch back as it moves past it, serving its selection in place rather than compacted, [RECORD_FILTERING.md](RECORD_FILTERING.md#selection)) owns the column cursors of every decoded column, in `ReadProjection.decoded()` order (payload columns first, then filter-only predicate columns), the shared `ReadEngine`, and for a filtered read the `SelectionEngine`. One read feeds every column cursor, which is what keeps the columns row-aligned; the cursor's close closes the read.
- **`ColumnBatches`** (`internal.reader.row`) is the batch a `BatchCursor` currently holds, as the readers take it: the column batch of each decoded column, in decoded order, and the batch's selection and record count. One instance serves every batch of a cursor and is valid until its next advance.
- **Views.** `ColumnReader` holds its cursor and the index of its payload column plus per-batch caches (the real view, trimmed or gathered leaf arrays, the binary window, trimmed dictionary ids, materialised binaries and strings). `ColumnReaders` holds the cursor and one `ColumnReader` per payload column. Views own no pipeline state.

Each cursor has one owner, which advances and closes it. A single `ColumnReader` owns a one-column cursor (`ParquetFileReader.buildSingleColumnReader`) and is its only view; a filtered single column's cursor also holds the predicate columns' column cursors, which have no view. A `ColumnReaders` owns its cursor, and its `ColumnReader`s are group members: views that neither advance nor close it. Single-column readers are single-file; `ColumnReaders` spans the files of an `openAll` reader.

### Index order

`ColumnReaders.getColumnReader(int)` follows the projection's names: index `i` is the `i`-th leaf column the names select, each name's leaves in file schema order (`ProjectedSchema#requestedColumn`). A column several names select sits at each of their positions, all of them holding the same view, so a repeat decodes and derives nothing twice. Leaves are addressed by full path, so a name and the result it produces carry the same qualified name; the row readers, which nest, give each node one position instead (see [ROW_READER.md](ROW_READER.md#index-space)).

Tests: `ProjectionOrderTest`.

### Advancing the cursor

`BatchCursor.advance()` takes the read's next batch through `ColumnCursor.advance`, which gives each column cursor its column batch; a filter-only column has none in a batch statistics proved (see [RECORD_FILTERING.md](RECORD_FILTERING.md#filter-only-column-skip)). Column batches of differing record counts throw an `IllegalStateException`. An advance that failed fails every later one, and leaves the readers without a batch, as the row reader's does ([ROW_READER.md](ROW_READER.md#iterating-batches-and-file-boundaries)). With a filter, it then computes the selection and compacts each payload column batch to the matching records. A batch the selection keeps no record of is passed over: `advance()` takes the next batch, so a batch it hands the readers holds at least one record.

A read with no row group left, because statistics, Bloom filters or dictionaries drop every one, such as a point lookup of an absent key, ends every column at once, and the cursor's first `advance()` returns `false`. So does that of a read whose projection reaches no column, such as one of groups without children, also where the read decodes filter-only columns (`NoColumnsFileReadTest`).

Tests: `EmptyFilesReadTest`, `EmptyOffsetIndexTest`.

**View advance.** Only the owner advances a cursor. `ColumnReaders.nextBatch()` has every member drop its batch, advances the cursor, and has every member take up the new batch; a single `ColumnReader`'s `nextBatch()` does the same for itself. A member's `nextBatch()` throws `IllegalStateException`. A member therefore always shows the group's current batch, or none where there is none, and no member can pair rows from a different batch or drop one.

Readers built separately, each from its own `buildColumnReader`, are separate cursors with their own batch sizes; their nth batches cover different rows. Row-aligned multi-column access requires one `ColumnReaders`.

**Closing.** Closing the owner closes the cursor: it emits the record-filter counts, then closes the read, which stops every column, even when emitting the counts fails. Afterwards `nextBatch()` throws `IllegalStateException`, as does one waiting on another thread when the cursor closes: the close stops the columns' streams, which end as stopped rather than finished. Closing a member has no effect. Close is idempotent, and a close on another thread while one runs, such as the parent reader's, waits for it to finish.

Tests: `ColumnReadersTest`, `EngineTrackingTest`, `PrunedToEmptyReadTest`. The lockstep checks of `ColumnCursor.advance` (early exhaustion, diverging record counts, a column batch after the first column ended) are defensive guards. Untested.

### Row selection

`ColumnReaderBuilder` and `ColumnReadersBuilder` take `head` and `skip` with the row reader's meaning ([ROW_READER.md](ROW_READER.md#positioning-head-tail-skip), [RECORD_FILTERING.md](RECORD_FILTERING.md#row-selection-over-the-filtered-relation)). `ParquetFileReader` turns them into the read's row limit and physical skip (`PreparedRead.prepare`), as for a row read, and the cursor's drop and limit:

| Controls | Read | Cursor |
|---|---|---|
| `head(n)`, `skip(m)`, no filter | row limit `n`, physical skip `m` | drops the rows before the skip that the read publishes (`PreparedRead.leadingRows()`) |
| `head(n)`, `skip(m)`, a filter | a cap of `m + n` matching rows | drops the first `m` matching records and returns at most `n` |

Each batch, after the selection, the cursor drops the first selected records the drop still covers, then the selected records past the limit. Each removes selected records at one end of the selection, so what remains are the selected records of one range of the batch: from the first kept one to the first past the limit, or the batch's end. The cursor compacts the payload column batches to them as it does to a filter's selection. A cursor compacts a nested column's column batches through their real-items view ([RECORD_FILTERING.md](RECORD_FILTERING.md#selection)); an unfiltered read whose skip the plan masks out, or with a `head` alone, compacts nothing, since the read itself ends at its limit. Once the limit is reached the cursor returns `false` without polling again, and the read's close stops it. A count is of records, so on a repeated column a record is kept or dropped with all its leaf values.

Tests: `DifferentialColumnReadTest`, `ColumnReaderRowSelectionTest`, `BuilderCombinationTest`.

### Row indexes

A reader built with `rowIndexes()` reports the zero-based index of each row in its file: `getRowIndexes()` per batch on the column readers, `getRowIndex()` for the current row on `RowReader`. An index counts every row of the file, those of row groups and pages the read skips included, and starts from zero in each file; `getFileIndex()`, on `RowReader` and `ColumnReaders`, tells the file, which the batch plan gives every batch, so it takes no option. It is an accessor rather than a column of the schema, so that no name is taken from the file's own columns and `ColumnProjection.all()` stays the file's columns.

A read row says nothing of the rows dropped before it, so the indexes come from the plan. The listing of a file gives each unit the index of its first row, so that no row group is held for it past the file. As the publisher makes a batch, the batch takes from each row group it spans the run of rows it covers (`RowIndexes`, `internal.reader.batch`), and it is published with its column batches, so that indexes and values cannot come apart. `BatchCursor` turns them into indexes, and fails the read where their number is not that of the rows decoded. A row read looks them up by batch record; a column read compacts them with the batch's selection into an array of the batch's own, which `reuseArrays()` does not recycle. The option is set at build time because the batches take their rows from the first unit on; a read without it records nothing, and its accessors throw.

Tests: `RowIndexesReadTest`.

### Excluded rows

A reader built with `excludeRows(RowIndexSet)` leaves out the rows at the given indexes of its file. The set is a callback over a range of indexes, so Parquet's lack of a notion of deleted rows stays the caller's matter and no bitmap format enters core.

**Exclusion is part of the unit's plan.** `PagePlanner` asks the set for the indexes within a row group once, as it plans the unit, and takes them out of the unit's rows (`RowRanges.without`, `UnitPlan.rows`). From there they are rows the plan does not read, as those a page filter drops: page masks trim them, batches come out dense, row indexes and the filter's selection see only the rows left, and a page without a row left is skipped ([FETCH_PLANNING.md](FETCH_PLANNING.md#page-masking)). No stage after the plan knows of excluded rows. A row group whose filter leaves no row does not ask the set.

**What cannot be planned is refused at build time**, never in the middle of a read:

- A repeated column without an OffsetIndex takes no page mask ([the mask-capability gate](FETCH_PLANNING.md#the-mask-capability-gate)), and a filter's fallback, reading all rows, would return excluded ones. `PreparedRead.prepare` checks every row group the read lists.
- `head`, `skip` and `tail` land by the row counts of the footer, before any excluded row is known.
- Over several files an index does not name a row.

A failure of the set is the caller's and not the file's, so it reaches the consumer with its own type and the file and row group added, and is not restated as a `ParquetReadException`.

Tests: `ExcludeRowsTest`, `RowRangesTest`.

## Lifetime and ownership of batch buffers

By default a column-reader cursor hands back to its `BatchHolders` only the batches no reader sees, so a batch a reader hands out is never refilled ([READ_PIPELINE.md](READ_PIPELINE.md#batchexchange)). Every array and `Validity` a `ColumnReader` accessor returns belongs to the current batch and is never reused or overwritten by a later `nextBatch()`, except `Validity.NO_NULLS`; the `BinaryDictionary` from `getBinaryDictionary()`, and the array `BinaryValues.buffer(i)` returns for a dictionary-encoded value, are shared by the batches of one dictionary, whose entries never change ([Dictionary ids](#dictionary-ids)). A consumer may keep a returned array after advancing and hand it to another thread. The public contract is stated in the `ColumnReader` JavaDoc and the how-to.

With `reuseArrays()`, the caller finishes using batch arrays and views before advancing or closing. A caller that keeps one reads a later batch's values, or a fill in progress; the reader does not detect this, so the user documentation and the JavaDoc of the option state the consequence. The caller may keep a `BinaryDictionary`, whose entries never change, to resolve ids of its own column chunk. On advance the cursor also returns whole flat holders. A compacted copy never goes back to the pool because it may lack the storage its producer needs. The original goes back after selection.

The default ownership relies on two mechanisms.

- The cursor hands a flat column batch back to its holders only where no view has observed it: a filter-only column's, one compacted into a copy, or one of a batch that returns no record. The copy shares no array a later fill writes; a variable-length leaf's shares the byte chunks and the dictionary, which a refill replaces rather than overwrites. A batch returned whole is served as published and stays with the reader.
- A nested cell allocates its batch's arrays at their final size and writes each value into them once ([NESTED_DECODE.md](NESTED_DECODE.md#cells)), so no array is shared with another batch or written after publish.

The reader is single-threaded: one consumer thread calls `nextBatch()` and the accessors. Per-batch caches on the view are dropped with its batch, before each advance. `Validity.NO_NULLS` is shared across batches, and is immutable.

Tests: `ColumnReaderBatchArrayIdentityTest`, `ColumnArrayReuseTest`.

## Boundaries

- **Arrow-compatible buffers (#153).** Validity, offsets and value bytes are Java arrays, and the public accessors return them as arrays (`Validity.words()`, `getInts()`, `getLayerOffsets()`) or windows into arrays (`getBinaryValues()`). A layout Arrow consumers could take without a copy needs accessors of its own, since these signatures cannot expose off-heap buffers without copying each batch; the model (validity polarity, sentinel layer offsets, real items only) carries over unchanged.
- **Caller-provided buffers (#737).** The arrays a batch hands out are allocated for it; a fill-into-caller-buffers contract for zero-allocation reads does not exist.
- **Logical types (#514).** The accessors return physical values only; logical conversion for columnar consumers is not exposed.
- **`tail` on the column readers.** The column builders have no `tail`; the row reader's tail plan is single-file and not shared with the column path.
- **API stability (#522).** The column reader is `@Experimental` as a whole: `ColumnReader`, `ColumnReaders`, the `ColumnReaderBuilder` and `ColumnReadersBuilder` of `ParquetFileReader` and the methods returning them or the readers, `LayerKind`, `BinaryValues`, `ColumnDictionary`, `BinaryDictionary` and `Validity`.
- **Per-batch `int` offsets.** Layer offsets and binary views are `int[]`, which bounds one batch to `Integer.MAX_VALUE` leaf values, and one of its binary buffers to as many bytes. They are per batch, so a file larger than that is not affected; a batch beyond it would need a separate API decision.
- **Compressed leaf shapes.** Leaves are materialised as typed arrays or binary views, with dictionary ids for binary leaves. Primitive dictionary ids and run-end encoded leaves are not part of the public shape.
