# Writer encoding

Describes how the writer turns a buffered column chunk into bytes: the chunk and page layout, how each chunk's value encoding is chosen, the codecs, the statistics and size statistics written into the footer, the page index and the Bloom filters.

Related documents:

- [WRITER.md](WRITER.md): the write model, the row-group lifecycle and sizing, memory and threading
- [WRITER_INPUT.md](WRITER_INPUT.md): schema construction, `ColumnBatch`, shredding into levels and `RowWriter`
- [WRITER_VALIDATION.md](WRITER_VALIDATION.md): the interop gate and coverage assertion
- [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md): how a reader consumes the statistics and Bloom filters written here
- [FETCH_PLANNING.md](FETCH_PLANNING.md): how a reader fetches the page index and Bloom filters this layout places together
- [VALUE_DECODE.md](VALUE_DECODE.md): the read-side decoders these encoders invert
- [docs/content/reference/writer.md](../docs/content/reference/writer.md) and [docs/content/concepts/write-model.md](../docs/content/concepts/write-model.md): the user-facing options and tables

## Chunk and page layout

`ColumnChunkBuffer` owns one leaf column's chunk for the open row group. While records arrive it retains the levels a byte per entry and each present value, interned into a dictionary or copied into the `ChunkValues` store; no page exists yet. At flush it encodes the whole chunk: the dictionary page where the chunk has one, then the data pages one by one, each cut, framed, compressed and handed to a `ChunkSink`: the `OutputFile` itself, or a buffer held until the chunks ahead of it are written ([WRITER.md](WRITER.md#threading)). The chunk's encoding is settled before its first page is produced, so nothing is revisited once written.

The work splits along two seams. `ColumnChunkBuffer` holds the type-agnostic half: level streams, page cutting, compression, CRC, and the dictionary index stream. A per-physical-type `ChunkValues` (`IntChunkValues`, `LongChunkValues`, `FloatChunkValues`, `DoubleChunkValues`, `BooleanChunkValues`, `BinaryChunkValues`) holds the typed half: the value store, the dictionary, and the statistics collector. The shredder hands the buffer source positions only, so the buffer never sees a typed value. A per-encoding `ValueEncoder` writes a page's value section ([Encoders](#encoders)); neither the buffer nor a `ChunkValues` names an encoding.

### Column chunk

A dictionary-encoded chunk is laid out as:

```
<dictionary page>   DICTIONARY_PAGE header, PLAIN body       ← dictionary_page_offset
<data page 0>       data page header, RLE_DICTIONARY values  ← data_page_offset
<data page 1>       ...
```

Any other chunk is its data pages alone, starting at `data_page_offset`, with `dictionary_page_offset` absent. The dictionary page comes first and `dictionary_page_offset` is always set when it exists; the writer does not use the format's implicit-dictionary form.

**A chunk is encoded one way throughout.** Every data page of a chunk carries the same value encoding, and a dictionary page is written only for a chunk whose data pages are `RLE_DICTIONARY`. Every data page of a file is of the version `WriterConfig.dataPageVersion` names: `DATA_PAGE` (V1, the default) or `DATA_PAGE_V2`. The encoding may differ between chunks of one column: under `AUTO` each chunk is decided on what it holds.

`ColumnMetaData` records what the chunk uses:

| Field | Written as |
|---|---|
| `encodings` | `RLE` where the column has a level stream; then `PLAIN` and `RLE_DICTIONARY` for a dictionary chunk, or the chunk's one value encoding otherwise. `PLAIN` appears only where something in the chunk is plain |
| `encoding_stats` | A dictionary chunk: one `DICTIONARY_PAGE`/`PLAIN` entry with count 1 and one data-page entry under `RLE_DICTIONARY` counting its data pages. Any other chunk: one data-page entry under its value encoding. A data-page entry is of page type `DATA_PAGE` or `DATA_PAGE_V2`, as the file's pages are. A flushed row group holds at least one row, so the list is never empty |
| `codec` | The file-wide codec |
| sizes | Compressed size is what was written; uncompressed size restores each body to its pre-compression length. Both include the page headers |

The complete `encoding_stats` inventory is what lets a reader prove a Hardwood-written dictionary covers every value of its chunk, making the chunk eligible for dictionary pruning ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#dictionaries)).

### Pages

A data page holds `[rep levels?][def levels?][value section]`, each level stream RLE/bit-packed through `LevelEncoder`. A flat `REQUIRED` column has neither stream. `num_values` counts every level entry, nulls included; only present values reach the value section. The two page versions frame the same streams differently:

| | `DATA_PAGE` (V1) | `DATA_PAGE_V2` |
|---|---|---|
| Level streams | each prefixed by its 4-byte little-endian length | unprefixed; their byte lengths are in the header |
| Compressed | the whole body | the value section only; the level streams are stored as encoded, ahead of it |
| `is_compressed` | — | `true` where the codec shrinks the value section, which is then stored compressed; `false` where it does not, an empty value section and every page under `UNCOMPRESSED` included, the value section then stored as encoded |
| Header counts | `num_values` | `num_values`, `num_nulls` (entries without a value) and `num_rows` (the records the page holds) |

A V2 page's `compressed_page_size` and `uncompressed_page_size` both include its level streams. The value section is the same bytes under either version, and so is the page cut: it charges no framing, and a page holds whole records under both.

The value section of an `RLE_DICTIONARY` page is `[1-byte index bit width][RLE/bit-packed indices]`, running to the end of the page and not length-prefixed. Each page declares its own bit width, sized from its own largest index, so a page whose values sit low in the dictionary pays only for the bits they need. A single-entry dictionary gives a zero bit width. Every other page's value section is its present values under the chunk's value encoding, written by the column's `ValueEncoder`.

The dictionary page is a `DICTIONARY_PAGE` header with `num_values` equal to the dictionary size and encoding `PLAIN`, over the distinct values `PLAIN`-encoded in index order. Indices are assigned in first-seen order. `is_sorted` is not written.

Every page body, dictionary page included, is compressed with the file's codec before framing, except a V2 page's level streams and a V2 value section the codec does not shrink, and every page header carries a CRC-32 over the page as stored: for a V2 page, its level streams followed by its compressed value section. No data page carries inline statistics: its bounds are in the page index.

**Each page decodes without the page before it**, since a reader may seek to any page. A page encodes its value range standalone: its own `DELTA_BINARY_PACKED` header and first value, its own `DELTA_BYTE_ARRAY` prefix baseline (the page's first value has prefix length zero), its own byte streams for `BYTE_STREAM_SPLIT`, its own header, offset array and vectors for `ALP`. The only chunk-level state a page depends on is the encoding choice and, for `RLE_DICTIONARY`, the dictionary page.

### Page cut

A page is cut at flush, on the bytes it encodes to and on the records it holds, at whichever of `pageTargetBytes` and `pageTargetRows` it reaches first. By then the chunk's encoding is settled, so each entry is charged what it will cost: a dictionary-encoded value the index width, a `PLAIN` fixed-width value its width, a `PLAIN` `BYTE_ARRAY` value its 4-byte prefix plus its length from the store's offsets. Levels are charged the width their stream encodes at, which RLE beats on any column whose levels run. The page takes records until the next would cross `pageTargetBytes`, and at least one, so the target is a ceiling that only a single record larger than the whole target can breach.

The three delta encodings and `ALP` are the exception. Their width is a property of the values, which only encoding reveals, so the cut charges each value an upper bound on what it can take. For the delta encodings that is the width the type would take `PLAIN`, and for a `FIXED_LEN_BYTE_ARRAY` value under `DELTA_BYTE_ARRAY` also its entries in the two length streams. The two encodings with length streams charge each page a fixed amount for the headers of these streams and the padding of their last block. `ALP` can exceed it: a value it stores as an exception takes its width plus a 2-byte position. The cut charges an `ALP` value that plus one bit, and each page a fixed amount for its header and its first vector's offset and header; the extra bit per value covers each further vector's offset and header, 17 bytes for `DOUBLE` and 13 for `FLOAT`. `AlpEncoder` keeps every vector within that bound by writing a vector as exceptions alone wherever packing it would cost more ([Encoders](#encoders)). Pages under these encodings land under the target. `AUTO` never chooses them, so only a caller who named one reaches this.

**A page holds whole records.** The page index locates a page by its first record (`first_row_index`), and the format requires every page to start at a record boundary once an `OffsetIndex` is present. On a repeated column the cut therefore ends a page at the start of the record that would cross the byte target, and a record larger than the byte target is a page of its own. `pageTargetRows` counts records, not values, for the same reason.

The record target exists for the page index. Without it, a column whose values encode small (a dictionary column of narrow indices, a run of repeated values) holds a whole row group in one or two pages, and its column index has nothing to prune by.

**A page holds at most as many entries as a reader accepts.** The reader refuses a data page declaring more values, or more uncompressed bytes, than fit the longest array its decode allocates ([VALUE_DECODE.md](VALUE_DECODE.md#page-decode)), so the cut also ends a page at that many entries (`PageLimit.MAX_PAGE_VALUES`), through the same overflow as the byte target, and clamps the byte target to half the longest page a reader accepts (`ColumnChunkBuffer.MAX_PAGE_TARGET_BYTES`): the cut does not charge a page's framing (run headers, level length prefixes), so a page cut at the bound itself could pass it. At the default targets neither binds; they bind only for a caller who raises both targets.

**No page is larger than its codec takes.** A codec sizes its output buffer for the worst case, so what it compresses at once ends below the longest array, at a point that differs per codec; a page, besides, must fit with its header the `int` sizes the format states. `Compressor.accepts` answers for both: SNAPPY, ZSTD and LZ4_RAW ask their library, and every other codec takes `Compressor.MAX_PAGE_BODY_BYTES`. Two kinds of page can reach the limit, the cut keeping every other below it:

- **A single record.** It is a page of its own however large it is, so `RowGroupBuffer.append` refuses it before it is buffered, with an `IllegalArgumentException` naming the column. It is judged by the most its page can take without a dictionary (`ColumnChunkBuffer.maxPageBytes`), since whether the chunk keeps its dictionary is not known until flush. That bound comes from offsets alone and charges every leaf slot a value; a record it would refuse is shredded once to count the entries and values it holds, so a null costs its levels only. The level streams are charged their bit width and a run header's share, not what run-length encoding makes of them, so a list of narrow values can be refused although it would fit.
- **A dictionary.** Its page cannot be split either, so the chunk is written `PLAIN` ([Dictionary decision](#dictionary-decision)), and no value is refused.

GZIP and BROTLI state no bound for their output. A page within a megabyte of the limit that does not compress can still fail at flush under them.

Tests: `WriterLayoutTest`, `WriterDictionaryTest`, `WriterEncodingPolicyTest`, `ColumnMetaDataWriterTest`, `RowGroupDictionaryFilterSourceTest`, `PageEntryLimitTest`, `RowGroupBufferStoreCapacityTest`, `WriterDataPageV2Test`, `WriterInteropTest` (parquet-testing-runner).

## Encoding selection

Every leaf column carries an **encoding policy**, a `ColumnEncoding`, resolved at writer creation from the most specific setting that names it:

1. the policy configured for that column's leaf path (`WriterConfig.Builder.columnEncoding(String, ColumnEncoding)`), else
2. the file-wide default (`WriterConfig.Builder.defaultEncoding(ColumnEncoding)`), else
3. `AUTO` (`WriterConfig.DEFAULT_ENCODING`).

`AUTO` is the writer's decision between `RLE_DICTIONARY` and `PLAIN`, taken per chunk ([Dictionary decision](#dictionary-decision)). Every other policy names an encoding outright, and a column that names one builds no dictionary: its chunks carry that encoding in every row group of the file. There is no separate dictionary switch. Dictionary-or-`PLAIN` is the whole of what `AUTO` decides, so declining a dictionary is naming `PLAIN`, file-wide or for one column.

`ColumnEncoding` is a public enum of its own, separate from `dev.hardwood.metadata.Encoding`, which is the read side's vocabulary for what a file says and carries members no writer input should accept (`PLAIN_DICTIONARY`, `BIT_PACKED`). The accepted set is a compile-time fact, and `AUTO`, a policy rather than an encoding, has a member.

| Policy | Physical types |
|---|---|
| `AUTO` | every writable type |
| `PLAIN` | every writable type |
| `DELTA_BINARY_PACKED` | `INT32`, `INT64` |
| `DELTA_LENGTH_BYTE_ARRAY` | `BYTE_ARRAY` |
| `DELTA_BYTE_ARRAY` | `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` |
| `BYTE_STREAM_SPLIT` | `INT32`, `INT64`, `FLOAT`, `DOUBLE`, `FIXED_LEN_BYTE_ARRAY` |
| `ALP` | `FLOAT`, `DOUBLE` |

`EncodingSupport` is the single table, read by validation and by anything enumerating the writer's capabilities. `AUTO` and `PLAIN` are universal: no data can make either impossible. `AUTO` on a `BOOLEAN` column resolves to `PLAIN`, since one bit per value is already smaller than any dictionary page plus index stream (`EncodingSupport.dictionaryCapable`).

### Configuration, not schema

Neither the codec nor the encoding is part of a Parquet schema: `SchemaElement` carries nothing about storage, while `ColumnMetaData` carries `encodings` and `codec` for one column chunk and page headers carry an encoding per page. Both therefore live on `WriterConfig`. `FileSchema` is what `ParquetFileReader.getFileSchema()` returns, and a storage field on it would have no answer on the read side, where chunks of one column may disagree. The two also vary independently: one schema is written with different codecs for different destinations, and one configuration serves many schemas.

The coupling that remains is the per-column policy, keyed by leaf path and so meaningful only against a schema that has that column. Both are in hand at `ParquetFileWriter.create`, which is where the path is resolved and the type checked.

A column is addressed by its **dotted leaf path** as the schema spells it, synthetic `list.element` and `key_value.key` segments included, because only the full path identifies a leaf in a schema that repeats a name at several depths. The codec is file-wide only, since a page body compresses the same way whatever its type.

### Validation

Each side checks what it can see:

- `WriterConfig.Builder` rejects a null path or policy. Every `ColumnEncoding` member is writable for some type, so there is nothing else to check without a schema.
- `ParquetFileWriter.create` rejects a path matching no leaf column, with a message listing the schema's leaf paths, and a policy illegal for its column's physical type, naming the column, its type and the policy. The file-wide default is held to the same rule as an override: a file-wide `BYTE_STREAM_SPLIT` over a schema with one `BYTE_ARRAY` column fails; the writer does not quietly resolve that column to something else.

Both run before `OutputFile.create()`, after the physical-type and schema-shape checks and before the codec is resolved, so a misconfigured file is never begun.

Tests: `WriterEncodingPolicyTest`, `WriterConfigTest`, `EncodingSupportTest`.

## Dictionary decision

Under `AUTO` a chunk's encoding is chosen once, from the values the whole chunk holds, and the chunk is then encoded as a whole:

1. **While values arrive**, every present value is interned into the chunk's dictionary, which makes the chunk's cardinality exact.
2. **At flush**, the comparison below decides the chunk's encoding, and the chunk is encoded in it page by page.

### The rule

For a chunk holding `N` present values with exact cardinality `K`, compare uncompressed sizes:

- `plainBytes`: the values as `PLAIN`, `N × width` for a fixed-width type and `Σ (4 + length)` for `BYTE_ARRAY` (`ChunkValues.plainValueBits`).
- `dictionaryBytes`: the dictionary body as `PLAIN` over `K` entries (`ChunkValues.dictionaryPlainBytes`), plus the index stream at `bitWidth(K − 1)` bits per value. Run headers are left out, being a fraction of a percent of the stream.

The chunk is `RLE_DICTIONARY` when `dictionaryBytes < plainBytes` and the codec takes a page of the dictionary body's size ([Page cut](#page-cut)), and `PLAIN` otherwise (`ColumnChunkBuffer.dictionaryWins`). A chunk with no present value has an empty dictionary and is `PLAIN`, with no dictionary page. A chunk of a single distinct value is the dictionary's best case and stays dictionary-encoded, with a one-entry dictionary and zero-bit-width indices.

The comparison is on uncompressed sizes. Comparing compressed sizes would mean trial-compressing both forms, a cost the rare chunk where compression reverses the ranking does not repay.

Other writers decide sooner and on less. Arrow C++, arrow-rs and parquet-go stream, falling back to `PLAIN` part-way through a chunk once the dictionary reaches a byte limit, which leaves a mixed chunk (index pages, then plain pages, the dictionary page retained) and writes an all-distinct column with a dictionary that loses to `PLAIN` until the limit is hit. parquet-java compares sizes over the first page, then applies a byte or entry cap. DuckDB analyzes the whole row group before writing, as Hardwood does. The price of deciding on the whole chunk is interning every value to learn its exact cardinality, work a streaming writer does not do, and it falls on the columns that lose: they are hashed into a dictionary that is then resolved back into values. Early abandonment moves the same comparison to the chunk's prefix, so a losing column stops paying once the probes see it losing, and the flush-time decision keeps its result for every other column.

A chunk that loses resolves its interned indices back into stored values (`ColumnChunkBuffer.giveUpDictionary`) and writes no dictionary page. The in-memory representation, dictionary form or stored values, is a memory matter covered in [WRITER.md](WRITER.md); **it never decides the encoding**. An in-memory index costs an `int` while an encoded index costs `bitWidth(K − 1)` bits, so on a 4-byte type the dictionary form is no cheaper to hold than the values even where dictionary encoding writes less than half the bytes. The encoding is the size comparison above, and nothing else.

### Early abandonment

While values arrive, the chunk judges its dictionary first at a quarter of the values it is projected to hold, but at no fewer than 1,024 and no more than 8,192 values, then each time the values it holds double. A chunk projected to hold 131,072 values is judged at 8,192, 16,384, 32,768, 65,536 and 131,072. A verdict extrapolates the chunk's distinct count to the projected length and asks the flush comparison of that count; a dictionary predicted to lose **at two verdicts in a row** is given up, so an all-distinct column stops interning early instead of hashing a row group's worth into a table flush would reject. Two verdicts rather than one keep a short prefix's noise from reading as a trend, and give a front-loaded column a second, longer look (`ColumnChunkBuffer.probeDictionary`).

**The extrapolation.** A column drawing from a bounded set mints new values ever more slowly, so a dictionary losing on a prefix can win over the chunk. A verdict fits uniform draws from `D` values, whose distinct count after `n` draws is `D(1 − e^(−n/D))`, to the count at the previous verdict and the count now, and reads the curve at the projected length; a count that grew as fast as the values extrapolates linearly (`ColumnChunkBuffer.mayWinAt`). Data that saturates faster than the model errs towards keeping the dictionary, which costs interning, never the exact decision.

**The projection.** Under a byte target the columns depend on each other: a row group is cut when what all its columns retain reaches the target, interning an all-distinct value retains several times its width, so whether one column keeps its dictionary changes how many records the row group holds, and with it how long every other chunk is. At the end of each slice, when every column holds the same records, the row group projects the records it will hold when cut from how far what it retains is from the byte target, within the record target, and publishes that to every chunk, which converts it at its own values per record (`RowGroupBuffer.publishProjection`). A verdict reads the last published projection, so it does not depend on where in the schema the column sits, and reads the other columns' cost: a column among cheap neighbours looks further ahead than its equal share of the target. Before the first slice ends, the chunk estimates the projection itself from what interning has cost it over its first few hundred values and its equal share of the targets (`ColumnChunkBuffer.calibrate`), the cost measured rather than derived from the type because a binary entry's cost depends on lengths the schema does not state.

### Recovery at flush

A column distinct through both verdicts and repeating only later is given up wrongly, and extrapolation cannot see it. At flush, a chunk given up at a verdict therefore estimates its distinct values with a HyperLogLog sketch over every value it stored (`HyperLogLog`), and is interned again where the estimate says a dictionary might win; the exact comparison then decides. A value hashes the same at every occurrence, so the estimate depends on the set of values and not on their order: later values repeating the prefix and later values repeating among themselves read alike. The sketch holds 16,384 one-byte registers and is read with Ertl's improved estimator, for an error of about 0.8% whatever the chunk's length or distinct count, and the estimate is read two standard errors low, so a chunk near the break-even is interned again and decided exactly. It runs while the chunk is encoded, so it costs the append path nothing, retains nothing against the byte target, and runs in parallel across chunks. It decides only whether to pay for the re-intern, so a wrong estimate costs work or a missed dictionary, never a different file for the same input.

A chunk given up and not recovered states no `distinct_count`. Verdict state is per chunk and resets with each row group.

The estimate charges each distinct value the chunk's average stored width. For a fixed-width type that is exact, so a dictionary given up wrongly is recovered unless the count errs past the margin, and the misses that remain are chunks within about the margin of the break-even. For `BYTE_ARRAY`, distinct values much shorter than the values that repeat make the dictionary look larger than it is, and such a chunk can be missed further from the break-even. A kept dictionary never loses: it is always decided exactly at flush.

Tests: `WriterDictionaryProbeTest`, `FlatAppendTest`, `ChunkValuesReinternTest`, `HyperLogLogTest`, `WriterDictionaryDecisionAuditTest`.

### Interning

A value is interned by a primitive key wherever its type allows: `INT32` and `FLOAT` (its raw bits) through `DictionaryEncoder`, `INT64` and `DOUBLE` through `LongDictionaryEncoder`, a `FIXED_LEN_BYTE_ARRAY` of at most eight bytes, such as a `FLOAT16` or a small decimal, through `FixedWidthDictionaryEncoder`, keyed by its bytes read as a `long`, and any other binary value by content through `BinaryDictionaryEncoder`. The two binary dictionaries (`BinaryDictionary`) assign every value the same index and retain the same bytes for the same values, so which of them a column uses changes neither the file nor where its row groups are cut. A key of at most two bytes indexes a table of one entry per possible key, which a lookup reads without hashing or probing, once the hash table would grow to half the key space: a column of few distinct values keeps the hash table rather than holding an entry for every key, and from that point on the direct table is no larger than `BinaryDictionaryEncoder`'s would be.

Tests: `DictionaryEncoderTest`, `LongDictionaryEncoderTest`, `FixedWidthDictionaryEncoderTest`, `ChunkValuesReinternTest`.

### Dictionary size

A dictionary has no size limit of its own beyond the structural ones: a chunk gives its dictionary up when the hash table is full (`DictionaryEncoder.MAX_SIZE`, the last size whose next resize fits an `int`; untested, the limit being out of a test's reach), and the flush comparison never chooses a dictionary whose page body would exceed a store's capacity. Otherwise it is part of what the chunk retains, and what a row group retains is what `rowGroupBufferTargetBytes` is compared against ([WRITER.md](WRITER.md)), so a large dictionary spends the row group's budget and the row group is cut sooner. The byte target bounds memory without deciding an encoding: a column whose dictionary is large but pays keeps it. The probes bound work: they stop a losing dictionary from growing. A limit that forced `PLAIN` would conflate the two, writing a column just past it `PLAIN` however well a dictionary would have paid.

The decision is internal: neither the probe schedule nor the rule is configurable.

Tests: `WriterDictionaryTest`, `WriterDictionaryProbeTest`, `RowGroupBufferStoreCapacityTest`.

## Named policies

A column under a named policy skips everything above: no interning, no index array, no probes, no `distinct_count` (except `BOOLEAN`, see [Statistics](#statistics)). Its values go straight to the value store. Statistics, level streams and page cuts are unaffected.

The delta encodings and `BYTE_STREAM_SPLIT` are never chosen by `AUTO`. Its comparison works because both candidates' sizes follow from what the chunk already holds: the exact cardinality, the dictionary's plain bytes, and each value's plain width. Neither optional encoding has that property. `DELTA_BINARY_PACKED`'s size follows from the bit width of the deltas inside each miniblock, a property of value order nothing in the buffer measures. `BYTE_STREAM_SPLIT` changes no page's size at all; it reorders bytes so the codec afterwards finds structure, which makes its payoff a property of the codec. Choosing either automatically would take a trial encode per chunk or an uncalibrated heuristic, so the writer honours an explicit choice and does not guess. `ALP` is never chosen for a further reason: the format specification marks it Preview, and a reader that does not implement it cannot read the column at all.

No policy demands a dictionary. A dictionary is the one encoding the writer cannot promise, since a chunk whose values repeat too little has to be written another way; a `DICTIONARY` member would either fail a write over data the writer can encode or accept a request and not honour it.

### Encoders

A `ValueEncoder` in `dev.hardwood.internal.encoding` writes one page's value section in one encoding, from a range of the chunk's stored values, and is the inverse of the `ValueDecoder` of that encoding. It has a method per form a value store keeps its values in (bit-packed booleans, `int`, `long`, `float`, `double`, and packed byte arrays with offsets, once variable-width and once fixed-width), and implements the forms its encoding is defined over; the others throw `IllegalStateException`. The two dispatches meet in one call: `ColumnChunkBuffer` asks its `ChunkValues` to encode a page through the column's encoder, and the `ChunkValues` calls the method for its own form. The byte-array encoders read the `BinaryChunkValues` store, which keeps a chunk's values packed end to end with their offsets, the layout a length stream and a prefix comparison both want.

`ColumnChunkBuffer` makes the column's encoder once, from its resolved policy, and checks the pair against `EncodingSupport` there. `PLAIN` and `BYTE_STREAM_SPLIT` hold no state and are shared by every column. `DELTA_BINARY_PACKED` keeps a block's scratch from one page to the next (the two byte-array delta encoders use one for their length streams), and `ALP` keeps its page buffer and the chunk's preset, so each column has its own of these. An encoder that sizes itself to the whole chunk is handed every stored value once the chunk is complete, before its first page (`ValueEncoder.prepareFloats`, `prepareDoubles`); `ALP` is the only one. The encoder also answers the page cut's bounds: the bits a value may take and the bits a page takes beyond its values ([Page cut](#page-cut)). The dictionary page body is `PLAIN`, written by `PlainEncoder`.

- **`DELTA_BINARY_PACKED`** (`DeltaBinaryPackedEncoder`) writes 128-value blocks of four 32-value miniblocks. A trailing block writes zero as the bit width of each miniblock it does not need and no bytes for them; a miniblock holding any value is written whole, padded with the block minimum. Deltas are computed with wrap-around at the column's width, so an `INT32` column spanning the full range encodes without overflow; `DeltaBinaryPackedDecoder` accumulates in a `long` and narrows, and the narrowing recovers the value. **The block minimum is signed and the residues unsigned.** A signed minimum keeps a descending column cheap: its deltas are negative, and measured against a negative minimum they leave residues near zero. Comparing them unsigned would drive the bit width to the full type, which round-trips and costs an order of magnitude more.
- **`DELTA_LENGTH_BYTE_ARRAY`** is the lengths as `DELTA_BINARY_PACKED` followed by the concatenated bytes.
- **`DELTA_BYTE_ARRAY`** is the prefix lengths as `DELTA_BINARY_PACKED`, then the suffixes as `DELTA_LENGTH_BYTE_ARRAY`. For `FIXED_LEN_BYTE_ARRAY` the suffix lengths are still written, the values being fixed-length only by schema.
- **`BYTE_STREAM_SPLIT`** scatters `K` streams where `K` is the type's byte width (`typeLength` for `FIXED_LEN_BYTE_ARRAY`). The streams carry present values only, so a page's section is its non-null count times `K`.
- **`ALP`** (`AlpEncoder`) splits a page's present values into vectors of 1024. Each vector is scaled to integers by an (exponent, factor) pair, and a value keeps its integer only where the decode `AlpFormat` shares with `AlpDecoder` gives back its exact bits; every other value is an exception, stored verbatim, its slot taking the vector's first kept integer. The pair therefore decides only the size, never the values. It is chosen in two steps: once per chunk, every pair is scored on samples of up to eight vectors and the five that win most often form the chunk's preset; each vector then takes the preset pair smallest on a sample of its own values. A pair is scored by its packed bits plus 2 bytes and a value per exception, and samples are taken at an odd stride, so that values alternating in kind do not all land on one side of it. A vector whose packing costs more than storing every value as an exception is stored as exceptions alone, which bounds every vector for the page cut.

`RleBitPackingHybridEncoder` writes the level streams and the dictionary index streams. A stretch of at least eight equal values becomes an RLE run and everything else is bit-packed in groups of eight. A run can only start where no value is buffered toward a group, since eight values arriving after a buffered one fill the group first; so from a group boundary the next eight values are either the start of a run, extended while the value repeats, or a bit-packed group packed straight from the caller's array. `writeInts` takes whole groups that way and buffers values singly only for a tail shorter than a group, producing the bytes a value-by-value write would.

`BitPacker` packs fixed-width values LSB-first for the RLE/bit-packing hybrid's eight-value groups, the delta miniblocks and the `ALP` vectors. It takes widths up to 64 bits and a `long` domain, for an `INT64` column whose deltas span the type and an `ALP` vector spanning the range of a long. A group whose bits end inside a byte, such as an `ALP` vector whose value count is not a multiple of eight, writes that byte with its remaining bits zero.

Tests: `WriterEncodingPolicyTest`, `DeltaBinaryPackedEncoderTest`, `ByteArrayEncodingsTest`, `ByteStreamSplitEncoderTest`, `AlpEncoderTest`, `BitPackerTest`, `RleBitPackingHybridEncoderTest`.

## Codecs

`CompressorFactory` resolves every `CompressionCodec` member to a compressor or to a refusal with its own reason.

| Codec | Library | Form |
|---|---|---|
| `UNCOMPRESSED` | none | the body as it stands |
| `GZIP` | JDK `Deflater` | gzip wrapper |
| `SNAPPY` | snappy-java (optional) | raw block, not the framed stream |
| `ZSTD` | zstd-jni (optional) | zstd frame |
| `LZ4_RAW` | lz4-java (optional) | raw block |
| `BROTLI` | brotli4j (optional) | brotli stream |

The page header records the uncompressed size, so every codec is used in its length-unaware raw form. Each optional library is checked through `CodecLibraries.require`, whose message names the Maven coordinates to add; whether a library is present is probed once per run. The default codec is `ZSTD` when zstd-jni is on the classpath and `UNCOMPRESSED` otherwise, so a caller who did not ask to compress is not made to carry the dependency; an explicitly chosen codec still requires its library.

Two codecs are refused permanently:

- **`LZ4`**: the Hadoop-framed variant the format deprecated in favour of `LZ4_RAW`. The reader keeps decompressing it, since files written before the deprecation exist; the refusal points at `LZ4_RAW`.
- **`LZO`**: no maintained JVM implementation under a licence the project can depend on. The read path refuses it for the same reason.

`ParquetFileWriter.create` resolves the compressor before `OutputFile.create()`, so a missing library fails before the magic bytes are written. A codec that fails on a page body mid-write raises `ParquetWriteException` and fails the writer ([WRITER.md](WRITER.md)).

**Configuration.** `WriterConfig` takes a `Compression`, the codec together with its settings, so a setting is never configured apart from the codec it belongs to. A codec with levels (`ZSTD`, `GZIP`, `BROTLI`, `LZ4_RAW`) has a factory returning `Compression.Leveled`, the only type with a `level(int)`, so a level on a codec without levels does not compile; without one, each compresses at its library's default, and `LZ4_RAW` through LZ4's fast compressor. A further codec setting would be another method on its codec's type. A codec chosen at runtime goes through `Compression.of(CompressionCodec)`, which refuses `LZ4` and `LZO` when it is called. A level selects among block forms every reader of the codec already decodes (zstd's negative levels, deflate's stored blocks, LZ4 HC), so it changes nothing a reader sees and is not recorded in the file. The ranges live in `CompressionLevels` rather than being asked of the libraries, so a level is validated when it is set, without loading a native library or requiring it to be present; the library is required when the writer is created, as for a codec without a level.

Tests: `WriterCompressionTest`, `CompressionTest`, `CompressorFactoryTest`, `WriterCodecFailureTest`; `WriterCodecInteropTest` (parquet-java) and `WriterDifferentialTest` (DuckDB, the only independent `BROTLI` reader) read non-default levels.

## Statistics

Every column chunk carries a `Statistics`, independent of encoding. Statistics are taken at flush, page by page, from the values the chunk holds: the stored values, or for a dictionary chunk the dictionary entries its indices name. A numeric dictionary chunk's page (`INT32`, `INT64`, `FLOAT`, `DOUBLE`) is read once, value by value through the dictionary, for its bounds and for its largest index, which the page's bit width also needs: comparing a numeric entry costs no more than finding out whether the page has named it before. A `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` dictionary chunk's page is first scanned for the distinct entries it names, with how often each occurs, and its largest index; its bounds are then taken over those entries, so a page compares each entry once however often it repeats. The scan marks entries in two `int` arrays sized to the dictionary, so a dictionary too large to mark that way is taken value by value instead. A `BOOLEAN` page's bounds follow from counting its set bits a word at a time. Each page's collector is merged into the chunk's (`StatisticsCollector.merge`), so a value is compared once and the chunk's statistics and its page index describe the same bounds. `StatisticsWriter` emits:

| Field | Written |
|---|---|
| `null_count` | always |
| `min_value` / `max_value` | where the chunk has a present value and the column's order is defined; never the deprecated `min` / `max` |
| `is_min_value_exact` / `is_max_value_exact` | with each bound: `true` except for a truncated `BYTE_ARRAY` bound |
| `nan_count` | every `FLOAT`, `DOUBLE` and `FLOAT16` chunk, zero included; no other type |
| `distinct_count` | where the chunk knows its cardinality exactly |

Bounds are always exact unless truncated, so a reader may treat `min_value == max_value` with both flags set as proof that a chunk holds a single value.

### Sort order

A column's order is its logical type's where it has one, and its physical type's otherwise. `ChunkValues.forColumn` and `BinaryStatistics.forColumn` select the collector from the `ColumnSchema` once per chunk, so the order costs nothing per value. Both read the order from `AnnotationKind.ordersUnsigned` for an integer column and from `AnnotationPairings.byteColumnOrder` for a byte-stored one, the same answers `FilterPredicateResolver` compares a literal by, so a chunk's bounds and a predicate over them are in one order.

| Order | Columns | Collector |
|---|---|---|
| Signed integer | unannotated `INT32` / `INT64`; `INT_8/16/32/64`; `DATE`; `TIME`; `TIMESTAMP` on `INT64`; `DECIMAL` on `INT32` / `INT64` | `IntStatisticsCollector`, `LongStatisticsCollector` |
| Unsigned integer | `UINT_8/16/32/64` | the same, with the sign bit flipped |
| Unsigned lexicographic | unannotated `BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY`; `STRING`; `ENUM`; `JSON`; `BSON`; `UUID` | `BinaryStatisticsCollector` |
| Signed big-endian | `DECIMAL` on `BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY` | `BinaryStatisticsCollector` |
| Signed little-endian | `TIMESTAMP` on `FIXED_LEN_BYTE_ARRAY(12)` | `BinaryStatisticsCollector` |
| Represented value | `FLOAT`, `DOUBLE`, `FLOAT16` | `FloatStatisticsCollector`, `DoubleStatisticsCollector`, `Float16StatisticsCollector` |
| Boolean (`false < true`) | `BOOLEAN` | `BooleanStatisticsCollector` |
| Undefined | `INTERVAL`, `UNKNOWN`, `VARIANT`, `GEOMETRY`, `GEOGRAPHY`, `FILE`, `LIST`, `MAP` | `NullCountStatistics` for binary; bounds dropped at flush otherwise |

`StatisticsOrder.supportsBounds` asks `AnnotationKind.namesAnOrder`, which the read side reads too. An undefined-order column writes `null_count` without bounds: parquet-format says so directly for `INTERVAL`, and a bound in an order the reader cannot know would prune away live rows. A binary column of undefined order does not accumulate bounds at all, so a `GEOMETRY` chunk does not copy a blob out on every bound extension only for flush to discard it. `BoundsReadability` reads the same answer ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#bounds-readability)).

### Floating point

`NaN` is excluded from the bounds and counted in `nan_count`, so an all-`NaN` chunk carries a count and no bounds. A zero bound is sign-normalized: a zero `min` is written as `-0.0` and a zero `max` as `+0.0`, so a reader's `[min, max]` test is correct for either signed zero. `nan_count` is written even when zero, because only a recorded zero lets a reader prove a chunk holds no `NaN` and keep `gt` / `gtEq` / `notEq` pruning ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#nan)). `FLOAT16` bounds follow the same rules over the represented half-precision value, not its bytes.

### Binary truncation

`BYTE_ARRAY` bounds longer than `statisticsTruncationLength` (default 64 bytes) are truncated so long values do not bloat the footer:

- a truncated `min` keeps the first `N` bytes, a prefix being `<=` the original;
- a truncated `max` keeps the first `N` bytes, increments the last byte that is not `0xFF` and drops the bytes after it, giving the smallest string of length `<= N` that is `>=` the original; if every kept byte is `0xFF` no such bound exists and `max` is omitted;
- a column annotated `STRING`, `ENUM` or `JSON` cuts at the code-point boundary at or before `N` bytes and, for `max`, replaces the last code point that has a successor with that successor, so its bounds stay valid UTF-8, which the format requires of a `ColumnIndex` bound. UTF-8 byte order is code-point order, so the bound keeps its side of the value. Bytes that are not well-formed UTF-8 are truncated as bytes;
- a truncated bound is flagged inexact.

Truncation is order-preserving only under unsigned byte-wise comparison, so it applies only to the lexicographic order. A binary `DECIMAL` bound is never truncated: under signed big-endian comparison a shorter byte string is a different value, in either direction. `FIXED_LEN_BYTE_ARRAY` bounds are written whole and exact. Bounds are copied out of the chunk's value store when kept: the next row group reuses that store, while the page index holds every page's bounds until `close()`.

### `distinct_count`

The count is written only where it is exact, since the format asks for the count of distinct values occurring rather than an estimate:

- an `AUTO` chunk that still holds its dictionary at flush states the dictionary size, whichever encoding the comparison then chooses;
- a `BOOLEAN` chunk states it under any policy, knowing its cardinality without a dictionary;
- a chunk abandoned by the probes and not recovered at flush, a chunk whose dictionary table filled, and a chunk under a named policy, state none.

`FLOAT` and `DOUBLE` values are interned by raw bit pattern, so `-0.0` and `+0.0`, and `NaN`s of different payloads, are distinct dictionary entries and count separately.

### `column_orders`

The footer carries `column_orders` with one `TYPE_DEFINED_ORDER` per leaf column, in schema order (`ParquetFileWriter.columnOrders`), since the format leaves `min_value` / `max_value` undefined without it. It is the order every collector implements, the floating-point ones included. `IEEE754_TOTAL_ORDER` does not describe these bounds: it requires the exact smallest and largest non-`NaN` values, where the collectors normalize zero bounds, and the smallest and largest `NaN` as the bounds of an all-`NaN` chunk, where the collectors record none.

Tests: `WriterStatisticsTest`, `ChunkValuesPageMaxIndexTest`, `WriterLogicalTypeStatisticsTest`, `WriterFixedWidthTypeRoundTripTest`, `WriterVariableWidthTypeRoundTripTest`, `WriterFlba12TimestampTest`, `WriterDictionaryTest`.

## Size statistics

A column chunk's `SizeStatistics` counts its level entries and its `BYTE_ARRAY` bytes, which a reader uses to prune on a group's presence and to size buffers without decoding pages. The same counts are kept per data page for the page index. `SizeStatisticsBuilder` takes them at flush, page by page, from the levels the chunk retains a byte per entry and from the values each page holds; the chunk's counts are the sums of its pages'.

| Field | Written |
|---|---|
| `repetition_level_histogram` | where the column's maximum repetition level is above 0: the entries at each repetition level |
| `definition_level_histogram` | where the column's maximum definition level is above 1: the entries at each definition level |
| `unencoded_byte_array_data_bytes` | for a `BYTE_ARRAY` column: the bytes of its present values, without the 4-byte length prefix `PLAIN` gives each, under any encoding |

A chunk writes `SizeStatistics` when at least one of the three fields applies, so a top-level `REQUIRED` `INT32` column has none.

A histogram is left out where the rest of the metadata already gives its counts:

- In a column that does not repeat, every entry is at repetition level 0.
- In a column whose maximum definition level is 1, `null_count` entries are at level 0 and the rest of `num_values` at level 1.

Readers can prune just as well without them. A null predicate on a group uses the histogram when the group's maximum definition level is below its leaf's ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#definition-level-histograms)). A group with an optional or repeated node on its path then has a leaf of maximum level 2 or more, where the histogram is written. A group required from the root has maximum level 0 and is present on every row, so the reader decides it from the schema.

Tests: `WriterSizeStatisticsTest`, `WriterSizeStatisticsInteropTest`, `WriterInteropTest` and `WriterNestedInteropTest` (parquet-testing-runner).

## Page index

Every column chunk gets an `OffsetIndex`, and a `ColumnIndex` wherever its bounds can be stated. Both are built as the chunk's pages are written (`ColumnIndexBuilder`), held by the writer until `close()`, and written between the last row group and the footer: every `ColumnIndex` of the file first, in row-group and then column order, then every `OffsetIndex` in the same order, as parquet-java lays them out. Kept together, the index of many row groups is one range for a reader to fetch.

| Structure | Field | Written |
|---|---|---|
| `OffsetIndex` | `page_locations` | per data page: the offset of its header, its size including the header, and its first record within the row group |
| | `unencoded_byte_array_data_bytes` | per data page of a `BYTE_ARRAY` chunk, as in [`SizeStatistics`](#size-statistics) |
| `ColumnIndex` | `null_pages` | per data page: whether it holds no present value |
| | `min_values` / `max_values` | the page's bounds, under the chunk statistics' rules: the column's order, `NaN` excluded, zero bounds sign-normalized, `BYTE_ARRAY` bounds truncated to `statisticsTruncationLength`. A `max` with no shorter upper bound is written whole, the field being required. A null page has empty bounds |
| | `boundary_order` | `ASCENDING` or `DESCENDING` where every non-null page's bounds are at least, or at most, the previous non-null page's; `UNORDERED` otherwise. Taken over the bounds as written, since truncating text at a code-point boundary does not preserve the order of the values truncated |
| | `null_counts` | per data page, always |
| | `nan_counts` | per data page of a `FLOAT`, `DOUBLE` or `FLOAT16` chunk |
| | `repetition_level_histograms` / `definition_level_histograms` | per data page, concatenated in page order, where the chunk's `SizeStatistics` carries the histogram and the chunk's page histograms stay within a limit |

Page histograms take a count per level and page, so for a deeply nested column with many small pages they can outgrow the data itself and what one index can hold. Above a fixed number of counts per chunk (`SizeStatisticsBuilder`) both are left out, and the chunk's histograms, which pruning reads, stay.

A chunk has no `ColumnIndex` where the format leaves its bounds unstateable: a column whose order is undefined, the same set that writes no chunk bounds, and a floating-point chunk with a page whose present values are all `NaN`. That page has no bounds under `TYPE_DEFINED_ORDER`, and the format forbids a column index for its chunk rather than let a reader mistake legacy files that bounded `NaN`. Its `OffsetIndex` is still written.

Tests: `WriterPageIndexTest`, `WriterLayoutTest`, `WriterInteropTest` and `WriterNestedInteropTest` (parquet-testing-runner).

## Bloom filters

A column chunk carries a split-block Bloom filter where its column is named in `WriterConfig.bloomFilters()`, with the false-positive probability named there (`WriterConfig.DEFAULT_BLOOM_FILTER_FPP`, 1%, by default). No column carries one otherwise. A filter answers whether a value may occur in the chunk, which prunes a row group for an equality or `IN` literal its `min` / `max` span, the case statistics cannot decide ([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#bloom-filters)).

### Eligibility

`ParquetFileWriter.create` resolves the configured paths against the schema before the output is touched, as it does the encoding policies: a path naming no leaf column is rejected with the schema's leaf paths, and a `BOOLEAN` column is rejected, its chunk statistics already deciding equality on either value. Every other writable type takes a filter, whatever the column's order, encoding or nesting: a filter tests stored values and needs no order.

### Contents

The filter holds every present value of the chunk, hashed with XXH64 (seed 0) over its stored bytes: `INT32` / `INT64` little-endian, `FLOAT` / `DOUBLE` over their raw bits, `BYTE_ARRAY` without its length prefix, `FIXED_LEN_BYTE_ARRAY` as stored. These are the value bytes a data page carries, so a reader hashing a literal the same way probes the value the file holds. Floating-point values are not normalized: `-0.0` and `+0.0` are distinct members, as are `NaN`s of different bits, which is why a reader never prunes a `NaN` literal on a filter. An all-null chunk writes an empty filter, which rules out every literal.

The filter is built at flush, after the chunk's pages are written, from what the chunk holds (`ChunkValues.insertInto`): a chunk written with its dictionary hashes the dictionary's entries, each distinct value once; any other chunk hashes its stored values. A dictionary chunk keeps its filter although the dictionary answers the same question exactly, since a reader probes the filter first and the filter is the smaller read ([FETCH_PLANNING.md](FETCH_PLANNING.md)).

### Sizing

A filter needs `-8n / ln(1 − p^(1/8))` bits for `n` distinct values at probability `p`, about 1.2 bytes per value at 1%. `SplitBlockBloomFilterBuilder` sizes it for an `n` the chunk supplies, rounded up to a power of two and clamped to between one 32-byte block and 128 MiB, then folds it:

- `n` is the chunk's exact cardinality where it states `distinct_count` ([`distinct_count`](#distinct_count)), and its present-value count otherwise, an upper bound on the cardinality.
- **Folding** halves the filter while the halved filter still meets `p`. With a power-of-two block count, the block a hash selects among `m / 2` blocks is the one it selects among `m`, halved, so OR-ing adjacent block pairs produces exactly the filter the same values would have filled at half the size. The probability of the halved filter is estimated from its bits: for each block, the product over its eight words of the fraction of bits set, averaged over blocks. A filter sized from an upper bound is folded back to the size the true cardinality needs, and a filter sized exactly is left as it is, rounding aside.

**Sizes are powers of two.** The format asks only for a whole number of 32-byte blocks, and parquet-java and DuckDB probe a filter of any block count, but Arrow C++ refuses to load a bitset whose size is not a power of two, so a filter of any other size fails every reader built on it. The rounding costs up to twice the bytes the formula asks for, and a filter that is rounded up and cannot be halved ends below `p`.

The filter's size therefore follows the chunk's distinct values and `p`, never the row-group target or the row count. The probability is the one setting a caller has; neither the cardinality nor a byte cap is configurable.

### Placement

Filters are held by the writer from flush until `close()`, which writes them together after the last row group and before the page index, row group by row group and in schema order within one. Each is a `BloomFilterHeader` (`numBytes`, `BLOCK`, `XXHASH`, `UNCOMPRESSED`) followed by the bitset, and its chunk's `ColumnMetaData` carries `bloom_filter_offset` and `bloom_filter_length`, header included. Kept together, the filters of many row groups are one range for a reader to fetch, and the length lets it fetch a filter without probing its header first. What they cost the writer's memory is in [WRITER.md](WRITER.md#memory).

Tests: `WriterBloomFilterTest`, `SplitBlockBloomFilterBuilderTest`, `WriterBloomFilterInteropTest` (parquet-testing-runner).

## Boundaries

- **`distinct_count`** is absent for a chunk that gave its dictionary up before flush (to the probes, without recovery, or a full table) and for a named-policy chunk other than `BOOLEAN` (#982).
- **`GeospatialStatistics`** is not written. Bounding-box pushdown therefore prunes nothing in a Hardwood-written `GEOMETRY` or `GEOGRAPHY` column.
- **Per-row-group settings.** The codec and the named policies hold for the whole file. The writer does not choose a codec per chunk, which `ColumnMetaData.codec` would permit.
- **Automatic delta or byte-stream-split selection**, `RLE` for `BOOLEAN` data pages, and compression levels are not provided.
- **Sorted dictionaries** and `DictionaryPageHeader.is_sorted` are not written (#1258).
- **`GZIP` compression** uses the JDK `Deflater`; the read path decompresses through libdeflate (#1002).
