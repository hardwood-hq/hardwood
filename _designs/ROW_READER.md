# Row reader

Describes how `RowReader` presents the published batches of the read pipeline as rows: the one reader implementation and how it reads each kind of field, how an accessor addresses a value, how rows are iterated across batches and files, and how `head`, `tail` and `skip` position the read when no filter is present.

Related documents:

- [READ_PIPELINE.md](READ_PIPELINE.md): the read that produces the batches (decoded columns, exchanges, batch sizing, multi-file planning, `ReaderConfig`)
- [NESTED_DECODE.md](NESTED_DECODE.md): how levels become nested batches
- [VALUE_DECODE.md](VALUE_DECODE.md): leaf decoding
- [LOGICAL_TYPES.md](LOGICAL_TYPES.md): annotation, timestamp and Variant accessor semantics
- [RECORD_FILTERING.md](RECORD_FILTERING.md): a filtered row read (augmented projection, matchers, and `head`/`skip` over the matching rows)
- [COLUMN_READER.md](COLUMN_READER.md): the column-oriented API
- [docs/content/how-to/row-reader.md](../docs/content/how-to/row-reader.md) and [docs/content/reference/accessors.md](../docs/content/reference/accessors.md): the user-facing API

## One reader

`ParquetFileReader.createRowReader` builds a `RowReaderImpl` for every read, from the decoded projection resolved against the reference schema (the first file's, in a multi-file read). The decoded projection is the columns the read exposes plus any column the predicate references and the projection does not. Each column is decoded as its own repetition asks (`ColumnCursor.isNested`): a column with `maxRepetitionLevel == 0` holds one value per row however many groups its leaf sits under, so it decodes flat and the row index addresses it; a column that repeats decodes through levels in `ALL_ITEMS` index mode ([NESTED_DECODE.md](NESTED_DECODE.md#index-modes)). Neither the rest of the projection nor the filter changes a column's path.

Each top-level field is read one of three ways, fixed when the reader is built:

| Field | Accessors served by |
|---|---|
| A primitive that does not repeat | Typed arrays of its column's current batch, read at the row index |
| A plain struct whose projected fields are such primitives and plain structs in turn (`RowReaderImpl.isFlatField`) | A row-aligned `PqStructImpl` over its leaves' batches |
| Any other: a list, a map, a variant, a `FILE` group, an unannotated repeated primitive, or a struct holding one of them | `NestedBatchDataView` over a `NestedBatchIndex` of every payload column's batch, and flyweights for nested values |

A plain struct is a group `SchemaNode.GroupNode.isStruct()` accepts that is not a `FILE` group. A top-level primitive repeats nothing unless it is an unannotated repeated primitive, which reads as a list; so a primitive accessor never dispatches on the column's path, and the kind of a group field is settled once per `getStruct`, `getList`, `getMap`, `getVariant` or `getFile` call, never in the row loop.

`RowReaderImpl` is `final` and implements `RowReader` through the internal `FileAwareRowReader`. It keeps every hot method in one concrete class so the JIT sees monomorphic call sites and inlines `hasNext`, `next`, `isNull` and the primitive accessors into the caller's loop, which for a read of top-level primitives stays a counter, a compare and an array load. A field the view reads costs those methods nothing: its validity slot holds a bitmap of the rows that hold it, which the view derives as each batch is installed (`NestedBatchDataView.presence`), so `isNull(int)` is one word load and mask for every field. A per-field branch in those methods would put the cost of the nested fields on every read.

**Wiring.** `RowReaderImpl.create` builds one `BatchExchange` in recycling mode per decoded column (every holder kept for a flat column, at most three for a nested one), starts the read's columns from its `PreparedRead`, which builds the read's `ReadEngine`, each column publishing into its exchange, and loads the first batch. The reader owns the read: it closes it on close, before it recycles the batch holders, and that close is what stops the owning `ParquetFileReader` tracking it. Batch size is resolved once by `ParquetFileReader.resolveBatchSize`, the same funnel the column readers use, so a projection batches the same whichever API reads it.

**Primitive accessor state.** The accessor state of `RowReaderImpl` is indexed by top-level field. At construction it precomputes, per field, the name, and for a primitive the column schema, the form its values take in the read's batches (`BatchValueForm`, which names the typed slot holding them), a `LeafKind` for `getValue` and whether `getString` may read it; a group field takes `LeafKind.GROUP`. Per batch a primitive field holds its column's values, in the slot typed for them and as the array the batch holds (`heldValues`, which the decodes taking any array start from), and its validity bitmap. A field whose batch has no nulls points its validity slot at a shared all-ones sentinel sized for the largest batch, so the per-row null test is one word load and mask with no null guard.

**Flat structs.** A flat struct field's validity slot holds a bitmap of the rows that hold the struct, so `isNull(int)` reads a struct and a primitive alike. `FlatStructs` builds the `TopLevelFieldMap` descriptors of the struct fields and, per batch, a `NestedBatchIndex` over the payload columns' batches with no offsets (`NestedBatchIndex.rowAligned`), over which `getStruct` returns a row-aligned `PqStructImpl`, whose leaves are read at the row index. A flat batch reduces each leaf's definition levels to a present bit, which cannot tell a null leaf from a null struct above it. So the leaf each nullable struct reads its nullness from (its first projected leaf, the one `PqStructImpl` consults at any depth) keeps its definition levels in `FlatColumnBatch.definitionLevels`, which `FlatFill.copyDefinitionLevels` fills beside the values, and the task that completes the batch derives a top-level struct's bitmap from them (`FlatColumnBatch.presence`) before the batch is published. So does the leaf a filter's null test on a struct names. Both are leaves `ColumnCursor.keepsDefinitionLevels` accepts, the test the column readers keep every leaf's levels by. No other column keeps levels, so a projection of primitives carries none of this.

**Nested accessor state.** The nested columns compute record offsets, multi-level offsets and element validity on the thread that fills each batch, before publishing (see [NESTED_DECODE.md](NESTED_DECODE.md)). On a batch transition the reader only assembles a `NestedBatchIndex` over every payload column's batch, a flat one holding one value per record and no offsets, so a struct holding both a flat leaf and a list (`struct<a: int, b: list<int>>`) reads `a` at the row and `b` through its offsets. A flat leaf such a field reaches keeps its definition levels where `ColumnCursor.keepsDefinitionLevels` accepts it, so the null tests of the groups above it read its levels as they read a nested column's; for any other flat leaf every group above it is required, and `NestedBatchIndex.getDefLevel` derives its level from its validity. `TopLevelFieldMap`, built once per reader from the projection, describes every projected top-level field as a sealed `FieldDesc`: `Primitive`, `Struct`, `ListOf`, `MapOf` or `Variant`, each carrying the projected column indices and definition-level thresholds its accessors need. `FileSchema` accepts a `LIST` or `MAP` group of any shape; `TopLevelFieldMap` fails the reader's construction with `ParquetReadException` for a `LIST` group without a repeated field to find the element in or without a column to count its elements from, or a `MAP` group without a repeated group holding a key or whose key holds no column to count its entries from (`TopLevelFieldMapShapeTest`). A projection that reaches no column, such as one of groups without children, reads no rows. `NestedBatchDataView` resolves a column's value index for the current record on access, through its record offsets or as the row itself, and the flyweights (`PqStructImpl`, `PqListImpl`, `PqMapImpl`, the primitive `Pq*ListImpl`s, `PqVariantImpl`) navigate the batch arrays through the descriptors without assembling a record tree.

**Map entries.** A map's entries are the items one repetition level below the map's own, counted from the offsets of its key's first leaf; a `PqMapImpl` entry index addresses that level, not a leaf position. A leaf with no repetition inside the entry (a primitive key or value, or a field of a struct of them) holds one value per entry, at the entry's index. A leaf under a list or map inside the key or the value holds any number of them, and `PqMapImpl.leafIndex` finds the entry's first by following that column's offsets down from the entry level. A key or value that is a group is built from its `MapOf` descriptor (`keyDesc`, `valueDesc`) at the entry index, through the same `PqStructImpl` / `PqListImpl` / `PqMapImpl` factories either way; lookups by key are defined for primitive keys only.

A filter is installed inside the reader; which path evaluates it is in [RECORD_FILTERING.md](RECORD_FILTERING.md).

Tests: `NestedSchemaTest`, `PqRowApiTest`, `BatchMatcherRowReaderTest`, `FlatStructRowReaderTest`, `MapGroupKeyTest`, `HeldRowValuesTest`.

## Accessor addressing

Every accessor exists by name and by index (`StructAccessor`). Parquet allows sibling fields to share a name; each name map marks a name it receives twice as ambiguous (`InternedNameMap.AMBIGUOUS`, the marker `StringToIntMap.putOrMarkAmbiguous` leaves), and a by-name accessor throws `IllegalArgumentException` for it, while the index accessors reach each field. The check sits on the lookup's miss branch, so a unique name costs nothing extra. Both resolve against the payload projection only, so a column the filter added is not reachable at any depth; the prefix invariant that makes this hold is in [RECORD_FILTERING.md](RECORD_FILTERING.md#augmented-projection).

### Index space

An index is a position among the projected children of the accessor, in request order: children are ordered by the first name in `ColumnProjection.columns` that selects a leaf under them, and children one name selects keep file schema order among themselves. `getFieldCount()` and `getFieldName(int)` report the same space.

Each schema node has one position. The row is a tree addressed by simple names one level at a time, and several names can lead into the same node (`address.zip`, `address.city`, `address`), so repeated and overlapping names merge into it rather than add positions. `ColumnReaders` addresses flat leaf columns by full path and can keep every name's positions instead (see [COLUMN_READER.md](COLUMN_READER.md#index-order)); the two agree for a projection of distinct top-level columns.

The order lives in `ProjectedSchema` and applies to exposure only. Projected column indices, which address columns, exchanges and batches, stay in file schema order, and so does the decoded projection a filter extends (see [RECORD_FILTERING.md](RECORD_FILTERING.md#augmented-projection)); a reader maps between the two once, when it is built or when a batch is installed, never per value. Views the predicate builds over its own columns resolve indices through the same `ProjectedSchema`, so they agree with the view they index.

A projected name resolves to exactly one schema node, the node at that path from the root; a field name may itself contain dots (see [PREDICATE_MODEL.md](PREDICATE_MODEL.md#column-addressing)). A nested node has no other name, since a leaf's own name can recur in several structs.

| Accessor | Index counts | Name resolves |
|---|---|---|
| `RowReaderImpl` | Projected top-level fields | Top-level field name, through an `InternedNameMap` built at construction |
| `PqStruct` | Projected children of that struct | Child name, through the `Struct` descriptor's own map |

Both name maps are `InternedNameMap`s, built once from the projected names. They hold the names interned, so a name the caller passes as a string literal is the instance the map holds. Where the table gives each name the slot its hash selects, such a name is found by one reference comparison. Past a few dozen names no table size the map may grow to usually separates them all; it then probes, and a name whose slot another name took is found by equality along the probe sequence, as is any instance of a name other than the interned one. `FileSchema` interns every name of the schema as it builds the tree from the footer, so a name taken from the schema (`SchemaNode.name()`, a column's `FieldPath`, `PqStruct.getFieldName(int)`) is that same instance and is found as a literal is. The record filter's name-keyed leaves and the Avro binding resolve fields by such names. The map interns the names it is given regardless, so it does not depend on its callers for its fast path.

The index is not `ColumnSchema.columnIndex()`, the leaf's position in the file schema. The two agree only for a flat file read with `ColumnProjection.all()`; under a projection or on a nested file they differ, and a leaf index passed to an accessor reads another field or fails.

Names are single path segments. Dot notation belongs to `ColumnProjection`: `columns("address.city")` projects one leaf, and the row reaches it as `getStruct("address").getString("city")`; `getString("address.city")` on the row raises as an unprojected name. A struct reached through a narrowed projection reports only the children the projection reaches. Row assembly completes container groups: projecting any part of a `MAP` pulls in its key column, and projecting any part of a `VARIANT` or a `FILE` group pulls in all its leaves. The reader finds these groups once per schema (`ContainerGroups`), and a read completes only the groups enclosing a leaf it projects.

### Values and nullness

The row index is a batch record ([READ_PIPELINE.md](READ_PIPELINE.md#numberings)). A flat column reads `array[rowIndex]`, for a leaf below a struct too, and a flat top-level struct is null where its presence bitmap is clear, a struct below it where its first projected leaf's definition level is below the struct's own maximum. Through the view a struct is null when the definition level of its first projected leaf is below the struct's own maximum; a list or map is null or empty by its definition levels against the descriptor's `nullDefLevel` and element (or entry) level. Elements of a list or map of structs are position-mode `PqStructImpl`s fixed at a value index; a top-level struct is record-mode, resolving its value index from the row, except over row-aligned batches, where the row is the value index.

**Value lifetime.** Every value the row reader returns can be held after `next()`, which the public JavaDoc and [accessors.md](../docs/content/reference/accessors.md#value-lifetime) state. A `PqStruct`, `PqList`, `PqMap` or primitive list view reads the batch it was obtained from on every call and copies nothing. It stays correct after the reader moves on because a nested batch's arrays are allocated for that batch alone and never refilled ([NESTED_DECODE.md](NESTED_DECODE.md#cells)): the exchange recycles the holder, and the next fill gives it new arrays, while the reader builds a new `NestedBatchIndex` per batch. A held flyweight therefore keeps its batch's arrays reachable; for a binary column that is bounded by the batch's row count, not its bytes (`BatchSizing` costs a binary value at a fixed width), so the user docs give no size. Recycling a nested batch's arrays would break every held flyweight. `RowReaderImpl` refills its holders' arrays; its primitive values are copies (`byte[]`), immutable (`String`, decoded values) or primitives. Its flyweights read flat batches too: a flat struct's leaves, and the view's flyweights the flat leaves of the field they read. So before it returns such a batch to its exchange it takes the arrays a held flyweight reads off the holder (`FlatStructs.detach` for a leaf below a flat struct, `RowReaderImpl.detachHeld` for a flat leaf the view reaches, each the values and the kept levels): the next fill allocates new ones, as a nested cell's does (`FlatCell.allocate`), and its validity is the cell's own already. `PqVariant` is built over a copy of its bytes and keeps no batch reachable. A held value may be read on another thread while the reader thread reads the same batch: the batch's arrays are written before it is published and never change afterwards, and the row reader reads a dictionary-encoded binary value through its entry ([COLUMN_READER.md](COLUMN_READER.md#variable-length)). Concurrent reads from several threads are untested. `HeldRowValuesTest` covers the flyweights across row groups, on plain and dictionary-encoded pages, `FlatStructRowReaderTest` the flat structs across batches, and `HeldRowValuesTest` a struct holding both a flat leaf and a list.

### Failures

The user-facing contract is in [accessors.md](../docs/content/reference/accessors.md#null-handling). The design points behind it:

| Misuse | Raises | Where |
|---|---|---|
| Name outside the projection | `IllegalArgumentException` | Name map lookup |
| Index at or past `getFieldCount()` | `IndexOutOfBoundsException` (an `ArrayIndexOutOfBoundsException` on the row accessors) | Array access |
| Primitive accessor on a null value | `NullPointerException` naming the column | Validity test |
| Accessor of the wrong physical type or group kind | An unchecked exception of unspecified type | See below |
| `getString` on a column that does not hold text | `IllegalArgumentException` | `LogicalAccessorKind` |
| Typed map key accessor or key lookup on a group key or a key of another type | `IllegalArgumentException` | `PqMapImpl.keyMismatch` |
| Typed leaf view of a `PqList` whose element is a group, or a primitive view of an element of another physical type | `IllegalArgumentException` | `PqListImpl`, when the view is created |

On `RowReaderImpl` each primitive accessor reads its column's values through a slot typed for it, which holds `null` for a column of another type, so a mismatch raises an `IllegalArgumentException` naming the column, its type and the accessor that reads it (`AnnotationKind.accessor` for an annotated column), at no cost beyond the cast it replaces. A group field leaves every typed slot `null`, so a primitive accessor on it raises the same mismatch, naming the field's kind (struct, list, map or variant) and the accessor that reads it; a logical accessor on it raises that too, and so does a group accessor on a field of another kind (`getStruct` on a list, `getList` on a primitive). A primitive accessor checks the type ahead of the value's presence, so a null cell raises the mismatch too; `getString` and `getBinary` answer the null test first, as the object accessors do; `getFloat` on a column that is neither a `FLOAT` nor a `FLOAT16` is refused by `LogicalAccessorKind`, as on a struct's child. `PqStructImpl` checks the child's descriptor and raises `IllegalArgumentException`. The user docs leave the exception type unspecified so the hot path carries no branch for a programming error; giving mismatches a specified exception is a design change. Map keys are the specified exception: `PqMapImpl`'s typed key accessors and key lookups check the key's schema node on every call, a type test and a comparison on final fields, because a key's type is the one a caller cannot see from the accessor it holds, and a group key would otherwise read its first leaf as the key. The `PqList` views are specified too: the typed leaf views of `PqListImpl` (every view but those of nested types) check the element once, when the view is created, and raise `IllegalArgumentException` for a group element; the primitive views (`ints()`, `longs()`, `floats()`, `doubles()`, `booleans()`) raise it for a leaf of another physical type too. A view indexes the element column by the list's own positions, which for a group element count inner lists or structs rather than values, so an unchecked view would return wrong values rather than fail (`PrimitiveListViewsTest`); the check runs once per view, not per value. The messages `RowReaderImpl` and `NestedBatchDataView` compose are prefixed with the current file name through `ExceptionContext`; the name-lookup and shape failures of `TopLevelFieldMap` and the `PqStructImpl`, `PqListImpl` and `PqMapImpl` flyweights carry no file name, apart from `PqMapImpl`'s refusal of a typed key accessor or key lookup and the element checks of the `PqListImpl` views, which carry it.

Tests: `ColumnProjectionTest`, `ProjectionOrderTest`, `PqStructByIndexTest`, `PqRowApiTest`, `TextAccessorTest`, `TypedAccessorsIssue445Test`, `RowReaderTypeMismatchTest`, `FlatStructRowReaderTest`.

## Iterating batches and file boundaries

**`build()` loads the first batch.** The reader's `initialize()` polls the first batch before `build()` returns, so a failure in the first batch is raised from `build()`, after the build has closed the read, and an empty relation is known at build time.

**`hasNext()` loads, `next()` commits.** Only `hasNext()` moves to a new batch. Unfiltered, `next()` advances within the current batch and throws `NoSuchElementException` at its end rather than loading the next one; on a filtered batch `hasNext()` parks the next matching row and `next()` commits it, throwing `NoSuchElementException` when nothing is parked. The row `next()` commits starts a run of matching rows, and `next()` then advances through the rest of the run as through an unfiltered batch. The protocol is therefore `hasNext()` before every `next()`. The check at the batch end exists because the value arrays are sized to the batch capacity: without it `next()` would walk into the stale tail, where the all-present sentinel lets an accessor return a value from an earlier batch.

**The row loop is a bound check.** The reader serves the rows of each step's selection, which its `ColumnScan` hands it: a range of the batch and a bitmap of the selected rows in it, or none where every row of the range is selected ([RECORD_FILTERING.md](RECORD_FILTERING.md#selection)). `hasNext` and `next` compare the row index against `plainLimit`, the exclusive end of the rows the plain cursor serves: the range's end where every row of it is selected, the end of the current run of selected rows where a bitmap selects them (between runs, the end of the last one), and `0` once the read is exhausted. Everything else (advancing the scan, the bit scans) sits in out-of-line slow-path methods, so an unfiltered loop, a batch statistics proved to match, or a run of matching rows inlines to a counter and a compare. A filtered batch enters the slow path once per run rather than once per row, so how often the slow path runs depends on how the matches cluster, not on the row count. A per-batch decision added to `hasNext` or `next` themselves breaks this, and so does a selection the reader walks a row at a time.

**Loading a batch.** The reader takes its batches through a `ColumnScan` that serves its selection in place, over a `ColumnCursor` per decoded column, as the column readers do ([COLUMN_READER.md](COLUMN_READER.md#access-cursor-and-scan)). Each step is the same:

1. Recycle the previous step's batch of every column to its exchange, first taking the arrays a held flyweight reads off the flat batches that have them (`FlatStructs.detach`, `RowReaderImpl.detachHeld`, [Value lifetime](#values-and-nullness)).
2. Advance the cursors one step (`ColumnCursor.advance(cursors, payloadCount)`): the payload cursors, then the filter-only cursors unless statistics proved the step (see [RECORD_FILTERING.md](RECORD_FILTERING.md#always-match-row-groups)). Every column's batch must have the first column's record count, and a column that ends while the first has produced a batch, or goes on after the first has ended, is an `IllegalStateException`. Before reporting the end or a misaligned one, every exchange is checked for a column's error, so a failure that ended a column is raised instead of a short read. These checks are defensive guards. Untested.
3. A step that failed partway leaves the cursors it advanced a step ahead of the others, so every later step raises its failure again rather than pair their batches with an earlier step's: a column's failure as it stands, an interrupt as an `IllegalStateException`, since the thread is no longer interrupted.

A failure in the reader's own code once a step has advanced every cursor (applying the scan's selection, `FlatStructs.load`, building the view's index and its fields' presence) leaves the cursors aligned, so a `hasNext()` called again after it takes the next step and skips that step's batch. A stored value, a malformed one included, fails within the cursor step and is raised again as above, so only an `OutOfMemoryError` or a defect of the reader fails there, and the contract retries neither. Untested.

A schema with no columns yields an empty relation: there is no column to take a record count from.

**File boundaries.** The batch plan closes a batch where the next row group comes from another file, and every column stamps the file name on its batches. No batch spans two files ([READ_PIPELINE.md](READ_PIPELINE.md#when-a-batch-closes)). The reader takes the file name from the first column's batch; it prefixes exception messages and answers `FileAwareRowReader.currentFileName()`, which `AvroRowReader` (avro module) uses to name the file in its own failures. Its scan attributes the `RecordFilterTally` counts to the same file. The accessor state is built once from the reference schema; how a later file's columns are mapped onto it is in [READ_PIPELINE.md](READ_PIPELINE.md).

**Close.** `close()` is idempotent, and a close on another thread while one runs, such as the parent reader's, waits for it to finish; a reader closes its scan, which does both. It stops the columns and releases the engine; the release runs even when teardown fails, with its own failure suppressed under the original. A reader closed early stops its columns without reading further. A stopped column's stream ends as stopped rather than finished (`BatchExchange.stop`), so a `hasNext()` waiting on another thread when the reader closes fails with `IllegalStateException` instead of reporting the end of the rows. A reader closed on its own thread fails at the next batch it loads; the rows left in its current batch stay readable, since the close leaves the batch alone. The close leaves the held batches and the queued ones to the reader's thread, which may still be reading them.

Tests: `PqRowApiTest`, `NoColumnsFileReadTest`, `EngineTrackingTest`, `MultiFileRowReaderTest`.

## Positioning: head, tail, skip

`RowReaderBuilder` validates the controls in its setters and in `build()`:

| Input | Raises |
|---|---|
| `head(n)` or `tail(n)` with `n <= 0`; `skip(n)` with `n < 0` | `IllegalArgumentException` from the setter |
| `head` + `tail`, `tail` + `skip`, `tail` + `FilterPredicate`, `tail` + `RowGroupPredicate` | `IllegalArgumentException` from `build()` |
| `tail` on a reader over several files | `UnsupportedOperationException` from `build()` |

`skip(0)` is the default and changes nothing. The semantics users rely on (the controls count over the surviving relation, in file order) are in [row-selection.md](../docs/content/concepts/row-selection.md); how `head` and `skip` count under a `FilterPredicate` is in [RECORD_FILTERING.md](RECORD_FILTERING.md#row-selection-over-the-filtered-relation). This section covers the unfiltered case, where a logical position is a physical one. The column readers take `head` and `skip` with the same meaning, through the same read ([COLUMN_READER.md](COLUMN_READER.md#row-selection)).

### head

`head(n)` is `maxRows`, passed to the `ReadEngine` and to the read's batch plan. The engine stops planning row groups once their rows cover the budget, and truncates the pages of each flat column, and of each column with an OffsetIndex, to the rows each row group must supply; the plan ends the last batch at `n` rows, and every column publishes that partial batch and finishes. The planning and fetch mechanics are in [READ_PIPELINE.md](READ_PIPELINE.md) and [FETCH_PLANNING.md](FETCH_PLANNING.md).

### skip

Without a filter, `skip(n)` starts the read at physical row `n` of the concatenated relation: the kept row groups of every input file, in file order, after the `RowGroupPredicate` (single-file only) has dropped row groups of the first file. It is a seek:

- **Whole row groups are dropped in planning.** The prepared read finds where the skip lands (`PreparedRead.SkipLanding`): the first row group the skip does not cover whole, past those it does, and the skip's rows in it, its **residue**. `RowGroupPlanner` lists no unit before that row group, so the pages of the row groups the skip covers are neither fetched nor decoded, and the landing row group becomes the read's first unit.
- **Across files.** A file whose rows are all skipped has its footer read (and its schema checked against the reference) to count its rows; none of its data pages is fetched. The prepared read finds the row group the residue lands in (`PreparedRead.prepare`), reading the footers of the files the skip passes on the caller's thread, so building a skipping reader does not plan the whole read.
- **The residue is masked out, or decoded and discarded.** Where it lands in the first file and every decoded column with repetition of its row group has an OffsetIndex (`UnitPlan.takesMask`), the row group's plan masks it out, as for `tail`. Otherwise the reader's scan drops the residue's rows (`PreparedRead.leadingRows`) from the batches it returns, as a column reader's scan does, so the row group's leading pages are fetched and decoded; because those rows pass through the read, the batch plan gets `head + residue`. Either way the row group's rows (`UnitListing.rows`) run to the residue plus its share of the `head` budget, so a seek near the end of a row group does not spend that budget on skipped rows.
- **Past the end.** `skip(n)` at or beyond the total row count leaves no work item and yields an empty reader with no data fetched.
- **Failure while dropping.** The scan drops the residue as the reader loads its first batch, inside `build()`, so a failure closes the read before the exception propagates, and its columns do not leak.

`dive`'s data preview relies on this seek; see [DIVE_ARCHITECTURE.md](DIVE_ARCHITECTURE.md).

### tail

`tail(n)` reads the last `n` rows of a single file. `ParquetFileReader.buildTailRowReader` keeps the trailing row groups whose row counts first cover `n`; earlier row groups are never work items. The first kept row group has a residue of `rows(kept) - n` leading rows, dropped by one of two paths:

| Condition | Path |
|---|---|
| The first kept row group can take a page mask: every decoded column with repetition has an OffsetIndex (`UnitPlan.takesMask`) | The residue is the read's skip, and the row group's rows start at it (`UnitListing.rows`). Pages wholly before it are skipped: an indexed column does not fetch them, a scanned one fetches its chunk and skips their bodies ([FETCH_PLANNING.md](FETCH_PLANNING.md#the-mask-capability-gate)). The first page it touches is trimmed to it, so the columns place exactly `n` rows |
| It cannot (a decoded column with repetition without an OffsetIndex) | The residue is decoded and discarded through `next()`, as for `skip` (`PreparedRead.leadingRows`) |

The mask applies to every column of the row group or to none, since masking a subset would leave columns row-misaligned (the capability gate is described in [FETCH_PLANNING.md](FETCH_PLANNING.md)). The skip is fixed when the read is prepared, before any row group is planned.

Tests: `ParquetReaderTest`, `BuilderCombinationTest`, `MultiFilePlanningTest`, `MisalignedPageBoundariesTest`, `NestedV1NoIndexFallbackTest`, `NestedV2NoIndexMaskingTest`, `DataPreviewIoTest` (cli).

## Boundaries

- **Page-level skip past the first file (#381).** A `skip` residue that lands in a later file is decoded and discarded; the per-page mask that drops it in the first file is not applied there.
- **Page-level seek without an OffsetIndex (#378).** Locating the target page of a file without an OffsetIndex needs page locations synthesised from a header walk.
- **`tail` over several files.** Rejected at `build()` with `UnsupportedOperationException`; the tail plan and its mask probe are single-file.
- **`tail` with a filter (#542).** Rejected at `build()`; see [RECORD_FILTERING.md](RECORD_FILTERING.md#row-selection-over-the-filtered-relation).
- **Row-layer overhead (#1045).** Reading a file through `RowReader` costs measurably more CPU and allocation than reading the same columns through `ColumnReaders`.
- **Nested navigation (#2083).** The view navigates a nested batch through the all-items index and its raw definition levels, while the column readers read its real view ([NESTED_DECODE.md](NESTED_DECODE.md#index-modes)).
- **File name in nested caller-mistake messages (#1156).** `TopLevelFieldMap` and the nested flyweights raise their caller-mistake messages without the file name, which in a multi-file read leaves the file unidentified.
- **Forward-only.** A `RowReader` has no backward step, reset or reposition; a new position is a new reader.
