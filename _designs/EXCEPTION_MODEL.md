# Exception model

Describes which exceptions Hardwood raises and what each tells a caller: the exception types and the two axes that sort them, the rule that no internal type reaches a caller, how a call asking an accessor for a type its column does not hold fails, where an `IOException` may be declared or wrapped, the context an error message carries, how failures cross the read pipeline's threads, and why an annotation the reader cannot use is dropped rather than raised.

Related documents:

- [READ_PIPELINE.md](READ_PIPELINE.md): how the pipeline's threads hand a failure to the consumer
- [FILE_METADATA.md](FILE_METADATA.md): the malformed-input policy of the footer parser
- [LOGICAL_TYPES.md](LOGICAL_TYPES.md): which annotations the reader drops
- [STATISTICS_PRUNING.md](STATISTICS_PRUNING.md): why a column with a dropped annotation has no readable bounds
- [WRITER.md](WRITER.md): which exceptions out of a write call fail the writer
- [WRITER_INPUT.md](WRITER_INPUT.md): which row-writer rejections are returned rather than thrown
- [docs/content/reference/error-handling.md](../docs/content/reference/error-handling.md): the user-facing table

## Exception types

Exception handling is organized along two separate axes: retriability, and whether the
problem is with a file or with the API invocation.

Only IO issues are considered retriable — a network glitch, a disk error — where issues with
a file itself, such as an invalid bloom filter, are not. The second axis tells a caller
whether to fix their code or stop trusting the file.

| Exception | Means | Retriable |
|---|---|---|
| `IOException` | the bytes did not arrive | yes |
| `StaleMetadataException` | an `IOException`: the footer a `MetadataSource` supplied does not describe the file; the file is intact | yes, once the source reads the footer afresh |
| `ParquetReadException` | they arrived and are not valid Parquet | no |
| `SchemaIncompatibleException` | a `ParquetReadException`: in a multi-file read, a file whose schema does not fit the schema the read was planned against | no |
| `ParquetWriteException` | the writer could not produce the file, and neither the caller nor the destination is at fault | no |
| `UnsupportedOperationException` | the file is correct and Hardwood cannot read it, or the writer was handed input the format allows and Hardwood does not write | no |
| `IllegalArgumentException`, `NullPointerException`, `IndexOutOfBoundsException`, `NoSuchElementException`, `IllegalStateException` | the reader was asked for something it never held, or the writer was handed input it does not accept, such as a schema or value the format does not allow | no |
| `VariantTypeException` | unchecked: a Variant `as*` accessor called on a value of another type tag | no |

The caller's side is stated for every case but one, asking an accessor for a type its column
does not hold, which [Wrong-type calls](#wrong-type-calls) covers.

## Wrong-type calls

A call asking an accessor for a type its column does not hold is a programming error. Four rules
decide how it fails.

1. **Every wrong-type call fails, null or not.** Where every step on the way to the value succeeds
   on the wrong column, the accessor would return a wrong value instead of failing; where the value
   is null, it would return `null` and leave the mistake to the first non-null row. So every
   accessor tests the type first, ahead of the null test.
2. **The test costs the read as little as it can.** It takes the place of a cast the read makes
   anyway (a typed slot), is a bit computed once per leaf (an object accessor), or is made once per
   view; the rejection is built only once the test has failed.
3. **One exception type.** A rejected call raises `IllegalArgumentException` naming the column,
   its type and annotation, and the accessor of the called one's family that reads it
   (`LogicalAccessorKind`, `LogicalAccessorKind.Surface`). A wrong-type call raises no other
   type.
4. **No exception type is documented.** The user docs state that a wrong-type call fails with a
   runtime exception, typically `IllegalArgumentException`, whether or not the value is null,
   whose type and message may change between releases, and no `@throws` names one. A caller has no reason
   to catch the failure of its own call, and the freedom keeps every check open to removal, back
   to the read's own cast, where a later change finds it costs the read.

Without the test, a wrong value would come from `getDate`, `getUuid`, `getInterval`, `getString`,
the `FLOAT16` branch of `getFloat`, and the leaf accessors of a map value that is a group. A `DATE`, a bare `INT32` and a
`TIME(MILLIS)` are one `int[]`, and every `FIXED_LEN_BYTE_ARRAY` of the right width is one
`BinaryBatchValues`, an `INT96` included, which is 12 bytes and so reads as an `INTERVAL`. Every
byte column decodes to some text, and `getFloat` reads any byte column that is not a `FLOAT` two
bytes at a time. A map value that is a group has the group's first leaf column as its column, so
a leaf accessor on it would return that leaf (`PqMapImpl.requirePrimitiveValue` for a primitive accessor, `FieldDesc.MapOf.valueReads` for an object one). `getTimestamp`
and `getLocalTimestamp` read the same values on either `isAdjustedToUTC` kind, so their bits
separate the kinds.

Rule 2 places the rejection as follows:

- `RowReaderImpl`'s and `PqStructImpl`'s primitive accessors and `PqMapImpl`'s primitive value
  accessors read through a slot typed for the accessor; an accessor by name resolves the field's
  ordinal and reads through the accessor by index. A column of
  another type leaves the slot empty, and the test of the slot replaces the cast the read would
  otherwise make.
- `getBinary` on `RowReader` and `PqStruct` tests the bytes slot as a primitive accessor tests its
  typed slot, and the `AS_BYTES` bit only where the slot is empty, for a `FLOAT16`; `getBinaryValue`
  tests the bit, since a group value's column is its first leaf's. `ColumnReader`'s value accessors
  test the value form once per batch.
- The object accessors of `RowReaderImpl`, `PqStructImpl` and `PqMapImpl`'s values test a bit of
  `LogicalAccessorKind.objectReads`: per leaf, the object accessors that read it, computed once
  where the leaf's descriptor is built (`RowReaderImpl.objectReads`, `FieldDesc.Struct.leafSlots`,
  `FieldDesc.MapOf.valueReads`, and once per view `FieldDesc.ListOf.elementReads`), a group's bits
  being none and an `UNKNOWN` leaf's, which holds no value, all. The test is one load and a mask, and it
  takes the place of the annotation tests and casts each accessor made after its null test. Every
  check an accessor makes on each call follows the same shape: the test is written in the accessor,
  and the rejection, with the file name and wording it needs, is built in a method of its own once
  the test fails (`RowReaderImpl.objectMismatch`, `PqMapImpl.valueMismatch`,
  `PqListImpl.elementMismatch`); a rejection built inside the accessor makes the compiled accessor
  slower.
- The `PqList` views, the nested ones (`structs()` … `files()`) included, check their element
  once, when the view is created, not once per value.
- Every accessor tests the type ahead of the value's presence, on every surface: a wrong-type
  call fails whatever the value, so a mistake shows on the first row it is made on rather than on
  the first non-null one. A null value of another type, the other `isAdjustedToUTC` kind included,
  is rejected as a present one is, and a group, null or not, is refused by its kind. A map's typed
  key accessors and key lookups test the key's type the same way.
- Every rejection names the column, or the field, list element or map value that holds it, in
  `LogicalAccessorKind`'s wording, with the file name (`LogicalAccessorKind.rejection`).

Tests: `RowReaderTypeMismatchTest`, `CallerMistakeConsistencyTest`,
`NestedLogicalAccessorsTest`, `FlatStructRowReaderTest`, `MapGroupValueTest`, `LocalTimestampTest`,
`ColumnReaderTypeMismatchTest`, `PrimitiveListViewsTest`.

## Null arguments

A `null` argument the public API does not accept raises `NullPointerException`, and a non-null
argument it rejects raises `IllegalArgumentException`, so one parameter can raise either: a
`null` column name is an NPE, an empty one an IAE. The message names the argument and states
that it must not be null, as in `<parameter> must not be null`, and may add where the argument
was given, such as the column a `null` mask was passed for. A `null` element of an array or
collection argument counts as a `null` argument, unless the element is a column value, which a
mask may mark null: a `null` value at a row the mask marks present is bad data, an
`IllegalArgumentException`. The check runs at the call that takes the argument, so a setter
never stores a `null` that a later call would misread as unset. Where `null` carries a meaning,
such as a null value handed to a row setter, the method documents it and raises nothing.

## The table above is the whole list

An exception that reaches a caller is one of the types named there, or a JDK type. It is
never one declared under `dev.hardwood.internal`, which a caller could only catch by
importing from an internal package.

An internal type may still carry a condition between two frames, as long as a boundary
catches it and reissues one of the above. `EncryptedFileException` carries "this footer is
encrypted" up to `ParquetMetadataReader`, which raises the `UnsupportedOperationException`
the caller sees. The single catch site is what makes that safe: a type thrown where no frame
is guaranteed to catch it will reach a caller eventually. `ThriftTruncatedException`, an
internal `ParquetReadException` subclass the page-header readers catch to grow a short read, is
restated as a plain `ParquetReadException` at every boundary that classifies a failure, so
no caller holds it.

`RejectedRecordException` carries a rejection of a record's own data (a value its column
cannot hold, a `REQUIRED` field left null) from the row layer's setters and
`PhysicalValueConverter` up to `RowWriter`, the one class that calls `RowPlan.writeRecord`.
`writeRow` restates it as a plain `IllegalArgumentException`. `tryWriteRow` raises nothing
for it and returns `RowWriteResult.Rejected` with its field path and message, the one failure
Hardwood reports as a value rather than an exception. The type is thrown from many sites and
caught in one class only because every path to those sites runs through
`RowPlan.writeRecord`. A caller of `PhysicalValueConverter` outside the row layer, such as
`ColumnBatch`, would have no such boundary and would let the internal type reach a caller
(untested).

A new public type earns its place only where a caller would act on it. Where the response is
the same — retry, give up, report — the distinction belongs in the message every one of these
already carries. An unrecognized bloom filter variant raises `UnsupportedOperationException`
naming the variant, rather than a type of its own.

## Propagating IO issues

**A method declares `IOException` only if it can reach a file.** Parsing a buffer and decoding
a page cannot, so no `catch (IOException)` around them can turn a corrupt file into a failed
read. Fetching a range declares it (`ReadRanges.read`): a fetch raises the failure of the read it
makes, which the read places at the first row the fetch served. Every method between a file and the
public API declares it too, so an `IOException` reaches the caller as one, unwrapped; it is wrapped
only where the language forbids the declaration ([Crossing a thread boundary](#crossing-a-thread-boundary)).
A read's start declares it: the first file's metadata is there as the read starts, so a failure
listing its row groups fails the start, while a later file's fails the read at its first row.

## Error messages

General structure: `[context] <problem>`.

```
[data.parquet: row group 0, column 'category', page 123] CRC mismatch: expected … but computed …
[data.parquet: row group 0, column 'category', dictionary page] CRC mismatch: …
[data.parquet] Not a Parquet file (invalid magic number at end)
```

The context is the file, the row group, the column and the page, each left out where the
reader could not determine it. A file's fault carries all of it; a caller's error carries the
file name, and on a `ColumnReader` the column it reads, but no row group or page, since the fix is
the same wherever the reader had got to. On the row surfaces
(`RowReader`, `PqStruct`, `PqList` and its views, `PqMap`'s entries) each caller mistake has one
exception type and one wording on every surface, naming the field by its path from the schema
root (`RowMistakes`, `LogicalAccessorKind`): an unknown or ambiguous name, an index out of range, a
primitive read of a null and a wrong type. A `RowReader`'s `isNull`, and the accessors that go
through it, leave a call with no current row to the bounds check of their validity read, whose
exception names no file ([ROW_READER.md](ROW_READER.md#failures)). `ColumnReaders` words an unknown name and an index out of
range in `RowMistakes` too, and names the file of its current batch, of its last batch once the
read is exhausted, or the read's first file before the first batch (`BatchCursor.fileName`), as
`ColumnReader` does. Because the
context names the column, the problem does not (#1158 covers the messages that still do).

The Avro binding's schema conversion is the exception. It runs on the `FileSchema` alone,
after the underlying reader is built, and holds no file name, so the file faults it rejects
carry no context and name the offending node by its schema path in the problem.

The row group and page are the file's own indexes, not the read's: pruning drops row groups
and a page filter drops pages before either is read. A byte offset is not carried: it is
known only deep inside a parse, with no boundary there to hand it to. The context lives in
the message only; `ParquetReadException` carries no position fields.

Adding the context wraps the exception in a new one of the same type, with the located message
and the original as its cause (`ExceptionContext.wrapInSameType`), so a caller catches what was
raised by the type it was raised as, with or without the context. An `UncheckedIOException` is
the one whose cause is not the original: its cause must be an `IOException`, so it takes the
original's, and the original is kept as suppressed. The same type is kept for every unchecked
type the read path raises, each wrapped by a constructor the code names, keyed by its class;
none is found by reflection. A native image
(the CLI binary, or an application embedding Hardwood) keeps no constructor it was not told of,
so a reflective wrap would keep a type on the JVM that the native image loses, out of reach
there of a `catch` for it, and tests on the JVM would not show it. Any other type, such as one
a caller's `MetadataSource` raises, leaves as a
`ParquetReadException` if it is one, an internal subclass included, and as a `RuntimeException`
otherwise, on the JVM and in a native image alike. `ExceptionContextTest` covers the wrap, and
`NativeBinarySmokeIT` the CLI's report of an `UnsupportedOperationException` from the native
binary.

## Crossing a thread boundary

A checked exception cannot travel through a `Runnable`, a `Supplier`, or a function
passed to `computeIfAbsent`. Those are the only places an I/O failure is wrapped in an
`UncheckedIOException`, and each wrap is undone by the method enclosing the lambda, so no
caller sees one. **A boundary counts when the language forbids the declaration, not when an
interface we chose happens to.**

A read's jobs (fetches, plans, scans, decodes) meet at boundaries that catch
`Exception`, record where they were, and hand it to the consumer
([READ_PIPELINE.md](READ_PIPELINE.md#failures)). Whatever the decoders raise there,
other than an `UnsupportedOperationException`, becomes a `ParquetReadException` keeping the
original as its cause: a judgement about which mistake to make, since otherwise every corrupt file raises
an `ArrayIndexOutOfBoundsException` out of a reader. `ExceptionContext.asReadFailure` does
this, also where a footer is loaded and in the byte-level reads outside the pipeline (dive's
`ParquetModel`, `inspect pages`, `inspect dictionary`, `inspect columns`). An `Error` is neither retyped nor placed
and reaches the consumer as raised, but is recorded on the way past, or a consumer waiting on
work that thread will never finish waits for ever.

A read started ahead of demand is the exception: nothing waits on it, so its first failure
does not fail the read. Every read of a read, a request's (a chunk's or a region's) and a file's
footer (`FileMetadataCache`), that fails with an exception is read once more, at once; only the
second failure is final. A request's final failure is an `IOException` naming the file, offset
and length, or the `ParquetReadException` an `InputFile` raised for a file that changed since it was
opened, with the file added, since fetching again does not help there. A walk that reaches the request raises it for its column and a planning stage
raises it as the planning failure every column that reaches the work item takes. A footer's final
failure, or an `Error` its read failed with, completes the file's footer entry and is raised when
the read lists the file; an `Error` of a footer read ahead that no listing raised is thrown once,
by the read's close ([THREADING.md](THREADING.md#invariants)). An `Error` a request's read fails
with fails the whole read at once.

## An annotation the reader cannot use is dropped, not raised

A logical annotation that is unknown or that its physical type cannot carry is dropped, and
the column is read as its physical type — parquet-format PR 606 has readers "ignore both the
logical type annotation and column order for that column". The accessors need no check: the
physical accessors work and a logical accessor fails as on any unannotated column. Statistics
need one, because the column's writer ordered its bounds by the dropped annotation:
`BoundsReadability` reads no bounds for the column
([STATISTICS_PRUNING.md](STATISTICS_PRUNING.md#bounds-readability)). The two are dropped in different
places, `LogicalTypeReader` and `UnreadableAnnotations`, and warn differently: an unrecognized annotation
means a newer format version, an unusable one means the writer produced something no version
defines. Only the second can be shown wrong, so only it could ever be a candidate for
refusing the read.

The same holds for a group: an annotation on a repeated group outside a `LIST` or `MAP` group
has no reading there, so `BareRepeatedGroups` drops it, with one warning per file, and the
group reads as the unannotated list it is in structure. A `VARIANT` annotation there is not
dropped: it makes the field a list of variants, which the reader does not serve. Like the
missing width below, a read that projects the group's columns is refused when the reader is built,
here with `UnsupportedOperationException`, rather than answered as something else, and the
file's other columns stay readable. A `VARIANT` annotation naming a specification version the
reader does not implement is kept and refused the same way: the version is recognized, so it is
not an unknown annotation to drop, and the group's bytes cannot be read under it. A version-`1`
`VARIANT` group whose children are not `metadata`, `value` and optionally `typed_value` is kept
too, since dropping the annotation would surface its encoded bytes as binaries. A read touching
it is refused when the reader is built as well, but with `ParquetReadException`: the file is
malformed, not merely beyond what the reader supports. A
`FINITE_VECTOR` or `FILE` group of a structure the format does not define is dropped instead,
and reads as the list or struct it is in structure.

A missing width is not in that class. A `FIXED_LEN_BYTE_ARRAY` without one cannot be decoded
at all — the width sizes the buffer and spaces the offsets — so `FixedWidthValidator` refuses
it with `ParquetReadException` when the reader is built, over the columns the read touches.
`DictionaryParser` refuses it too, for the metadata tools that parse a column's dictionary
without building a reader.
