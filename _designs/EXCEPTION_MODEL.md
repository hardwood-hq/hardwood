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

1. **A check that prevents a wrong result is always made.** Where every step on the way to the
   value succeeds on the wrong column, the accessor would return a wrong value instead of
   failing, so it checks first, whatever the check costs.
2. **No other check costs the read anything.** A rejection is built where the read already finds
   the mismatch, or by a test that takes the place of a cast the read makes anyway. A check that
   would cost the read is left out.
3. **One exception type.** A rejected call raises `IllegalArgumentException` naming the column,
   its type and annotation, and the accessor of the called one's family that reads it
   (`LogicalAccessorKind`, `LogicalAccessorKind.Surface`). Where rule 2 leaves no check, the call
   fails with the `ClassCastException` of the read's own cast. A wrong-type call raises no other
   type, apart from the null test's `NullPointerException` the by-name accessors below answer first.
4. **No exception type is documented.** The user docs state that a wrong-type call fails with a
   runtime exception, typically `IllegalArgumentException` or `ClassCastException`, whose type
   and message may change between releases, and no `@throws` names one. A caller has no reason
   to catch the failure of its own call, and the freedom keeps every check open to removal, back
   to the read's own cast, where a later change finds it costs the read.

Rule 1 covers `getDate`, `getUuid`, `getInterval`, `getString`, the `FLOAT16` branch of
`getFloat`, and the leaf accessors of a map value that is a group. A `DATE`, a bare `INT32` and a
`TIME(MILLIS)` are one `int[]`, and every `FIXED_LEN_BYTE_ARRAY` of the right width is one
`BinaryBatchValues`, an `INT96` included, which is 12 bytes and so reads as an `INTERVAL`. Every
byte column decodes to some text, and `getFloat` reads any byte column that is not a `FLOAT` two
bytes at a time. A map value that is a group has the group's first leaf column as its column, so
a leaf accessor on it would return that leaf (`PqMapImpl.requirePrimitiveValue`). `getTimestamp`
and `getLocalTimestamp` read the same values on either `isAdjustedToUTC` kind, so they check the
kind (`TimestampAccessorKind`).

Rule 2 places the rejection as follows:

- `RowReaderImpl`'s primitive accessors, `PqStructImpl`'s primitive accessors by index and
  `PqMapImpl`'s primitive value accessors read through a slot typed for the accessor. A column of
  another type leaves the slot empty, and the test of the slot replaces the cast the read would
  otherwise make.
- `getBinary` on `PqStruct` and `getBinaryValue` test the batch's value form in place of the cast
  to it; `ColumnReader`'s value accessors test it once per batch.
- The accessors that decode an annotation (`getTime`, `getTimestamp`, `getLocalTimestamp`,
  `getDecimal`) cast it to the one they expect. On `RowReader` and `PqStruct` the failed cast, or
  the dereference of an annotation the column lacks, is caught and restated
  (`LogicalAccessorKind.restate`). The handler builds the rejection from the reader's fields and
  from what the decode itself reads (the index, the field's descriptor), so the accessor keeps
  nothing more live across its decode than it did without one; a handler that holds a local of
  its own for the rejection makes the compiled accessor slower. Every check an accessor makes on
  each call follows the same shape: the test is written in the accessor, and the rejection, with
  the file name and wording it needs, is built in a method of its own once the test fails
  (`TimestampAccessorKind.isOtherKind` and `otherKind`, `PqMapImpl.valueMismatch`,
  `PqListImpl.elementMismatch`); a rejection built inside the accessor makes the compiled
  accessor slower. A map value's accessors test the annotation before the decode, a test the
  decode's own cast then repeats on a type already known.
- The `PqList` views, the nested ones (`structs()` … `files()`) included, check their element
  once, when the view is created, not once per value.
- A primitive accessor tests the type ahead of the value's presence, so a null value of another
  type is rejected as one; an object accessor on a leaf answers the null test first and returns
  `null`, on every surface, the timestamp accessors' `isAdjustedToUTC` test included. A group is
  refused by its kind first: a group accessor tests the kind ahead of the null test, and an object
  accessor on a null group field, struct child or map value raises the rejection rather than
  returning `null` (`RowReaderImpl` tests it on the null branch only, so a present value pays
  nothing for it). A map's typed key accessors test the key's type first as well, since a key's
  type is the one a caller cannot see from the accessor it holds.
- Every rejection names the column, or the field, list element or map value that holds it, in
  `LogicalAccessorKind`'s wording, with the file name (`LogicalAccessorKind.rejection`).

`PqStructImpl`'s `getInt`, `getLong`, `getDouble` and `getBoolean` by name are what rule 2
leaves without a check. Any check there, a typed slot, a test ahead of the cast or a catch around
it, changes the code the JIT compiles around a call made once per field per row, and costs the
read the difference, so a mismatch there fails with the cast's own `ClassCastException`. They
also answer the null test ahead of the cast, which a reordering would cost the read as well, so a
null value of another type fails with the null test's `NullPointerException`.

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
file name alone, since the fix is the same wherever the reader had got to. On the row surfaces
(`RowReader`, `PqStruct`, `PqList` and its views, `PqMap`'s entries) each caller mistake has one
exception type and one wording on every surface, naming the field by its path from the schema
root (`RowMistakes`, `LogicalAccessorKind`): an unknown or ambiguous name, an index out of range, a
primitive read of a null and a wrong type. `ColumnReaders` resolves names before any file is
read, so its unknown name carries no file. Because the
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
and length, which a walk that reaches the request raises for its column and a planning stage
raises as the planning failure every column that reaches the work item takes. A footer's final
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
