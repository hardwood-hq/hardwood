<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Error Handling

Reading again with a new reader may succeed after an `IOException`, or with a larger maximum heap after a `ParquetReadException` that names the memory the read needs, and will not after any other exception.

A `RowReader` whose `hasNext()` has thrown, or a `ColumnReader` or `ColumnReaders` whose `nextBatch()` has, cannot go on:

- Every later `hasNext()` or `nextBatch()` throws the same exception again. After an `InterruptedIOException`, it throws an `IllegalStateException` with that exception as its cause.
- There is no current row or batch, so `next()` and the accessors of values throw.
- `close()` releases the reader's resources, as after a complete read.

After an `OutOfMemoryError`, none of this is promised.

An accessor that throws, such as `getInt` on a null value, leaves the reader as it was: the other fields and the rows after it read normally.

## The read failed

| Exception | When |
|-----------|------|
| `IOException` | The bytes did not arrive: a local-disk read error, an S3 or HTTP transport failure, an `S3CredentialsProvider` that threw (after retry exhaustion; see [`maxRetries`](s3.md#s3source-builder-options)), a file that cannot be opened. Checked, and declared by every method that reaches the file |
| `StaleMetadataException` | An `IOException`: the footer the context's `MetadataSource` supplied does not describe the file being read. Raised before any data of that file is read, by `open`/`openAll` for the first file and by the call that reaches a later file. The file is intact; evicting the footer the source served for it and opening a new reader reads it afresh. `fileName()` names the file, `check()` the check that failed (`IDENTITY` or `TRAILER`), and `sourceIdentity()` and `fileIdentity()` the identity of the file the footer was read from and of the file being read, each empty where that file has none (see [Reuse Parsed Footers](../how-to/reuse-footers.md)) |
| `ParquetReadException` | They arrived and are not valid Parquet: part of the file is corrupt or breaks the format, such as a footer that does not parse, a page that fails its checksum, or a value outside what its type allows. Raised when the read reaches the invalid part (on open, when building a reader, or when reading the value), so what the read returned before that point was read normally. An S3 object or a file read over HTTP that was replaced since it was opened fails the same way where the server's responses show it (see [Object identity](s3.md#object-identity); opening the file again reads the new version). When the context's `MetadataSource` supplied the file's footer, the file may have been rewritten since that footer was read, in a way the checks behind `StaleMetadataException` do not detect; the message then says so, and evicting that footer and opening a new reader reads the file afresh. A read that would need more memory than the maximum heap usually fails the same way before allocating it, and can run out of memory instead; the message names the bytes needed and the limit. Unchecked |
| `SchemaIncompatibleException` | A `ParquetReadException` for a multi-file read: a file whose schema differs from the first file's in a column the read uses (see [Read Multiple Files as One Dataset](../how-to/multi-file.md)) |
| `UnsupportedOperationException` | The file is correct and Hardwood cannot read it, such as Parquet Modular Encryption, an encoding not implemented or a compression codec whose library is absent. The message names what is not supported, and for an absent codec library the dependency to add. When only one column uses the unsupported feature, a read that leaves that column out of its projection reads the other columns |
| `OutOfMemoryError` | The heap ran out during a read. Hardwood checks each read's memory on its own, not together with other reads or what the application holds. Raised by the call that reads from the reader; Hardwood makes no promise about the reader or its context afterwards. For reading files from untrusted sources, see the [threat model](https://github.com/hardwood-hq/hardwood/blob/main/SECURITY.md#threat-model) |

## The call was wrong

| Exception | When |
|-----------|------|
| `IllegalArgumentException` | Accessing a column not in the projection, or an invalid column name |
| `NullPointerException` | Passing `null` for an argument the method does not accept, or calling a primitive accessor (`getInt`, `getLong`, etc.) on a null field without checking `isNull()` first |
| `IndexOutOfBoundsException` | A field index outside `[0, getFieldCount())` on `getFieldName(int)`, on a `RowReader` or on a `PqStruct`, a column index outside `[0, getColumnCount())` on `ColumnReaders.getColumnReader(int)`, or a layer index outside `[0, getLayerCount())` on a `ColumnReader`; or a `RowReader` accessor other than a primitive, list, map, Variant or `FILE` accessor called before the first `next()` or after `hasNext()` returned `false` |
| `NoSuchElementException` | Calling `next()` on a `RowReader` when `hasNext()` returns `false` |
| `IllegalStateException` | The call came at a point the object's state does not allow, such as a `RowReader` primitive, list, map, Variant or `FILE` accessor before the first `next()` or after `hasNext()` returned `false`, a `ColumnReader` accessor before `nextBatch()`, building a reader from a closed `ParquetFileReader`, or building a reader on a thread of the `HardwoodContext` it reads with; or a `MetadataSource` or `S3CredentialsProvider` broke its contract by returning `null` |
| `VariantTypeException` | Calling a `PqVariant` `as*()` method whose type does not match the variant's type tag, such as `asInt()` on a string. Unchecked |

Requesting the wrong type for a column, such as `getLong` on an `INT32` column, is a programming
error; it fails with a runtime exception whose type is not specified, as
[Type mismatches](accessors.md#type-mismatches) describes.

Hardwood raises `UncheckedIOException` from no public method. Reading a `RowReader` inside a
`Stream` or an `Iterator` means wrapping the checked exception at that boundary yourself and
unwrapping it where the stream is consumed.

## What a message says

```
[data.parquet: row group 0, column 'category', page 123] CRC mismatch: expected 609e7e3 but computed 2b0b086e
[data.parquet: row group 0, column 'category', dictionary page] CRC mismatch: expected 609e7e3 but computed 2b0b086e
[data.parquet] Not a Parquet file (invalid magic number at end)
```

Every message about a file names it. A message for an invalid file also names
the row group, column and page, leaving out any part the reader could not determine. A message for a wrong call names at most the file. An `IOException`
an `InputFile` raises while the first file is opened or its footer read carries only the
`InputFile`'s own message. A local file that is not there fails as
`<path>: File not found`, and one that may not be read as `<path>: Permission denied`. An unchecked exception a `MetadataSource` raises
reaches the caller with the file name in its message: the exception the source raised, or
one with that exception in its cause chain (for an `UncheckedIOException`, with its
`IOException`). A checked one reaches the caller as the source raised it when the first
file is opened, and as the cause of an `IOException` naming the file for a later file of a
multi-file read. A schema rejection raised while an `AvroRowReader` is built names
the schema path of the offending group or column, not the file.

## Writing

The exceptions a write can throw, with what each means and examples of what raises it, are in the [Writer Reference](writer.md#rejected-input).
