<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Read Multiple Files as One Dataset

When processing multiple Parquet files, use the `Hardwood` class to share a thread pool across readers.
`hardwood.openAll(files)`, called on a `Hardwood` instance with a `List<InputFile>`, returns a `ParquetFileReader` over many files. Read it through `rowReader()` and `columnReaders(projection)`, as a single file. `columnReader(String)` and `columnReader(int)` read a single file only and fail on a multi-file reader; take one column through `columnReaders(ColumnProjection.columns(name))`. A `RowGroupPredicate` filter names byte ranges of one file and is rejected the same way.

!!! example "Try it yourself"
    [**Multi-File**](https://github.com/hardwood-hq/hardwood-examples/tree/main/multi-file) reads three months of data as one dataset, and [**Byte Buffer Source**](https://github.com/hardwood-hq/hardwood-examples/tree/main/byte-buffer-source) reads several in-memory `ByteBuffer`s as one dataset.

```java
import dev.hardwood.Hardwood;
import dev.hardwood.InputFile;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;

List<InputFile> files = InputFile.ofPaths(
    Path.of("data_2024_01.parquet"),
    Path.of("data_2024_02.parquet"),
    Path.of("data_2024_03.parquet")
);

try (Hardwood hardwood = Hardwood.create();
     ParquetFileReader parquet = hardwood.openAll(files);
     RowReader reader = parquet.rowReader()) {

    while (reader.hasNext()) {
        reader.next();
        // Access data using the same API as a single-file RowReader
        long id = reader.getLong("id");
        String name = reader.getString("name");
    }
}
```

Cross-file prefetching is automatic: when pages from file N are running low, pages from file N+1 are already being prefetched. Several files after N are opened ahead as well, more for files not in memory, such as files on S3, than for local files ([Cross-file prefetching](../concepts/concurrency-model.md#cross-file-prefetching)).

The schema of the first file is the reference schema. Each later file a data reader reaches is
validated against it for that reader's projection and filter; inspecting a file's metadata does not
validate it. Columns are matched by field path, in any order. Where sibling fields share a name,
several columns share a path: the n-th of them in the first file matches the n-th in a later file,
and a later file holding another number of them fails the read. Every projected or filtered column
must exist with a matching physical type, logical type, repetition type, and fixed byte length, and
its enclosing groups must match in nullability and repeatedness; a column that is the element of a
`FINITE_VECTOR` group in one file must be the element of one of the same length in every file, and
a column that is not must not be in any. Otherwise a
`SchemaIncompatibleException` is thrown. The check runs as the read reaches a file, so a mismatch
surfaces from the reading loop, after every row of the files before it and before any row of that
file is returned. Other columns are not
checked, so files may carry extra columns or omit unused ones. With no explicit projection, every
column of the first file is projected and therefore required.

To learn which file a row came from, call `getFileIndex()` on the `RowReader`, or on `ColumnReaders` for the current batch. It returns the file's index in the list passed to `openAll`:

```java
while (reader.hasNext()) {
    reader.next();
    InputFile file = files.get(reader.getFileIndex());
    // ...
}
```

Do not modify an input file while a reader over it is open.

By default, `Hardwood.create()` sizes the thread pool to the number of available processors. To control the decode parallelism, create a `HardwoodContext` of the desired size and pass it to `Hardwood.create(HardwoodContext)`:

```java
import dev.hardwood.HardwoodContext;

try (HardwoodContext context = HardwoodContext.create(4);  // 4 threads
     Hardwood hardwood = Hardwood.create(context);
     ParquetFileReader parquet = hardwood.openAll(files);
     RowReader reader = parquet.rowReader()) {
    // ...
}
```

The caller owns the supplied context: it is not closed when the `Hardwood` instance is closed, so the same context — and its thread pool — can be reused across later reads and shared with single-file reads via `ParquetFileReader.open(InputFile, HardwoodContext)`.

`hardwood.open(file, config)` and `hardwood.openAll(files, config)` apply a `ReaderConfig` ([Reader Options](../reference/reader.md#reader-options)).
