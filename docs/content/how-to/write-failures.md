<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Handle Write Failures

A `ParquetFileWriter` publishes its file on `close()`. When writing fails part way, the file should not be published.

## A Write Throws

No extra code is needed. When `ColumnWriter.writeBatch`, `RowWriter.writeRow` or `ParquetFileWriter.endRowGroup` throws, the writer rejects further writes, and `close()` discards the output. This holds for every exception a write call throws, including one thrown by the filler.

```java
try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
    ColumnWriter columns = writer.columnWriter();
    for (int[] chunk : chunks) {
        columns.writeBatch(batch -> batch.ints("id", chunk));   // throws: nothing is published
    }
}
```

A writer whose write call has thrown cannot be written to again. To skip a rejected record and carry on with the next, write it with `RowWriter.tryWriteRow`; see [Skipping a Rejected Record](write-row-by-row.md#skipping-a-rejected-record). `ColumnWriter.writeBatch` has no skip: a rejected batch fails the writer, and `close()` discards the whole file.

## The Data Source Throws

The writer does not see an exception raised by the code producing the data outside a filler, so `close()` would publish the rows written so far. Call `abort()` before the exception leaves the block:

```java
try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
    try {
        ColumnWriter columns = writer.columnWriter();
        while (source.hasNext()) {
            int[] chunk = source.next();                          // may throw
            columns.writeBatch(batch -> batch.ints("id", chunk));
        }
    }
    catch (Exception e) {
        try {
            writer.abort();
        }
        catch (IOException discardFailure) {
            e.addSuppressed(discardFailure);
        }
        throw e;
    }
}
```

`abort()` discards the output and closes the writer, so the `close()` at the end of the block does nothing. Call `abort()` the same way to abandon a file for any other reason. Inside a filler, throw an exception instead: `abort()` fails there, and `close()` then discards the output.

## The Output Cannot Be Discarded

When the output cannot be released, `close()` or `abort()` throws the `IOException`. Adding it to the original exception with `addSuppressed`, as above, keeps both. Where the write failed at the destination, the output is discarded at once, and the `IOException` is suppressed on the exception of the write. On a local file, the temporary sibling of the target path (`<name>.hardwood-tmp`, or `<name>.2.hardwood-tmp` and so on where that name is taken) is left behind only when it cannot be deleted, or when the process ends before the writer is closed. Later writes to the path do not remove it; delete it once no writer is using it.

The complete rules are in the [Writer Reference](../reference/writer.md#finishing-and-abandoning-a-file).
