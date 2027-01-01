<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# How-to Guides

- [**Read Row by Row**](row-reader.md): `RowReader`, typed accessors, nested structs / lists / maps.
- [**Map Rows to Your Own Types**](map-rows.md): read rows into objects of your own, with typed accessors chosen at compile time or once from the schema, or with `getValue`.
- [**Read Column by Column**](column-reader.md): `ColumnReader` and `ColumnReaders`, the layer model, hot-loop patterns.
- [**Filter, Project, Limit, and Split**](query-controls.md): predicate pushdown, column projection, row limits, split-aware reading. Apply to both reader types.
- [**Read Multiple Files as One Dataset**](multi-file.md): `Hardwood.openAll(...)` with cross-file prefetching and a shared thread pool.
- [**Read into Avro GenericRecords**](avro.md): `AvroRowReader` and schema conversion (`hardwood-avro` module).
- [**Read Iceberg Tables**](iceberg.md): `HardwoodGenerics`, scans of Apache Iceberg tables through iceberg-java (`hardwood-iceberg-java` module, experimental).
- [**Read Parquet in Apache Flink**](flink.md): the `hardwood-parquet` table format and a `FileSource` format (`hardwood-flink` module, experimental).
- [**Read from S3**](s3.md): object-store reading without Hadoop (`hardwood-s3` module).
- [**Read over HTTP(S)**](http.md): range reads from `http://` and `https://` URLs, presigned URLs included.
- [**Read with the parquet-java API**](compat.md): drop-in `org.apache.parquet.*` replacement (experimental).
- [**Read Variant Columns**](variant.md): `getVariant` and the `PqVariant` API.
- [**Read Geospatial Columns**](geospatial.md): GEOMETRY / GEOGRAPHY columns, bounding-box filter pushdown.
- [**Read and Write File References**](file-references.md): `FILE` columns, `getFile`, `setFile` and the `PqFile` API.
- [**Store Embedding Vectors**](embeddings.md): `FINITE_VECTOR` columns, bulk writes with `addFloats`, bulk reads with `floats()`, half-precision vectors.
- [**Write Row by Row**](write-row-by-row.md): `RowWriter`, typed setters, nested structs / lists / maps.
- [**Write Column by Column**](write-column-by-column.md): `ColumnWriter`, typed arrays, nulls, per-layer offsets.
- [**Handle Write Failures**](write-failures.md): what `close()` does after a failed write, and `abort()`.
- [**Inspect File Metadata**](metadata.md): file metadata, row groups, column chunks, schema introspection.
- [**Reuse Parsed Footers**](reuse-footers.md): `MetadataSource` for processes that open the same files repeatedly.
- [**Verify a Release**](verify-a-release.md): signatures and a byte-for-byte rebuild of the Maven Central artifacts, checksums and build provenance of the CLI.

!!! example "Runnable examples"
    Most guides link to a matching standalone example in the
    [hardwood-examples](https://github.com/hardwood-hq/hardwood-examples) repository. Every example is a
    complete project you can clone and run with a single command. To start, see
    [Hello Hardwood](https://github.com/hardwood-hq/hardwood-examples/tree/main/hello-hardwood).

For detailed class-level documentation, see the [JavaDoc](/api/latest/).

## Choosing a Reader

Hardwood provides two reader APIs:

- **`RowReader`**: row-oriented access with typed getters, including nested structs, lists, and maps. Best for general-purpose reading where you process one row at a time.
- **`ColumnReader`**: batch-oriented columnar access with typed primitive arrays. Best for analytical workloads where you process columns independently (e.g. summing a column, computing statistics).

For the reasoning behind the two APIs and the ergonomics-versus-throughput trade-off, see [RowReader vs. ColumnReader](../concepts/reader-models.md).

Both support column projection and predicate pushdown. Each reader has a no-arg shortcut for default reads and a builder form for filtered or limited reads:

| Reader | Shortcut | Builder |
|--------|----------|---------|
| `RowReader` | `reader.rowReader()` | `reader.buildRowReader().…build()` |
| `ColumnReader` (single) | `reader.columnReader("id")` | `reader.buildColumnReader("id").…build()` |
| `ColumnReaders` (multiple) | `reader.columnReaders(projection)` | `reader.buildColumnReaders(projection).…build()` |

## Choosing a Writer

Writing mirrors the same split. Both APIs come from one `ParquetFileWriter` and produce the same layout, but a file is written through one of them, not both:

- **`RowWriter`**: record-oriented, obtained from `writer.rowWriter()`. Fields are addressed by name, and logical-type values are written as the Java types the reader returns for them. Best when you hold records.
- **`ColumnWriter`**: batch-oriented, obtained from `writer.columnWriter()`. Each `writeBatch` call takes one typed array per leaf column, plus per-layer validity and offsets for nested columns. Best when you already hold columns.

For the model behind the file the writer produces, see [The Write Model](../concepts/write-model.md).

For the exceptions the readers and the writer can throw and when, see [Error Handling](../reference/error-handling.md).
