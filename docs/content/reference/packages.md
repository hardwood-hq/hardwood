<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Package Structure

Application code should import only from the packages marked **Public API**.

API annotated `@Experimental`, such as `ColumnReader` and `ColumnWriter`, may change in any release.

Always build values through the provided factory methods and builders; the canonical constructors of public records are not part of the public API. Reading a record through its accessors and matching on its type (`case LogicalType.DecimalType decimal`) are compatible like the rest of the public API. A minor release may add or restructure a record's components, keeping its accessors: code deconstructing a record (`case LogicalType.DecimalType(int precision, int scale)`) may then need adjusting, and what the record's `equals` compares changes with its components.

An interface whose JavaDoc says it is not meant to be implemented outside Hardwood, such as `PqStruct`, `PqMap`, `PqFile`, `StructAccessor`, `RowReader` or `HardwoodContext`, may gain methods in a minor release. Obtain its instances from Hardwood; a reader or writer handed a `HardwoodContext` of the caller's own throws `IllegalArgumentException`. `OutputFile` may gain methods in a minor release as well; implement it by extending `AbstractOutputFile`, which is `@Experimental` to extend.

A sealed interface may gain subtypes, and an enum constants, in a minor release. An exhaustive `switch` over one of them without a `default` branch then fails to compile until it handles the new case.

The names of the JFR events in `dev.hardwood.jfr` and of their fields are stable. A minor release may add events, and fields to an event; what a field counts is defined by its description.

| Package | Visibility | Purpose |
|---------|-----------|---------|
| [`dev.hardwood`](/api/latest/dev/hardwood/package-summary.html) | **Public API** | Entry point for creating readers, the `OutputFile` write destination and its `AbstractOutputFile` base, managing shared resources (thread pool, decompressor pool), and the shared `Validity` null bitmap. |
| [`dev.hardwood.reader`](/api/latest/dev/hardwood/reader/package-summary.html) | **Public API** | Single-file and multi-file readers for row-oriented and column-oriented access. |
| [`dev.hardwood.writer`](/api/latest/dev/hardwood/writer/package-summary.html) | **Public API** | Parquet file writing: `ParquetFileWriter` with its columnar (`ColumnWriter`) and row-oriented (`RowWriter`) APIs, and `WriterConfig`. |
| [`dev.hardwood.metadata`](/api/latest/dev/hardwood/metadata/package-summary.html) | **Public API** | Parquet file metadata: row groups, column chunks, physical/logical types, and compression codecs. |
| [`dev.hardwood.schema`](/api/latest/dev/hardwood/schema/package-summary.html) | **Public API** | Schema representation: file schema, column schemas, and column projection. |
| [`dev.hardwood.row`](/api/latest/dev/hardwood/row/package-summary.html) | **Public API** | Value types for nested data access: structs, lists, and maps. |
| [`dev.hardwood.avro`](/api/latest/dev/hardwood/avro/package-summary.html) | **Public API** | Avro GenericRecord support: schema conversion and row materialization (`hardwood-avro` module). |
| [`dev.hardwood.s3`](/api/latest/dev/hardwood/s3/package-summary.html) | **Public API** | S3 object storage support: `S3Source`, `S3InputFile`, `S3OutputFile`, `S3Credentials`, `S3CredentialsProvider`, `RangeBacking` (`hardwood-s3` module, zero external dependencies). |
| [`dev.hardwood.aws.auth`](/api/latest/dev/hardwood/aws/auth/package-summary.html) | **Public API** | Bridges the AWS SDK credential chain to Hardwood's `S3CredentialsProvider` (`hardwood-aws-auth` module, optional). |
| [`dev.hardwood.jfr`](/api/latest/dev/hardwood/jfr/package-summary.html) | **Public API** | JFR event types emitted during file reading, decoding, and pipeline operations. |
| `dev.hardwood.internal.*` | **Internal** | Implementation details — not part of the public API and may change without notice. |
