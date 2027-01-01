<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# API Compatibility

Hardwood's version numbers follow [Break Versioning](https://www.taoensso.com/break-versioning): `<major>.<minor>.<non-breaking>`, followed by a qualifier such as `.CR2` or `.Final`.

| Release | Example | Breaking changes |
|---------|---------|------------------|
| Non-breaking | 1.1.0.Final to 1.1.1.Final | None |
| Minor | 1.1.1.Final to 1.2.0.Final | Minor ones, listed in the release notes |
| Major | 1.2.0.Final to 2.0.0.Final | Any, listed in the release notes |

A non-breaking release is a drop-in replacement for the previous release: code compiled against that release runs unchanged, and behaviour changes only where a bug is fixed. The release notes of a minor or major release list each breaking change under **Breaking Changes**. Breaking changes include a new subtype of a sealed interface or a new constant of an enum, which fails an exhaustive `switch` without a `default` branch, a changed record component, which fails a deconstruction pattern, and a raised minimum Java version. API deprecated with `@Deprecated(forRemoval = true)` may be removed in any later minor or major release.

API first added in an `Alpha`, `Beta` or `CR` release may change until the `Final` release of that version.

## Public API

The public API is made up of the types and members of the packages marked **Public API** in [Package Structure](packages.md), and of the `hardwood-parquet-java-compat` module. It includes the names of the JFR events in `dev.hardwood.jfr` and of their fields, what each field counts being defined by its description; adding an event, or a field to an event, is not a breaking change. Code that relies on anything else may break in any release:

- the packages under `dev.hardwood.internal`
- the canonical constructors of public records; build values through the factory methods and builders
- implementations of public interfaces other than `InputFile`, `MetadataSource` and `S3CredentialsProvider`; Hardwood implements the others, such as `PqStruct`, `RowReader`, `HardwoodContext` or `OutputFile`, and they may gain methods. A custom `OutputFile` extends `AbstractOutputFile`, which is `@Experimental` to extend
- a runtime exception where neither the JavaDoc nor this documentation states when it is thrown

The same rules apply to the `hardwood` CLI: to its commands and their options, and to the CSV and JSON `hardwood convert` writes. The tables and text the commands print for people to read, and `hardwood dive`, may change in any release.

## Experimental API

A final release may contain API that is still under active development, so that users can try it and their feedback can shape it. Such API is annotated `@Experimental`. This covers `ColumnReader` and `ColumnWriter`, footer caching through a `MetadataSource`, `ParquetFileReader.getRowGroupIndexes(...)`, the row index and file index of a `RowReader`, leaving out rows with `excludeRows(...)`, and extending `AbstractOutputFile` for custom destinations. The `hardwood-parquet-java-compat`, `hardwood-iceberg-java` and `hardwood-flink` modules are experimental as a whole. Experimental API is exempt from the rules above: it may change incompatibly or be removed in any release, a non-breaking release included, without being deprecated first. The annotation on a type covers all its members.
