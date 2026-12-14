<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Avro Support

The `hardwood-avro` module reads Parquet files into Avro `GenericRecord` instances, converting the schema and materializing records as parquet-java's `AvroReadSupport` does. Add it alongside `hardwood-core`:

```xml
<dependency>
    <groupId>dev.hardwood</groupId>
    <artifactId>hardwood-avro</artifactId>
</dependency>
```

Read rows as `GenericRecord`:

```java
import dev.hardwood.avro.AvroReaders;
import dev.hardwood.avro.AvroRowReader;
import dev.hardwood.reader.ParquetFileReader;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;

try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
     AvroRowReader reader = AvroReaders.rowReader(fileReader)) {

    Schema avroSchema = reader.getSchema();

    while (reader.hasNext()) {
        GenericRecord record = reader.next();

        // Access fields by name
        long id = (Long) record.get("id");
        String name = (String) record.get("name");

        // Nested structs are nested GenericRecords
        GenericRecord address = (GenericRecord) record.get("address");
        if (address != null) {
            String city = (String) address.get("city");
        }

        // Lists and maps use standard Java collections
        @SuppressWarnings("unchecked")
        List<String> tags = (List<String>) record.get("tags");
    }
}
```

`AvroReaders.buildRowReader` takes column projection and predicate pushdown, alone or combined:

```java
AvroRowReader reader = AvroReaders.buildRowReader(fileReader)
    .projection(ColumnProjection.columns("id", "name"))
    .filter(FilterPredicate.gt("id", 1000L))
    .build();
```

A projected record's fields, and a projected struct's, follow the order the projection names them in, as a `RowReader`'s fields do (see [Index order](../reference/query-controls.md#index-order)), so `GenericRecord.get(int)` takes that position.

Values are stored in Avro's standard representations: timestamps as `Long` (millis, micros or nanos since epoch; a nanosecond timestamp is a plain `long` with no Avro logical type), dates as `Integer` (days since epoch), decimals over `INT32`, `INT64` or `BYTE_ARRAY` as `ByteBuffer`, decimals over `FIXED_LEN_BYTE_ARRAY` as `GenericData.Fixed`, binary data as `ByteBuffer`, and ENUM values as `String`. A `TIMESTAMP` over `FIXED_LEN_BYTE_ARRAY(12)` has no Avro counterpart and is a `fixed` of its 12 stored bytes, as an `INT96` is. parquet-java's `AvroReadSupport` reads the same representations, except that it reads decimals over `INT32` and `INT64` as `Integer` and `Long`, and reads an `INT96` as a 12-byte `fixed` only when `parquet.avro.readInt96AsFixed` is set.

Avro maps always have string keys, so a Parquet map key must be a `BYTE_ARRAY` annotated as `STRING`, `ENUM`, or `JSON`. Building an `AvroRowReader` whose projection contains a map with any other key type, including an unannotated `BYTE_ARRAY` key whose bytes are not necessarily text, fails with an error. The file's other columns are unaffected: narrow the projection to exclude the map, or read it through Hardwood's `RowReader`, which serves the key in its original type.

## Avro names

Parquet names that match `[A-Za-z_][A-Za-z0-9_]*` are used as they are. Other names are rewritten: each character outside `[A-Za-z0-9_]` becomes `_`, and a leading `_` is prepended to a name starting with a digit. `Schema.getProp("hardwood.parquetName")` returns the Parquet name of a rewritten record or fixed type, and `Schema.Field.getProp("hardwood.parquetName")` that of a rewritten field; both return `null` for a name used as it is.

Nested records use their Parquet value path to form their Avro namespace, so records with the same name in different branches do not clash. Converted names do not change when you project away a branch, or add, remove, or reorder columns whose Avro names do not collide with each other.

Two Parquet names that differ only in characters the rewrite replaces, such as `a-b` and `a.b`, both become `a_b`, so one of them takes a `_2`, `_3`, … suffix. Suffixes skip names a sibling already holds, so they depend on the whole set of sibling names; read `hardwood.parquetName` rather than assuming a suffix.

A rewrite gives a field two names, and each side of the API takes one of them:

| Use | Name to pass |
|---|---|
| `GenericRecord.get(name)` | the Avro field name |
| `ColumnProjection.columns(...)` | the Parquet name |

A Parquet name containing `.` is passed unchanged; [Column projection forms](../reference/query-controls.md#column-projection-forms) lists how such names resolve.

Two schema shapes have no valid Avro naming, and building a reader over either fails whatever projection is applied:

- A group whose two children carry the same Parquet name. Avro records cannot hold two fields of one name.
- A file whose root is named `interval` or `float16` and that carries a column of that logical type. Those two logical types convert to Avro `fixed` types with exactly those names and no namespace, which is also the root's full name. Excluding the column from the projection does not lift the rejection; read such a file through Hardwood's `RowReader`.

A Parquet column annotated with the `UNKNOWN` logical type (e.g. PyArrow's `pa.null()` columns) maps to a bare Avro `null` field. The same collapse applies inside lists and maps: a `list<null>` element or `map<string, null>` value position becomes a bare `null` in the corresponding Avro `array` / `map` schema.

A key-only Parquet MAP, whose repeated `key_value` group has no value column, also maps to an Avro `map` with bare `null` values. Each decoded key is present in the Java map with a `null` value.

A `repeated` field outside a `LIST` or `MAP` group is a required list of required elements, and maps to a non-nullable Avro `array` of the field's own type: `repeated int32 foo` becomes `array<int>`, a repeated group becomes an `array` of its record, and a repeated group whose only child is a repeated `MAP_KEY_VALUE` group becomes an `array` of Avro `map`s. Its values are `java.util.List` instances. Such a group converts as the row reader reads it, ignoring any `LIST`, `MAP` or `MAP_KEY_VALUE` annotation of its own (see [Legacy list encodings](../reference/accessors.md#legacy-list-encodings)). Building an `AvroRowReader` whose projection includes a column of such a group annotated `VARIANT` fails with an error; a projection without its columns reads the rest of the file.

A required or optional group annotated `MAP_KEY_VALUE` whose only child is a repeated group is a legacy MAP and maps to an Avro `map`. A group carrying an annotation other than `LIST`, `MAP` or `VARIANT`, such as a `LIST` element group of several fields annotated `MAP_KEY_VALUE`, maps to an Avro record of its fields.

Building an `AvroRowReader` fails with an error when a projected group or column is missing something its type needs, such as a `LIST` group with no element field. A projection that leaves that group or column out reads normally.

## Lifecycle

`AvroRowReader` does **not** take ownership of the `ParquetFileReader` it wraps. Closing the `AvroRowReader` releases the inner readers, but the underlying `ParquetFileReader` must be closed separately by the caller.

## Schema overrides

`AvroReaders` derives the Avro schema from the Parquet schema, and `getSchema()` returns the converted form of the projected schema. An explicit Avro reader schema, as set with parquet-java's `AvroReadSupport.setRequestedProjection(...)` or `setAvroReadSchema(...)` for schema-evolution promotions, renames or alias resolution, is not supported; `ColumnProjection.columns(...)` is the only way to narrow what is read.
