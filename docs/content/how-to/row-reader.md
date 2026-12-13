<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Row-Oriented Reading

The `RowReader` reads a Parquet file row by row, with typed accessor methods for each field.

!!! example "Try it yourself"
    Want to run it or explore the capabilities yourself? [**Nested Data**](https://github.com/hardwood-hq/hardwood-examples/tree/main/nested-data) walks structs, lists, and maps with the Row API, and [**Hello Hardwood**](https://github.com/hardwood-hq/hardwood-examples/tree/main/hello-hardwood) covers the basics.

```java
import dev.hardwood.InputFile;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqIntList;
import dev.hardwood.row.PqMap;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.math.BigDecimal;
import java.util.PrimitiveIterator;
import java.util.UUID;

try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(path));
    RowReader rowReader = fileReader.rowReader()) {

    while (rowReader.hasNext()) {
        rowReader.next();

        // Access columns by name with typed accessors
        long id = rowReader.getLong("id");
        String name = rowReader.getString("name");

        // Logical types are automatically converted
        LocalDate birthDate = rowReader.getDate("birth_date");
        Instant createdAt = rowReader.getTimestamp("created_at");
        LocalTime wakeTime = rowReader.getTime("wake_time");
        BigDecimal balance = rowReader.getDecimal("balance");
        UUID accountId = rowReader.getUuid("account_id");

        // Check for null values
        if (!rowReader.isNull("age")) {
            int age = rowReader.getInt("age");
            System.out.println("ID: " + id + ", Name: " + name + ", Age: " + age);
        }

        // Access nested structs
        PqStruct address = rowReader.getStruct("address");
        if (address != null) {
            String city = address.getString("city");
            int zip = address.getInt("zip");
        }

        // Access lists and iterate with typed accessors
        PqList tags = rowReader.getList("tags");
        if (tags != null) {
            for (String tag : tags.strings()) {
                System.out.println("Tag: " + tag);
            }
        }
    }
}
```

??? note "Advanced: nested lists, maps, and list-of-structs"

    ```java
            // Access list of structs
            PqList contacts = rowReader.getList("contacts");
            if (contacts != null) {
                for (PqStruct contact : contacts.structs()) {
                    String contactName = contact.getString("name");
                    String phone = contact.getString("phone");
                }
            }

            // Access nested lists (list<list<int>>) using primitive int lists
            PqList matrix = rowReader.getList("matrix");
            if (matrix != null) {
                for (PqList row : matrix.lists()) {
                    PqIntList innerList = row.ints();
                    for (PrimitiveIterator.OfInt it = innerList.iterator(); it.hasNext(); ) {
                        int val = it.nextInt();
                        System.out.println("Value: " + val);
                    }
                }
            }

            // Read a vector (list<float>) as a float[]: ints(), longs(), floats(), doubles()
            // and booleans() read a list of primitives without boxing
            PqList embedding = rowReader.getList("embedding");
            if (embedding != null) {
                float[] vector = embedding.floats().toArray();
            }

            // Access maps (map<string, int>) — iterate all entries
            PqMap attributes = rowReader.getMap("attributes");
            if (attributes != null) {
                for (PqMap.Entry entry : attributes.getEntries()) {
                    String key = entry.getStringKey();
                    int value = entry.getIntValue();
                    System.out.println(key + " = " + value);
                }
            }

            // Key-based lookup (no per-entry flyweight allocations)
            PqMap attrs = rowReader.getMap("attributes");
            if (attrs != null && attrs.containsKey("age")) {
                Integer age = (Integer) attrs.getValue("age");
            }

            // Access maps with struct values (map<string, struct>)
            PqMap people = rowReader.getMap("people");
            if (people != null) {
                PqStruct alice = (PqStruct) people.getValue("alice");
                if (alice != null) {
                    String name = alice.getString("name");
                    int age = alice.getInt("age");
                }
            }
    ```

    `PqMap.getValue(key)` returns `null` for both an absent key and a
    present-but-null value; call `containsKey(key)` to disambiguate.
    Lookup is supported by `String` / `int` / `long` / `byte[]` keys;
    long-tail key types (DATE / TIMESTAMP / DECIMAL / UUID) and group keys
    are reachable through `getEntries()` + `Entry.getKey()`. When a key appears more than
    once, the lookup methods follow the Parquet spec's last-value-wins rule
    and surface the value of the last matching entry.

### Typed Accessor Methods

Every accessor takes either a column name (`getInt("column_name")`) or a field index (`getInt(fieldIndex)`). The accessor for each Parquet type and the null- and type-mismatch contracts are listed in [Typed Accessors](../reference/accessors.md). Primitive accessors (`getInt`, `getLong`, `getFloat`, `getDouble`, `getBoolean`) throw `NullPointerException` on a null field, so check `isNull()` first.

#### Index-based access

For hot loops, look up field indices once outside the loop and pass them to the accessors instead of names. A field index is the field's position among the reader's projected top-level fields, in the order the projection requests them (see [Index order](../reference/query-controls.md#index-order)); `getFieldCount()` and `getFieldName(int)` report those positions. It is not the file's leaf-column index (`ColumnSchema.columnIndex()`).

```java
// Resolve field indices once (before the loop)
int idIndex = -1;
int nameIndex = -1;
for (int i = 0; i < rowReader.getFieldCount(); i++) {
    switch (rowReader.getFieldName(i)) {
        case "id" -> idIndex = i;
        case "name" -> nameIndex = i;
        default -> { }
    }
}

while (rowReader.hasNext()) {
    rowReader.next();
    if (!rowReader.isNull(idIndex)) {
        long id = rowReader.getLong(idIndex);      // No name lookup per row
        String name = rowReader.getString(nameIndex);
    }
}
```

#### Reading the physical value

When you want the raw physical value rather than the decoded logical-type representation (e.g. the INT64 micros backing a `TIMESTAMP`, the INT32 days backing a `DATE`, or the unscaled INT32 / INT64 / `byte[]` backing a `DECIMAL`), call the **typed primitive accessor that matches the column's physical type**:

```java
// TIMESTAMP column backed by INT64 micros
long micros = rowReader.getLong("created_at");

// DATE column backed by INT32 days since epoch
int daysSinceEpoch = rowReader.getInt("birth_date");

// DECIMAL(precision, scale) column backed by INT64
long unscaled = rowReader.getLong("amount");
```

The columns each physical accessor reads are listed under [Physical accessors](../reference/accessors.md#physical-accessors).

#### Decoded generic access

When the column type is not known ahead of time, `getValue` returns the value decoded to its logical-type representation and `getRawValue` the boxed physical value; see [Generic accessors](../reference/accessors.md#generic-accessors). In hot loops, prefer the typed accessors; [Map Rows to Your Own Types](map-rows.md) shows how to choose them from a schema known only at runtime.

### Keeping values past the current row

Every value an accessor returns can be kept after `next()`. A kept `PqStruct`, `PqList` or `PqMap` still reads the row it was obtained from:

```java
List<PqStruct> addresses = new ArrayList<>();
while (rowReader.hasNext()) {
    rowReader.next();
    addresses.add(rowReader.getStruct("address"));
}
String firstCity = addresses.get(0).getString("city");
```

A kept struct, list or map holds the whole batch of rows it was read from in memory: the values of every projected column in that batch, not just its own. Keeping one row out of each batch keeps every batch. To keep a few fields of selected rows, copy them into your own objects:

```java
record Address(String city, String zip) {}

List<Address> addresses = new ArrayList<>();
while (rowReader.hasNext()) {
    rowReader.next();
    PqStruct address = rowReader.getStruct("address");
    if ("Hamburg".equals(address.getString("city"))) {
        addresses.add(new Address(address.getString("city"), address.getString("zip")));
    }
}
```

What each kind of value keeps in memory is listed under [Value lifetime](../reference/accessors.md#value-lifetime).
