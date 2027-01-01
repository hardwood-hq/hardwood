<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Read Column by Column

The `ColumnReader` provides batch-oriented columnar access with typed primitive arrays, avoiding per-row method calls and boxing.

!!! warning "Experimental API"
    `ColumnReader`, `ColumnReaders`, their builders and the `columnReader(...)` / `columnReaders(...)` methods of `ParquetFileReader` are annotated `@Experimental`: the shape of the batch accessors and layer representation may change in future releases without prior deprecation. See [Experimental API](../reference/compatibility.md#experimental-api).

!!! example "Try it yourself"
    [**Column Analytics**](https://github.com/hardwood-hq/hardwood-examples/tree/main/column-analytics) aggregates a column batch by batch, [**Layer Model**](https://github.com/hardwood-hq/hardwood-examples/tree/main/layer-model) reads nested columns from offsets, and [**Concurrent Column Consumer**](https://github.com/hardwood-hq/hardwood-examples/tree/main/concurrent-column-consumer) fans batch arrays across a thread pool.

### Reading a Single Column

```java
import dev.hardwood.InputFile;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ColumnReader;

try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
    // Create a column reader by name (spans all row groups automatically)
    try (ColumnReader fare = reader.columnReader("fare_amount")) {
        double sum = 0;
        while (fare.nextBatch()) {
            int count = fare.getValueCount();
            double[] values = fare.getDoubles();
            Validity validity = fare.getLeafValidity();
            boolean hasNulls = validity.hasNulls();

            for (int i = 0; i < count; i++) {
                if (!hasNulls || validity.isNotNull(i)) {
                    sum += values[i];
                }
            }
        }
    }
}
```

For a batch without nulls, `getLeafValidity()` returns the shared `Validity.NO_NULLS`, whose `hasNulls()` is `false`. Reading `hasNulls()` once before the loop, as above, keeps the null check out of the loop for such batches.

[Column Readers](../reference/column-reader.md#value-accessors) lists the accessor for each physical type.

Pick a binary column's accessor by what you do with its values:

| To | Use |
|---|---|
| work once per distinct value, e.g. to hash, compare or group | `getDictionaryIds()` and `getBinaryDictionary()` ([Dictionary-Encoded Columns](#dictionary-encoded-columns)) |
| read every value in place, e.g. to hash, compare, parse or copy it into an engine's vector | `getBinaryValues()` |
| keep values or pass them to an API that takes `byte[]` or `String` | `getBinaries()` or `getStrings()` |

To create a reader by leaf-column index, use `columnReader(int)`. To attach a filter or set the batch size, use the builder: `reader.buildColumnReader("id").filter(predicate).batchSize(1024).build()`.

A filtered column reader returns **only** the matching rows. The predicate may test any column of the file; a column outside the projection is not exposed.

### Selecting Rows by Position

The column builders take `head(long)` and `skip(long)` as a row reader's builder does (see [Row Limit](query-controls.md#row-limit) and [Skipping Rows](query-controls.md#skipping-rows-skip)):

```java
try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(path));
     ColumnReader ids = parquet.buildColumnReader("id")
             .skip(1_000_000)
             .head(500_000)
             .build()) {
    while (ids.nextBatch()) {
        // ...
    }
}
```

### Reading Multiple Columns

To read several columns together, build a `ColumnReaders` from a projection and advance all of them with `ColumnReaders.nextBatch()`. Do not build one `ColumnReader` per column: separately built readers batch at different row boundaries, so pairing their values by position reads different rows from each (see [RowReader vs. ColumnReader](../concepts/reader-models.md#several-columns-means-one-columnreaders-not-several-columnreaders)).

```java
import dev.hardwood.Hardwood;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.schema.ColumnProjection;

try (ParquetFileReader parquet = ParquetFileReader.open(InputFile.of(path));
     ColumnReaders columns = parquet.buildColumnReaders(
             ColumnProjection.columns("passenger_count", "trip_distance", "fare_amount"))
             .build()) {

    long passengerCount = 0;
    double tripDistance = 0, fareAmount = 0;

    while (columns.nextBatch()) {
        int count = columns.getRecordCount();
        long[]   v0 = columns.getColumnReader("passenger_count").getLongs();
        double[] v1 = columns.getColumnReader("trip_distance").getDoubles();
        double[] v2 = columns.getColumnReader("fare_amount").getDoubles();

        for (int i = 0; i < count; i++) {
            passengerCount += v0[i];
            tripDistance += v1[i];
            fareAmount += v2[i];
        }
    }
}
```

`getColumnReader(int)` takes a column's position in the projection instead of its name (see [Index order](../reference/query-controls.md#index-order)). `nextBatch()` on a single reader of the group fails, and closing the group closes them all.

The batch size is chosen from the widths of the projected columns. To set it, use `.batchSize(int)` on the builder:

```java
try (ColumnReaders columns = parquet.buildColumnReaders(
             ColumnProjection.columns("passenger_count", "trip_distance", "fare_amount"))
        .batchSize(2048)
        .build()) {
    // ...
}
```

The batch size counts records. A record of a repeated column holds many values, so size per-value buffers by `getValueCount()`, not by the batch size. [Batches](../reference/column-reader.md#batches) lists where batches end.

### Retaining and Handing Off Batch Arrays

By default, each batch has arrays of its own. You can keep a returned array after advancing and process it later, including on another thread:

```java
while (columns.nextBatch()) {
    int count = columns.getRecordCount();
    long[]   v0 = columns.getColumnReader("passenger_count").getLongs();
    double[] v1 = columns.getColumnReader("trip_distance").getDoubles();
    double[] v2 = columns.getColumnReader("fare_amount").getDoubles();
    Thread.ofPlatform().start(() -> process(count, v0, v1, v2));
}
```

Only the loop thread calls `nextBatch()`. Treat the arrays as read-only: some hold dictionary entries that [batches share](../reference/column-reader.md#array-lifetime).

### Dictionary-Encoded Columns

On a dictionary-encoded binary column, `getDictionaryIds()` returns each value's entry in the dictionary that `getBinaryDictionary()` returns, so work can run once per entry instead of once per value. This example counts the rows of each station, tallying per entry and adding the tallies up by name whenever the dictionary changes:

```java
import java.util.HashMap;
import java.util.Map;

import dev.hardwood.InputFile;
import dev.hardwood.reader.BinaryDictionary;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;

Map<String, Long> rowsPerStation = new HashMap<>();
try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path));
     ColumnReader station = reader.columnReader("station")) {

    BinaryDictionary dictionary = null; // the dictionary the tallies below belong to
    long[] rowsPerEntry = null;         // one tally per entry of that dictionary

    while (station.nextBatch()) {
        int count = station.getValueCount();
        int[] ids = station.getDictionaryIds();

        if (ids == null) {
            // A value of this batch has no dictionary entry: count it by name.
            String[] names = station.getStrings();
            for (int i = 0; i < count; i++) {
                if (names[i] != null) {
                    rowsPerStation.merge(names[i], 1L, Long::sum);
                }
            }
            continue;
        }

        if (station.getBinaryDictionary() != dictionary) {
            // The next row group's dictionary: add up the previous one's tallies.
            addTallies(dictionary, rowsPerEntry, rowsPerStation);
            dictionary = station.getBinaryDictionary();
            rowsPerEntry = new long[dictionary.size()];
        }
        for (int i = 0; i < count; i++) {
            if (ids[i] >= 0) { // -1 marks a null
                rowsPerEntry[ids[i]]++;
            }
        }
    }
    addTallies(dictionary, rowsPerEntry, rowsPerStation);
}

static void addTallies(BinaryDictionary dictionary, long[] rowsPerEntry, Map<String, Long> rowsPerStation) {
    if (dictionary == null) {
        return;
    }
    for (int e = 0; e < dictionary.size(); e++) {
        if (rowsPerEntry[e] > 0) {
            rowsPerStation.merge(dictionary.getString(e), rowsPerEntry[e], Long::sum);
        }
    }
}
```

Keep the `ids == null` branch: a writer may leave a chunk, or the rest of one, without a dictionary, and such a batch is read through `getStrings()` or the binary accessors. [Dictionary ids](../reference/column-reader.md#dictionary-ids) states when ids are available.

### Nested and Repeated Columns

#### Navigating nested groups in the schema

To find the leaf you want, walk the file's schema tree. `SchemaNode.GroupNode` has these methods:

- `isList()` / `isMap()` / `isVariant()` / `isStruct()` / `isFile()` tell which kind of group a node is. A `FILE` group is also a struct.
- `getListElement()` returns the element node of a list, whichever [list encoding](../concepts/nested-columns.md#logical-element-versus-physical-encoding) the file uses.
- `getMapKey()` / `getMapValue()` return the key and value nodes of a map.
- `children()` returns the fields of a struct.

The navigation methods return `null` when the group is of another kind or malformed.

The walk ends at a `SchemaNode.PrimitiveNode`. Pass its `column().columnIndex()` to `columnReader(int)`, or `column().fieldPath().toString()` to `columnReader(String)`.

#### Reading nested data: the layer model

`ColumnReader` exposes a nested column's schema chain as a sequence of **layers**, numbered
`0..getLayerCount() - 1` outermost-to-innermost, each with `getLayerValidity(k)` and, for lists
and maps, `getLayerOffsets(k)`; the leaf has `getLeafValidity()`. The model is described in
[The Layer Model](../concepts/nested-columns.md).

#### Picking a null-check loop shape

`Validity` supports three loop shapes against the same value. Pick by workload:

| Loop shape | Use when |
|---|---|
| `isNull(i)` / `isNotNull(i)` on every element | The loop is not performance-critical. |
| `hasNulls()` read before the loop, then `isNotNull(i)` | Default for hot loops: most batches of analytical data have no nulls. The examples below use it. |
| `words()` with `Long.numberOfTrailingZeros` | Most values are null, so whole runs of nulls can be skipped. |

#### Word-wise iteration via `Validity.words()`

`Validity.words()` returns the bitmap behind the `Validity`, in which a set bit means present. Iterate the set bits to visit only the present values:

```java
Validity validity = col.getLeafValidity();
long[] words = validity.words();
if (words == null) {
    // Validity.NO_NULLS — tight loop over every position.
    for (int i = 0; i < count; i++) sum += values[i];
} else {
    int wordCount = (count + 63) >>> 6;
    for (int w = 0; w < wordCount; w++) {
        long present = words[w];
        while (present != 0L) {
            int bit = Long.numberOfTrailingZeros(present);
            sum += values[(w << 6) + bit];
            present &= present - 1L;
        }
    }
}
```

Do not write to the returned array, or read bits at indices `>= count`.

#### Optional struct above an optional leaf

For `optional group customer { optional int32 age }`, the leaf `age` has one `STRUCT` layer above it. The two sources of "absent", `customer == null` and `customer.age == null`, show up on different bitmaps:

```java
try (ColumnReader col = reader.columnReader("customer.age")) {
    while (col.nextBatch()) {
        int recordCount = col.getRecordCount();
        Validity structValidity = col.getLayerValidity(0);  // customer null?
        Validity leafValidity   = col.getLeafValidity();    // age null (within a present customer)?
        boolean anyNullStruct = structValidity.hasNulls();
        boolean anyNullLeaf   = leafValidity.hasNulls();
        int[] ages = col.getInts();

        for (int r = 0; r < recordCount; r++) {
            if (anyNullStruct && structValidity.isNull(r)) {
                // customer == null
            } else if (anyNullLeaf && leafValidity.isNull(r)) {
                // customer != null, age == null
            } else {
                sumAge += ages[r];
            }
        }
    }
}
```

#### Simple list

For `list<double> fare_components`:

```java
try (ColumnReader col = reader.columnReader("fare_components.list.element")) {
    while (col.nextBatch()) {
        int recordCount = col.getRecordCount();
        double[] values = col.getDoubles();
        int[] offsets = col.getLayerOffsets(0);          // length recordCount + 1
        Validity listValidity = col.getLayerValidity(0);
        Validity leafValidity = col.getLeafValidity();
        boolean anyNullList = listValidity.hasNulls();
        boolean anyNullLeaf = leafValidity.hasNulls();

        for (int r = 0; r < recordCount; r++) {
            if (anyNullList && listValidity.isNull(r)) continue;        // null list
            int start = offsets[r];
            int end   = offsets[r + 1];
            if (start == end) continue;                                  // empty list
            for (int i = start; i < end; i++) {
                if (!anyNullLeaf || leafValidity.isNotNull(i)) {
                    sum += values[i];
                }
            }
        }
    }
}
```

#### Multi-Level Nesting

For `list<list<int>>` (`getLayerCount() == 2`, both layers `REPEATED`), layer 0's offsets index into layer 1's offsets, which in turn index into the leaf array. The pattern generalises to arbitrary depth:

```java
try (ColumnReader col = reader.columnReader("matrix.list.element.list.element")) {
    while (col.nextBatch()) {
        int recordCount = col.getRecordCount();
        int[] outerOffsets     = col.getLayerOffsets(0);   // length recordCount + 1
        int[] innerOffsets     = col.getLayerOffsets(1);
        Validity outerValidity = col.getLayerValidity(0);
        Validity innerValidity = col.getLayerValidity(1);
        Validity leafValidity  = col.getLeafValidity();
        boolean anyNullOuter = outerValidity.hasNulls();
        boolean anyNullInner = innerValidity.hasNulls();
        boolean anyNullLeaf  = leafValidity.hasNulls();
        int[] values           = col.getInts();

        for (int r = 0; r < recordCount; r++) {
            if (anyNullOuter && outerValidity.isNull(r)) continue;
            int innerStart = outerOffsets[r];
            int innerEnd   = outerOffsets[r + 1];
            for (int j = innerStart; j < innerEnd; j++) {
                if (anyNullInner && innerValidity.isNull(j)) continue;
                int valStart = innerOffsets[j];
                int valEnd   = innerOffsets[j + 1];
                for (int i = valStart; i < valEnd; i++) {
                    if (!anyNullLeaf || leafValidity.isNotNull(i)) {
                        sum += values[i];
                    }
                }
            }
        }
    }
}
```

#### List of strings

Layer offsets tell which values belong to a record, and `getBinaryValues()` locates the bytes of each value:

```java
try (ColumnReader col = reader.columnReader("tags.list.element")) {
    while (col.nextBatch()) {
        int recordCount = col.getRecordCount();
        int[] layerOffsets     = col.getLayerOffsets(0);
        Validity listValidity  = col.getLayerValidity(0);
        BinaryValues strings   = col.getBinaryValues();    // size() == valueCount
        Validity leafValidity  = col.getLeafValidity();
        boolean anyNullList = listValidity.hasNulls();
        boolean anyNullLeaf = leafValidity.hasNulls();

        for (int r = 0; r < recordCount; r++) {
            if (anyNullList && listValidity.isNull(r)) continue;
            int firstValue = layerOffsets[r];
            int lastValue  = layerOffsets[r + 1];
            for (int i = firstValue; i < lastValue; i++) {
                if (anyNullLeaf && leafValidity.isNull(i)) continue;
                int byteStart = strings.start(i);
                int byteLen   = strings.end(i) - byteStart;
                if (matches(strings.buffer(i), byteStart, byteLen)) hits++;
            }
        }
    }
}
```

#### Map

A map has one `REPEATED` layer, as a list does. To pair keys with values, open both leaves through `columnReaders(...)` and drive them with `ColumnReaders.nextBatch()`. The two columns share the same `map.key_value` parent, so their layer offsets agree: entry `i` of one is entry `i` of the other.

```java
try (ColumnReaders columns = reader.columnReaders(
        ColumnProjection.columns("tags.key_value.key", "tags.key_value.value"))) {

    ColumnReader keys   = columns.getColumnReader("tags.key_value.key");
    ColumnReader values = columns.getColumnReader("tags.key_value.value");

    while (columns.nextBatch()) {
        int recordCount        = columns.getRecordCount();
        int[]    entryOffsets  = keys.getLayerOffsets(0);
        Validity mapValidity   = keys.getLayerValidity(0);
        String[] keyStrings    = keys.getStrings();
        int[]    valueInts     = values.getInts();
        Validity valueValidity = values.getLeafValidity();
        boolean  anyNullMap   = mapValidity.hasNulls();
        boolean  anyNullValue = valueValidity.hasNulls();

        for (int r = 0; r < recordCount; r++) {
            if (anyNullMap && mapValidity.isNull(r)) continue;  // null map
            int start = entryOffsets[r];
            int end   = entryOffsets[r + 1];
            for (int i = start; i < end; i++) {
                String key = keyStrings[i];

                if (anyNullValue && valueValidity.isNull(i)) {
                    // key present, value null
                } else {
                    process(key, valueInts[i]);
                }
            }
        }
    }
}
```

If the map sits under an `OPTIONAL` group (e.g. `optional group meta { map<string, int> tags }`), the chain gains a `STRUCT` layer on top. The same key/value walk applies, with `getLayerValidity(0)` for `meta`, `getLayerValidity(1)` plus `getLayerOffsets(1)` for the map, and `getLeafValidity()` for the value:

```java
Validity metaValidity  = values.getLayerValidity(0);   // STRUCT layer for `meta`
Validity mapValidity   = values.getLayerValidity(1);   // REPEATED layer for the map
int[]    entryOffsets  = values.getLayerOffsets(1);
```

### Advanced: Reusing Batch Arrays

By default, the reader allocates new arrays for each batch, and an array you hold never changes. Keep this default unless profiling shows that allocating batch arrays limits your scan, and you control all code that receives the arrays.

For that case, `reuseArrays()` on either column builder allows the reader to reuse the arrays of earlier batches. This trades safety for fewer allocations: your code has to make sure that nothing uses a batch's arrays after the next advance.

!!! warning "A mistake here silently produces wrong results"
    With `reuseArrays()`, everything a batch returned is invalid once you call `nextBatch()` or `close()`: value arrays, `Validity`, dictionary ids, and `BinaryValues` with its buffers. The `BinaryDictionary` and the [row indexes](query-controls.md#getting-each-rows-index) are the exceptions. You can still read the dictionary after advancing, for instance to turn tallies per entry into names once the dictionary changes, as [above](#dictionary-encoded-columns).

    The reader can overwrite these arrays from other threads while you process later batches. An array you kept can then hold values of a later batch, or a mix of two batches. **There is usually no exception**, and whether an array is overwritten depends on the file and on timing, so a test can pass with code that breaks this rule.

    Do not use the option when you [hand batches to other threads](#retaining-and-handing-off-batch-arrays) that may still run when you advance, or when you pass arrays to code that may keep them. [Array lifetime](../reference/column-reader.md#array-lifetime) lists what stays valid in each mode.

```java
try (ColumnReader column = file.buildColumnReader("trip_distance").reuseArrays().build()) {
    double sum = 0;
    while (column.nextBatch()) {
        double[] distances = column.getDoubles(); // valid until the next nextBatch()
        Validity validity = column.getLeafValidity();
        for (int i = 0; i < column.getRecordCount(); i++) {
            if (validity.isNotNull(i)) {
                sum += distances[i];
            }
        }
    }
}
```

The option saves allocations on columns outside lists, maps and other repeated fields, and less so with a filter. Measure your scan with and without it: a short scan may gain nothing. The rule above applies to every column of the reader, whether or not its arrays are reused.
