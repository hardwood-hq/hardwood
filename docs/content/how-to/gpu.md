<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Aggregate on a GPU

The `hardwood-tornadovm` module filters and aggregates the flat `INT32`, `INT64`, `FLOAT` and `DOUBLE` columns of Parquet files on a GPU through [TornadoVM](https://www.tornadovm.org/). It runs on a TornadoVM SDK (8.3 or later), which provides `tornado-api` and, for reading with cuDF, `tornado-cudf`. Add it alongside `hardwood-core`:

```xml
<dependency>
    <groupId>dev.hardwood</groupId>
    <artifactId>hardwood-tornadovm</artifactId>
</dependency>
```

Compute aggregates over the rows a filter selects:

```java
import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.tornadovm.Aggregate;
import dev.hardwood.tornadovm.AggregateResult;
import dev.hardwood.tornadovm.GpuAggregation;
import dev.hardwood.tornadovm.GpuScanOptions;

try (HardwoodContext context = HardwoodContext.create()) {
    AggregateResult result = GpuAggregation.run(context, List.of(InputFile.of(path)),
            FilterPredicate.and(
                    FilterPredicate.gtEq("l_shipdate", LocalDate.of(1994, 1, 1)),
                    FilterPredicate.lt("l_shipdate", LocalDate.of(1995, 1, 1))),
            List.of(Aggregate.count(), Aggregate.sumOfProducts("l_extendedprice", "l_discount")),
            GpuScanOptions.defaults());
    long rows = result.getLong(0);
    long revenue = result.getLong(1);
}
```

The filter drops the row groups whose statistics rule it out, and selects rows as `RowReader` does. The aggregates are `count`, `sum`, `sumOfProducts`, `min` and `max`; see the `Aggregate` JavaDoc for the type of each value. `AggregateResult.isNull(i)` is `true` for a sum, minimum or maximum over no values.

To run one query over many files or partitions, prepare it once for their schema:

```java
try (PreparedAggregation query = GpuAggregation.prepare(context, reader.getFileSchema(), filter, aggregates,
        GpuScanOptions.defaults())) {
    for (List<InputFile> partition : partitions) {
        AggregateResult result = query.run(partition);
    }
}
```

`GpuScanOptions.withDecoder` chooses how row groups reach the device:

| Decoder | Row groups are |
|---|---|
| `AUTO` | read by cuDF where it reads every column of local files, otherwise as `KERNELS` |
| `KERNELS` | read, decompressed and staged by Hardwood, decoded by TornadoVM kernels |
| `CUDF` | read, decompressed and decoded by cuDF on the GPU |
| `HOST` | decoded by Hardwood on the CPU, and computed there |

Each read of row groups emits a `dev.hardwood.GpuRowGroups` JFR event naming the file, the row groups, their rows and the decoder that read them. `GpuScan` decodes columns on the GPU without aggregating them; its values stay on the device (`DeviceColumn.deviceValues()`) or are copied back on request (`DeviceColumn.longs()` and the other accessors).
