<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Read Parquet in Apache Flink

The `hardwood-flink` module reads Parquet files in Apache Flink 2.x jobs with Hardwood. It needs Flink running on Java 21 or later. Add it to the job, or put its jar and `hardwood-core`'s into Flink's `lib/` directory:

```xml
<dependency>
    <groupId>dev.hardwood</groupId>
    <artifactId>hardwood-flink</artifactId>
</dependency>
```

The module reads local files only, so a path with a scheme other than `file` fails with an error.

## In SQL and the Table API

Declare a filesystem table with the format `hardwood-parquet`:

```sql
CREATE TABLE trips (
  vendor_id INT,
  pickup_time TIMESTAMP(6),
  fare DECIMAL(10, 2),
  tags ARRAY<STRING>,
  dt STRING
) PARTITIONED BY (dt) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///data/trips',
  'format' = 'hardwood-parquet'
);
```

A table declared with `'format' = 'parquet'` switches to Hardwood by changing that option alone. The columns select the file's top-level fields by name. A column the file does not have reads as null. The [Flink reference](../reference/flink.md) lists the format options and the Parquet types each Flink type reads.

## In the DataStream API

Build a `HardwoodParquetInputFormat` for the row type and pass it to a `FileSource`:

```java
import dev.hardwood.flink.HardwoodParquetInputFormat;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;

RowType rowType = (RowType) DataTypes.ROW(
        DataTypes.FIELD("vendor_id", DataTypes.INT()),
        DataTypes.FIELD("fare", DataTypes.DECIMAL(10, 2))).getLogicalType();

HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
        .batchSize(4096)
        .build();

FileSource<RowData> source = FileSource.forBulkFileFormat(format, new Path("/data/trips")).build();
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
DataStream<RowData> trips = env.fromSource(source, WatermarkStrategy.noWatermarks(), "trips");
```

`builder` fails with an error for a row type that has a field of a type the format does not read.
