<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Read Parquet in Apache Flink

The `hardwood-flink` module reads Parquet files in jobs of Apache Flink 2.2 or later with Hardwood. It needs Flink running on Java 21 or later; the start scripts of Flink 2.3 fail on Java 24 and later. The module is [experimental](../reference/compatibility.md#experimental-api).

## Install

Where Hardwood goes depends on the kind of job:

- A **DataStream API** or **Table API** job packages it in its JAR.
- **SQL** submitted through the SQL client or the SQL gateway has no job JAR to package it in; put the JARs into Flink's `lib/` directory.

### In the JAR of a DataStream or Table API job

Import the [Hardwood BOM](../getting-started.md#using-the-bom-bill-of-materials) in the job's build and add the module, which brings `hardwood-core`:

```xml
<dependency>
    <groupId>dev.hardwood</groupId>
    <artifactId>hardwood-flink</artifactId>
</dependency>
```

Add the [compression libraries](#compression-libraries) the files need as further dependencies.

### In the cluster, for SQL

Download [`hardwood-flink`](https://central.sonatype.com/artifact/dev.hardwood/hardwood-flink) and [`hardwood-core`](https://central.sonatype.com/artifact/dev.hardwood/hardwood-core), of the same version, and the JARs of the [compression libraries](#compression-libraries) the files need. Put them into the `lib/` directory of each Flink installation, the SQL client's included, and restart the cluster. Every job of the cluster can then use the format.

To try the format in one session without changing the cluster, add the same JARs with Flink's `ADD JAR` statement instead:

```sql
ADD JAR '/path/to/hardwood-core.jar';
ADD JAR '/path/to/hardwood-flink.jar';
```

### Compression libraries

| Codec | Dependencies of the job | JARs in `lib/` |
|---|---|---|
| Uncompressed, GZIP, Snappy | – (none needed) | – (none needed) |
| LZ4 | – (comes with Flink) | – (comes with Flink) |
| ZSTD | `com.github.luben:zstd-jni` | [`zstd-jni`](https://central.sonatype.com/artifact/com.github.luben/zstd-jni) |
| Brotli | `com.aayushatharva.brotli4j:brotli4j` and the `native-*` artifact of the cluster's platform, such as `native-linux-x86_64` | [`brotli4j`](https://central.sonatype.com/artifact/com.aayushatharva.brotli4j/brotli4j), [`service`](https://central.sonatype.com/artifact/com.aayushatharva.brotli4j/service) and the `native-*` JAR of the cluster's platform, such as [`native-linux-x86_64`](https://central.sonatype.com/artifact/com.aayushatharva.brotli4j/native-linux-x86_64) |

The Hardwood BOM sets the versions of `zstd-jni` and `brotli4j`. All Brotli artifacts must have the same version. A job has to declare the `native-*` artifact itself, as Maven adds only the one of the machine that builds the job.

### JVM options

On Java 22 or later, Hardwood decodes faster with the [Vector API](../reference/configuration.md#simd-acceleration-with-vector-api-java-22) and with [libdeflate](../reference/configuration.md#faster-gzip-with-libdeflate-java-22) for GZIP. Set the JVM flags they need for the task managers, in the Flink configuration:

```yaml
env.java.opts.taskmanager: --add-modules jdk.incubator.vector --enable-native-access=ALL-UNNAMED
```

## File systems

A path of any scheme a Flink file system serves can be read: local files directly, and `s3://`, `hdfs://`, `gs://` and others through the file system plugins installed in Flink, configured as Flink configures them for any other format.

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

The row type selects what is read: only the columns it names, and of a `ROW` only the fields it names. To read only some of the rows, set a [`FilterPredicate`](query-controls.md), which also skips row groups and pages that cannot match:

```java
HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
        .filter(FilterPredicate.gt("trip_distance", 10.0))
        .build();
```

The filter can test a column that is not in the row type. The [Hardwood Flink reference](../reference/flink.md#filters-in-the-datastream-api) states how its literals compare.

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

To switch a table declared with `'format' = 'parquet'` that jobs only read from (the format does not write), change its options:

- Set `'format' = 'hardwood-parquet'`.
- Rename `parquet.batch-size` and `parquet.utc-timezone` to `hardwood-parquet.batch-size` and `hardwood-parquet.utc-timezone`.
- Remove any other `parquet.*` option. A query fails with an error while one is left.

A streaming job can resume from a savepoint taken with `parquet`. The [differences between the formats](../reference/flink.md#differences-from-flinks-parquet-format) list the tables that read differently.

The columns select the file's top-level fields by name. A column the file does not have reads as null, or fails with an error if it is declared `NOT NULL`. The `WHERE` clause of a query skips row groups, pages and rows that cannot match. The [Hardwood Flink reference](../reference/flink.md) lists the format options, the Parquet types each Flink type reads, the filters used and the [limitations](../reference/flink.md#limitations).

## From S3

Install Flink's `flink-s3-fs-hadoop` plugin and set its input policy to `random` in the Flink configuration:

```yaml
s3.experimental.input.fadvise: random
```

With this policy, each range Hardwood reads is requested exactly. With the default policy, or with Flink's native S3 file system (`flink-s3-fs-native`), each range is requested up to the end of the file and its connection closed once the range is read. The [Hardwood Flink reference](../reference/flink.md#file-systems) lists what each file system requests.

The `flink-s3-fs-hadoop` plugin of Flink 2.3 runs on Java 21 to 23 and fails with an error on later versions.

