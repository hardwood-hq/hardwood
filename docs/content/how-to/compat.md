<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Parquet-Java Compatibility

The `hardwood-parquet-java-compat` module runs code written against Apache parquet-java's `ParquetReader<Group>` API on Hardwood's reader. It implements the same `org.apache.parquet.*` interfaces and includes Hadoop shims (`Path`, `Configuration`), so no Hadoop dependency is required.

!!! warning "Experimental"
    The `hardwood-parquet-java-compat` module is experimental; its API surface and behavior may change in future releases without prior deprecation. See [Experimental API](../reference/compatibility.md#experimental-api). This module is not available from Maven Central; build it from source.

!!! warning "Mutually exclusive with parquet-java"
    This module provides its own type shims in the `org.apache.parquet.*` namespace. It **cannot** be used alongside `parquet-java` on the same classpath; pick one or the other.

## Reading Local Files

```java
import org.apache.hadoop.fs.Path;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.GroupReadSupport;
import org.apache.parquet.hadoop.ParquetReader;

Path path = new Path("data.parquet");

try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).build()) {
    Group record;
    while ((record = reader.read()) != null) {
        long id = record.getLong("id", 0);
        String name = record.getString("name", 0);

        Group address = record.getGroup("address", 0);
        String city = address.getString("city", 0);
    }
}
```

## Building the Input File Yourself

Instead of passing a `Path` to the builder, create the input file with `HadoopInputFile.fromPath()` and pass that. This works for local and S3 paths alike.

```java
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.util.HadoopInputFile;

Configuration conf = new Configuration();
HadoopInputFile file = HadoopInputFile.fromPath(new Path("data.parquet"), conf);

try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), file).build()) {
    // read as usual
}
```

`fromPath()` returns `HadoopInputFile` and throws `IOException`. The file length is read during the call, so a path that does not exist fails there rather than on the first read. For an S3 path this is where the client first connects. `fromPathUnchecked()` is the same call with any `IOException` wrapped in an `UncheckedIOException`.

The instance exposes `getPath()`, `getConfiguration()` and `getLength()`. `getLength()` declares no checked exception — the length is read when the file is created:

```java
HadoopInputFile file = HadoopInputFile.fromPathUnchecked(new Path("data.parquet"), conf);

long bytes = file.getLength();
Path resolved = file.getPath();
```

`fromStatus()` and `newStream()` are not provided; they take Hadoop `FileStatus` and parquet-java `SeekableInputStream`, neither of which this module shims.

## Reading from S3

```java
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.util.HadoopInputFile;

Configuration conf = new Configuration();
conf.set("fs.s3a.access.key", "...");
conf.set("fs.s3a.secret.key", "...");
conf.set("fs.s3a.endpoint", "https://s3.us-east-1.amazonaws.com");

Path path = new Path("s3a://my-bucket/data.parquet");

try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
        .withConf(conf)
        .build()) {
    // read as usual
}
```

`HadoopInputFile` reads the same `fs.s3a.*` configuration properties as parquet-java. To read a public bucket with unsigned requests, set `fs.s3a.aws.credentials.provider` to `org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider`; the access and secret keys are then not used. S3 support requires `hardwood-s3` on the classpath. The compat layer loads it via reflection; if it is missing, the error message names the dependency to add.

## Filter Pushdown

Filters use the standard `FilterApi` / `FilterCompat` classes:

```java
import static org.apache.parquet.filter2.predicate.FilterApi.*;
import org.apache.parquet.filter2.compat.FilterCompat;

FilterPredicate pred = and(
    gtEq(longColumn("id"), 100L),
    lt(doubleColumn("amount"), 500.0)
);

try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path)
        .withFilter(FilterCompat.get(pred))
        .build()) {
    // only matching rows are returned
}
```

`in` and `notIn` take a `Set` of values:

```java
FilterPredicate pred = in(binaryColumn("country"), Set.of(Binary.fromString("DE"), Binary.fromString("FR")));
```

[parquet-java Compat Filters](../reference/parquet-java-compat.md) lists the supported predicates, how a `Binary` literal converts on each column type, and how nulls are handled.
