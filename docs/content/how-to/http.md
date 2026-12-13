<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Reading over HTTP(S)

`HttpSource` reads Parquet files from `http://` and `https://` URLs without downloading them first: each read fetches only the byte ranges it needs. It is part of `hardwood-core`. Column projection, row group filtering and all other reader features work with these files. The server must answer HTTP range requests; the [HTTP Reference](../reference/http.md) lists what a read sends and accepts.

## Reading a File

```java
import dev.hardwood.http.HttpSource;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;

try (HttpSource source = HttpSource.builder().build();
     ParquetFileReader reader = ParquetFileReader.open(
             source.inputFile("https://example.com/data/trips.parquet"));
     RowReader rows = reader.rowReader()) {
    while (rows.hasNext()) {
        rows.next();
        long id = rows.getLong("id");
    }
}
```

Files read through a source share its HTTP client and connection pool, so create one `HttpSource` and reuse it.

To read a file through a presigned URL, such as one for an S3 object, pass the complete URL, including its query string, to `inputFile(...)`. It needs no further credentials.

## Multiple Files

Read several URLs as one dataset:

```java
import dev.hardwood.Hardwood;

try (HttpSource source = HttpSource.builder().build();
     Hardwood hardwood = Hardwood.create();
     ParquetFileReader parquet = hardwood.openAll(source.inputFiles(
             "https://example.com/data/part-001.parquet",
             "https://example.com/data/part-002.parquet"));
     RowReader reader = parquet.rowReader()) {
    while (reader.hasNext()) {
        reader.next();
        // ...
    }
}
```

## Authentication

Add a header that every request carries, such as a bearer token:

```java
HttpSource source = HttpSource.builder()
        .header("Authorization", "Bearer " + token)
        .build();
```

[Redirects](../reference/http.md#redirects) lists which hosts receive it.

## Configuration

The builder sets timeouts, retries and the HTTP client. The [HTTP Reference](../reference/http.md#httpsource-builder-options) lists every option with its default.

```java
HttpSource source = HttpSource.builder()
        .connectTimeout(Duration.ofSeconds(5))
        .requestTimeout(Duration.ofSeconds(60))
        .maxRetries(5)            // 0 disables retries
        .build();
```

To control connection pooling, proxy settings, TLS or other transport configuration, pass a pre-configured `HttpClient` with `.httpClient(client)`. The caller closes that client, and `connectTimeout` does not apply to it.
