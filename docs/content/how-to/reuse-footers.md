<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Reuse Parsed Footers

!!! warning "Experimental API"
    `MetadataSource`, `ParsedFooter`, `StaleMetadataException`, `HardwoodContext.builder()` and `InputFile.identity()` are annotated `@Experimental`: their shape may change in a future release. See [Experimental API](../reference/compatibility.md#experimental-api).

In a process that opens the same files repeatedly, such as a lookup service or an engine opening a file once per split, install a `MetadataSource` on the `HardwoodContext`. Readers then take each file's footer from the source instead of reading and parsing it on every open.

The source returns a `ParsedFooter`, and reads one with `ParsedFooter.readFrom(file)` for a file it holds none for:

```java
import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.MetadataSource;
import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.reader.ParquetFileReader;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

record FooterKey(String name, String identity) {}

Map<FooterKey, ParsedFooter> cache = new ConcurrentHashMap<>();

MetadataSource source = file -> {
    Optional<String> identity = file.identity();
    if (identity.isEmpty()) {
        return ParsedFooter.readFrom(file);
    }
    FooterKey key = new FooterKey(file.name(), identity.get());
    ParsedFooter footer = cache.get(key);
    if (footer == null) {
        footer = ParsedFooter.readFrom(file);
        cache.put(key, footer);
    }
    return footer;
};

try (HardwoodContext context = HardwoodContext.builder()
        .metadataSource(source)
        .build()) {
    try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context)) {
        // the first open of a file reads its footer; later opens take it from the cache
    }
}
```

Key the cache on the file's name and its identity. `InputFile.identity()` differs for different content, so a rewritten or replaced file is a cache miss. A file without an identity, such as an in-memory file, is read on every open.

The source must be thread-safe: a reader over several files calls it from several threads at once. Each call holds up the read that made it, so keep footers stored remotely behind an in-process cache.

The reader checks each supplied footer against the file before reading any of its data, and fails with `StaleMetadataException` when the footer does not describe the file (see [Error Handling](../reference/error-handling.md#the-read-failed)). Evict the footer the source served for that file and open a new reader:

```java
import dev.hardwood.reader.StaleMetadataException;

try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context)) {
    // read
}
catch (StaleMetadataException e) {
    e.sourceIdentity().ifPresent(id -> cache.remove(new FooterKey(e.fileName(), id)));
    // open a new reader for path
}
```

A `ParsedFooter` holds no file resources, and one instance serves any number of readers on any threads.

## In-memory inputs

`InputFile.of(buffer, identity)` associates an identity with the buffer's remaining bytes. Use the same identity only for identical content. All buffer inputs have the same file name, so include the file and its version in the identity. Keep the bytes unchanged while readers use them.

Override `InputFile.supportsNonBlockingSlices()` to return `true` only if `readRange` can serve every range up to `Integer.MAX_VALUE - 8` bytes as a thread-safe slice without blocking or issuing an I/O request. Hardwood can then skip the initial tail fetch and call `readRange` under its planning lock. Return a constant even before `open()`. A shared mapping qualifies if ranges up to that limit fit, even though accessing the returned bytes may fault in pages. Hardwood schedules longer ranges outside the planning lock. Leave the default if any range within the limit can require reopening the file. You can use this option independently of the buffer identity.
