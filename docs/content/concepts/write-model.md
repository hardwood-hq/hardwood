<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# The Write Model

A Parquet file is produced front to back: its size is unknown until it is finished, and every offset a reader needs is known only once the bytes it describes have been written.

## Forward-only, footer-last

The parts of the file are written in this order:

```
PAR1 | <row group 0 pages> | <row group 1 pages> | … | <Bloom filters> | <page index> | FileMetaData | <footer length> | PAR1
```

The `FileMetaData` footer carries the schema and every page and column-chunk offset, so it goes last. The page index and the Bloom filters are written for the whole file just before it.

- **A file is valid only after `close()` returns.** Before that, the destination holds pages without a footer, and no reader can open it.
- **A failure leaves nothing behind.** When the writer cannot finish, it discards what it has written; see [Handle Write Failures](../how-to/write-failures.md). A local file is written to a temporary sibling path and renamed on close, so a reader never observes a half-written file at the target path.
- **The destination is a sequential sink.** An `OutputFile` takes bytes in order, with no seeking and no size known ahead of time, and either publishes the file or throws it away.

## Memory bounds

A column chunk's metadata is known only once its bytes are encoded, so the writer holds a whole row group in memory, writes it, and lets it go. What it needs follows the row-group targets, not the size of the file:

- **Where `rowGroupBufferTargetBytes` cuts**, a writer needs two to two and a half times the target in heap, on top of what the application holds: about 320 MiB at the default 128 MiB. A JVM writing wide records with the defaults runs out of memory at a maximum heap of 384 MiB, and needs about 512 MiB. Records holding more than about 128 bytes reach this target first at the defaults. Lower it to write in a smaller heap.
- **Where `rowGroupTargetRows` cuts**, a writer holds that many records, and needs about twice their size in heap.
- **Several writers in one JVM** need the sum of what each needs.
- **The page index and Bloom filters** are held until `close()` and grow with the file.
- **A schema with many columns for its target** starts above the target, each column's buffers having a minimum size: from about 100 `INT64` columns at 1 MiB, 1,500 at 16 MiB and 12,000 at the default.

## Where the boundaries fall

Batches and records are *arrival* units. Pages, column chunks and row groups are *layout* units. Submitting one large batch and streaming a thousand small ones produce the same file: a batch's values go into per-column buffers, and the row group is written once those reach a target.

Each target governs something different:

- **Page size** governs read granularity: a page is the unit a reader decompresses to reach any value in it, so smaller pages prune finer and cost more metadata. The cap of `pageTargetRows` records gives a column whose values encode small enough pages for the page index to prune by.
- **Row-group rows** governs split sizing and row-group-level pruning. A row group is self-contained, so it is the boundary a file partitions on across separate readers, and the granularity at which a reader skips on column-chunk statistics. It does not limit how much of a read runs in parallel, since Hardwood decodes *pages* concurrently within a row group.
- **Row-group buffer bytes** is the memory bound above: the bytes the writer holds for the open row group.

None of these is the size a row group takes on disk, which the encoding and the codec decide. To reach a particular size, measure one file and scale the setting.

### Boundaries the caller places

The targets cut wherever the counts run out, whatever the records hold. `endRowGroup()` lets the caller cut where the data itself changes, which is what row-group pruning and splitting key on:

- **At a key change in sorted data.** A target cut mid-key leaves that key in two row groups. Cutting where the key changes gives each row group its own key values, so an equality on the key reads exactly the row groups holding that key.
- **At a partition value change.** Each row group then holds one value of the partition column: a filter on it skips every other row group by its statistics, and a reader that splits the file by row group processes one partition per split.
- **At an upstream unit.** Ending a row group at the end of a source file, a message batch or a checkpoint keeps each unit in its own row groups, so a consumer splitting by row group never sees two units mixed in one split.

The targets keep cutting as well, and a row group ends at whichever comes first.

## How the writer picks an encoding

Under the default `AUTO` policy, the writer buffers the row group, compares the size of a dictionary page plus its indices against the same values written `PLAIN`, and takes the smaller. The choice is per column chunk, so the same column may be dictionary-encoded in one row group and `PLAIN` in the next as its cardinality changes.

A chunk is encoded one way throughout: it never mixes a dictionary with `PLAIN` overflow pages. Naming an encoding explicitly opts the column out of the comparison, and it builds no dictionary in any row group.

The writer stops building a dictionary early once the values seen so far predict that it would lose to `PLAIN`. This keeps a high-cardinality column from building a large dictionary that is then thrown away. A dictionary has no size limit of its own: its memory counts against `rowGroupBufferTargetBytes` like everything else the writer holds.

## Further reading

- [Write Row by Row](../how-to/write-row-by-row.md) and [Write Column by Column](../how-to/write-column-by-column.md) — the two write APIs.
- [Writer Reference](../reference/writer.md) — options, encodings, codecs, and what the writer rejects.
- [How a Parquet File Is Laid Out](parquet-layout.md) — the container the writer produces.
- [The Layer Model](nested-columns.md) — the per-layer validity and offsets the columnar API takes for nested columns.
