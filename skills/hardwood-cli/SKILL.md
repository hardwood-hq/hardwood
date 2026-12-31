---
name: hardwood-cli
description: 'Inspect, debug, and convert Apache Parquet files with the `hardwood` CLI. Use whenever a user is debugging code that reads or writes Parquet (Arrow / Spark / Flink / Java / Python) and the data file itself may be the cause — to check the schema, physical and logical types, repetition, or a row sample. Use it to diagnose query-optimizer behavior: why row-group pruning, min/max predicate pushdown, or page-index filtering isn''t skipping data. Use it to read per-column and per-row-group compressed sizes and codecs, page-level min/max statistics and the page index, dictionary-encoded values, the footer / PAR1 header, or to convert rows to CSV or JSON. Trigger on `.parquet` files, "is this column dictionary encoded", "why are all row groups scanned", "why isn''t pushdown working", "what types does this parquet have", "convert parquet to csv/json", and any question about row groups, column chunks, data pages, the page index, statistics, or encodings.'
license: Apache-2.0
---

# Inspecting Parquet files with `hardwood`

`hardwood` is a command-line tool for looking _inside_ Apache Parquet files without
writing any code. It is purpose-built for the moments when you are debugging
Parquet read/write code and start to suspect the file itself — a type that does
not match, statistics that are missing, an encoding that defeats your optimizer,
a dictionary that is not what you expect.

This skill teaches you which subcommand answers which question, how to read the
output, and how to chain a few commands into a diagnosis.

## Before you start

1. **Confirm the binary is available.** The CLI ships as a GraalVM native binary
   with instant startup. Check for it before assuming a flag will work:

   ```shell
   command -v hardwood && hardwood --version
   ```

2. **Every command takes `-f`/`--file`.** This is the only required flag for the
   read-only commands. It accepts a local path, an `http(s)://` URL (presigned URLs
   included) **or** an `s3://` URI (no extra config beyond the standard AWS
   environment variables `AWS_REGION`, `AWS_ACCESS_KEY_ID`,
   `AWS_SECRET_ACCESS_KEY`, etc.):

   ```shell
   hardwood schema -f s3://my-bucket/path/to/data.parquet
   ```

   For an HTTP(S) server that expects a bearer token, set
   `HARDWOOD_HTTP_BEARER_TOKEN` for the command.

3. **`-h`/`--help` on any command lists its real options** — run it when a flag
   below does not match what you see, e.g. `hardwood inspect pages --help`.

4. **`dive` needs a TTY; you usually do not.** `hardwood dive` is an interactive
   terminal UI. It exits with an error when stdin/stdout is not a real terminal,
   which is the normal case for an agent. Use the headless subcommands below for
   your own investigation, and _suggest_ `dive` to the human user when they want
   to poke around a file interactively.

## Command quick reference

| You want to know…                                                    | Run                                             |
| -------------------------------------------------------------------- | ----------------------------------------------- |
| The high-level shape of a file (row groups, rows, sizes, **writer**) | `hardwood info -f FILE`                         |
| The schema: fields, physical types, logical-type annotations         | `hardwood schema -f FILE`                       |
| The same schema as Avro or Protobuf                                  | `hardwood schema -f FILE -F AVRO` / `-F PROTO`  |
| A few actual rows, formatted                                         | `hardwood print -n 20 -f FILE`                  |
| File layout, encodings, codecs, indexes, bloom filters               | `hardwood footer -f FILE`                       |
| Per-column size, ranked: share, compression, encoding + dictionary cardinality | `hardwood inspect columns -f FILE`    |
| Level histograms for one column: nulls vs empty lists                | `hardwood inspect columns -f FILE --column PATH` |
| Per-row-group column chunks: type, codec, sizes                      | `hardwood inspect rowgroups -f FILE`            |
| Pages (data + dictionary) and their min/max stats                    | `hardwood inspect pages -f FILE [-c COLUMN]`    |
| The dictionary entries of a column                                   | `hardwood inspect dictionary -f FILE -c COLUMN` |
| Rows out as CSV or JSON                                              | `hardwood convert -f FILE -F csv\|json`         |
| Embedded metadata from other engines (Arrow, Spark, pandas)          | `hardwood info -f FILE`, `--kv-key KEY`         |
| Interactive exploration (hand off to the user)                       | `hardwood dive -f FILE`                         |

## Key output signals to read for

A lot of the diagnostic value is in small labels the commands print. Learn to
spot these:

- **`info` → `Created By:`** reveals the writer library and version
  (`parquet-cpp-arrow version 24.0.0`, `parquet-mr`, `spark`, …). Writers differ
  in whether they emit statistics, page indexes, and which encodings they use —
  this line is often the first clue in a "pushdown doesn't work" mystery.
- **`info` → `Key/Value Metadata (N):`** lists file-level metadata other engines
  embed alongside the data — `ARROW:schema` (Arrow), `org.apache.spark.sql.parquet.row.metadata`
  (Spark), `pandas` (pandas/PyArrow). This is the first thing to check when the
  same file reads differently in two engines: values are truncated by default,
  so use `--kv-key <name>` to print one entry in full.
- **`inspect pages` → the `(stats: …)` suffix** after the column name tells you
  whether page-level statistics exist and where they come from:
  - `(stats: ColumnIndex)` — a Page Index (ColumnIndex + OffsetIndex sidecars)
    is present. This is what engines need for **page skipping**.
  - `(stats: inline)` — only legacy statistics embedded in each data-page header.
    No page index, so no page-level skipping.
  - `(no page-level stats)` — nothing at page level. Nothing can be skipped at
    page granularity.
  - `(stats: mixed)` — different row groups disagree; some skipping only.
- **`inspect pages` → the `Min` / `Max` / `Nulls` columns** show the actual
  bounds per page. If the predicate value falls _inside_ every page's min/max,
  skipping nothing is correct behavior, not a bug.
- **`inspect columns` → `Share`** is the column's percentage of the file's
  compressed bytes: the row at the top (Rank 1) is the dominant scan cost.
  **`Compression`** is compressed ÷ uncompressed for the named `Codec`;
  `100.0%` means the codec achieved nothing. A `# Pages` count (vs `—`)
  confirms a page index exists for that column.
- **`inspect columns` → `Unencoded`** is what the values occupy with no
  encoding, which predicts read-side memory — a dictionary-encoded column can be
  small on disk and large once materialised. The file records it for
  `BYTE_ARRAY`; for a fixed-width type it is the present-value count times the
  width. It is `—` only where the present-value count is unknown.
- **`inspect columns` → `Encoding`** names what the *data* pages use, read from
  `encoding_stats`: `DICT`, `PLAIN`, `DELTA`, and so on. The ranked table shows
  the union across row groups; `--column PATH` breaks it out per row group, and
  `dive`'s column chunk detail shows it for a single chunk.
- **`inspect columns` → the percentage after `DICT`** is the dictionary's
  cardinality: entries ÷ values it could hold an entry for. This is the number
  to scan for. `DICT <1%` is a dictionary doing its job. **`DICT 100%`** means
  every value is distinct, so the column is stored twice — once verbatim in the
  dictionary page, once as a stream of distinct indices — and no codec undoes
  the second copy, because distinct indices are high-entropy by construction.
  A high-cardinality column stays dictionary-encoded silently: writers
  dictionary-encode by default and fall back only when the dictionary outgrows
  its size limit, so one that stays under the limit is never reconsidered.
  What to use instead is a question the metadata cannot answer — re-encode and
  compare on disk. `DELTA_BYTE_ARRAY` for sorted or prefix-sharing strings and
  `DELTA_BINARY_PACKED` for near-sequential integers are the usual answers.
  `PLAIN+DICT` is the one worth acting on — the writer started with a dictionary
  and abandoned it mid-chunk when it outgrew its size limit, leaving a
  dictionary page that earns nothing for the pages after the fallback.
- **`inspect columns --column PATH` → `tags null` vs `tags empty`** distinguishes
  a record whose field was absent from one whose list was empty. Nothing else in
  the metadata separates them: `Nulls` and the page index `null_counts` lump both
  together.
- **`inspect dictionary` → `no dictionary (column is not dictionary-encoded)`**
  versus a table of entries: tells you whether a column is dict-encoded and what
  its distinct values are.
- **`footer` → magic bytes** `PAR1` at both ends = a plain Parquet file. An
  encrypted footer (Parquet Modular Encryption) does not print a magic value:
  `footer` instead exits non-zero and writes `Encrypted Parquet files are not
  supported (Parquet Modular Encryption).` to stderr — that error, not a `PARE`
  string in the output, is the signal the file needs decryption keys.

## Playbook: "the source Parquet file looks wrong"

The user is debugging read/write code and has narrowed it down to a suspect
file. Establish ground truth in three commands:

```shell
hardwood info    -f FILE        # how big, how many row groups, who wrote it
hardwood schema  -f FILE        # exact fields, physical + logical types
hardwood print   -n 10 -f FILE  # the first 10 actual rows
```

What to compare against the code:

- **Physical vs. logical type mismatches.** A field the code treats as a
  `String` may physically be `BYTE_ARRAY` with a `STRING` annotation, or just
  bare `BYTE_ARRAY`. `schema` prints both, e.g.:
  ```
  message schema {
    required int64 id;
    optional binary category (STRING);
    optional int32 ts (TIMESTAMP_MILLIS);
  }
  ```
- **Repetition / nullability.** `required` vs `optional` changes null handling.
- **`Created By`** — if it names a library version known to emit odd encodings,
  that is a lead.

To export a sample for a downstream tool, project just the columns you care
about (nested fields use dot notation) and pick head or tail:

```shell
hardwood print   -n 5  -c "id,account.organization.name" -f FILE  # ASCII
hardwood convert -n 50 --format csv -c "id,value" -f FILE         # CSV to stdout
hardwood convert -n 10 --format json -o sample.json -f FILE       # JSON to a file
```

Row-limit semantics for `-n`/`--rows` (used by both `print` and `convert`):
positive = first _N_ rows (head), negative = last _N_ rows (tail), `ALL` =
every row, and `0` is rejected.

`--skip <n>` starts the read at row _n_ and `--row-group <i>` reads that row
group only, both counted from 0, on `print` and `convert`. They cannot be
combined with each other, nor with a negative `-n` (which counts from the end
of the file). A positive `-n` stays within the selected row group. Negative or
out-of-range positions and empty row groups are rejected. `print --row-index`
numbers rows by their position in the file,
including under a negative `-n`, so a row number seen in `hardwood dive`
reproduces here.

## Playbook: "why isn't predicate pushdown / file skipping working?"

A query is scanning far more data than expected. The engine skips at two
granularities — **row group** (using each column chunk's footer `Statistics`)
and **page** (using the Page Index). Walk down the file to see what skipping is
even possible:

```shell
hardwood info              -f FILE                              # 1. row-group count + writer
hardwood inspect rowgroups -f FILE                              # 2. row-group sizes / codecs
hardwood inspect columns   -f FILE                              # 3. which columns dominate
hardwood inspect pages     -f FILE -c <predicateColumn>         # 4. stats source + min/max bounds
```

Interpretation checklist:

1. **Only one row group?** `info` shows `Row Groups: 1`. Row-group pruning has
   nothing to skip — the fix is to rewrite the file with more, smaller row
   groups, not to tune the query.
2. **`Created By` a writer that omits statistics?** Some writers/spark versions
   disable statistics by default. `inspect pages` will then show
   `(no page-level stats)` and the `Min`/`Max`/`Nulls` columns are `-`.
3. **Stats present but everything overlaps?** If every page's `[Min, Max]`
   contains the predicate value, skipping zero pages is correct — the data really
   is unselectable by that column. Suggest sorting/clustering the file by the
   predicate column before rewriting.
4. **`INT96` timestamps?** Legacy 96-bit timestamps have no usable min/max for
   pushdown in most engines. `schema` will show `INT96`; advise rewriting to
   `TIMESTAMP(MICROS|NANOS)` on `INT64`.
5. **No page index?** `(stats: inline)` or `(no page-level stats)` means
   page-level skipping is off the table; only row-group pruning (if those chunk
   stats exist) can help. To _enable_ page skipping at write time, the writer
   must emit a Page Index — point the user at their writer's
   "page index" / "column index" option.

For **row-group-level** min/max (the chunk statistics an engine uses for
row-group pruning), there is no dedicated headless dump — `inspect rowgroups`
shows sizes/codec only. Use `inspect pages -c <col>` to confirm statistics are
emitted at all and to see the per-page bounds, and recommend the interactive
`hardwood dive -f FILE` (Schema → leaf → _Column-across-row-groups_) to the user
when they need the row-group-by-row-group comparison.

## Playbook: "why is this file so big / so slow to scan?"

```shell
hardwood inspect columns   -f FILE   # columns ranked by compressed size
hardwood inspect rowgroups -f FILE   # per-row-group breakdown
hardwood inspect pages     -f FILE   # encodings + page counts
```

`inspect columns` ranks columns by compressed bytes. `Share` is that column's
slice of the file, `Compression` is the named `Codec`'s effect, `Encoding` is
what its data pages use with its dictionary's cardinality, and `Unencoded` is
what the values occupy with no encoding at all:

```
+------+---------+------------+-------+------------+-------+-------------+----------------+-----------+---------+
| Rank | Column  | Type       | Codec | Compressed | Share | Compression | Encoding       | Unencoded | # Pages |
+------+---------+------------+-------+------------+-------+-------------+----------------+-----------+---------+
|    1 | payload | BYTE_ARRAY |  ZSTD |   78.4 KiB | 78.9% |       65.3% | PLAIN+DICT 92% | 410.0 KiB |      10 |
|    2 |      id |      INT64 |  ZSTD |    2.1 KiB |  2.1% |      100.0% |          PLAIN | 390.6 KiB |       — |
+------+---------+------------+-------+------------+-------+-------------+----------------+-----------+---------+
```

The rank-1 column is your scan cost. Then check _why_ it is large: a `PLAIN`
encoding where `DICT` would dominate, a `PLAIN+DICT` fallback, a `DICT` at high
cardinality, or no compression (`UNCOMPRESSED` in `inspect rowgroups`).

`--column PATH` switches to per-row-group detail for one column, followed by its
repetition and definition level histograms with each level named after the schema
node it belongs to:

```shell
hardwood inspect columns -f FILE --column order.tags.list.element
```

```
order.tags.list.element  BYTE_ARRAY / STRING  max def 3  max rep 1

+----+-----------+---------+-----------+-----------+---------+-------+------------+-------------+---------------+-----------+
| RG | Values    | Nulls   | Records   | Present   | Fan-out | Codec | Compressed | Compression | Encoding      | Unencoded |
+----+-----------+---------+-----------+-----------+---------+-------+------------+-------------+---------------+-----------+
|  0 | 6,488,062 | 196,606 | 1,048,576 | 6,291,456 |    6.19 |  ZSTD |   61.7 MiB |       33.5% | PLAIN+DICT 2% |  66.0 MiB |
+----+-----------+---------+-----------+-----------+---------+-------+------------+-------------+---------------+-----------+

Definition levels (all row groups, max 3)
  0  tags null                52,428    0.8% ▏
  1  tags empty              104,857    1.6% ▏
  2  element null             39,321    0.6% ▏
  3  element present       6,291,456   97.0% ███████████▋
```

Add `--row-group N` to narrow both the table and the histograms to one row group.

## Playbook: "is this column dictionary encoded, and what are its values?"

```shell
hardwood inspect dictionary -f FILE -c <column>           # first 50 entries per RG
hardwood inspect dictionary -f FILE -c <column> --limit 0 # all entries
hardwood inspect pages      -f FILE -c <column>           # confirms a 'dict' page + RLE_DICT data pages
```

- If the column is **not** dict-encoded you get:
  `Row Group 0: no dictionary (column is not dictionary-encoded)`.
- If it is, you get a table of `(RG, Index, Length, Value)`; for `BYTE_ARRAY`/
  `FIXED_LEN_BYTE_ARRAY` the `Length` column is included. `--limit 0` means
  unlimited (default is 50 entries per row group).
- `inspect pages` corroborates: a `dict` page row followed by data pages using
  the `RLE_DICT` (or `PLAIN_DICT`) encoding.

## Playbook: "is this a valid / encrypted Parquet file, and how is it laid out?"

```shell
hardwood footer -f FILE
```

```
File layout
  File size           722 B
  Footer offset       178
  Footer length       536 B
  Leading magic       PAR1
  Trailing magic      PAR1
  Format version      2
  Created by          parquet-cpp-arrow version 26.0.1
  Data region         4 .. 178  (174 B)
  Footer + indexes    544 B

Encodings
  PLAIN               2 chunks
  RLE                 2 chunks

Codecs
  UNCOMPRESSED        2 chunks  (100%)

Page indexes
  Column indexes      0 B  (0/2 chunks  (0%))
  Offset indexes      0 B  (0/2 chunks  (0%))

Bloom filters
  Bloom filters       0 B  (0/2 chunks  (0%))

Dictionary
  With dictionary     0/2 chunks  (0%)

Aggregate
  Compressed data     174 B
  Uncompressed data   174 B
  Compression         100.0%
```

The sections, labels and values match dive's Footer & indexes screen. The
magic markers are specific to `footer`. Bloom-filter coverage counts column
chunks that record a `bloom_filter_offset`.

- `PAR1` at both ends = a normal file. If the footer is encrypted (**Parquet
  Modular Encryption**), `footer` prints no magic line at all — it exits
  non-zero with `Encrypted Parquet files are not supported (Parquet Modular
  Encryption).` on stderr. Report that the reader needs decryption keys; this is
  why the file "won't open".
- A `Footer length` that is implausibly large or a missing trailing magic (the
  command reports `Invalid Parquet file: trailing magic bytes not found.`) means
  the file is truncated/corrupt.
- When the trailer is intact and the footer metadata is corrupt, `footer` still
  prints file size, footer offset, footer length and the magic markers, then
  exits non-zero with an error.

## Flags at a glance

| Command                                | Useful flags                                                                                                                          |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `info`                                 | `-f FILE`, `--kv-key NAME` (print one key-value metadata entry in full)                                                               |
| `footer`                               | `-f FILE`                                                                                                                             |
| `schema`                               | `-f FILE`, `-F NATIVE\|AVRO\|PROTO`                                                                                                   |
| `print`                                | `-f FILE`, `-n N\|ALL`, `-c a,b`, `-w MAX_WIDTH`, `-s SAMPLE`, `--no-truncate`, `--transpose`, `-i` (row index), `-d` (row delimiter) |
| `convert`                              | `-f FILE`, `-F csv\|json`, `-o OUT`, `-c a,b`, `-n N\|ALL`, `--null-string VALUE`                                            |
| `inspect pages`                        | `-f FILE`, `-c COLUMN`, `--no-stats`, `-w MAX_WIDTH`, `--no-truncate`                                                                                                  |
| `inspect dictionary`                   | `-f FILE`, `-c COLUMN` (required), `--limit N` (`0` = unlimited), `-w MAX_WIDTH`, `--no-truncate`                                                                      |
| `inspect columns`                      | `-f FILE`, `-c\|--column PATH`, `--row-group N` (requires `--column`)                                                                  |
| `inspect rowgroups`                    | `-f FILE`                                                                                                                             |
| `dive`                                 | `-f FILE` (interactive TTY only)                                                                                                      |

Notes and edge cases:

- `print`/`convert` accept **nested fields by dot path** in `-c`, e.g.
  `-c "account.organization.name"`. An unknown column makes the command exit
  non-zero — check the exit code, not just stdout.
- `-n` rejects `0`; use `ALL` to mean "no limit". Positive = head, negative =
  tail. `tail` works correctly across multiple row groups.
- All commands work over `s3://` URIs and `http(s)://` URLs; `dive` additionally
  caches fetched byte ranges locally so repeat navigation stays fast.
- Every command accepts `--log-file PATH`, which writes Hardwood's debug records
  (one line per remote byte-range fetch, among others) and other libraries'
  warnings to `PATH`. Use it to see what a slow remote read actually fetched;
  stdout and stderr are unchanged.
- When you only need to confirm one column, always pass `-c` to `inspect pages`
  — it keeps the output small for files with hundreds of columns.

## When to hand off to `dive`

For interactive, multi-screen exploration (schema tree with `/` filtering, the
column-across-row-groups stats comparison, per-page header modals, dictionary
search, row preview), suggest the user run it themselves in a real terminal:

```shell
hardwood dive -f FILE
# over S3:
docker run --rm -it -v "$(pwd)":/data ghcr.io/hardwood-hq/hardwood:latest dive -f /data/FILE
```

**DO NOT try to run `dive` yourself in a non-interactive context** — it will refuse
to start. Build your diagnosis from the headless commands above instead.
