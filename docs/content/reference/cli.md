<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# CLI

The `hardwood` CLI inspects and converts Parquet files from the command line. Its commands run non-interactively, for use in scripts and by [AI coding agents](../getting-started.md#use-with-ai-coding-agents), and [`hardwood dive`](#interactive-exploration-dive) opens an interactive terminal UI for exploring a file by hand. It reads local files, S3 URIs and HTTP(S) URLs. [Getting Started](../getting-started.md#command-line-tool) covers installation.

A command writes its result to standard output and any warning or error to standard error, so its output can be piped or redirected to a file as is.

## Available Commands

| Command | Description |
|---------|-------------|
| `hardwood info` | Display high-level file information, including key-value metadata |
| `hardwood schema` | Print the file schema, including logical-type annotations such as `VARIANT(1)` on Variant groups and field ids as `= <id>` |
| `hardwood print` | Print rows as an ASCII table (head, tail, or all) |
| `hardwood convert` | Convert a Parquet file to CSV or JSON (head, tail, or all) |
| `hardwood footer` | Print file layout, footer location, PAR1 magic, encodings, codecs, and index coverage |
| `hardwood inspect pages` | List data and dictionary pages per column chunk; includes per-page min/max when the file has a page index |
| `hardwood inspect dictionary` | Print dictionary entries for a column |
| `hardwood inspect columns` | Rank columns by size, with each column's share of the file, its compression, its data-page encoding and dictionary cardinality, and its unencoded size |
| `hardwood inspect rowgroups` | Display per-row-group column chunk metadata (sizes, codec) |
| `hardwood dive` | Interactively explore a file's structure in a TUI |

Pass `--help` to any command (or `hardwood --help`) to print its usage.

`hardwood footer` prints the same sections, labels and values as dive's Footer & indexes screen, plus the leading and trailing magic markers. It prints file size, footer offset, footer length and the magic markers from the trailer first, then parses the footer metadata. A corrupt footer still shows those first lines and then exits non-zero.

## Examples

```shell
# Show file overview
hardwood info -f data.parquet

# Print schema
hardwood schema -f data.parquet

# Print the schema as Avro or Protobuf
hardwood schema -F AVRO -f data.parquet

# Show first 20 rows
hardwood print -n 20 -f data.parquet

# Show last 5 rows
hardwood print -n -5 -f data.parquet

# Start at row 5000 (rows are counted from 0)
hardwood print --skip 5000 -n 20 -f data.parquet

# Show the rows of row group 3 (row groups are counted from 0)
hardwood print --row-group 3 -f data.parquet

# Convert to CSV
hardwood convert --format csv -f data.parquet

# Rank columns by size: share of the file, compression, encoding, unencoded size
hardwood inspect columns -f data.parquet

# Per-row-group detail and named level histograms for one column
hardwood inspect columns -f data.parquet --column order.tags.list.element

# Restrict that detail to a single row group
hardwood inspect columns -f data.parquet --column order.tags.list.element --row-group 0

# Show dictionary entries for a column (first 50 entries per row group by default)
hardwood inspect dictionary -f data.parquet -c category

# Show all dictionary entries for a column (--limit 0 means unlimited)
hardwood inspect dictionary -f data.parquet -c category --limit 0

# Convert first 100 rows to JSON
hardwood convert -n 100 --format json -f data.parquet

# Convert one row group to CSV
hardwood convert --row-group 3 --format csv -f data.parquet

# Convert to CSV, writing \N for null values
hardwood convert --format csv --null-string '\N' -f data.parquet
```

## Row selection

`print` and `convert` accept the same row-selection options:

| Option | Rows selected |
|---|---|
| `-n N`, `--rows N` | The first `N` rows for a positive number, the last `N` rows for a negative number, or every row for `ALL` (the default). `0` is rejected. |
| `--skip N` | Start at row `N`, counted from zero. A positive `-n` limits the number of rows read from that position. |
| `--row-group I` | Read only row group `I`, counted from zero. A positive `-n` limits the read to at most that many rows within the group. |

`--skip` and `--row-group` cannot be combined with each other or with a negative `-n`.
Negative or out-of-range row and row-group numbers are rejected. `--skip` must identify
an existing row, and `--row-group` rejects an empty row group.

`print --row-index` shows each row's zero-based position in the original file,
including when using `--skip`, `--row-group`, or a negative `-n`. For a file with
100 rows, `-n -2 --row-index` prints indexes `98` and `99`.

## Convert output

`hardwood convert --format json` writes JSON numbers and booleans for
`BOOLEAN`, `INT32`, `INT64`, `FLOAT`, and `DOUBLE` values that carry no
logical annotation or an `INT` annotation. Date, time, timestamp, decimal,
UUID, interval, `FLOAT16`, `INT96`, and byte-array values are JSON strings.
Decimals are always plain strings: `0.0000001`, never `1E-7`.

Nested values are native JSON: a struct is an object, a list or repeated field
an array, and a map an object keyed by each map key's text, or the array of its keys where
`--columns` selects only the keys (`m.key_value.key`). CSV writes a struct as one column per
leaf field, named by its path, such as `address.city`; in a CSV cell, a list, repeated field, map or
Variant is the same JSON as text. A `FILE` group converts as the struct of its stored children.

`NaN`, `Infinity` and `-Infinity` are JSON strings, because JSON has no non-finite number values.

String values are written verbatim, control characters included: JSON escapes
them, and CSV quotes a field that holds a line feed or a carriage return.

Unsigned integers are JSON numbers, including values above the signed 64-bit
range such as `18446744073709551615`, which a parser that reads numbers as IEEE 754 doubles
reads at reduced precision.

A null is `null` in JSON. In CSV it is an empty field, as an empty string is. `--null-string VALUE`
writes `VALUE` instead, for CSV only. It covers whole fields and flattened struct leaves; a null
inside a rendered list, map or struct cell, and the Variant null, are the text `null`.

## Failures part-way through a read

`print` and `convert` write rows as they read them. When the read fails part-way,
for example on a corrupt page, the command exits with a non-zero status and the rows
written before the failure stay in place: on standard output, or in the file named by
`convert -o`. After the error, standard error names how many rows were written,
unless `print` printed none:

```
Error reading file: [data.parquet: row group 2, column 'id', page 9] CRC mismatch: expected 478e649 but computed 9ea5c6df
Wrote 524,264 rows to out.csv before the failure; the file is incomplete.
```

`convert -o` also exits with a non-zero status when writing the output file fails, for
example on a full disk.

## Value rendering

Every command spells a value of a given logical type the same way:

| Type | Example |
|---|---|
| Timestamp adjusted to UTC, and `INT96` | `2025-01-01T00:00:00Z` |
| Timestamp without a time zone | `2025-01-01T00:00` |
| Date | `2025-04-24` |
| Decimal | `0.0000001` |
| UUID | `f81d4fae-7dec-11d0-a765-00a0c91e6bf6` |

`INT96` min/max statistics render as timestamps too.

`print` and `dive` render structs and maps as `{ a : 1 }`, a map whose keys alone are selected as
`{ a, b }`, and lists as `[1, 2]`; Variant objects and arrays take the same shape. `convert` follows
[Convert output](#convert-output).

Outside `convert`, a control character in a string value or a metadata key renders as `·`, and a value or
key made entirely of control characters as `0x`-prefixed hex.

A value its annotation does not admit, such as a `TIME` outside a day or an `INT(8)` outside its bit
width, renders in `print` and `dive` as a marker naming the stored value and the reason, for example
`<300: outside INT_8 range>`. `convert` fails on such a value, and `print` and `convert` fail on a
malformed `UUID`, `INTERVAL` or `INT96` value. A min/max statistic or dictionary entry that does not decode
as its type renders in its stored form.

## Schema output formats

`hardwood schema` prints the Parquet schema in its native form by default.
`-F AVRO` and `-F PROTO` render it as an Avro schema or a Protobuf message
definition instead.

Names outside `[A-Za-z_][A-Za-z0-9_]*`, and names that collide within one record or message, are
rewritten by the rules in [Avro names](../how-to/avro.md#avro-names).

A name with replaced characters keeps its Parquet name in the output, as a `doc` attribute in Avro. A
name that only gained a `_2`, `_3`, … suffix carries no such note.

```json
{ "name": "total__usd_", "doc": "Parquet name: total (usd)", "type": "double" }
```

and as a comment in Protobuf:

```proto
// Parquet name: total (usd)
optional double total__usd_ = 1;
```

Where the target format cannot express the Parquet schema directly:

| Parquet | Avro | Protobuf |
|---|---|---|
| Optional list element or map value | `["null", T]` union | single-field wrapper message |
| List or map nested in a list or map value | nested `array` / `map` | wrapper message |
| Repeated field outside a list or map | `array` | `repeated` field |
| `FIXED_LEN_BYTE_ARRAY(n)`, `INT96`, `INTERVAL`, `FLOAT16` | named `fixed` type of the same size | `bytes` |
| `UUID` | named `fixed` type | `string` |

Named types in Avro carry a namespace derived from their position, so two records of the same name under
different parents stay distinct: `Schema.Home.Address` and `Schema.Work.Address`.

## Key-value metadata

`hardwood info` prints a file's key-value metadata below the size summary, one
line per entry: the key, its value's byte length, and the value itself. Values
wider than 60 columns are truncated with a trailing `…`:

```
Key/Value Metadata (3):
  ARROW:schema                               4.1 KiB  /////5AEAABAAAAAAAAKAAwABgAFAAgACgAAAAABBAA…
  org.apache.spark.sql.parquet.row.metadata  1.8 KiB  {"type":"struct","fields":[{"name":"order_i…
  writer.build                                     —
```

Pass `--kv-key <name>` to print one entry's value in full, untruncated and with
no substitutions, and no other output, so it is safe to pipe into another tool:

```shell
hardwood info -f data.parquet --kv-key ARROW:schema | base64 -d | xxd | head
```

`--kv-key` exits non-zero if the file has no entry under that name, or if the
entry has no value.

## Counts

Counts and row indexes are grouped in threes with a comma: `1,048,576`. Remove the commas before parsing one. The `rowIndex` column of `hardwood print --row-index` prints plain digits.

## Absent values

A quantity the file does not carry renders as `—`, such as a page's `Min` and `Max` without
statistics. `0 B`, `0` and `""` are values the writer recorded. A quantity that cannot exist for the row
reads `N/A`.

A script reading these tables should match `—` (U+2014 EM DASH) to detect an
absent cell:

```shell
# Columns whose page count the file does not carry
hardwood inspect columns -f data.parquet | awk -F'|' '$11 ~ /—/ {print $3}'
```

## Contradicted offset index

`inspect pages`, `inspect columns` and `dive` show an offset index as the file stores it, including one
that contradicts its column chunk or row group and so makes a read fail. A line marked `⚠` then carries
the message the read fails with:

```
⚠ RG #0  Malformed Parquet metadata: OffsetIndex page 0 has a first_row_index of 1, not 0
```

## Binary values

A binary column without a logical type can hold text or arbitrary bytes. Every command decides per value:
well-formed UTF-8 without control characters prints as text unless it starts with `0x`, and anything else
as `0x`-prefixed lowercase hex. The rule covers values, dictionary entries and min/max statistics, and
applies to `BSON`, `GEOMETRY` and `GEOGRAPHY` columns as well.

Each table column holds 50 cells, and a value wider than that is cut with a
trailing `…`. `print`, `inspect dictionary` and `inspect pages` take `-w N` for
a different cap and `--no-truncate` for none at all; `dive` sizes its cells from
the terminal instead. `convert` carries the whole value.

```shell
# A GeoParquet 1.x geometry column: unannotated BYTE_ARRAY holding WKB
hardwood print -n 1 -c geometry -f places.parquet
# | 0x010100000000000000005366c0f71622f0fa1955c0 |

hardwood inspect pages -c geometry -f places.parquet
# | Min                                          | Max                                          |
# | 0x010100000000000000005366c0f71622f0fa1955c0 | 0x0101000000ffffb00000005366c0f71622f0fa1955 |

hardwood inspect pages -c geometry -w 20 -f places.parquet
# | Min                  | Max                  |
# | 0x0101000000000000… | 0x0101000000ffffb0… |
```

## Interactive exploration (`dive`)

`hardwood dive` launches a terminal UI for interactively navigating a Parquet file's structure:

```shell
hardwood dive -f data.parquet
```

`dive` requires an interactive terminal. When stdin or stdout is not a TTY (e.g., a `docker run` without `-it`, or output piped to a file), it exits with an error instead of launching the UI.

`dive` writes no warnings to the terminal while it runs. [`--log-file <path>`](#log-file) writes them to `<path>` instead, together with a trace of the session's reads.

<link rel="stylesheet" href="../../stylesheets/asciinema-player.css">
<div id="dive-player"></div>
<div id="dive-caption" class="dive-caption"></div>
<script src="../../javascripts/asciinema-player.min.js"></script>
<script>
  (function() {
    var cast = '../../assets/cli/dive-demo.cast';
    var caption = document.getElementById('dive-caption');
    var player = AsciinemaPlayer.create(cast, document.getElementById('dive-player'), {
      cols: 120,
      rows: 35,
      theme: 'solarized-dark'
    });
    // The cast's marker events carry the captions; seeking fires no marker
    // event, so the bar follows the playback position instead.
    fetch(cast).then(function(response) { return response.text(); }).then(function(text) {
      var markers = text.split('\n').slice(1).filter(function(line) {
        return line.indexOf('"m"') !== -1;
      }).map(function(line) {
        return JSON.parse(line);
      }).filter(function(event) {
        return event[1] === 'm';
      });
      function show(time) {
        var current = markers[0];
        markers.forEach(function(marker) {
          if (marker[0] <= time) {
            current = marker;
          }
        });
        caption.textContent = current[2];
      }
      show(0);
      setInterval(function() {
        Promise.resolve(player.getCurrentTime()).then(show);
      }, 200);
    });
  })();
</script>

### Keys

| Key | Action |
|-----|--------|
| `↑` / `↓` | Move the cursor one row in the focused pane (lists, menus, facts panes, the Data preview row modal) |
| `PgDn` / `PgUp` (or `Shift-↓` / `Shift-↑`) | Move the cursor one page down / up |
| `g` / `G` | Move the cursor to the first / last row |
| `Enter` | Drill into the selected item |
| `Esc` | Go back one level |
| `Tab` / `Shift-Tab` | Switch focused pane |
| `/` | Inline search (Schema, Column index, Dictionary) |
| `t` | Toggle logical / physical value rendering (screen-specific: Pages, Column index, Dictionary, Data preview, Column chunk detail) |
| `l` | Toggle the repetition / definition level histograms (Column chunk detail) |
| `e` / `c` | Expand / collapse all (Schema tree; Data preview row modal) |
| `:` | Jump to a row or row group by number (Data preview, Row groups) |
| `d` | Open the Data preview at the row group under the cursor (Row groups, Row group detail) |
| `o` | Jump back to Overview |
| `?` | Toggle help overlay |
| `q` / `Ctrl-C` | Quit |

The keybar at the bottom of every screen lists the keys that apply in the current context.

### Screens

<figure markdown="span">[![Overview screen](../assets/cli/01-landing-overview.svg){ width="720" }](../assets/cli/01-landing-overview.svg)<figcaption>Overview</figcaption></figure>

**Overview** drills into **Row groups** → **Row group detail** → **Column chunks** →
**Column chunk detail**, whose drill menu opens **Pages**, **Column index**, **Offset index**
and **Dictionary**. **Schema**, **Footer & indexes** and **Data preview** open from Overview too.

- **Overview**: file summary and key-value metadata, with Spark JSON schemas pretty-printed
- **Schema**: expandable tree of groups and leaves; `Enter` on a leaf opens **Column-across-row-groups**, one row per row group with the column's sizes, encodings and statistics
- **Row groups**, **Row group detail**, **Column chunks**: sizes, codecs and dictionary flags, from the file down to one chunk
- **Column chunk detail**: the chunk's facts, including the page count per encoding and the size of its dictionary
- **Pages**, **Column index**, **Offset index**, **Dictionary**: the structures of one chunk; `Enter` opens a full page header or dictionary entry
- **Footer & indexes**: file size, footer offset and length, combined size of footer and indexes, encoding and codec histograms, page-index coverage, bloom-filter coverage, and file-wide lists of every chunk's indexes and dictionary
- **Data preview**: row values, with a `#` column giving each row's position in the file; `←` / `→` scrolls the columns, and `Enter` opens the row

<figure markdown="span">[![Dictionary screen with inline search](../assets/cli/05-dict-search.svg){ width="720" }](../assets/cli/05-dict-search.svg)<figcaption>Dictionary with <code>/</code> inline search</figcaption></figure>

<figure markdown="span">[![Data preview screen scrolled right](../assets/cli/06-data-scrolled-right.svg){ width="720" }](../assets/cli/06-data-scrolled-right.svg)<figcaption>Data preview scrolled right with <code>→</code></figcaption></figure>

### When a file will not read

When a read fails, the screen shows a **Read failed** overlay in its place. `Esc` leaves the
screen, and the keys that move between pages, chunks or rows still work, so you can step over a
damaged region.

The overlay names the file, the row group and the column the screen was reading:

```
╭ Read failed ─────────────────────────────────────────────╮
│ [data.parquet: row group 0, column 'id'] PageHeader      │
│ field 15 — Unknown field type: 15                        │
│                                                          │
│ [Esc] back                                               │
╰──────────────────────────────────────────────────────────╯
```

### Inline search

Press `/` on one of these screens to filter it as you type:

- **Schema**: leaf columns whose field path contains the query, as a flat list
- **Column index**: pages whose formatted min or max value contains the query
- **Dictionary**: entries whose value contains the query

While you type, *Esc* clears the filter. *Enter* keeps it and leaves the edit mode; press `/` again to change it.

## Reading Files from S3

All commands accept `s3://` URIs via the `-f` flag:

```shell
hardwood schema -f s3://my-bucket/data.parquet
hardwood print -n 10 -f s3://my-bucket/data.parquet
```

Credentials come from the AWS SDK's default credential chain: environment variables, profile files, and container and instance metadata. SSO and web-identity profiles are not supported.

When no credential source is configured, the CLI sends unsigned requests, which read buckets that allow public access. A configured source that yields no credentials makes the command fail with an error; setting `AWS_PROFILE`, `aws.profile` or any of the credential environment variables configures one, as do credentials in the `default` profile. Outside EC2, `AWS_EC2_METADATA_DISABLED=true` skips the instance metadata lookup.

```shell
AWS_REGION=us-west-2 hardwood info -f s3://public-bucket/data.parquet
```

Region and endpoint are read from the AWS SDK's settings. System properties come first, then environment variables, then the profile:

| Setting | System property | Environment variable | Profile |
|---|---|---|---|
| Region | `aws.region` | `AWS_REGION`, `AWS_DEFAULT_REGION` | `region` |
| Endpoint for S3 | `aws.endpointUrlS3` | `AWS_ENDPOINT_URL_S3` | `endpoint_url` under `s3`, in the profile's `services` section, else in the profile itself |
| Endpoint for all services | `aws.endpointUrl` | `AWS_ENDPOINT_URL` | `endpoint_url` |
| Ignore configured endpoints | `aws.ignoreConfiguredEndpointUrls` | `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS` | `ignore_configured_endpoint_urls` |
| Profile | `aws.profile` | `AWS_PROFILE` | `default` if unset |
| Profile files | `aws.configFile`, `aws.sharedCredentialsFile` | `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE` | `~/.aws/config` and `~/.aws/credentials` if unset |

Within each of these, the endpoint for S3 comes before the one for all services, so `aws.endpointUrl` comes before `AWS_ENDPOINT_URL_S3`. Ignoring configured endpoints (`true`) turns off all of them. Where both profile files set a property, the credentials file's value is used. The region is not looked up in instance metadata.

With an endpoint and no region, requests are signed for the region `auto`; with neither, the command fails.

```ini
[profile r2]
region = auto
endpoint_url = https://<account-id>.r2.cloudflarestorage.com
```

The CLI additionally reads this environment variable:

| Environment Variable | Description |
|----------------------|-------------|
| `AWS_PATH_STYLE` | Set to `true` to use path-style access (required by some S3-compatible services) |

## Reading Files over HTTP(S)

All commands accept `http://` and `https://` URLs via the `-f` flag. The server must answer HTTP range requests; the [HTTP Reference](http.md#requests) describes what is sent.

```shell
hardwood info -f https://example.com/data/events.parquet
```

Redirects are followed when the file is opened. A presigned URL carries its credentials in the query string, which needs quoting in the shell:

```shell
hardwood schema -f 'https://my-bucket.s3.amazonaws.com/data.parquet?X-Amz-Signature=...'
```

For a server that expects a bearer token, set this environment variable:

| Environment Variable | Description |
|----------------------|-------------|
| `HARDWOOD_HTTP_BEARER_TOKEN` | Token sent as `Authorization: Bearer <token>` to the scheme, host and port of the `-f` URL, whichever they are, and not to another host a redirect leads to. A blank value counts as unset. |

```shell
HARDWOOD_HTTP_BEARER_TOKEN="$TOKEN" hardwood info -f https://example.com/private/events.parquet
```

`hardwood dive` keeps the byte ranges it fetches in a temporary file, as it does for `s3://` URIs.

### TLS certificates

The native binary verifies HTTPS connections against the root certificates of the JDK it was built with. It does not read the operating system's certificate store. It rejects any certificate chain that contains a certificate listed in [`blocked.certs`](https://github.com/hardwood-hq/hardwood/blob/main/cli/src/main/trust/blocked.certs), whichever trust store is in use.

To verify against a different set of root certificates, for example one that contains a company CA, pass a trust store file and its password before the command name:

```shell
hardwood -Djavax.net.ssl.trustStore=/path/to/cacerts -Djavax.net.ssl.trustStorePassword=changeit \
    info -f s3://my-bucket/data.parquet
```

The file replaces the built-in root certificates entirely; the certificates in `blocked.certs` stay rejected. It can be a PKCS12 or JKS keystore, such as a JDK's `lib/security/cacerts` or, on Fedora and RHEL, `/etc/pki/ca-trust/extracted/java/cacerts`. A path that does not exist makes every HTTPS connection fail with an error. With the [Docker image](../getting-started.md#docker), mount the file into the container and pass its path inside the container.

## Log file

Every command that reads a file accepts `--log-file <path>`, which writes the command's log records to `<path>`, replacing the file's contents: Hardwood's from `FINE`, including one line per byte range fetched from S3 or over HTTP(S), and other libraries' warnings, each with a timestamp and the name of its logger. Warnings still go to standard error as they do without the option, and the extra records go to the file only. The command exits with an error when it cannot create the file.

```shell
hardwood info -f s3://my-bucket/data.parquet --log-file hardwood.log
```

## Compression libraries

The native binary contains the native libraries for the Snappy, ZSTD, LZ4 and Brotli codecs. On startup it writes them to the first usable one of these directories and loads them from there:

| Directory | Used when |
|-----------|-----------|
| `<temp dir>/hardwood-<user>/`, where `<temp dir>` is `/tmp` on Linux, `$TMPDIR` on macOS and `%TEMP%` on Windows | the default |
| `~/.hardwood/` | libraries in the temp directory cannot be loaded, e.g. because it is mounted `noexec` |

A directory is used only if neither group nor others can write to it; a missing one is created with owner-only permissions. Later runs, including runs of newer Hardwood versions, reuse a file as long as the library it contains is unchanged.

To load the libraries from a directory of your own instead, set `HARDWOOD_LIB_PATH` to that directory. A codec whose library is not in it falls back to the one contained in the binary.

The [Docker image](../getting-started.md#docker) sets `HARDWOOD_LIB_PATH` to libraries stored in the image, so it writes nothing at startup and runs with `--read-only`.

## Bundled components

The native binary contains the Java runtime it was built with and the libraries it uses. The [Docker image](../getting-started.md#docker) contains the same binary.

| Component | Version in 1.2 (unreleased) |
|-----------|-----------------------------|
| GraalVM Community Edition | 25.6.5.1 |
| JDK | 25.0.5.1 |
| `snappy-java` | 1.1.10.12 (Snappy 1.1.10) |
| `zstd-jni` | 1.6.0-2 (Zstandard 1.6.0) |
| `lz4-java` | 1.15.0 (LZ4 1.11.1) |
| `brotli4j` | 1.24.0 (Brotli 1.2.1) |
| AWS SDK for Java: `auth` module and its dependencies | 2.61.6 |
| Aesh | 3.19.4 (`readline-api` and `terminal-*`: 3.19.3) |
| TamboUI | 0.7.0 |
| `ascii-table` | 1.13.0 |
| SLF4J | 1.7.36 |
| Reactive Streams | 1.0.4 |

`THIRD-PARTY.txt` in each [release archive](https://github.com/hardwood-hq/hardwood/releases) lists the Maven artifacts of these libraries with their licenses.
