#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

"""
Post-processes a Parquet file to stamp logical type annotations into the Thrift
footer. PyArrow cannot emit certain logical types natively, so these helpers
read the compact-Thrift footer, patch the target SchemaElement, and rewrite the
file. The rest of the file (data pages, row groups, statistics, etc.) is
preserved byte-for-byte.

Supported annotations:
- BSON       — `annotate_column_as_bson`
- FLOAT16    — `annotate_element_at_path_as_float16`
- ENUM       — `annotate_element_at_path_as_enum`
- INTERVAL   — `annotate_column_as_interval`
- JSON       — `annotate_element_at_path_as_json`
- TIMESTAMP  — `annotate_element_at_path_as_timestamp` (FIXED_LEN_BYTE_ARRAY(12) carrier)
- VARIANT    — `annotate_group_as_variant`
- Group annotations (`converted_type` / LIST / MAP) — `annotate_group_at_path`
- FINITE_VECTOR — `annotate_group_at_path_as_finite_vector`

Modern-only fixture helpers (strip legacy annotations so only `logicalType` remains):
- `strip_converted_type` — for LIST / MAP outer groups.

File-level metadata helpers for statistics:
- `set_column_order` — declare one leaf's `column_orders` entry, such as the
  `INT96_TIMESTAMP_ORDER` no writer checked emits yet.

Column chunk layout helpers:
- `drop_dictionary_page_offset` — omit the optional `dictionary_page_offset`, as
  parquet-mr 1.12 and Trino <427 do.
- `drop_encoding_stats` — omit the optional `encoding_stats`, making the chunk
  ineligible for dictionary predicate push-down.
- `understate_data_page_offset` — leave the dictionary page's header out of
  `data_page_offset`, as DuckDB did before duckdb/duckdb#10829.
- `recut_v1_pages` — cut a repeated column's V1 data pages at a fixed count of
  level positions, so pages begin inside a record, as writers other than
  PyArrow (parquet-mr before 1.11 among them) do without a page index.

Legacy-only fixture helpers (set `converted_type` and clear `logicalType`):
- `annotate_columns_as_legacy_converted_type` — for primitive columns.
- `annotate_map_as_legacy_key_value` — for MAP groups (MAP_KEY_VALUE on the
  inner group, no annotation on the outer group).

File-level metadata helpers:
- `clear_key_value_metadata_value` — drop the optional `value` field from one
  named entry in the file-level `key_value_metadata` list, leaving the key.

Only the subset of parquet.thrift that PyArrow and parquet-java emit, plus the
LogicalType union, is modelled in the embedded IDL. Reading a footer fails when
re-serialising it does not reproduce its bytes, since a field the IDL does not
model would otherwise be dropped from the rewritten file.
"""

import io
import shutil
import struct

import thriftpy2
from thriftpy2.protocol.compact import TCompactProtocolFactory
from thriftpy2.transport import TMemoryBuffer

_PARQUET_IDL = r"""
enum FieldRepetitionType { REQUIRED = 0, OPTIONAL = 1, REPEATED = 2 }
enum Type { BOOLEAN=0, INT32=1, INT64=2, INT96=3, FLOAT=4, DOUBLE=5, BYTE_ARRAY=6, FIXED_LEN_BYTE_ARRAY=7 }
enum ConvertedType {
  UTF8=0, MAP=1, MAP_KEY_VALUE=2, LIST=3, ENUM=4, DECIMAL=5, DATE=6,
  TIME_MILLIS=7, TIME_MICROS=8, TIMESTAMP_MILLIS=9, TIMESTAMP_MICROS=10,
  UINT_8=11, UINT_16=12, UINT_32=13, UINT_64=14,
  INT_8=15, INT_16=16, INT_32=17, INT_64=18,
  JSON=19, BSON=20, INTERVAL=21
}
struct StringType {}
struct UUIDType {}
struct MapType {}
struct ListType {}
struct EnumType {}
struct DateType {}
struct IntervalType {}
struct Float16Type {}
struct NullType {}
struct DecimalType { 1: required i32 scale; 2: required i32 precision; }
struct MilliSeconds {}
struct MicroSeconds {}
struct NanoSeconds {}
union TimeUnit { 1: MilliSeconds MILLIS; 2: MicroSeconds MICROS; 3: NanoSeconds NANOS; }
struct TimestampType { 1: required bool isAdjustedToUTC; 2: required TimeUnit unit; }
struct TimeType { 1: required bool isAdjustedToUTC; 2: required TimeUnit unit; }
struct IntType { 1: required byte bitWidth; 2: required bool isSigned; }
struct JsonType {}
struct BsonType {}
struct VariantType { 1: optional byte specification_version; }
struct GeometryType {}
struct GeographyType {}
struct FiniteVectorType { 1: required i32 num_elements; }
union LogicalType {
  1:  StringType STRING
  2:  MapType MAP
  3:  ListType LIST
  4:  EnumType ENUM
  5:  DecimalType DECIMAL
  6:  DateType DATE
  7:  TimeType TIME
  8:  TimestampType TIMESTAMP
  9:  IntervalType INTERVAL
  10: IntType INTEGER
  11: NullType UNKNOWN
  12: JsonType JSON
  13: BsonType BSON
  14: UUIDType UUID
  15: Float16Type FLOAT16
  16: VariantType VARIANT
  17: GeometryType GEOMETRY
  18: GeographyType GEOGRAPHY
  20: FiniteVectorType FINITE_VECTOR
}
struct SchemaElement {
  1: optional Type type;
  2: optional i32 type_length;
  3: optional FieldRepetitionType repetition_type;
  4: required string name;
  5: optional i32 num_children;
  6: optional ConvertedType converted_type;
  7: optional i32 scale;
  8: optional i32 precision;
  9: optional i32 field_id;
  10: optional LogicalType logicalType;
}
struct KeyValue { 1: required string key; 2: optional string value; }
enum Encoding {
  PLAIN=0, PLAIN_DICTIONARY=2, RLE=3, BIT_PACKED=4, DELTA_BINARY_PACKED=5,
  DELTA_LENGTH_BYTE_ARRAY=6, DELTA_BYTE_ARRAY=7, RLE_DICTIONARY=8, BYTE_STREAM_SPLIT=9
}
enum CompressionCodec {
  UNCOMPRESSED=0, SNAPPY=1, GZIP=2, LZO=3, BROTLI=4, LZ4=5, ZSTD=6, LZ4_RAW=7
}
enum PageType { DATA_PAGE=0, INDEX_PAGE=1, DICTIONARY_PAGE=2, DATA_PAGE_V2=3 }
enum BoundaryOrder { UNORDERED=0, ASCENDING=1, DESCENDING=2 }
struct DictionaryPageHeader { 1: required i32 num_values; 2: required Encoding encoding; 3: optional bool is_sorted; }
struct Statistics {
  1: optional binary max;
  2: optional binary min;
  3: optional i64 null_count;
  4: optional i64 distinct_count;
  5: optional binary max_value;
  6: optional binary min_value;
  7: optional bool is_max_value_exact;
  8: optional bool is_min_value_exact;
  9: optional i64 nan_count;
}
struct DataPageHeader {
  1: required i32 num_values;
  2: required Encoding encoding;
  3: required Encoding definition_level_encoding;
  4: required Encoding repetition_level_encoding;
  5: optional Statistics statistics;
}
struct PageHeader {
  1: required PageType type;
  2: required i32 uncompressed_page_size;
  3: required i32 compressed_page_size;
  4: optional i32 crc;
  5: optional DataPageHeader data_page_header;
  7: optional DictionaryPageHeader dictionary_page_header;
}
struct SizeStatistics {
  1: optional i64 unencoded_byte_array_data_bytes;
  2: optional list<i64> repetition_level_histogram;
  3: optional list<i64> definition_level_histogram;
}
struct EncodingStats { 1: required PageType page_type; 2: required Encoding encoding; 3: required i32 count; }
struct PageEncodingStats { 1: required PageType page_type; 2: required Encoding encoding; 3: required i32 count; }
struct SplitBlockAlgorithm {}
union BloomFilterAlgorithm { 1: SplitBlockAlgorithm BLOCK; }
struct XxHash {}
union BloomFilterHash { 1: XxHash XXHASH; }
struct Uncompressed {}
union BloomFilterCompression { 1: Uncompressed UNCOMPRESSED; }
struct BloomFilterHeader {
  1: required i32 numBytes;
  2: required BloomFilterAlgorithm algorithm;
  3: required BloomFilterHash hash;
  4: required BloomFilterCompression compression;
}
struct BoundingBox {
  1: required double xmin; 2: required double xmax;
  3: required double ymin; 4: required double ymax;
  5: optional double zmin; 6: optional double zmax;
  7: optional double mmin; 8: optional double mmax;
}
struct GeospatialStatistics {
  1: optional BoundingBox bbox;
  2: optional list<i32> geospatial_types;
}
struct ColumnCryptoMetaData {}
struct ColumnMetaData {
  1: required Type type;
  2: required list<Encoding> encodings;
  3: required list<string> path_in_schema;
  4: required CompressionCodec codec;
  5: required i64 num_values;
  6: required i64 total_uncompressed_size;
  7: required i64 total_compressed_size;
  8: optional list<KeyValue> key_value_metadata;
  9: required i64 data_page_offset;
  10: optional i64 index_page_offset;
  11: optional i64 dictionary_page_offset;
  12: optional Statistics statistics;
  13: optional list<EncodingStats> encoding_stats;
  14: optional i64 bloom_filter_offset;
  15: optional i32 bloom_filter_length;
  16: optional SizeStatistics size_statistics;
  17: optional GeospatialStatistics geospatial_statistics;
}
struct ColumnChunk {
  1: optional string file_path;
  2: required i64 file_offset;
  3: optional ColumnMetaData meta_data;
  4: optional i64 offset_index_offset;
  5: optional i32 offset_index_length;
  6: optional i64 column_index_offset;
  7: optional i32 column_index_length;
  8: optional ColumnCryptoMetaData crypto_metadata;
  9: optional binary encrypted_column_metadata;
}
struct SortingColumn { 1: required i32 column_idx; 2: required bool descending; 3: required bool nulls_first; }
struct RowGroup {
  1: required list<ColumnChunk> columns;
  2: required i64 total_byte_size;
  3: required i64 num_rows;
  4: optional list<SortingColumn> sorting_columns;
  5: optional i64 file_offset;
  6: optional i64 total_compressed_size;
  7: optional i16 ordinal;
}
struct TypeDefinedOrder {}
struct IEEE754TotalOrder {}
struct Int96TimestampOrder {}
union ColumnOrder {
  1: TypeDefinedOrder TYPE_ORDER; 2: IEEE754TotalOrder IEEE_754_TOTAL_ORDER;
  3: Int96TimestampOrder INT96_TIMESTAMP_ORDER
}
struct EncryptionAlgorithm {}
struct FileMetaData {
  1: required i32 version;
  2: required list<SchemaElement> schema;
  3: required i64 num_rows;
  4: required list<RowGroup> row_groups;
  5: optional list<KeyValue> key_value_metadata;
  6: optional string created_by;
  7: optional list<ColumnOrder> column_orders;
  8: optional EncryptionAlgorithm encryption_algorithm;
  9: optional binary footer_signing_key_metadata;
}
"""

_parquet = thriftpy2.load_fp(io.StringIO(_PARQUET_IDL), module_name="_parquet_patch_thrift")

def _read_parquet_footer(path: str):
    """Read and parse a Parquet file's Thrift footer.

    Returns a `(data_before_footer, file_metadata)` tuple where
    `data_before_footer` is the raw bytes preceding the footer and
    `file_metadata` is the parsed `FileMetaData`.
    """
    with open(path, 'rb') as f:
        raw = f.read()

    if raw[-4:] != b'PAR1':
        raise ValueError(f"{path} is not a Parquet file (missing PAR1 magic)")
    footer_len = struct.unpack('<I', raw[-8:-4])[0]
    footer_start = len(raw) - 8 - footer_len
    footer_bytes = raw[footer_start:-8]

    proto = TCompactProtocolFactory().get_protocol(TMemoryBuffer(footer_bytes))
    file_metadata = _parquet.FileMetaData()
    file_metadata.read(proto)

    reserialized = _serialize_footer(file_metadata)
    if reserialized != footer_bytes:
        raise ValueError(
            f"{path} has a footer of {len(footer_bytes)} bytes that re-serializes to "
            f"{len(reserialized)} bytes; it holds a field the embedded parquet.thrift IDL "
            f"does not model, which rewriting the file would drop")

    return raw[:footer_start], file_metadata


def _serialize_footer(file_metadata) -> bytes:
    """Serialize `file_metadata` with the Thrift compact protocol."""
    out = TMemoryBuffer()
    file_metadata.write(TCompactProtocolFactory().get_protocol(out))
    return out.getvalue()


def _write_parquet_footer(path: str, data_before_footer: bytes, file_metadata) -> None:
    """Re-serialize `file_metadata` and write the Parquet file back to `path`."""
    new_footer = _serialize_footer(file_metadata)

    with open(path, 'wb') as f:
        f.write(data_before_footer)
        f.write(new_footer)
        f.write(struct.pack('<I', len(new_footer)))
        f.write(b'PAR1')


def clear_key_value_metadata_value(path: str, key: str) -> None:
    """Rewrite `path` so the `key_value_metadata` entry named `key` carries no value.

    `KeyValue.value` is optional in parquet.thrift, so an entry may consist of a key
    alone — which is a different thing from a key with an empty value. No writer
    exposes that: PyArrow's `Schema.with_metadata` takes a `bytes` value and always
    serializes field 2. Dropping the field after the fact is the only way to produce
    a fixture covering the readers' `null` path.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    kv = file_metadata.key_value_metadata or []
    matches = [entry for entry in kv if entry.key == key]
    if not matches:
        raise ValueError(f"{path} has no key-value metadata entry named '{key}'")
    for entry in matches:
        entry.value = None

    _write_parquet_footer(path, data_before_footer, file_metadata)


def corrupt_data_page_offset_negative(path: str) -> None:
    """Rewrite `path` so that the first column chunk's `data_page_offset` is
    negative (-1).

    Produces a structurally valid footer whose only defect is an adversarial
    offset, so the reader can be asserted to reject it with a controlled,
    file-attributed error (hardwood-hq/hardwood#604) instead of letting the
    negative value reach a buffer slice downstream.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    if not file_metadata.row_groups or not file_metadata.row_groups[0].columns:
        raise ValueError(f"{path} has no column chunk to corrupt")
    meta_data = file_metadata.row_groups[0].columns[0].meta_data
    if meta_data is None:
        raise ValueError(f"{path} first column chunk has no inline ColumnMetaData")
    meta_data.data_page_offset = -1

    _write_parquet_footer(path, data_before_footer, file_metadata)


def falsify_int64_row_group_minmax(path: str, column_name: str, row_group_index: int,
                                   fake_min: int, fake_max: int) -> None:
    """Rewrite `path` so the named INT64 column's statistics in one row group
    advertise a `[fake_min, fake_max]` range that excludes values the column
    actually holds.

    Models a writer that emitted wrong min/max: a reader trusting the footer
    prunes the row group for a predicate the real data satisfies, silently
    dropping matching rows. The metadata-filtering opt-out
    (hardwood-hq/hardwood#797) must recover the correct rows by ignoring these
    statistics and evaluating every row. The range stays internally consistent
    (`fake_min <= fake_max`) so the reader trusts it rather than refusing it as
    malformed.
    """
    if fake_min > fake_max:
        raise ValueError(f"fake_min {fake_min} must not exceed fake_max {fake_max}")

    data_before_footer, file_metadata = _read_parquet_footer(path)

    if row_group_index >= len(file_metadata.row_groups):
        raise ValueError(f"{path} has no row group at index {row_group_index}")
    columns = file_metadata.row_groups[row_group_index].columns
    chunk = next((c for c in columns
                  if c.meta_data is not None and c.meta_data.path_in_schema == [column_name]), None)
    if chunk is None:
        raise ValueError(f"Column {column_name!r} not found in row group {row_group_index} of {path}")
    stats = chunk.meta_data.statistics
    if stats is None:
        raise ValueError(f"Column {column_name!r} in row group {row_group_index} of {path} "
                         "has no statistics to falsify")

    encoded_min = struct.pack('<q', fake_min)
    encoded_max = struct.pack('<q', fake_max)
    # Overwrite both the preferred (min_value/max_value) and deprecated (min/max)
    # fields where present, so the lie holds whichever a reader consults.
    stats.min_value = encoded_min
    stats.max_value = encoded_max
    if stats.min is not None:
        stats.min = encoded_min
    if stats.max is not None:
        stats.max = encoded_max
    stats.is_min_value_exact = True
    stats.is_max_value_exact = True

    _write_parquet_footer(path, data_before_footer, file_metadata)


def set_row_group_min_max(path: str, column_name: str, row_group_index: int,
                          min_value: bytes, max_value: bytes, null_count: int = None) -> None:
    """Rewrite `path` so the statistics of the column at dotted path `column_name`
    in one row group record `min_value` and `max_value`, and `null_count` where
    given, adding the statistics where the writer wrote none.

    Supplies bounds PyArrow does not write, such as bounds on an `INT96`
    column. The values are stored as given, already encoded as the column's
    plain bytes.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    if row_group_index >= len(file_metadata.row_groups):
        raise ValueError(f"{path} has no row group at index {row_group_index}")
    columns = file_metadata.row_groups[row_group_index].columns
    chunk = next((c for c in columns
                  if c.meta_data is not None and c.meta_data.path_in_schema == column_name.split('.')), None)
    if chunk is None:
        raise ValueError(f"Column {column_name!r} not found in row group {row_group_index} of {path}")
    if chunk.meta_data.statistics is None:
        chunk.meta_data.statistics = _parquet.Statistics()
    stats = chunk.meta_data.statistics
    stats.min_value = min_value
    stats.max_value = max_value
    stats.is_min_value_exact = True
    stats.is_max_value_exact = True
    if null_count is not None:
        stats.null_count = null_count

    _write_parquet_footer(path, data_before_footer, file_metadata)


def set_column_order(path: str, leaf_path, order: str) -> None:
    """Rewrite `path` so the `column_orders` entry of the leaf at `leaf_path`
    (a list of names) is the union member `order`: `TYPE_ORDER`,
    `IEEE_754_TOTAL_ORDER` or `INT96_TIMESTAMP_ORDER`.

    Every other leaf keeps its entry; a file without `column_orders` gets the
    type-defined order on every other leaf.
    """
    members = {
        'TYPE_ORDER': lambda: _parquet.ColumnOrder(TYPE_ORDER=_parquet.TypeDefinedOrder()),
        'IEEE_754_TOTAL_ORDER': lambda: _parquet.ColumnOrder(IEEE_754_TOTAL_ORDER=_parquet.IEEE754TotalOrder()),
        'INT96_TIMESTAMP_ORDER': lambda: _parquet.ColumnOrder(INT96_TIMESTAMP_ORDER=_parquet.Int96TimestampOrder()),
    }
    if order not in members:
        raise ValueError(f"Unknown column order {order!r}")
    data_before_footer, file_metadata = _read_parquet_footer(path)

    leaves = [c.meta_data.path_in_schema for c in file_metadata.row_groups[0].columns]
    if list(leaf_path) not in leaves:
        raise ValueError(f"{path} has no leaf column {'.'.join(leaf_path)}")
    if file_metadata.column_orders is None:
        file_metadata.column_orders = [members['TYPE_ORDER']() for _ in leaves]
    file_metadata.column_orders[leaves.index(list(leaf_path))] = members[order]()

    _write_parquet_footer(path, data_before_footer, file_metadata)


def drop_dictionary_page_offset(path: str, column_name: str) -> None:
    """Rewrite `path` so the column chunk at dotted path `column_name` omits
    `dictionary_page_offset`, with `data_page_offset` naming the dictionary page at the
    chunk start rather than the first data page.

    The field is optional in parquet.thrift and real writers omit it: parquet-mr 1.12
    does (see alltypes_tiny_pages.parquet in apache/parquet-testing), as did Trino before
    427 (trinodb/trino#19032). PyArrow always writes it, so the shape cannot be produced
    by writing alone. It is a footer-only change — every page stays byte-for-byte where
    PyArrow put it — so the file still reads correctly for a reader that falls back to the
    first data page offset, the way parquet-java's ColumnChunkMetaData.getStartingPos()
    does.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    patched = 0
    for row_group in file_metadata.row_groups:
        for column in row_group.columns:
            meta_data = column.meta_data
            if meta_data is None or '.'.join(meta_data.path_in_schema) != column_name:
                continue
            if meta_data.dictionary_page_offset is None:
                raise ValueError(
                    f"{path} column '{column_name}' has no dictionary_page_offset to make implicit")
            meta_data.data_page_offset = meta_data.dictionary_page_offset
            meta_data.dictionary_page_offset = None
            patched += 1

    if patched == 0:
        raise ValueError(f"{path} has no column chunk named '{column_name}'")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def relabel_codec_as_lzo(path: str, column_name: str) -> None:
    """Rewrite `path` so the uncompressed column chunk at dotted path `column_name` declares
    the LZO codec.

    No maintained writer emits LZO and PyArrow cannot, so the codec is relabelled in the footer.
    The pages stay byte-for-byte as written; a reader that does not implement LZO refuses the
    chunk before it looks at them.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    patched = 0
    for row_group in file_metadata.row_groups:
        for column in row_group.columns:
            meta_data = column.meta_data
            if meta_data is None or '.'.join(meta_data.path_in_schema) != column_name:
                continue
            if meta_data.codec != _parquet.CompressionCodec.UNCOMPRESSED:
                raise ValueError(f"{path} column '{column_name}' is compressed")
            meta_data.codec = _parquet.CompressionCodec.LZO
            patched += 1

    if patched == 0:
        raise ValueError(f"{path} has no column chunk named '{column_name}'")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def drop_page_index(path: str, column_name: str) -> None:
    """Rewrite `path` so the column chunk at dotted path `column_name` carries no Page Index:
    its `offset_index_offset`, `offset_index_length`, `column_index_offset` and
    `column_index_length` are cleared.

    PyArrow writes the Page Index for every column or for none, so a file mixing indexed and
    unindexed columns cannot be produced by writing alone. The index bytes stay in the file,
    unreferenced; every page stays where PyArrow put it.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    patched = 0
    for row_group in file_metadata.row_groups:
        for column in row_group.columns:
            meta_data = column.meta_data
            if meta_data is None or '.'.join(meta_data.path_in_schema) != column_name:
                continue
            if column.offset_index_offset is None:
                raise ValueError(f"{path} column '{column_name}' has no Page Index to drop")
            column.offset_index_offset = None
            column.offset_index_length = None
            column.column_index_offset = None
            column.column_index_length = None
            patched += 1

    if patched == 0:
        raise ValueError(f"{path} has no column chunk named '{column_name}'")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def misplace_dictionary_page_offset(path: str, column_name: str) -> None:
    """Rewrite `path` so the named column chunk declares its dictionary page one byte past its
    first data page, with `data_page_offset` naming the chunk start.

    A dictionary page lies ahead of the data pages that need it, so this footer is malformed,
    and a reader has to reject it rather than guess where the dictionary is. The pages stay
    byte-for-byte where PyArrow put them, and the page index still lists the real data pages.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    patched = 0
    for row_group in file_metadata.row_groups:
        for column in row_group.columns:
            meta_data = column.meta_data
            if meta_data is None or meta_data.path_in_schema != [column_name]:
                continue
            if meta_data.dictionary_page_offset is None:
                raise ValueError(f"{path} column '{column_name}' has no dictionary page to misplace")
            first_data_page = meta_data.data_page_offset
            meta_data.data_page_offset = meta_data.dictionary_page_offset
            meta_data.dictionary_page_offset = first_data_page + 1
            patched += 1

    if patched == 0:
        raise ValueError(f"{path} has no column chunk named '{column_name}'")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def understate_data_page_offset(path: str, column_path: str) -> None:
    """Rewrite `path` so the column chunk at dotted `column_path` states a `data_page_offset`
    that leaves out the dictionary page's header, pointing into the dictionary page body.

    DuckDB wrote this shape before duckdb/duckdb#10829. A reader that walks the chunk from its
    start and steps over the dictionary page by the page's own header reads it correctly; one
    that parses a page header at `data_page_offset` reads dictionary bytes instead. It is a
    footer-only change: every page stays byte-for-byte where PyArrow put it.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    patched = 0
    for row_group in file_metadata.row_groups:
        for column in row_group.columns:
            meta_data = column.meta_data
            if meta_data is None or '.'.join(meta_data.path_in_schema) != column_path:
                continue
            dictionary_offset = meta_data.dictionary_page_offset
            if dictionary_offset is None:
                raise ValueError(f"{path} column '{column_path}' has no dictionary page")
            meta_data.data_page_offset -= _dictionary_header_length(data_before_footer, dictionary_offset)
            patched += 1

    if patched == 0:
        raise ValueError(f"{path} has no column chunk named '{column_path}'")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def _dictionary_header_length(data: bytes, offset: int) -> int:
    """Length in bytes of the dictionary page header at `offset` in `data`."""
    header = _parquet.PageHeader()
    header.read(TCompactProtocolFactory().get_protocol(TMemoryBuffer(data[offset:offset + 1024])))
    if header.type != _parquet.PageType.DICTIONARY_PAGE:
        raise ValueError(f"no dictionary page header at offset {offset}")
    out = TMemoryBuffer()
    header.write(TCompactProtocolFactory().get_protocol(out))
    encoded = out.getvalue()
    if data[offset:offset + len(encoded)] != encoded:
        raise ValueError(f"dictionary page header at offset {offset} holds a field the embedded IDL does not model")
    return len(encoded)


def recut_v1_pages(path: str, column_path: str, max_rep: int, max_def: int,
                   levels_per_page: int) -> None:
    """Rewrite `path` so the column chunk at dotted `column_path` is cut into V1 data pages of
    `levels_per_page` level positions each, wherever records fall.

    PyArrow ends every page at a record boundary. Writers that do not, such as parquet-mr
    before 1.11, produce pages whose first repetition level is not `0`: the page begins
    inside the previous page's last record. The chunk must be the file's last column chunk,
    uncompressed, `PLAIN`, with no dictionary page, no page index and no page statistics, so
    nothing outside it moves and nothing inside it describes the old cut.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    if len(file_metadata.row_groups) != 1:
        raise ValueError(f"{path} must have exactly one row group")
    row_group = file_metadata.row_groups[0]
    chunk = row_group.columns[-1]
    meta_data = chunk.meta_data
    if '.'.join(meta_data.path_in_schema) != column_path:
        raise ValueError(f"{path}: '{column_path}' is not the last column chunk")
    if meta_data.codec != _parquet.CompressionCodec.UNCOMPRESSED or meta_data.dictionary_page_offset is not None:
        raise ValueError(f"{path}: '{column_path}' must be uncompressed and without a dictionary page")
    if chunk.offset_index_offset is not None or chunk.column_index_offset is not None:
        raise ValueError(f"{path}: '{column_path}' must have no page index")

    start = meta_data.data_page_offset
    end = start + meta_data.total_compressed_size
    if end != len(data_before_footer):
        raise ValueError(f"{path}: '{column_path}' is not followed directly by the footer")

    rep_width = max_rep.bit_length()
    def_width = max_def.bit_length()
    reps, defs, values = [], [], []
    offset = start
    while offset < end:
        header, header_length = _read_page_header(data_before_footer, offset)
        if header.type != _parquet.PageType.DATA_PAGE or _has_statistics(header.data_page_header.statistics):
            raise ValueError(f"{path}: '{column_path}' must hold V1 data pages without statistics")
        if header.data_page_header.encoding != _parquet.Encoding.PLAIN:
            raise ValueError(f"{path}: '{column_path}' must be PLAIN encoded")
        body = data_before_footer[offset + header_length:offset + header_length + header.compressed_page_size]
        count = header.data_page_header.num_values
        position = 0
        page_reps, position = _read_level_section(body, position, rep_width, count)
        page_defs, position = _read_level_section(body, position, def_width, count)
        present = sum(1 for d in page_defs if d == max_def)
        values.extend(_read_plain_values(meta_data.type, body, position, present))
        reps.extend(page_reps)
        defs.extend(page_defs)
        offset += header_length + header.compressed_page_size

    if len(reps) != meta_data.num_values:
        raise ValueError(f"{path}: '{column_path}' decoded {len(reps)} levels, metadata says {meta_data.num_values}")

    pages = bytearray()
    page_count = 0
    value_index = 0
    for first in range(0, len(reps), levels_per_page):
        page_reps = reps[first:first + levels_per_page]
        page_defs = defs[first:first + levels_per_page]
        present = sum(1 for d in page_defs if d == max_def)
        body = (_level_section(page_reps, rep_width) + _level_section(page_defs, def_width)
                + b''.join(values[value_index:value_index + present]))
        value_index += present
        header = _parquet.PageHeader(
            type=_parquet.PageType.DATA_PAGE,
            uncompressed_page_size=len(body),
            compressed_page_size=len(body),
            data_page_header=_parquet.DataPageHeader(
                num_values=len(page_reps),
                encoding=_parquet.Encoding.PLAIN,
                definition_level_encoding=_parquet.Encoding.RLE,
                repetition_level_encoding=_parquet.Encoding.RLE))
        out = TMemoryBuffer()
        header.write(TCompactProtocolFactory().get_protocol(out))
        pages += out.getvalue() + body
        page_count += 1

    growth = len(pages) - (end - start)
    meta_data.total_compressed_size = len(pages)
    meta_data.total_uncompressed_size = len(pages)
    meta_data.encoding_stats = [_parquet.PageEncodingStats(
        page_type=_parquet.PageType.DATA_PAGE, encoding=_parquet.Encoding.PLAIN, count=page_count)]
    row_group.total_byte_size += growth
    if row_group.total_compressed_size is not None:
        row_group.total_compressed_size += growth

    _write_parquet_footer(path, data_before_footer[:start] + bytes(pages), file_metadata)


def _has_statistics(statistics) -> bool:
    """Whether `statistics` states anything; PyArrow writes an empty struct when told not to
    write statistics."""
    return statistics is not None and any(value is not None for value in vars(statistics).values())


def _read_page_header(data: bytes, offset: int):
    """The page header at `offset` in `data` and its length in bytes."""
    buffer = TMemoryBuffer(data[offset:offset + 1024])
    header = _parquet.PageHeader()
    header.read(TCompactProtocolFactory().get_protocol(buffer))
    out = TMemoryBuffer()
    header.write(TCompactProtocolFactory().get_protocol(out))
    encoded = out.getvalue()
    if data[offset:offset + len(encoded)] != encoded:
        raise ValueError(f"page header at offset {offset} holds a field the embedded IDL does not model")
    return header, len(encoded)


def _read_level_section(body: bytes, position: int, bit_width: int, count: int):
    """Decodes a V1 level section (a 4-byte length, then RLE/bit-packed hybrid runs) at
    `position`; a zero `bit_width` has no section and every level is `0`."""
    if bit_width == 0:
        return [0] * count, position
    length = struct.unpack_from('<I', body, position)[0]
    position += 4
    section_end = position + length
    levels = []
    byte_width = (bit_width + 7) // 8
    while len(levels) < count:
        header, position = _read_varint(body, position)
        if header & 1:
            groups = header >> 1
            packed = body[position:position + groups * bit_width]
            position += groups * bit_width
            bits = int.from_bytes(packed, 'little')
            for i in range(groups * 8):
                levels.append((bits >> (i * bit_width)) & ((1 << bit_width) - 1))
        else:
            value = int.from_bytes(body[position:position + byte_width], 'little')
            position += byte_width
            levels.extend([value] * (header >> 1))
    if position > section_end:
        raise ValueError("level section overruns its length")
    return levels[:count], section_end


def _level_section(levels, bit_width: int) -> bytes:
    """Encodes `levels` as a V1 level section of RLE runs; empty for a zero `bit_width`."""
    if bit_width == 0:
        return b''
    byte_width = (bit_width + 7) // 8
    runs = bytearray()
    i = 0
    while i < len(levels):
        j = i
        while j < len(levels) and levels[j] == levels[i]:
            j += 1
        runs += _varint((j - i) << 1) + levels[i].to_bytes(byte_width, 'little')
        i = j
    return struct.pack('<I', len(runs)) + bytes(runs)


_PLAIN_WIDTHS = {
    _parquet.Type.INT32: 4,
    _parquet.Type.INT64: 8,
    _parquet.Type.FLOAT: 4,
    _parquet.Type.DOUBLE: 8,
}


def _read_plain_values(physical_type, body: bytes, position: int, count: int):
    """Splits `count` PLAIN values at `position` into their encoded bytes, one item per value."""
    width = _PLAIN_WIDTHS.get(physical_type)
    if width is not None:
        return [body[position + i * width:position + (i + 1) * width] for i in range(count)]
    if physical_type != _parquet.Type.BYTE_ARRAY:
        raise ValueError(f"only BYTE_ARRAY and fixed-width numeric values are supported, not type {physical_type}")
    values = []
    for _ in range(count):
        length = struct.unpack_from('<I', body, position)[0]
        values.append(body[position:position + 4 + length])
        position += 4 + length
    return values


def _read_varint(data: bytes, position: int):
    result = 0
    shift = 0
    while True:
        byte = data[position]
        position += 1
        result |= (byte & 0x7F) << shift
        if byte < 0x80:
            return result, position
        shift += 7


def _varint(value: int) -> bytes:
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def drop_encoding_stats(path: str, column_name: str) -> None:
    """Rewrite `path` so the named column chunk omits `encoding_stats`.

    The field is optional in parquet.thrift, and without it a reader cannot establish
    that a chunk's dictionary covers all of its values — a writer may fall back to plain
    pages once the dictionary grows too large, leaving a dictionary describing only a
    prefix. Chunks in this shape are therefore ineligible for dictionary predicate
    push-down. PyArrow always writes the field, so the shape cannot be produced by
    writing alone.

    It is a footer-only change — every page stays byte-for-byte where PyArrow put it, and
    the dictionary pages are still present and still used by the read path — so a file
    patched this way differs from its unpatched twin in exactly one respect: whether
    push-down is eligible.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    patched = 0
    for row_group in file_metadata.row_groups:
        for column in row_group.columns:
            meta_data = column.meta_data
            if meta_data is None or meta_data.path_in_schema != [column_name]:
                continue
            if not meta_data.encoding_stats:
                raise ValueError(
                    f"{path} column '{column_name}' has no encoding_stats to drop")
            meta_data.encoding_stats = None
            patched += 1

    if patched == 0:
        raise ValueError(f"{path} has no column chunk named '{column_name}'")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_column_as_bson(path: str, column_name: str) -> None:
    """Rewrite `path` so that the named column carries the BSON logical type."""
    data_before_footer, file_metadata = _read_parquet_footer(path)

    matched = False
    for el in file_metadata.schema:
        if el.name == column_name:
            el.converted_type = _parquet.ConvertedType.BSON
            el.logicalType = _parquet.LogicalType(BSON=_parquet.BsonType())
            matched = True
            break
    if not matched:
        raise ValueError(f"Column {column_name!r} not found in {path}")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_group_as_variant(path: str, group_name: str, spec_version: int = 1) -> None:
    """Rewrite `path` so that the named *group* SchemaElement carries the
    Variant logical type annotation (`LogicalType.VARIANT(specification_version=spec_version)`).

    The group must already exist in the schema with the expected children
    (`metadata`, `value`, and optionally `typed_value`); this helper only
    stamps the annotation — it does not restructure the schema.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    matched = False
    for el in file_metadata.schema:
        if el.name == group_name and el.num_children is not None:
            el.logicalType = _parquet.LogicalType(
                VARIANT=_parquet.VariantType(specification_version=spec_version))
            matched = True
            break
    if not matched:
        raise ValueError(f"Group {group_name!r} not found in {path}")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def _find_schema_element_by_path(file_metadata, name_path):
    """Find a SchemaElement in `file_metadata.schema` by hierarchical name path.

    The schema is a depth-first flat list; each non-leaf carries `num_children`.
    `name_path` is a list like `['intervals', 'list', 'element']`. Returns the
    matching SchemaElement, raising if no path matches uniquely.
    """
    elements = file_metadata.schema

    def _walk(start, depth):
        if depth == len(name_path):
            return start, None  # not used
        target = name_path[depth]
        i = start + 1  # children begin right after the parent
        children_remaining = elements[start].num_children or 0
        while children_remaining > 0:
            child = elements[i]
            if child.name == target:
                if depth == len(name_path) - 1:
                    return i, child
                return _walk(i, depth + 1)
            # skip subtree under `child`
            i = _skip_subtree(i)
            children_remaining -= 1
        raise ValueError(f"Path segment {target!r} not found at depth {depth}")

    def _skip_subtree(idx):
        nc = elements[idx].num_children or 0
        idx += 1
        for _ in range(nc):
            idx = _skip_subtree(idx)
        return idx

    _, found = _walk(0, 0)
    if found is None:
        raise ValueError(f"Path {name_path!r} did not resolve to a leaf")
    return found


def annotate_element_at_path_as_interval(path: str, name_path) -> None:
    """Annotate the SchemaElement at `name_path` (excluding the root) as INTERVAL, as parquet-java
    does: `converted_type=INTERVAL` beside the LogicalType union's UNKNOWN member."""
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(UNKNOWN=_parquet.NullType())
    el.converted_type = 21  # ConvertedType.INTERVAL
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_time(path: str, name_path, *,
                                     unit: str = "MILLIS", is_adjusted_to_utc: bool = True) -> None:
    """Annotate the SchemaElement at `name_path` as TIME with the given unit."""
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    time_unit = {
        "MILLIS": _parquet.TimeUnit(MILLIS=_parquet.MilliSeconds()),
        "MICROS": _parquet.TimeUnit(MICROS=_parquet.MicroSeconds()),
        "NANOS": _parquet.TimeUnit(NANOS=_parquet.NanoSeconds()),
    }[unit]
    el.logicalType = _parquet.LogicalType(
        TIME=_parquet.TimeType(isAdjustedToUTC=is_adjusted_to_utc, unit=time_unit))
    if unit == "MILLIS":
        el.converted_type = _parquet.ConvertedType.TIME_MILLIS
    elif unit == "MICROS":
        el.converted_type = _parquet.ConvertedType.TIME_MICROS
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_timestamp(path: str, name_path, *,
                                          unit: str = "NANOS", is_adjusted_to_utc: bool = True) -> None:
    """Annotate the SchemaElement at `name_path` as TIMESTAMP with the given unit.

    For the `FIXED_LEN_BYTE_ARRAY(12)` carrier, which holds a signed two's complement
    little-endian count of `unit` since the epoch and which PyArrow does not write: the
    column is written as `pa.binary(12)` and annotated here. No `converted_type` is set,
    since `TIMESTAMP_MILLIS` / `TIMESTAMP_MICROS` annotate an INT64 only.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    time_unit = {
        "MILLIS": _parquet.TimeUnit(MILLIS=_parquet.MilliSeconds()),
        "MICROS": _parquet.TimeUnit(MICROS=_parquet.MicroSeconds()),
        "NANOS": _parquet.TimeUnit(NANOS=_parquet.NanoSeconds()),
    }[unit]
    el.logicalType = _parquet.LogicalType(
        TIMESTAMP=_parquet.TimestampType(isAdjustedToUTC=is_adjusted_to_utc, unit=time_unit))
    el.converted_type = None
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_json(path: str, name_path) -> None:
    """Annotate the SchemaElement at `name_path` as JSON (BYTE_ARRAY payload)."""
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(JSON=_parquet.JsonType())
    el.converted_type = _parquet.ConvertedType.JSON
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_enum(path: str, name_path) -> None:
    """Annotate the SchemaElement at `name_path` as ENUM (BYTE_ARRAY payload).

    PyArrow has no ENUM emitter; the underlying column must be written as
    `pa.binary()` and post-annotated here.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(ENUM=_parquet.EnumType())
    el.converted_type = _parquet.ConvertedType.ENUM
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_group_at_path_as_variant(path: str, name_path, spec_version: int = 1) -> None:
    """Annotate the group SchemaElement at `name_path` as VARIANT.

    Sibling of `annotate_group_as_variant` for variants nested inside a
    list element or map value, where the target group can't be located
    by a flat name search and must be walked via the schema's parent
    chain. The group must already exist with the expected `metadata` /
    `value` children — this helper only stamps the annotation.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    if el.num_children is None:
        raise ValueError(f"Path {name_path!r} resolves to a leaf, expected a group")
    el.logicalType = _parquet.LogicalType(
        VARIANT=_parquet.VariantType(specification_version=spec_version))
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_group_at_path(path: str, name_path, *, converted_type: str = None,
                           logical_type: str = None) -> None:
    """Set the annotation of the group SchemaElement at `name_path` in place.

    `converted_type` names a `ConvertedType` member (e.g. `'MAP_KEY_VALUE'`),
    `logical_type` a group logical type (`'LIST'` or `'MAP'`); either may be
    `None`, which clears that field. Only the annotation changes, so the
    group's levels, the column paths and the data pages stay valid.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    if el.num_children is None:
        raise ValueError(f"Path {name_path!r} resolves to a leaf, expected a group")
    el.converted_type = (getattr(_parquet.ConvertedType, converted_type)
                         if converted_type is not None else None)
    logical_types = {
        None: None,
        'LIST': lambda: _parquet.LogicalType(LIST=_parquet.ListType()),
        'MAP': lambda: _parquet.LogicalType(MAP=_parquet.MapType()),
    }
    factory = logical_types[logical_type]
    el.logicalType = factory() if factory is not None else None
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_group_at_path_as_finite_vector(path: str, name_path, num_elements: int,
                                            converted_type: bool = True) -> None:
    """Annotate the LIST group SchemaElement at `name_path` as FINITE_VECTOR(num_elements).

    PyArrow writes a fixed-size list as a three-level LIST; this stamps the
    union member beside the `LIST` converted type the format asks writers to
    keep, or, with `converted_type=False`, clears that converted type, as a
    writer that does not follow the format would. Only the annotations change,
    so the levels and pages stay valid.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    if el.num_children is None:
        raise ValueError(f"Path {name_path!r} resolves to a leaf, expected a group")
    el.converted_type = _parquet.ConvertedType.LIST if converted_type else None
    el.logicalType = _parquet.LogicalType(
        FINITE_VECTOR=_parquet.FiniteVectorType(num_elements=num_elements))
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_float16(path: str, name_path) -> None:
    """Annotate the SchemaElement at `name_path` as FLOAT16 (FLBA(2) payload).

    PyArrow has no native FLOAT16 emitter; the underlying column must be
    written as `pa.binary(2)` and post-annotated here.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(FLOAT16=_parquet.Float16Type())
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_geometry(path: str, name_path) -> None:
    """Annotate the SchemaElement at `name_path` as GEOMETRY (BYTE_ARRAY WKB payload, default CRS).

    PyArrow writes WKB as plain `pa.binary()`; the column is post-annotated here. No geospatial
    statistics are added.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(GEOMETRY=_parquet.GeometryType())
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_int(path: str, name_path, *, bit_width: int, is_signed: bool) -> None:
    """Annotate the SchemaElement at `name_path` as INT(bit_width, is_signed), without checking
    that the values the column stores fit the annotation."""
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(INTEGER=_parquet.IntType(bitWidth=bit_width, isSigned=is_signed))
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_uuid(path: str, name_path) -> None:
    """Annotate the SchemaElement at `name_path` as UUID (FLBA(16) payload).

    PyArrow writes its own `uuid()` extension type as plain `FIXED_LEN_BYTE_ARRAY(16)`
    with no Parquet annotation, so the underlying column must be written as
    `pa.binary(16)` and post-annotated here.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(UUID=_parquet.UUIDType())
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_element_at_path_as_decimal(path: str, name_path, *,
                                        precision: int, scale: int) -> None:
    """Annotate the SchemaElement at `name_path` as DECIMAL(precision, scale)."""
    data_before_footer, file_metadata = _read_parquet_footer(path)
    el = _find_schema_element_by_path(file_metadata, list(name_path))
    el.logicalType = _parquet.LogicalType(
        DECIMAL=_parquet.DecimalType(scale=scale, precision=precision))
    el.converted_type = _parquet.ConvertedType.DECIMAL
    el.scale = scale
    el.precision = precision
    _write_parquet_footer(path, data_before_footer, file_metadata)


def annotate_column_as_interval(path: str, column_name: str, *, form: str = 'parquet-java') -> None:
    """Rewrite `path` so that the named FIXED_LEN_BYTE_ARRAY(12) column carries the INTERVAL annotation.

    `form` selects the footer:

    - `'converted'` writes only the legacy `converted_type=INTERVAL` (value 21) and clears any
      `logicalType`, as writers predating the `LogicalType` union do.
    - `'parquet-java'` writes `converted_type=INTERVAL` beside the union's `UNKNOWN` member
      (field 11), as parquet-java 1.11 and later do.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    matched = False
    for el in file_metadata.schema:
        if el.name == column_name:
            if form == 'converted':
                el.logicalType = None
                el.converted_type = 21  # ConvertedType.INTERVAL
            elif form == 'parquet-java':
                el.logicalType = _parquet.LogicalType(UNKNOWN=_parquet.NullType())
                el.converted_type = 21  # ConvertedType.INTERVAL
            else:
                raise ValueError(f"Unknown INTERVAL annotation form {form!r}")
            matched = True
            break
    if not matched:
        raise ValueError(f"Column {column_name!r} not found in {path}")

    _write_parquet_footer(path, data_before_footer, file_metadata)


def _find_outer_group(file_metadata, field_name: str):
    """Return the SchemaElement for the top-level group named `field_name`."""
    for el in file_metadata.schema:
        if el.name == field_name and el.num_children is not None:
            return el
    raise ValueError(f"Top-level group '{field_name}' not found in schema")


def strip_converted_type(src: str, dst: str, field_name: str) -> None:
    """Copy `src` to `dst`, removing `converted_type` from the outer group for `field_name`.

    The result carries only `logicalType` (modern-only annotation), which is the
    case a reader must handle when the writer omits the legacy annotation.

    PyArrow 24.0.0 (pinned in `requirements.txt`) does not emit
    `MAP_KEY_VALUE` on the inner `key_value` group, so for MAP fixtures only
    the outer group's `converted_type` needs clearing for the result to be
    fully modern-only end-to-end.
    """
    shutil.copy2(src, dst)
    data, md = _read_parquet_footer(dst)
    el = _find_outer_group(md, field_name)
    el.converted_type = None
    _write_parquet_footer(dst, data, md)


def collapse_list_to_unannotated_repeated(src: str, dst: str, field_path: str) -> None:
    """Copy `src` to `dst`, rewriting a three-level required `LIST` of required
    primitive elements into a bare unannotated `REPEATED` field.

    Models the legacy encoding the Parquet spec defines as "a repeated field that
    is neither contained by a LIST- or MAP-annotated group nor annotated by LIST
    or MAP", which a reader must interpret as a required list of required
    elements
    (https://parquet.apache.org/docs/file-format/types/logicaltypes/#nested-types).
    PyArrow always annotates lists, so the unannotated form is produced here by
    footer surgery.

    Only the footer schema is restructured; the data pages are left byte for
    byte unchanged. A required list of required elements and a bare repeated
    field share the same maximum definition and repetition levels, so
    the encoded level streams are already correct against the collapsed
    single-leaf schema. The three nodes — the LIST group at `field_path`, its
    repeated child group, and the element leaf — are replaced by a single
    `REPEATED` primitive of the LIST group's name carrying the element's
    physical type.

    `field_path` is dot-separated, so the LIST group may sit below enclosing
    groups (e.g. `outer.inner`); those groups are left untouched.
    """
    shutil.copy2(src, dst)
    data, md = _read_parquet_footer(dst)

    names = field_path.split('.')
    outer_idx = _find_schema_element_index(md.schema, names)
    if outer_idx is None or md.schema[outer_idx].num_children is None:
        raise ValueError(f"Group '{field_path}' not found in schema")
    field_name = names[-1]

    repeated_group = md.schema[outer_idx + 1]
    element = md.schema[outer_idx + 2]
    if repeated_group.num_children is None or element.type is None:
        raise ValueError(
            f"'{field_name}' is not a three-level list of a primitive element")

    element.name = field_name
    element.repetition_type = _parquet.FieldRepetitionType.REPEATED
    md.schema = md.schema[:outer_idx] + [element] + md.schema[outer_idx + 3:]

    for row_group in md.row_groups:
        for column in row_group.columns:
            if column.meta_data.path_in_schema[:len(names)] == names:
                column.meta_data.path_in_schema = names

    _write_parquet_footer(dst, data, md)


def collapse_list_of_lists_to_legacy_two_level(src: str, dst: str, list_name: str,
                                               element_name: str, leaf_name: str) -> None:
    """Copy `src` to `dst`, rewriting a modern `list<list<primitive>>` into the
    legacy two-level encoding whose outer element is itself a repeated group.

    Exercises the LIST backward-compatibility rule that a repeated group with a
    single field that is *itself* repeated is the element type (a list whose
    element is a list), rather than a synthetic single-field wrapper to be
    unwrapped
    (https://parquet.apache.org/docs/file-format/types/logicaltypes/#backward-compatibility-rules).

    PyArrow emits the fully-annotated three-level-per-level form:

        optional group <list_name> (LIST) { repeated group list {
            required group element (LIST) { repeated group list {
                required <primitive> element }}}}

    which is rewritten to:

        optional group <list_name> (LIST) {
            repeated group <element_name> { repeated <primitive> <leaf_name> }}

    Only the footer schema is restructured; the leaf level streams are unchanged
    because the dropped intermediates are `required`/synthetic and contribute no
    definition or repetition levels (both forms have leaf max def 3, max rep 2).
    """
    shutil.copy2(src, dst)
    data, md = _read_parquet_footer(dst)

    outer_idx = None
    for i, el in enumerate(md.schema):
        if el.name == list_name and el.num_children is not None:
            outer_idx = i
            break
    if outer_idx is None:
        raise ValueError(f"Top-level group '{list_name}' not found in schema")

    # Depth-first layout under the outer LIST group:
    #   [outer] [list] [element(LIST)] [list] [leaf]
    middle = md.schema[outer_idx + 2]
    leaf = md.schema[outer_idx + 4]
    if middle.num_children is None or leaf.type is None:
        raise ValueError(f"'{list_name}' is not a list<list<primitive>>")

    middle.name = element_name
    middle.repetition_type = _parquet.FieldRepetitionType.REPEATED
    middle.converted_type = None
    middle.logicalType = None
    middle.num_children = 1

    leaf.name = leaf_name
    leaf.repetition_type = _parquet.FieldRepetitionType.REPEATED

    md.schema = md.schema[:outer_idx + 1] + [middle, leaf] + md.schema[outer_idx + 5:]

    for row_group in md.row_groups:
        for column in row_group.columns:
            if column.meta_data.path_in_schema[0] == list_name:
                column.meta_data.path_in_schema = [list_name, element_name, leaf_name]

    _write_parquet_footer(dst, data, md)


def _find_schema_element_index(schema, names):
    """Return the index in the depth-first `schema` list of the element reached
    by following `names` from the root, or `None` if there is no such element."""
    def subtree_end(idx):
        # Index one past the last descendant of schema[idx].
        end = idx + 1
        for _ in range(schema[idx].num_children or 0):
            end = subtree_end(end)
        return end

    parent = 0
    for name in names:
        child = parent + 1
        found = None
        for _ in range(schema[parent].num_children or 0):
            if schema[child].name == name:
                found = child
                break
            child = subtree_end(child)
        if found is None:
            return None
        parent = found
    return parent


def collapse_list_of_structs_to_unannotated_repeated_group(src: str, dst: str,
                                                           field_path: str) -> None:
    """Copy `src` to `dst`, rewriting a three-level required `LIST` of required
    struct elements into a bare unannotated `REPEATED` group.

    Models the legacy encoding the Parquet spec defines as "a repeated field that
    is neither contained by a LIST- or MAP-annotated group nor annotated by LIST
    or MAP", which a reader must interpret as a required list of required
    elements — here the element is a group, so the field reads as a list of
    structs
    (https://parquet.apache.org/docs/file-format/types/logicaltypes/#nested-types).
    PyArrow always annotates lists, so the unannotated form is produced here by
    footer surgery.

    Only the footer schema is restructured; the data pages are left byte for
    byte unchanged. A required list of a required struct and a bare repeated
    group share the same maximum definition and repetition levels for every leaf
    (the dropped `LIST` outer group and `element` group are both `required` and
    contribute no levels), so the encoded level streams are already correct
    against the collapsed schema. The three structural nodes — the LIST group
    at `field_path`, its repeated `list` child, and the `element` group —
    collapse into a single `REPEATED` group of the LIST group's name that
    carries the struct's fields directly.

    `field_path` is dot-separated, so the LIST group may sit below enclosing
    groups (e.g. `s.bar`); those groups are left untouched.
    """
    shutil.copy2(src, dst)
    data, md = _read_parquet_footer(dst)

    names = field_path.split('.')
    outer_idx = _find_schema_element_index(md.schema, names)
    if outer_idx is None or md.schema[outer_idx].num_children is None:
        raise ValueError(f"Group '{field_path}' not found in schema")
    field_name = names[-1]

    # Depth-first layout under the outer LIST group:
    #   [outer] [list] [element(group)] [field...]
    outer = md.schema[outer_idx]
    repeated_group = md.schema[outer_idx + 1]
    element = md.schema[outer_idx + 2]
    if repeated_group.num_children is None or element.num_children is None:
        raise ValueError(
            f"'{field_name}' is not a three-level list of a struct element")

    outer.repetition_type = _parquet.FieldRepetitionType.REPEATED
    outer.converted_type = None
    outer.logicalType = None
    outer.num_children = element.num_children

    md.schema = md.schema[:outer_idx + 1] + md.schema[outer_idx + 3:]

    for row_group in md.row_groups:
        for column in row_group.columns:
            path = column.meta_data.path_in_schema
            if path[:len(names)] == names:
                # Drop the synthetic 'list' and 'element' path components.
                column.meta_data.path_in_schema = names + path[len(names) + 2:]

    _write_parquet_footer(dst, data, md)


def annotate_map_as_legacy_key_value(src: str, dst: str, field_name: str) -> None:
    """Copy `src` to `dst`, rewriting the MAP for `field_name` into the legacy
    MAP_KEY_VALUE-only encoding.

    The outer group loses every annotation and the inner repeated `key_value`
    group gains `converted_type=MAP_KEY_VALUE`, reproducing files from older
    parquet-mr / Hive / Impala writers that annotated only the inner group with
    no MAP annotation on the outer group. PyArrow 24.0.0 emits neither
    annotation on the inner group, so this helper supplies it directly.
    """
    shutil.copy2(src, dst)
    data, md = _read_parquet_footer(dst)
    elements = md.schema
    outer_idx = None
    for i, el in enumerate(elements):
        if el.name == field_name and el.num_children is not None:
            outer_idx = i
            break
    if outer_idx is None:
        raise ValueError(f"Top-level group '{field_name}' not found in schema")
    # In the standard MAP encoding the first child (immediately following the
    # outer group in the depth-first list) is the repeated key_value group.
    key_value = elements[outer_idx + 1]
    if key_value.num_children is None:
        raise ValueError(f"'{field_name}' first child is not a group")
    elements[outer_idx].converted_type = None
    elements[outer_idx].logicalType = None
    key_value.converted_type = _parquet.ConvertedType.MAP_KEY_VALUE
    _write_parquet_footer(dst, data, md)


def remove_map_value_field(src: str, dst: str, map_field_name: str) -> None:
    """Copy `src` to `dst`, removing the 'value' field from the key_value group
    of the named MAP field, and updating path_in_schema for the key.

    Simulates key-only MAPs (sets) permitted by the Parquet spec.
    """
    shutil.copy2(src, dst)
    data_before_footer, file_metadata = _read_parquet_footer(dst)

    # 1. Find the MAP element and its key_value child
    map_idx = -1
    for i, el in enumerate(file_metadata.schema):
        if el.name == map_field_name and el.num_children is not None:
            map_idx = i
            break
    if map_idx == -1:
        raise ValueError(f"MAP field {map_field_name!r} not found")

    kv_idx = map_idx + 1
    kv_el = file_metadata.schema[kv_idx]
    if kv_el.name != "key_value":
        # PyArrow might name it 'list' or 'map' depending on version/settings
        # but usually it's 'key_value' for standard maps.
        pass

    # 2. Find key and value children
    key_idx = kv_idx + 1
    # Check if it has 2 children
    if kv_el.num_children != 2:
        raise ValueError(f"Expected 2 children for key_value group, found {kv_el.num_children}")

    value_idx = -1
    # The value element is after the key and its subtree
    def _get_subtree_size(idx):
        size = 1
        nc = file_metadata.schema[idx].num_children or 0
        curr = idx + 1
        for _ in range(nc):
            subtree_size = _get_subtree_size(curr)
            size += subtree_size
            curr += subtree_size
        return size

    key_subtree_size = _get_subtree_size(key_idx)
    value_idx = key_idx + key_subtree_size

    # 3. Remove the value field from schema
    value_subtree_size = _get_subtree_size(value_idx)
    del file_metadata.schema[value_idx : value_idx + value_subtree_size]

    # 4. Update parent's num_children
    kv_el.num_children = 1

    # 5. Fix path_in_schema in ColumnMetaData
    # We need to find the column that corresponds to the 'value' field and remove it from row groups
    # and update the 'key' column path if necessary (though key path usually stays same).
    # Since we are removing a column, we must remove it from every RowGroup.

    # Identify the value column by its path
    # Assuming standard MAP structure: [map_field_name, "key_value", "value"]
    value_path = [map_field_name, kv_el.name, "value"]

    for rg in file_metadata.row_groups:
        new_columns = []
        for col in rg.columns:
            if col.meta_data.path_in_schema == value_path:
                continue
            new_columns.append(col)
        rg.columns = new_columns

    _write_parquet_footer(dst, data_before_footer, file_metadata)


def annotate_columns_as_legacy_converted_type(path: str, specs: dict) -> None:
    """Rewrite `path` so the named primitive columns carry only a legacy
    `converted_type` and no modern `logicalType`.

    Simulates files from writers predating the LogicalType union (parquet-mr,
    Hive, Impala, older Spark), which annotated primitives with `converted_type`
    alone. `specs` maps a column name to either a `ConvertedType` enum name
    (e.g. `"UTF8"`, `"TIMESTAMP_MILLIS"`) or, for DECIMAL, a `(name, scale,
    precision)` triple supplied as a dict `{"ct": "DECIMAL", "scale": 2,
    "precision": 18}`.
    """
    data_before_footer, file_metadata = _read_parquet_footer(path)

    remaining = dict(specs)
    for el in file_metadata.schema:
        spec = remaining.pop(el.name, None)
        if spec is None:
            continue
        if isinstance(spec, str):
            spec = {"ct": spec}
        el.logicalType = None
        el.converted_type = getattr(_parquet.ConvertedType, spec["ct"])
        if "scale" in spec:
            el.scale = spec["scale"]
        if "precision" in spec:
            el.precision = spec["precision"]

    if remaining:
        raise ValueError(f"Columns not found in {path}: {sorted(remaining)}")

    _write_parquet_footer(path, data_before_footer, file_metadata)
