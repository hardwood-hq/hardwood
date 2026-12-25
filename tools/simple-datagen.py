#
#  SPDX-License-Identifier: Apache-2.0
#
#  Copyright The original authors
#
#  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
#

import base64
import gzip
import numpy
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.parquet.encryption as pe
from datetime import datetime, date, time, timezone, timedelta
from decimal import Decimal
import uuid

import os
import shutil
from pathlib import Path

from parquet_annotators import (
    annotate_column_as_bson,
    annotate_group_as_variant,
    annotate_group_at_path,
    annotate_group_at_path_as_variant,
    annotate_group_at_path_as_finite_vector,
    annotate_column_as_interval,
    annotate_element_at_path_as_float16,
    annotate_element_at_path_as_geometry,
    annotate_element_at_path_as_int,
    annotate_element_at_path_as_interval,
    annotate_element_at_path_as_json,
    annotate_element_at_path_as_time,
    annotate_element_at_path_as_timestamp,
    annotate_element_at_path_as_decimal,
    annotate_element_at_path_as_enum,
    annotate_element_at_path_as_uuid,
    annotate_columns_as_legacy_converted_type,
    annotate_map_as_legacy_key_value,
    collapse_list_to_unannotated_repeated,
    collapse_list_of_structs_to_unannotated_repeated_group,
    collapse_list_of_lists_to_legacy_two_level,
    clear_key_value_metadata_value,
    strip_converted_type,
    corrupt_data_page_offset_negative,
    falsify_int64_row_group_minmax,
    set_row_group_min_max,
    set_column_order,
    remove_map_value_field,
    drop_dictionary_page_offset,
    drop_page_index,
    misplace_dictionary_page_offset,
    understate_data_page_offset,
    recut_v1_pages,
    relabel_codec_as_lzo,
)


def _copy_if_exists(src: Path, dst: str, prereq_hint: str) -> bool:
    """Copy `src` to `dst` if `src` exists; otherwise print a warning and return False.

    Use this for fixtures sourced from another module's build output: the source
    file is only present after that module has been built, so a fresh checkout
    won't have it. Skipping (rather than failing) keeps the rest of the data
    generation usable in that case.
    """
    if not src.exists():
        print(f"\nSkipping {dst}:")
        print(f"  Source not found: {src}")
        print(f"  Hint: {prereq_hint}")
        return False
    shutil.copyfile(src, dst)
    return True

# Plain encoding with no compression (for Milestone 1)
# Create a simple table with NO nulls first, explicitly marking fields as non-nullable
schema = pa.schema([
    ('id', pa.int64(), False),  # False = not nullable (REQUIRED)
    ('value', pa.int64(), False)
])
simple_table = pa.table({
    'id': [1, 2, 3],
    'value': [100, 200, 300]
}, schema=schema)

pq.write_table(simple_table, 'core/src/test/resources/plain_uncompressed.parquet',
               use_dictionary=False,
               compression=None,
               data_page_version='1.0')

print("Generated plain_uncompressed.parquet:")
print("  - Encoding: PLAIN (use_dictionary=False)")
print("  - Compression: UNCOMPRESSED (compression=None)")
print("  - Data: id=[1,2,3], value=[100,200,300] - NO NULLS")

# Also generate one with nulls
# Make id REQUIRED (no nulls) and name OPTIONAL (with nulls)
schema_with_nulls = pa.schema([
    ('id', pa.int64(), False),  # REQUIRED - no nulls
    ('name', pa.string(), True)  # OPTIONAL - can have nulls
])
table_with_nulls = pa.table({
    'id': [1, 2, 3],
    'name': ['alice', None, 'charlie']
}, schema=schema_with_nulls)
pq.write_table(table_with_nulls, 'core/src/test/resources/plain_uncompressed_with_nulls.parquet',
               use_dictionary=False,
               compression=None,
               data_page_version='1.0')

print("\nGenerated plain_uncompressed_with_nulls.parquet:")
print("  - Encoding: PLAIN (use_dictionary=False)")
print("  - Compression: UNCOMPRESSED (compression=None)")
print("  - Data: id=[1,2,3], name=['alice', None, 'charlie']")

# Generate SNAPPY compressed file with same data as plain_uncompressed
pq.write_table(simple_table, 'core/src/test/resources/plain_snappy.parquet',
               use_dictionary=False,
               compression='snappy',
               data_page_version='1.0')

print("\nGenerated plain_snappy.parquet:")
print("  - Encoding: PLAIN (use_dictionary=False)")
print("  - Compression: SNAPPY (compression='snappy')")
print("  - Data: id=[1,2,3], value=[100,200,300] - NO NULLS")

# BROTLI compressed file with the same data: a Brotli stream another writer produced
pq.write_table(simple_table, 'core/src/test/resources/plain_brotli.parquet',
               use_dictionary=False,
               compression='brotli',
               data_page_version='1.0')

print("\nGenerated plain_brotli.parquet:")
print("  - Encoding: PLAIN (use_dictionary=False)")
print("  - Compression: BROTLI (compression='brotli')")
print("  - Data: id=[1,2,3], value=[100,200,300] - NO NULLS")

# hardwood-hq/hardwood#594: pins the ColumnReader batch-array non-aliasing
# contract. Four rows of one flat column per accessor family plus a list<int32>
# column. The null pattern (present / null / null / present) is chosen so that
# reading with batchSize=2 yields two batches that EACH carry a real (backed)
# validity bitmap — never the shared Validity.NO_NULLS singleton — so the test
# can assert the backing long[] is freshly allocated per batch, not just the
# value arrays. Every flat column is non-null in row 0 and row 3 so both batches
# also hold at least one real binary value.
batch_identity_schema = pa.schema([
    ('ints', pa.int32(), True),
    ('longs', pa.int64(), True),
    ('floats', pa.float32(), True),
    ('doubles', pa.float64(), True),
    ('flags', pa.bool_(), True),
    ('labels', pa.string(), True),
    ('nums', pa.list_(pa.int32()), True),
])
batch_identity_table = pa.table({
    'ints': [10, None, None, 40],
    'longs': [100, None, None, 400],
    'floats': [1.5, None, None, 4.5],
    'doubles': [2.5, None, None, 5.5],
    'flags': [True, None, None, False],
    'labels': ['alpha', None, None, 'delta'],
    'nums': [[1, 2], None, None, [3]],
}, schema=batch_identity_schema)
pq.write_table(batch_identity_table,
               'core/src/test/resources/batch_array_identity_test.parquet',
               use_dictionary=False,
               compression=None,
               data_page_version='1.0')

print("\nGenerated batch_array_identity_test.parquet:")
print("  - Rows: present / null / null / present per flat column")
print("  - nums: [1,2] / null / null / [3]")
print("  - With batchSize=2 both batches carry backed validity bitmaps")

# Generate dictionary encoded file with strings
schema_dict = pa.schema([
    ('id', pa.int64(), False),
    ('category', pa.string(), False)
])
table_dict = pa.table({
    'id': [1, 2, 3, 4, 5],
    'category': ['A', 'B', 'A', 'C', 'B']  # Repeated values - good for dictionary
}, schema=schema_dict)

# Only use dictionary for the category column (column 1), not id (column 0)
pq.write_table(table_dict, 'core/src/test/resources/dictionary_uncompressed.parquet',
               use_dictionary=['category'],  # Only dictionary encode the category column
               compression=None,
               data_page_version='1.0')

print("\nGenerated dictionary_uncompressed.parquet:")
print("  - Encoding: DICTIONARY (use_dictionary=True)")
print("  - Compression: UNCOMPRESSED")
print("  - Data: id=[1,2,3,4,5], category=['A','B','A','C','B']")

# Generate logical types test file
logical_types_schema = pa.schema([
    ('id', pa.int32(), False),  # Simple INT32 (no logical type)
    ('name', pa.string(), False),  # STRING logical type
    ('birth_date', pa.date32(), False),  # DATE logical type (INT32 days since epoch)
    ('created_at_millis', pa.timestamp('ms', tz='UTC'), False),  # TIMESTAMP(MILLIS, UTC)
    ('created_at_micros', pa.timestamp('us', tz='UTC'), False),  # TIMESTAMP(MICROS, UTC)
    ('created_at_nanos', pa.timestamp('ns', tz='UTC'), False),  # TIMESTAMP(NANOS, UTC)
    ('wake_time_millis', pa.time32('ms'), False),  # TIME(MILLIS)
    ('wake_time_micros', pa.time64('us'), False),  # TIME(MICROS)
    ('wake_time_nanos', pa.time64('ns'), False),  # TIME(NANOS)
    ('balance', pa.decimal128(10, 2), False),  # DECIMAL(scale=2, precision=10)
    ('tiny_int', pa.int8(), False),  # INT_8 logical type
    ('small_int', pa.int16(), False),  # INT_16 logical type
    ('medium_int', pa.int32(), False),  # INT_32 logical type
    ('big_int', pa.int64(), False),  # INT_64 logical type
    ('tiny_uint', pa.uint8(), False),  # UINT_8 logical type
    ('small_uint', pa.uint16(), False),  # UINT_16 logical type
    ('medium_uint', pa.uint32(), False),  # UINT_32 logical type
    ('big_uint', pa.uint64(), False),  # UINT_64 logical type
    ('account_id', pa.uuid(), False),  # UUID logical type (supported in PyArrow 21+)
    ('profile_json', pa.json_(), False),  # JSON logical type (BYTE_ARRAY backed)
    ('bson_payload', pa.binary(), False),
])

logical_types_data = {
    'id': [1, 2, 3],
    'name': ['Alice', 'Bob', 'Charlie'],
    'birth_date': [
        date(1990, 1, 15),
        date(1985, 6, 30),
        date(2000, 12, 25)
    ],
    'created_at_millis': [
        datetime(2025, 1, 1, 10, 30, 0),
        datetime(2025, 1, 2, 14, 45, 30),
        datetime(2025, 1, 3, 9, 15, 45)
    ],
    'created_at_micros': [
        datetime(2025, 1, 1, 10, 30, 0, 123456),
        datetime(2025, 1, 2, 14, 45, 30, 654321),
        datetime(2025, 1, 3, 9, 15, 45, 111222)
    ],
    # NANOS columns use raw int64 values since Python datetime only supports microseconds
    # Values are nanoseconds since epoch with 9-digit precision (e.g., .123456789)
    'created_at_nanos': pa.array([
        1735727400123456789,  # 2025-01-01T10:30:00.123456789Z
        1735829130654321987,  # 2025-01-02T14:45:30.654321987Z
        1735895745111222333,  # 2025-01-03T09:15:45.111222333Z
    ], type=pa.timestamp('ns', tz='UTC')),
    'wake_time_millis': [
        time(7, 30, 0),
        time(8, 0, 0),
        time(6, 45, 0)
    ],
    'wake_time_micros': [
        time(7, 30, 0, 123456),
        time(8, 0, 0, 654321),
        time(6, 45, 0, 111222)
    ],
    # TIME NANOS uses raw int64 values (nanoseconds since midnight)
    'wake_time_nanos': pa.array([
        27000123456789,  # 7:30:00.123456789
        28800654321987,  # 8:00:00.654321987
        24300111222333,  # 6:45:00.111222333
    ], type=pa.time64('ns')),
    'balance': [
        Decimal('1234.56'),
        Decimal('9876.54'),
        Decimal('5555.55')
    ],
    'tiny_int': [10, 20, 30],
    'small_int': [1000, 2000, 3000],
    'medium_int': [100000, 200000, 300000],
    'big_int': [10000000000, 20000000000, 30000000000],
    'tiny_uint': [255, 128, 64],
    'small_uint': [65535, 32768, 16384],
    # For UINT_32, use values that fit in signed int32 for easier testing
    'medium_uint': [2147483647, 1000000, 500000],
    # Java's long is signed, so max is 2^63-1. Use values within signed long range for testing.
    'big_uint': [9223372036854775807, 5000000000000000000, 4611686018427387904],
    'account_id': [
        uuid.UUID('12345678-1234-5678-1234-567812345678').bytes,
        uuid.UUID('87654321-4321-8765-4321-876543218765').bytes,
        uuid.UUID('aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee').bytes
    ],
    'profile_json': [
        '{"role":"admin","tags":["x","y"]}',
        '{"role":"user","active":true}',
        '{"nested":{"k":1,"v":[1,2,3]}}'
    ],
    # Three hand-crafted BSON documents. The first is a minimal empty doc;
    # the others embed non-UTF-8 bytes (0x80, 0xFF) that would be corrupted
    # if BSON were incorrectly decoded as UTF-8.
    'bson_payload': [
        bytes.fromhex('0500000000'),
        bytes.fromhex('12000000026b0006000000686921800000'),
        bytes.fromhex('0f00000005780003000000ff00fe0000'),
    ],
}

logical_types_table = pa.table(logical_types_data, schema=logical_types_schema)

pq.write_table(
    logical_types_table,
    'core/src/test/resources/logical_types_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)
# PyArrow writes `bson_payload` as a plain BYTE_ARRAY column; tag it as BSON
# in the footer so Hardwood's schema reader sees the right logical type.
annotate_column_as_bson('core/src/test/resources/logical_types_test.parquet', 'bson_payload')

print("\nGenerated logical_types_test.parquet:")
print("  - Encoding: PLAIN (use_dictionary=False)")
print("  - Compression: UNCOMPRESSED (compression=None)")
print("  - Data: 3 rows with various logical types (DATE, TIMESTAMP, TIME, DECIMAL, INT_8/16/32/64, UINT_8/16/32/64, UUID, JSON, BSON)")

# ============================================================================
# Nested Data Test Files
# ============================================================================

# 1. Nested struct test
nested_struct_schema = pa.schema([
    ('id', pa.int32(), False),
    ('address', pa.struct([
        ('street', pa.string()),
        ('city', pa.string()),
        ('zip', pa.int32())
    ]))
])

nested_struct_data = {
    'id': [1, 2, 3],
    'address': [
        {'street': '123 Main St', 'city': 'New York', 'zip': 10001},
        {'street': '456 Oak Ave', 'city': 'Los Angeles', 'zip': 90001},
        None  # null struct
    ]
}

nested_struct_table = pa.table(nested_struct_data, schema=nested_struct_schema)
pq.write_table(
    nested_struct_table,
    'core/src/test/resources/nested_struct_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated nested_struct_test.parquet:")
print("  - Data: id=[1,2,3], address=[{street,city,zip}, {street,city,zip}, null]")

# 1b. Nested dictionary-encoded string decoded across a batch boundary.
# Regression fixture for a nested-read bug: a column that reuses one bytes buffer
# across batches and publishes each batch by aliasing it lets assembling the next
# batch overwrite the previous batch's still-unread values. It triggers whenever
# a single nested variable-length leaf spans more than one batch. The row reader
# auto-sizes its batch to 6 MB / row width (so a lone string column needs
# > ~393k rows to cross), but the ColumnReader path shares the same fill and
# takes an explicit batch size, so the test reads this fixture with a batch of 64
# and 300 rows suffice. Values are distinct so any corruption is obvious; the
# struct is null on every 7th row, the name on every 3rd. data_page_version
# '1.0' matches the real-world (PLAIN dictionary page) layout that surfaced this.
NESTED_BATCH_ROWS = 300

def _nested_batch_name(i):
    # name is null on every 3rd row (within a present struct)
    return None if i % 3 == 0 else f"value_{i:04d}"

nested_batch_table = pa.table(
    {
        # nested struct is null on every 7th row
        'nested': pa.array(
            [None if i % 7 == 0 else {'name': _nested_batch_name(i)}
             for i in range(NESTED_BATCH_ROWS)],
            type=pa.struct([('name', pa.string())])),
    },
    schema=pa.schema([('nested', pa.struct([('name', pa.string())]))]),
)
pq.write_table(
    nested_batch_table,
    'core/src/test/resources/nested_dict_batch_boundary.parquet',
    use_dictionary=True,
    compression='snappy',
    data_page_version='1.0',
)

print("\nGenerated nested_dict_batch_boundary.parquet:")
print(f"  - {NESTED_BATCH_ROWS} rows, nested.name (dictionary-encoded string; read across batches)")

# 2. List of basic types test
list_basic_schema = pa.schema([
    ('id', pa.int32(), False),
    ('tags', pa.list_(pa.string())),
    ('scores', pa.list_(pa.int32()))
])

list_basic_data = {
    'id': [1, 2, 3, 4],
    'tags': [
        ['a', 'b', 'c'],       # normal list
        [],                    # empty list
        None,                  # null list
        ['single']             # single element
    ],
    'scores': [
        [10, 20, 30],
        [100],
        [1, 2],
        None
    ]
}

list_basic_table = pa.table(list_basic_data, schema=list_basic_schema)
pq.write_table(
    list_basic_table,
    'core/src/test/resources/list_basic_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated list_basic_test.parquet:")
print("  - Data: id=[1,2,3,4], tags=[[a,b,c],[],null,[single]], scores=[[10,20,30],[100],[1,2],null]")

# hardwood-hq/hardwood#977: group IS NULL / IS NOT NULL predicates.
# Separates a present struct whose children are null from a null struct.
group_null_schema = pa.schema([
    ('id', pa.int32(), False),
    ('address', pa.struct([
        ('street', pa.string(), True),
        ('city', pa.string(), True),
    ]), True),
])

group_null_table = pa.table({
    'id': [1, 2, 3, 4],
    'address': [
        {'street': '123 Main St', 'city': 'New York'},
        {'street': None, 'city': 'Los Angeles'},
        {'street': None, 'city': None},
        None,
    ],
}, schema=group_null_schema)

pq.write_table(
    group_null_table,
    'core/src/test/resources/group_null_predicate.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='2.0',
    write_page_index=True,
)

print("\nGenerated group_null_predicate.parquet:")
print("  - id=1: address populated")
print("  - id=2: address present, street null")
print("  - id=3: address present, all children null")
print("  - id=4: address itself null")

# hardwood-hq/hardwood#977: row-group and page pruning for group null predicates.
# Three row groups of four rows, each uniform in whether `address` is present, so a
# definition level histogram decides every one of them without reading rows:
#   rows 0-3   address always present  -> IS NULL drops it, IS NOT NULL always matches
#   rows 4-7   address always absent   -> IS NOT NULL drops it, IS NULL always matches
#   rows 8-11  address mixed           -> neither can decide
group_null_pruning_table = pa.table({
    'id': list(range(1, 13)),
    'address': [
        {'street': f'{i} Main St', 'city': 'New York'} for i in range(4)
    ] + [None] * 4 + [
        {'street': '9 Main St', 'city': 'Boston'},
        None,
        {'street': None, 'city': None},
        None,
    ],
}, schema=group_null_schema)

pq.write_table(
    group_null_pruning_table,
    'core/src/test/resources/group_null_pruning.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='2.0',
    write_page_index=True,
    write_statistics=True,
    row_group_size=4,
)

print("\nGenerated group_null_pruning.parquet:")
print("  - 3 row groups of 4 rows: address all present, all absent, then mixed")

# ---------------------------------------------------------------------------
# Unannotated repeated field read as a list (hardwood-hq/hardwood#656).
#
# A required list of required int32 elements is the three-level annotated form;
# a bare `REPEATED INT32` is the legacy unannotated form the Parquet spec says
# must be read as a required list of required elements. Both encode the single
# row `foo = [42, 7]` and share identical data pages — only the footer schema
# differs — so the unannotated fixture is derived from the annotated one by
# collapsing its LIST schema (PyArrow always annotates lists).
unannotated_repeated_type = pa.list_(pa.field('element', pa.int32(), nullable=False))
unannotated_repeated_table = pa.table(
    {'foo': pa.array([[42, 7]], type=unannotated_repeated_type)},
    schema=pa.schema([pa.field('foo', unannotated_repeated_type, nullable=False)])
)
pq.write_table(
    unannotated_repeated_table,
    'core/src/test/resources/unannotated_repeated_annotated_list_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    store_schema=False
)
collapse_list_to_unannotated_repeated(
    'core/src/test/resources/unannotated_repeated_annotated_list_test.parquet',
    'core/src/test/resources/unannotated_repeated_primitive_test.parquet',
    'foo'
)

print("\nGenerated unannotated_repeated_annotated_list_test.parquet + unannotated_repeated_primitive_test.parquet:")
print("  - Data: foo=[42,7]; annotated three-level LIST and the collapsed unannotated REPEATED INT32 form")

# ---------------------------------------------------------------------------
# Legacy two-level list-of-lists (hardwood-hq/hardwood#656, LIST backward-compat
# rule 3). The outer list's element is a repeated group whose single field is
# itself repeated, so the repeated group is the element and must NOT be unwrapped
# the way a synthetic single-field wrapper would be. PyArrow only emits the
# fully-annotated form, so the legacy encoding is derived by footer surgery.
#
# Both files carry identical leaf data (max def 3, max rep 2) but differ in how
# the schema is interpreted: the modern form is a plain list<list<int>> read as
# [[1, 2], [3]], while the legacy two-level form names the intermediate repeated
# group and is read via rule 3 as list<struct{num: list<int>}>, i.e.
# [{num: [1, 2]}, {num: [3]}].
legacy_lol_type = pa.list_(pa.field('num', pa.int32(), nullable=False))
legacy_lol_table = pa.table(
    {'mylist': pa.array([[[1, 2], [3]]],
                        type=pa.list_(pa.field('bag', legacy_lol_type, nullable=False)))},
    schema=pa.schema([pa.field('mylist',
                               pa.list_(pa.field('bag', legacy_lol_type, nullable=False)),
                               nullable=True)])
)
pq.write_table(
    legacy_lol_table,
    'core/src/test/resources/list_of_lists_modern_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    store_schema=False
)
collapse_list_of_lists_to_legacy_two_level(
    'core/src/test/resources/list_of_lists_modern_test.parquet',
    'core/src/test/resources/list_of_lists_legacy_two_level_test.parquet',
    'mylist', 'bag', 'num'
)

print("\nGenerated list_of_lists_modern_test.parquet + list_of_lists_legacy_two_level_test.parquet:")
print("  - modern list<list<int>> reads [[1,2],[3]]; legacy 2-level reads list<struct{num:list}> = [{num:[1,2]},{num:[3]}]")

# ---------------------------------------------------------------------------
# Unannotated repeated GROUP read as a list of structs (hardwood-hq/hardwood#656).
#
# The element of a bare unannotated repeated field is the field itself, so a
# repeated group surfaces as list<struct>. The annotated three-level form is a
# required list of a required struct; the bare form is derived from it by
# collapsing the LIST/list/element scaffolding (all required, contributing no
# levels) into a single REPEATED group, leaving the leaf data pages untouched.
# Both encode the single row foo = [{a:1,b:'x'}, {a:2,b:'y'}].
unannotated_repeated_group_struct = pa.struct([
    pa.field('a', pa.int32(), nullable=True),
    pa.field('b', pa.string(), nullable=True),
])
unannotated_repeated_group_type = pa.list_(
    pa.field('element', unannotated_repeated_group_struct, nullable=False))
unannotated_repeated_group_table = pa.table(
    {'foo': pa.array([[{'a': 1, 'b': 'x'}, {'a': 2, 'b': 'y'}]],
                     type=unannotated_repeated_group_type)},
    schema=pa.schema([pa.field('foo', unannotated_repeated_group_type, nullable=False)])
)
pq.write_table(
    unannotated_repeated_group_table,
    'core/src/test/resources/unannotated_repeated_group_annotated_list_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    store_schema=False
)
collapse_list_of_structs_to_unannotated_repeated_group(
    'core/src/test/resources/unannotated_repeated_group_annotated_list_test.parquet',
    'core/src/test/resources/unannotated_repeated_group_test.parquet',
    'foo'
)

print("\nGenerated unannotated_repeated_group_annotated_list_test.parquet + unannotated_repeated_group_test.parquet:")
print("  - Data: foo=[{a:1,b:x},{a:2,b:y}]; annotated three-level LIST and the collapsed unannotated REPEATED group form")

# ---------------------------------------------------------------------------
# Unannotated repeated GROUP holding an empty list (hardwood-hq/hardwood#1307).
#
# A bare repeated group's list is empty at the group's max definition level
# minus one. `foo` sits at the top level; `s.bar` sits below an optional struct,
# so its empty list and its null parent occupy distinct definition levels.
# Derived by collapsing required LIST-of-required-struct scaffolding as above.
#   row 0: foo=[{a:1}]         s={bar:[{a:4}]}
#   row 1: foo=[]              s=null
#   row 2: foo=[{a:2},{a:3}]   s={bar:[]}
empty_repeated_group_element = pa.struct([pa.field('a', pa.int32(), nullable=False)])
empty_repeated_group_list = pa.list_(
    pa.field('element', empty_repeated_group_element, nullable=False))
empty_repeated_group_outer = pa.struct([pa.field('bar', empty_repeated_group_list, nullable=False)])
empty_repeated_group_table = pa.table(
    {
        'foo': pa.array([[{'a': 1}], [], [{'a': 2}, {'a': 3}]], type=empty_repeated_group_list),
        's': pa.array([{'bar': [{'a': 4}]}, None, {'bar': []}], type=empty_repeated_group_outer),
    },
    schema=pa.schema([
        pa.field('foo', empty_repeated_group_list, nullable=False),
        pa.field('s', empty_repeated_group_outer, nullable=True),
    ])
)
pq.write_table(
    empty_repeated_group_table,
    'core/src/test/resources/unannotated_repeated_group_empty_annotated_list_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    store_schema=False
)
collapse_list_of_structs_to_unannotated_repeated_group(
    'core/src/test/resources/unannotated_repeated_group_empty_annotated_list_test.parquet',
    'core/src/test/resources/unannotated_repeated_group_empty_intermediate.parquet',
    'foo'
)
collapse_list_of_structs_to_unannotated_repeated_group(
    'core/src/test/resources/unannotated_repeated_group_empty_intermediate.parquet',
    'core/src/test/resources/unannotated_repeated_group_empty_test.parquet',
    's.bar'
)
os.remove('core/src/test/resources/unannotated_repeated_group_empty_intermediate.parquet')

print("\nGenerated unannotated_repeated_group_empty_annotated_list_test.parquet + unannotated_repeated_group_empty_test.parquet:")
print("  - Data: foo=[{a:1}],[],[{a:2},{a:3}]; s={bar:[{a:4}]},null,{bar:[]}; bare REPEATED groups at top level and below an optional struct")

# ---------------------------------------------------------------------------
# Annotated bare repeated groups (hardwood-hq/hardwood#1375).
#
# A repeated group outside a LIST or MAP group reads as a list of its own
# elements; an annotation it carries there is ignored. Each column below is a
# required list of required structs collapsed into a bare REPEATED group, as in
# unannotated_repeated_group_test.parquet, then given an annotation of its own:
# `foo` none (the control), `foo_mkv` MAP_KEY_VALUE, `foo_list` LIST (converted
# and logical), `foo_list_lt` the LIST logical type only, `foo_map` MAP
# (converted and logical), `foo_map_ct` the MAP converted type only. `s.bar` is
# the same below an optional struct, annotated LIST. Only the annotation differs
# from the control, so levels, paths and data pages are those of the bare form.
#   row 0: foo*=[{a:1,b:x},{a:2,b:y}]  s={bar:[{a:4}]}
#   row 1: foo*=[]                     s=null
#   row 2: foo*=[{a:3,b:null}]         s={bar:[]}
annotated_bare_struct = pa.struct([
    pa.field('a', pa.int32(), nullable=True),
    pa.field('b', pa.string(), nullable=True),
])
annotated_bare_list = pa.list_(pa.field('element', annotated_bare_struct, nullable=False))
annotated_bare_bar = pa.list_(pa.field('element', pa.struct([pa.field('a', pa.int32(), nullable=False)]),
                                       nullable=False))
annotated_bare_s = pa.struct([pa.field('bar', annotated_bare_bar, nullable=False)])
annotated_bare_names = ['foo', 'foo_mkv', 'foo_list', 'foo_list_lt', 'foo_map', 'foo_map_ct']
annotated_bare_rows = [[{'a': 1, 'b': 'x'}, {'a': 2, 'b': 'y'}], [], [{'a': 3, 'b': None}]]
annotated_bare_table = pa.table(
    {**{name: pa.array(annotated_bare_rows, type=annotated_bare_list) for name in annotated_bare_names},
     's': pa.array([{'bar': [{'a': 4}]}, None, {'bar': []}], type=annotated_bare_s)},
    schema=pa.schema([pa.field(name, annotated_bare_list, nullable=False) for name in annotated_bare_names]
                     + [pa.field('s', annotated_bare_s, nullable=True)])
)
annotated_bare_path = 'core/src/test/resources/annotated_repeated_group_test.parquet'
pq.write_table(annotated_bare_table, annotated_bare_path + '.0', use_dictionary=False, compression=None,
               data_page_version='1.0', store_schema=False)
annotated_bare_step = 0
for field_path in annotated_bare_names + ['s.bar']:
    collapse_list_of_structs_to_unannotated_repeated_group(
        f'{annotated_bare_path}.{annotated_bare_step}', f'{annotated_bare_path}.{annotated_bare_step + 1}',
        field_path)
    os.remove(f'{annotated_bare_path}.{annotated_bare_step}')
    annotated_bare_step += 1
os.replace(f'{annotated_bare_path}.{annotated_bare_step}', annotated_bare_path)
annotate_group_at_path(annotated_bare_path, ['foo_mkv'], converted_type='MAP_KEY_VALUE')
annotate_group_at_path(annotated_bare_path, ['foo_list'], converted_type='LIST', logical_type='LIST')
annotate_group_at_path(annotated_bare_path, ['foo_list_lt'], logical_type='LIST')
annotate_group_at_path(annotated_bare_path, ['foo_map'], converted_type='MAP', logical_type='MAP')
annotate_group_at_path(annotated_bare_path, ['foo_map_ct'], converted_type='MAP')
annotate_group_at_path(annotated_bare_path, ['s', 'bar'], converted_type='LIST', logical_type='LIST')

print("\nGenerated annotated_repeated_group_test.parquet:")
print("  - Bare REPEATED groups annotated MAP_KEY_VALUE / LIST / MAP beside an unannotated control, and s.bar annotated LIST")

# A bare repeated group whose only child is a MAP_KEY_VALUE group: a list whose
# element is a legacy map. Derived from a required list of required maps by
# collapsing the LIST scaffolding and the element's MAP annotation away and
# annotating the `key_value` group MAP_KEY_VALUE, the form parquet-java writes
# for `repeated group attrs { repeated group key_value (MAP_KEY_VALUE) { ... } }`.
# `attrs_map` is the same group annotated MAP (converted and logical), an
# annotation the reader drops and then infers again from the `key_value` child.
#   row 0: id=1 attrs*=[{a:1,b:2},{c:3}]
#   row 1: id=2 attrs*=[]
repeated_legacy_map_list = pa.list_(pa.field('element', pa.map_(pa.string(), pa.int32()), nullable=False))
repeated_legacy_map_rows = [[[('a', 1), ('b', 2)], [('c', 3)]], []]
repeated_legacy_map_table = pa.table(
    {'id': pa.array([1, 2], type=pa.int32()),
     'attrs': pa.array(repeated_legacy_map_rows, type=repeated_legacy_map_list),
     'attrs_map': pa.array(repeated_legacy_map_rows, type=repeated_legacy_map_list)},
    schema=pa.schema([pa.field('id', pa.int32(), nullable=False),
                      pa.field('attrs', repeated_legacy_map_list, nullable=False),
                      pa.field('attrs_map', repeated_legacy_map_list, nullable=False)])
)
repeated_legacy_map_path = 'core/src/test/resources/repeated_legacy_map_test.parquet'
pq.write_table(repeated_legacy_map_table, repeated_legacy_map_path + '.0', use_dictionary=False,
               compression=None, data_page_version='1.0', store_schema=False)
collapse_list_of_structs_to_unannotated_repeated_group(repeated_legacy_map_path + '.0',
                                                       repeated_legacy_map_path + '.1', 'attrs')
os.remove(repeated_legacy_map_path + '.0')
collapse_list_of_structs_to_unannotated_repeated_group(repeated_legacy_map_path + '.1',
                                                       repeated_legacy_map_path, 'attrs_map')
os.remove(repeated_legacy_map_path + '.1')
for legacy_map_name in ['attrs', 'attrs_map']:
    annotate_group_at_path(repeated_legacy_map_path, [legacy_map_name, 'key_value'], converted_type='MAP_KEY_VALUE')
annotate_group_at_path(repeated_legacy_map_path, ['attrs_map'], converted_type='MAP', logical_type='MAP')

print("\nGenerated repeated_legacy_map_test.parquet:")
print("  - Data: attrs*=[{a:1,b:2},{c:3}], []; bare REPEATED group holding a MAP_KEY_VALUE group, unannotated and annotated MAP")

# A bare repeated group annotated VARIANT: by the format's rule a list of
# variants, `foo=[42, 7]` as int8 variants, beside a plain `id` column.
# `repeated_variant_group_plain_test.parquet` is the same file with `foo` left
# unannotated, a list of structs whose leaves match the annotated file's.
repeated_variant_list = pa.list_(pa.field('element', pa.struct([
    pa.field('metadata', pa.binary(), nullable=False),
    pa.field('value', pa.binary(), nullable=False),
]), nullable=False))
repeated_variant_table = pa.table(
    {'id': pa.array([1], type=pa.int32()),
     'foo': pa.array([[{'metadata': b'\x01\x00\x00', 'value': b'\x0c\x2a'},
                       {'metadata': b'\x01\x00\x00', 'value': b'\x0c\x07'}]], type=repeated_variant_list)},
    schema=pa.schema([pa.field('id', pa.int32(), nullable=False),
                      pa.field('foo', repeated_variant_list, nullable=False)])
)
repeated_variant_path = 'core/src/test/resources/repeated_variant_group_test.parquet'
repeated_variant_plain_path = 'core/src/test/resources/repeated_variant_group_plain_test.parquet'
pq.write_table(repeated_variant_table, repeated_variant_path + '.0', use_dictionary=False,
               compression=None, data_page_version='1.0', store_schema=False)
collapse_list_of_structs_to_unannotated_repeated_group(repeated_variant_path + '.0', repeated_variant_plain_path,
                                                       'foo')
os.remove(repeated_variant_path + '.0')
shutil.copyfile(repeated_variant_plain_path, repeated_variant_path)
annotate_group_at_path_as_variant(repeated_variant_path, ['foo'])

print("\nGenerated repeated_variant_group_test.parquet + repeated_variant_group_plain_test.parquet:")
print("  - Data: id=1, foo=[42, 7] as variants; bare REPEATED group annotated VARIANT, and unannotated")

# A LIST whose element group carries MAP_KEY_VALUE, an annotation a list
# element cannot use: the element reads as a struct.
#   row 0: l=[{a:1,b:x},{a:2,b:y}]
#   row 1: l=null
#   row 2: l=[{a:3,b:null}]
annotated_element_list = pa.list_(pa.field('element', annotated_bare_struct, nullable=True))
annotated_element_table = pa.table(
    {'l': pa.array([[{'a': 1, 'b': 'x'}, {'a': 2, 'b': 'y'}], None, [{'a': 3, 'b': None}]],
                   type=annotated_element_list)},
    schema=pa.schema([pa.field('l', annotated_element_list, nullable=True)])
)
annotated_element_path = 'core/src/test/resources/annotated_list_element_group_test.parquet'
pq.write_table(annotated_element_table, annotated_element_path, use_dictionary=False, compression=None,
               data_page_version='1.0', store_schema=False)
annotate_group_at_path(annotated_element_path, ['l', 'list', 'element'], converted_type='MAP_KEY_VALUE')

print("\nGenerated annotated_list_element_group_test.parquet:")
print("  - Data: l=[{a:1,b:x},{a:2,b:y}], null, [{a:3,b:null}]; LIST element group annotated MAP_KEY_VALUE")

# ---------------------------------------------------------------------------
# Bare repeated primitives nested in records (hardwood-hq/hardwood#1369).
#
# `outer.inner` is a bare repeated primitive inside the record of a bare
# repeated group; `items.list.element.inner` is one inside the element record of
# an annotated LIST. Derived by collapsing required LIST scaffolding as above.
#   row 0: outer=[{inner:[1,2]},{inner:[]}]   items=[{inner:[3]}]
#   row 1: outer=[]                           items=null
nested_repeated_inner = pa.list_(pa.field('element', pa.int32(), nullable=False))
nested_repeated_element = pa.struct([pa.field('inner', nested_repeated_inner, nullable=False)])
nested_repeated_outer = pa.list_(pa.field('element', nested_repeated_element, nullable=False))
nested_repeated_items = pa.list_(pa.field('element', nested_repeated_element, nullable=True))
nested_repeated_table = pa.table(
    {
        'outer': pa.array([[{'inner': [1, 2]}, {'inner': []}], []], type=nested_repeated_outer),
        'items': pa.array([[{'inner': [3]}], None], type=nested_repeated_items),
    },
    schema=pa.schema([
        pa.field('outer', nested_repeated_outer, nullable=False),
        pa.field('items', nested_repeated_items, nullable=True),
    ])
)
nested_repeated_steps = [
    'core/src/test/resources/unannotated_repeated_nested_annotated_list_test.parquet',
    'core/src/test/resources/unannotated_repeated_nested_intermediate_1.parquet',
    'core/src/test/resources/unannotated_repeated_nested_intermediate_2.parquet',
    'core/src/test/resources/unannotated_repeated_nested_test.parquet',
]
pq.write_table(
    nested_repeated_table,
    nested_repeated_steps[0],
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    store_schema=False
)
collapse_list_of_structs_to_unannotated_repeated_group(nested_repeated_steps[0], nested_repeated_steps[1], 'outer')
collapse_list_to_unannotated_repeated(nested_repeated_steps[1], nested_repeated_steps[2], 'outer.inner')
collapse_list_to_unannotated_repeated(nested_repeated_steps[2], nested_repeated_steps[3], 'items.list.element.inner')
for intermediate in nested_repeated_steps[:3]:
    os.remove(intermediate)

print("\nGenerated unannotated_repeated_nested_test.parquet:")
print("  - Data: outer=[{inner:[1,2]},{inner:[]}],[]; items=[{inner:[3]}],null; bare REPEATED int32 inside a bare repeated group and inside a LIST element")

# 3. List of structs test
list_struct_schema = pa.schema([
    ('id', pa.int32(), False),
    ('items', pa.list_(pa.struct([
        ('name', pa.string()),
        ('quantity', pa.int32())
    ])))
])

list_struct_data = {
    'id': [1, 2, 3],
    'items': [
        [
            {'name': 'apple', 'quantity': 5},
            {'name': 'banana', 'quantity': 10}
        ],
        [
            {'name': 'orange', 'quantity': 3}
        ],
        []  # empty list
    ]
}

list_struct_table = pa.table(list_struct_data, schema=list_struct_schema)
pq.write_table(
    list_struct_table,
    'core/src/test/resources/list_struct_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated list_struct_test.parquet:")
print("  - Data: id=[1,2,3], items=[[{apple,5},{banana,10}],[{orange,3}],[]]")

# 4. Nested list of structs test (list -> struct -> list -> struct)
# Schema: Book -> chapters (list) -> Chapter (struct) -> sections (list) -> Section (struct)
section_type = pa.struct([
    ('name', pa.string()),
    ('page_count', pa.int32())
])

chapter_type = pa.struct([
    ('name', pa.string()),
    ('sections', pa.list_(section_type))
])

nested_list_struct_schema = pa.schema([
    ('title', pa.string()),
    ('chapters', pa.list_(chapter_type))
])

nested_list_struct_data = [
    # Book 0: "Parquet Guide" with 2 chapters, each with sections
    {
        'title': 'Parquet Guide',
        'chapters': [
            {
                'name': 'Introduction',
                'sections': [
                    {'name': 'What is Parquet', 'page_count': 5},
                    {'name': 'History', 'page_count': 3}
                ]
            },
            {
                'name': 'Schema',
                'sections': [
                    {'name': 'Types', 'page_count': 10},
                    {'name': 'Nesting', 'page_count': 8},
                    {'name': 'Repetition', 'page_count': 12}
                ]
            }
        ]
    },
    # Book 1: "Empty Chapters" with 1 chapter that has no sections
    {
        'title': 'Empty Chapters',
        'chapters': [
            {
                'name': 'The Only Chapter',
                'sections': []
            }
        ]
    },
    # Book 2: "No Chapters" with empty chapters list
    {
        'title': 'No Chapters',
        'chapters': []
    }
]

nested_list_struct_table = pa.Table.from_pylist(nested_list_struct_data, schema=nested_list_struct_schema)
pq.write_table(
    nested_list_struct_table,
    'core/src/test/resources/nested_list_struct_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated nested_list_struct_test.parquet:")
print("  - Schema: Book(title, chapters: list<Chapter(name, sections: list<Section(name, page_count)>)>)")
print("  - Data: 3 books with nested chapters and sections")

# 5. Multi-level nested struct test (Customer -> Account -> Organization -> Address)
address_type = pa.struct([
    ('street', pa.string()),
    ('city', pa.string()),
    ('zip', pa.int32())
])

organization_type = pa.struct([
    ('name', pa.string()),
    ('address', address_type)
])

account_type = pa.struct([
    ('id', pa.string()),
    ('organization', organization_type)
])

deep_nested_struct_schema = pa.schema([
    ('customer_id', pa.int32(), False),
    ('name', pa.string()),
    ('account', account_type)
])

deep_nested_struct_data = [
    {
        'customer_id': 1,
        'name': 'Alice',
        'account': {
            'id': 'ACC-001',
            'organization': {
                'name': 'Acme Corp',
                'address': {
                    'street': '123 Main St',
                    'city': 'New York',
                    'zip': 10001
                }
            }
        }
    },
    {
        'customer_id': 2,
        'name': 'Bob',
        'account': {
            'id': 'ACC-002',
            'organization': {
                'name': 'TechStart',
                'address': None  # null address
            }
        }
    },
    {
        'customer_id': 3,
        'name': 'Charlie',
        'account': {
            'id': 'ACC-003',
            'organization': None  # null organization
        }
    },
    {
        'customer_id': 4,
        'name': 'Diana',
        'account': None  # null account
    }
]

deep_nested_struct_table = pa.Table.from_pylist(deep_nested_struct_data, schema=deep_nested_struct_schema)
pq.write_table(
    deep_nested_struct_table,
    'core/src/test/resources/deep_nested_struct_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated deep_nested_struct_test.parquet:")
print("  - Schema: Customer(id, name, account: Account(id, organization: Organization(name, address: Address(street, city, zip))))")
print("  - Data: 4 customers with varying levels of null nested structs")

# 6. Nested list test (list<list<int32>>)
nested_list_schema = pa.schema([
    ('id', pa.int32(), False),
    ('matrix', pa.list_(pa.list_(pa.int32()))),  # list of list of int
    ('string_matrix', pa.list_(pa.list_(pa.string()))),  # list of list of string
    ('timestamp_matrix', pa.list_(pa.list_(pa.timestamp('ms', tz='UTC'))))  # list of list of timestamp
])

nested_list_data = [
    {
        'id': 1,
        'matrix': [[1, 2], [3, 4, 5], [6]],  # 3 inner lists
        'string_matrix': [['a', 'b'], ['c']],
        'timestamp_matrix': [
            [datetime(2025, 1, 1, 10, 0, 0), datetime(2025, 1, 1, 11, 0, 0)],
            [datetime(2025, 1, 2, 12, 0, 0)]
        ]
    },
    {
        'id': 2,
        'matrix': [[10, 20]],  # single inner list
        'string_matrix': [['x', 'y', 'z']],
        'timestamp_matrix': [[datetime(2025, 6, 15, 8, 30, 0)]]
    },
    {
        'id': 3,
        'matrix': [[], [100], []],  # includes empty inner lists
        'string_matrix': [[]],
        'timestamp_matrix': [[], [datetime(2025, 12, 31, 23, 59, 59)], []]
    },
    {
        'id': 4,
        'matrix': [],  # empty outer list
        'string_matrix': [],
        'timestamp_matrix': []
    },
    {
        'id': 5,
        'matrix': None,  # null outer list
        'string_matrix': None,
        'timestamp_matrix': None
    }
]

nested_list_table = pa.Table.from_pylist(nested_list_data, schema=nested_list_schema)
pq.write_table(
    nested_list_table,
    'core/src/test/resources/nested_list_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated nested_list_test.parquet:")
print("  - Schema: id, matrix: list<list<int32>>, string_matrix: list<list<string>>, timestamp_matrix: list<list<timestamp>>")
print("  - Data: 5 rows with various nested list configurations")

# 7. AddressBook example from Dremel paper / Twitter blog post
# Schema:
#   message AddressBook {
#     required string owner;
#     repeated string ownerPhoneNumbers;
#     repeated group contacts {
#       required string name;
#       optional string phoneNumber;
#     }
#   }
contact_type = pa.struct([
    ('name', pa.string(), False),  # required
    ('phoneNumber', pa.string())   # optional
])

address_book_schema = pa.schema([
    ('owner', pa.string(), False),  # required
    ('ownerPhoneNumbers', pa.list_(pa.string())),
    ('contacts', pa.list_(contact_type))
])

address_book_data = [
    # Record 1: Julien Le Dem with phone numbers and contacts
    {
        'owner': 'Julien Le Dem',
        'ownerPhoneNumbers': ['555 123 4567', '555 666 1337'],
        'contacts': [
            {'name': 'Dmitriy Ryaboy', 'phoneNumber': '555 987 6543'},
            {'name': 'Chris Aniszczyk', 'phoneNumber': None}  # phoneNumber is null
        ]
    },
    # Record 2: A. Nonymous with no phone numbers and no contacts
    {
        'owner': 'A. Nonymous',
        'ownerPhoneNumbers': [],
        'contacts': []
    }
]

address_book_table = pa.Table.from_pylist(address_book_data, schema=address_book_schema)
pq.write_table(
    address_book_table,
    'core/src/test/resources/address_book_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated address_book_test.parquet:")
print("  - Schema: AddressBook(owner, ownerPhoneNumbers: list<string>, contacts: list<Contact(name, phoneNumber)>)")
print("  - Data: Classic Dremel paper example - 2 records with varying nesting")

# hardwood-hq/hardwood#1066: a top-level column sharing its name with a nested leaf.
# A bare name must resolve to the top-level column, never to r.key.
shared_leaf_name_schema = pa.schema([
    ('r', pa.struct([
        ('key', pa.int64(), False),
        ('name', pa.string(), False),
    ]), False),
    ('key', pa.int64(), False),
    ('amount', pa.int64(), False),
])
shared_leaf_name_table = pa.table({
    'r': [{'key': 5, 'name': 'a'}, {'key': 6, 'name': 'b'}],
    'key': [1005, 1006],
    'amount': [1, 2],
}, schema=shared_leaf_name_schema)
pq.write_table(
    shared_leaf_name_table,
    'core/src/test/resources/shared_leaf_name_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated shared_leaf_name_test.parquet:")
print("  - Schema: r struct<key, name>, key, amount")
print("  - Data: (r={5,a}, key=1005, amount=1), (r={6,b}, key=1006, amount=2)")

# 8. Triple nested list test (list<list<list<int32>>>)
triple_nested_schema = pa.schema([
    ('id', pa.int32(), False),
    ('cube', pa.list_(pa.list_(pa.list_(pa.int32()))))  # 3D array
])

triple_nested_data = [
    {
        'id': 1,
        # 2x2x2 cube: [[[1,2],[3,4]], [[5,6],[7,8]]]
        'cube': [
            [[1, 2], [3, 4]],
            [[5, 6], [7, 8]]
        ]
    },
    {
        'id': 2,
        # Irregular: [[[10]], [[20,21],[22]]]
        'cube': [
            [[10]],
            [[20, 21], [22]]
        ]
    },
    {
        'id': 3,
        # With empty inner lists: [[[]], [[100]]]
        'cube': [
            [[]],
            [[100]]
        ]
    },
    {
        'id': 4,
        # Empty outer list
        'cube': []
    },
    {
        'id': 5,
        # Null
        'cube': None
    }
]

triple_nested_table = pa.Table.from_pylist(triple_nested_data, schema=triple_nested_schema)
pq.write_table(
    triple_nested_table,
    'core/src/test/resources/triple_nested_list_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated triple_nested_list_test.parquet:")
print("  - Schema: id, cube: list<list<list<int32>>>")
print("  - Data: 5 rows with 3-level nested lists")

# 8b. List of list of struct (hardwood-hq/hardwood#283 regression fixture)
row_struct_type = pa.struct([
    ('name', pa.string()),
    ('score', pa.int32())
])

list_of_list_of_struct_schema = pa.schema([
    ('id', pa.int32(), False),
    ('matrix', pa.list_(pa.list_(row_struct_type)))
])

list_of_list_of_struct_data = [
    # Row 0: 2 outer rows x variable inner cells
    {
        'id': 1,
        'matrix': [
            [
                {'name': 'a00', 'score': 10},
                {'name': 'a01', 'score': 11}
            ],
            [
                {'name': 'a10', 'score': 20},
                {'name': 'a11', 'score': 21},
                {'name': 'a12', 'score': 22}
            ]
        ]
    },
    # Row 1: single outer row, inner list mixing struct, null-struct, and struct with
    # null field (exercises struct-null vs field-null distinction)
    {
        'id': 2,
        'matrix': [
            [
                {'name': 'b00', 'score': 30},
                None,
                {'name': None, 'score': 31}
            ]
        ]
    },
    # Row 2: outer row containing an empty inner list
    {
        'id': 3,
        'matrix': [
            []
        ]
    },
    # Row 3: empty outer list
    {
        'id': 4,
        'matrix': []
    },
    # Row 4: null outer list
    {
        'id': 5,
        'matrix': None
    }
]

list_of_list_of_struct_table = pa.Table.from_pylist(
    list_of_list_of_struct_data, schema=list_of_list_of_struct_schema)
pq.write_table(
    list_of_list_of_struct_table,
    'core/src/test/resources/list_of_list_of_struct_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated list_of_list_of_struct_test.parquet:")
print("  - Schema: id, matrix: list<list<struct<name, score>>>")
print("  - Data: 5 rows covering populated, empty-inner, empty-outer, null-outer")

# ============================================================================
# Delta Encoding Test Files
# ============================================================================

# 9. DELTA_BINARY_PACKED encoding for INT32/INT64
delta_int_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value_i32', pa.int32(), False),
    ('value_i64', pa.int64(), False),
])

# Use sequential and patterned values to test delta encoding well
delta_int_data = {
    'id': list(range(1, 201)),  # 1 to 200 (200 values - enough to span multiple miniblocks)
    'value_i32': [i * 10 for i in range(1, 201)],  # 10, 20, 30, ... (constant delta = 10)
    'value_i64': [i * i for i in range(1, 201)],  # 1, 4, 9, 16, ... (varying deltas)
}

delta_int_table = pa.table(delta_int_data, schema=delta_int_schema)

# Force DELTA_BINARY_PACKED encoding for all integer columns
pq.write_table(
    delta_int_table,
    'core/src/test/resources/delta_binary_packed_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    column_encoding={'id': 'DELTA_BINARY_PACKED', 'value_i32': 'DELTA_BINARY_PACKED', 'value_i64': 'DELTA_BINARY_PACKED'}
)

print("\nGenerated delta_binary_packed_test.parquet:")
print("  - Encoding: DELTA_BINARY_PACKED")
print("  - Data: 200 rows with id, value_i32, value_i64")

# 10. DELTA_BINARY_PACKED with optional columns (nulls)
delta_optional_schema = pa.schema([
    ('id', pa.int32(), False),
    ('optional_value', pa.int32(), True),  # nullable
])

delta_optional_data = {
    'id': list(range(1, 101)),  # 1 to 100
    'optional_value': [i * 5 if i % 3 != 0 else None for i in range(1, 101)],  # every 3rd value is null
}

delta_optional_table = pa.table(delta_optional_data, schema=delta_optional_schema)

pq.write_table(
    delta_optional_table,
    'core/src/test/resources/delta_binary_packed_optional_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    column_encoding={'id': 'DELTA_BINARY_PACKED', 'optional_value': 'DELTA_BINARY_PACKED'}
)

print("\nGenerated delta_binary_packed_optional_test.parquet:")
print("  - Encoding: DELTA_BINARY_PACKED with nullable column")
print("  - Data: 100 rows, every 3rd optional_value is null")

# 11. DELTA_LENGTH_BYTE_ARRAY encoding for strings
delta_string_schema = pa.schema([
    ('id', pa.int64(), False),
    ('name', pa.string(), False),
    ('description', pa.string(), False),
])

delta_string_data = {
    'id': [1, 2, 3, 4, 5],
    'name': ['Hello', 'World', 'Foobar', 'Test', 'Delta'],
    'description': ['Short', 'A bit longer text', 'Medium length', 'Tiny', 'Another string value'],
}

delta_string_table = pa.table(delta_string_data, schema=delta_string_schema)

pq.write_table(
    delta_string_table,
    'core/src/test/resources/delta_length_byte_array_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    column_encoding={'name': 'DELTA_LENGTH_BYTE_ARRAY', 'description': 'DELTA_LENGTH_BYTE_ARRAY'}
)

print("\nGenerated delta_length_byte_array_test.parquet:")
print("  - Encoding: DELTA_LENGTH_BYTE_ARRAY for string columns")
print("  - Data: 5 rows with id, name, description")

# 12. DELTA_BYTE_ARRAY encoding for strings with common prefixes
delta_byte_array_schema = pa.schema([
    ('id', pa.int32(), False),
    ('prefix_strings', pa.string(), False),
    ('varying_strings', pa.string(), False),
])

# Strings with common prefixes - ideal for DELTA_BYTE_ARRAY encoding
delta_byte_array_data = {
    'id': [1, 2, 3, 4, 5, 6, 7, 8],
    # Strings that share common prefixes with previous values
    'prefix_strings': [
        'apple',
        'application',  # shares 'appl' with 'apple'
        'apply',        # shares 'appl' with 'application'
        'banana',       # no prefix shared with 'apply'
        'bandana',      # shares 'ban' with 'banana'
        'band',         # shares 'band' with 'bandana'
        'bandwidth',    # shares 'band' with 'band'
        'ban'           # shares 'ban' with 'bandwidth'
    ],
    # Strings with some common prefixes
    'varying_strings': [
        'hello',
        'world',        # no common prefix
        'wonderful',    # shares 'wo' with 'world'
        'wonder',       # shares 'wonder' with 'wonderful'
        'wander',       # shares 'w' with 'wonder'
        'wandering',    # shares 'wander' with 'wander'
        'test',         # no common prefix
        'testing'       # shares 'test' with 'test'
    ],
}

delta_byte_array_table = pa.table(delta_byte_array_data, schema=delta_byte_array_schema)

pq.write_table(
    delta_byte_array_table,
    'core/src/test/resources/delta_byte_array_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    column_encoding={'prefix_strings': 'DELTA_BYTE_ARRAY', 'varying_strings': 'DELTA_BYTE_ARRAY'}
)

print("\nGenerated delta_byte_array_test.parquet:")
print("  - Encoding: DELTA_BYTE_ARRAY for string columns")
print("  - Data: 8 rows with id, prefix_strings, varying_strings")

# 13. DELTA_BYTE_ARRAY encoding for FIXED_LEN_BYTE_ARRAY columns.
FLBA_LEN = 4
required_vals = [
    bytes([0xAA, 0xBB, 0x01, 0x00]),
    bytes([0xAA, 0xBB, 0x01, 0x01]),   # prefix len 3 with previous
    bytes([0xAA, 0xBB, 0x02, 0x00]),   # prefix len 2
    bytes([0xAA, 0xCC, 0x00, 0x00]),   # prefix len 1
    bytes([0xAA, 0xCC, 0x00, 0xFF]),   # prefix len 3
    bytes([0xAA, 0xCC, 0x01, 0x00]),   # prefix len 3
    bytes([0xFF, 0x00, 0x00, 0x00]),   # no common prefix
    bytes([0xFF, 0x00, 0x00, 0x01]),   # prefix len 3
    bytes([0xFF, 0x00, 0x01, 0x00]),   # prefix len 2
    bytes([0xFF, 0xFF, 0x00, 0x00]),   # prefix len 1
]

optional_vals = [v if i % 3 != 0 else None
                for i, v in enumerate(required_vals)]

flba_schema = pa.schema([
    ('id',       pa.int32(),         False),  # REQUIRED
    ('tag_req',  pa.binary(FLBA_LEN), False), # REQUIRED FIXED_LEN_BYTE_ARRAY
    ('tag_opt',  pa.binary(FLBA_LEN), True),  # OPTIONAL FIXED_LEN_BYTE_ARRAY
])

flba_table = pa.table(
    {
        'id':      list(range(1, 11)),
        'tag_req': required_vals,
        'tag_opt': optional_vals,
    },
    schema=flba_schema,
)

pq.write_table(
    flba_table,
    'core/src/test/resources/delta_byte_array_flba_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    column_encoding={'tag_req': 'DELTA_BYTE_ARRAY', 'tag_opt': 'DELTA_BYTE_ARRAY'},
)

print("\nGenerated delta_byte_array_flba_test.parquet:")
print("  - Encoding: DELTA_BYTE_ARRAY on FIXED_LEN_BYTE_ARRAY(4) columns")
print("  - Columns: id (INT32), tag_req (REQUIRED), tag_opt (OPTIONAL with nulls on rows 0,3,6,9)")
print("  - 10 rows with fixed prefix-sharing byte patterns")


# 12b. FIXED_LEN_BYTE_ARRAY nested inside a struct, list, and map value. Exercises
# the struct/list/map FIXED materialize paths on the Avro reader, which differ from
# the top-level path covered by delta_byte_array_flba_test.parquet.
nested_flba_schema = pa.schema([
    ('id', pa.int32(), False),
    ('s', pa.struct([('tag', pa.binary(FLBA_LEN))])),  # struct<tag: fixed(4)>
    ('l', pa.list_(pa.binary(FLBA_LEN))),              # list<fixed(4)>
    ('m', pa.map_(pa.string(), pa.binary(FLBA_LEN))),  # map<string, fixed(4)>
])

nested_flba_data = [
    {
        'id': 1,
        's': {'tag': bytes([0x00, 0x01, 0x02, 0x03])},
        'l': [bytes([0x10, 0x11, 0x12, 0x13]), bytes([0x20, 0x21, 0x22, 0x23])],
        'm': [('a', bytes([0x30, 0x31, 0x32, 0x33])),
              ('b', bytes([0x40, 0x41, 0x42, 0x43]))],
    },
    {
        'id': 2,
        # High-bit-set bytes exercise the sign-byte handling in wrapFixed.
        's': {'tag': bytes([0xFF, 0xFE, 0xFD, 0xFC])},
        'l': [bytes([0x50, 0x51, 0x52, 0x53])],
        'm': [('c', bytes([0x60, 0x61, 0x62, 0x63]))],
    },
]

nested_flba_table = pa.Table.from_pylist(nested_flba_data, schema=nested_flba_schema)
pq.write_table(
    nested_flba_table,
    'core/src/test/resources/nested_flba_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)

print("\nGenerated nested_flba_test.parquet:")
print("  - Schema: id, s: struct<tag: fixed(4)>, l: list<fixed(4)>, m: map<string, fixed(4)>")
print("  - Exercises the struct/list/map FIXED materialize paths on the Avro reader")


# 12c. list<decimal> — a DECIMAL stored as FIXED_LEN_BYTE_ARRAY nested inside a
# list. The Avro element type is a `fixed` carrying the decimal logical type, but
# the list materialize path decodes decimal elements to BigDecimal rather than raw
# bytes, exercising the FIXED-vs-decimal branch in materializeListElement.
list_decimal_flba_schema = pa.schema([
    ('id', pa.int32(), False),
    ('amounts', pa.list_(pa.decimal128(10, 2))),  # list<decimal(10,2)> stored as FLBA
])

list_decimal_flba_data = [
    {'id': 1, 'amounts': [Decimal('1.23'), Decimal('45.67')]},
    {'id': 2, 'amounts': [Decimal('-9.99')]},
]

list_decimal_flba_table = pa.Table.from_pylist(list_decimal_flba_data, schema=list_decimal_flba_schema)
pq.write_table(
    list_decimal_flba_table,
    'core/src/test/resources/list_decimal_flba_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)

print("\nGenerated list_decimal_flba_test.parquet:")
print("  - Schema: id, amounts: list<decimal(10,2)> stored as FIXED_LEN_BYTE_ARRAY")
print("  - Exercises the list FIXED materialize path for decimal-annotated elements")


# ============================================================================
# Map Test Files
# ============================================================================

# 13. Simple map test (map<string, int32>)
simple_map_schema = pa.schema([
    ('id', pa.int32(), False),
    ('name', pa.string(), False),
    ('attributes', pa.map_(pa.string(), pa.int32())),  # map<string, int32>
])

simple_map_data = [
    {
        'id': 1,
        'name': 'Alice',
        'attributes': [('age', 30), ('score', 95), ('level', 5)]
    },
    {
        'id': 2,
        'name': 'Bob',
        'attributes': [('age', 25), ('score', 88)]  # different number of entries
    },
    {
        'id': 3,
        'name': 'Charlie',
        'attributes': []  # empty map
    },
    {
        'id': 4,
        'name': 'Diana',
        'attributes': None  # null map
    },
    {
        'id': 5,
        'name': 'Eve',
        'attributes': [('single_key', 42)]  # single entry
    },
    {
        'id': 6,
        'name': 'Frank',
        # Duplicate 'dup' key. The Parquet spec mandates last-value-wins for
        # duplicate keys, so a lookup of 'dup' must surface 40, not 10.
        'attributes': [('dup', 10), ('other', 20), ('dup', 30), ('dup', 40)]
    }
]

simple_map_table = pa.Table.from_pylist(simple_map_data, schema=simple_map_schema)
pq.write_table(
    simple_map_table,
    'core/src/test/resources/simple_map_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated simple_map_test.parquet:")
print("  - Schema: id, name, attributes: map<string, int32>")
print("  - Data: 6 rows with varying map sizes including empty, null, and duplicate keys")

# 14. Map with different value types
map_types_schema = pa.schema([
    ('id', pa.int32(), False),
    ('string_map', pa.map_(pa.string(), pa.string())),    # map<string, string>
    ('int_map', pa.map_(pa.int32(), pa.int64())),         # map<int32, int64>
    ('bool_map', pa.map_(pa.string(), pa.bool_())),       # map<string, bool>
])

map_types_data = [
    {
        'id': 1,
        'string_map': [('greeting', 'hello'), ('farewell', 'goodbye')],
        'int_map': [(1, 100), (2, 200), (3, 300)],
        'bool_map': [('active', True), ('verified', False)]
    },
    {
        'id': 2,
        'string_map': [('color', 'blue')],
        'int_map': [(10, 1000)],
        'bool_map': [('enabled', True)]
    },
    {
        'id': 3,
        'string_map': [],
        'int_map': [],
        'bool_map': []
    }
]

map_types_table = pa.Table.from_pylist(map_types_data, schema=map_types_schema)
pq.write_table(
    map_types_table,
    'core/src/test/resources/map_types_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated map_types_test.parquet:")
print("  - Schema: id, string_map: map<string,string>, int_map: map<int32,int64>, bool_map: map<string,bool>")
print("  - Data: 3 rows with different map value types")

# 15. Map of maps test (map<string, map<string, int32>>)
map_of_maps_schema = pa.schema([
    ('id', pa.int32(), False),
    ('name', pa.string(), False),
    ('nested_map', pa.map_(pa.string(), pa.map_(pa.string(), pa.int32()))),  # map<string, map<string, int32>>
])

map_of_maps_data = [
    {
        'id': 1,
        'name': 'Department A',
        'nested_map': [
            ('team1', [('alice', 100), ('bob', 95)]),
            ('team2', [('charlie', 88), ('diana', 92), ('eve', 90)])
        ]
    },
    {
        'id': 2,
        'name': 'Department B',
        'nested_map': [
            ('solo_team', [('frank', 75)])
        ]
    },
    {
        'id': 3,
        'name': 'Department C',
        'nested_map': [
            ('empty_team', [])  # inner map is empty
        ]
    },
    {
        'id': 4,
        'name': 'Department D',
        'nested_map': []  # outer map is empty
    },
    {
        'id': 5,
        'name': 'Department E',
        'nested_map': None  # null map
    }
]

map_of_maps_table = pa.Table.from_pylist(map_of_maps_data, schema=map_of_maps_schema)
pq.write_table(
    map_of_maps_table,
    'core/src/test/resources/map_of_maps_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated map_of_maps_test.parquet:")
print("  - Schema: id, name, nested_map: map<string, map<string, int32>>")
print("  - Data: 5 rows with nested maps including empty and null cases")

# 16. List of maps test (list<map<string, int32>>)
list_of_maps_schema = pa.schema([
    ('id', pa.int32(), False),
    ('map_list', pa.list_(pa.map_(pa.string(), pa.int32()))),  # list<map<string, int32>>
])

list_of_maps_data = [
    {
        'id': 1,
        'map_list': [
            [('a', 1), ('b', 2)],
            [('c', 3)],
            [('d', 4), ('e', 5), ('f', 6)]
        ]
    },
    {
        'id': 2,
        'map_list': [
            [('single', 100)]
        ]
    },
    {
        'id': 3,
        'map_list': [
            []  # empty map in list
        ]
    },
    {
        'id': 4,
        'map_list': []  # empty list
    },
    {
        'id': 5,
        'map_list': None  # null list
    }
]

list_of_maps_table = pa.Table.from_pylist(list_of_maps_data, schema=list_of_maps_schema)
pq.write_table(
    list_of_maps_table,
    'core/src/test/resources/list_of_maps_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated list_of_maps_test.parquet:")
print("  - Schema: id, map_list: list<map<string, int32>>")
print("  - Data: 5 rows with lists of maps")

# 17. Map with struct values (map<string, struct>)
person_type = pa.struct([
    ('name', pa.string()),
    ('age', pa.int32())
])

map_struct_value_schema = pa.schema([
    ('id', pa.int32(), False),
    ('people', pa.map_(pa.string(), person_type)),  # map<string, Person>
])

map_struct_value_data = [
    {
        'id': 1,
        'people': [
            ('employee1', {'name': 'Alice', 'age': 30}),
            ('employee2', {'name': 'Bob', 'age': 25})
        ]
    },
    {
        'id': 2,
        'people': [
            ('manager', {'name': 'Charlie', 'age': 45})
        ]
    },
    {
        'id': 3,
        'people': []
    }
]

map_struct_value_table = pa.Table.from_pylist(map_struct_value_data, schema=map_struct_value_schema)
pq.write_table(
    map_struct_value_table,
    'core/src/test/resources/map_struct_value_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated map_struct_value_test.parquet:")
print("  - Schema: id, people: map<string, Person(name, age)>")
print("  - Data: 3 rows with maps containing struct values")

# 17b. Map value containing a list (hardwood-hq/hardwood#293 regression fixture).
# Exercises the key/value row alignment when the value column has more rep levels
# than the key column (value column emits one record per inner list element plus
# one marker for empty/null inner lists).
scored_value_type = pa.struct([
    ('scores', pa.list_(pa.int32()))
])

map_with_list_value_schema = pa.schema([
    ('id', pa.int32(), False),
    ('entries', pa.map_(pa.string(), scored_value_type))
])

map_with_list_value_data = [
    # Row 0: single entry, non-empty list
    {
        'id': 1,
        'entries': [
            ('a', {'scores': [10, 20]})
        ]
    },
    # Row 1: four entries covering non-empty, empty, null-struct, null-list
    {
        'id': 2,
        'entries': [
            ('b', {'scores': [30, 40, 50]}),
            ('c', {'scores': []}),
            ('d', None),
            ('e', {'scores': None})
        ]
    },
    # Row 2: empty map
    {
        'id': 3,
        'entries': []
    }
]

map_with_list_value_table = pa.Table.from_pylist(
    map_with_list_value_data, schema=map_with_list_value_schema)
pq.write_table(
    map_with_list_value_table,
    'core/src/test/resources/map_with_list_value_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated map_with_list_value_test.parquet:")
print("  - Schema: id, entries: map<string, struct<scores: list<int32>>>")
print("  - Data: 3 rows covering non-empty/empty/null value-struct/null-inner-list")

# ============================================================================
# Primitive Types Test Files (for index-based accessor testing)
# ============================================================================

# 18. All primitive types in one file (for testing index-based accessors)
primitive_types_schema = pa.schema([
    ('int_col', pa.int32(), False),
    ('long_col', pa.int64(), False),
    ('float_col', pa.float32(), False),
    ('double_col', pa.float64(), False),
    ('bool_col', pa.bool_(), False),
    ('string_col', pa.string(), False),
    ('binary_col', pa.binary(), False),
])

primitive_types_data = {
    'int_col': [1, 2, 3],
    'long_col': [100, 200, 300],
    'float_col': [1.5, 2.5, 3.5],
    'double_col': [10.5, 20.5, 30.5],
    'bool_col': [True, False, True],
    'string_col': ['hello', 'world', 'test'],
    'binary_col': [b'\x00\x01\x02', b'\x03\x04\x05', b'\x06\x07\x08'],
}

primitive_types_table = pa.table(primitive_types_data, schema=primitive_types_schema)
pq.write_table(
    primitive_types_table,
    'core/src/test/resources/primitive_types_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated primitive_types_test.parquet:")
print("  - Schema: int_col, long_col, float_col, double_col, bool_col, string_col, binary_col")
print("  - Data: 3 rows with all primitive types for index-based accessor testing")

# 19. Lists of primitive types (int, long, double) for testing getListOfLongs/Doubles
primitive_lists_schema = pa.schema([
    ('id', pa.int32(), False),
    ('int_list', pa.list_(pa.int32())),
    ('long_list', pa.list_(pa.int64())),
    ('double_list', pa.list_(pa.float64())),
])

primitive_lists_data = [
    {
        'id': 1,
        'int_list': [1, 2, 3],
        'long_list': [100, 200, 300],
        'double_list': [1.1, 2.2, 3.3],
    },
    {
        'id': 2,
        'int_list': [10, 20],
        'long_list': [1000],
        'double_list': [10.5, 20.5],
    },
    {
        'id': 3,
        'int_list': [],
        'long_list': [1, 2, 3, 4, 5],
        'double_list': [],
    },
    {
        'id': 4,
        'int_list': None,
        'long_list': None,
        'double_list': None,
    }
]

primitive_lists_table = pa.Table.from_pylist(primitive_lists_data, schema=primitive_lists_schema)
pq.write_table(
    primitive_lists_table,
    'core/src/test/resources/primitive_lists_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated primitive_lists_test.parquet:")
print("  - Schema: id, int_list: list<int32>, long_list: list<int64>, double_list: list<float64>")
print("  - Data: 4 rows with primitive lists including empty and null cases")

# ============================================================================
# GZIP Compressed Test File (for libdeflate integration testing)
# ============================================================================

# 20. GZIP compressed file for testing libdeflate decompression
gzip_test_schema = pa.schema([
    ('id', pa.int32(), False),
    ('name', pa.string(), False),
    ('value', pa.int64(), False),
])

gzip_test_data = {
    'id': [1, 2, 3, 4, 5],
    'name': ['Alice', 'Bob', 'Charlie', 'Diana', 'Eve'],
    'value': [100, 200, 300, 400, 500],
}

gzip_test_table = pa.table(gzip_test_data, schema=gzip_test_schema)
pq.write_table(
    gzip_test_table,
    'integration-test/src/test/resources/gzip_compressed.parquet',
    use_dictionary=False,
    compression='gzip',
    data_page_version='1.0'
)

print("\nGenerated gzip_compressed.parquet (in integration-test):")
print("  - Encoding: PLAIN")
print("  - Compression: GZIP")
print("  - Data: 5 rows with id, name, value")

# ============================================================================
# Page Index Test File (for Offset Index support testing)
# ============================================================================

# 21. File with page index enabled and small page size to produce multiple data pages
page_index_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), False),
    ('category', pa.string(), False),
])

# Generate enough rows so that with a small page size we get multiple data pages
num_rows = 10000
page_index_data = {
    'id': list(range(1, num_rows + 1)),
    'value': [i * 7 for i in range(1, num_rows + 1)],
    'category': [f'cat_{i % 50}' for i in range(1, num_rows + 1)],
}

page_index_table = pa.table(page_index_data, schema=page_index_schema)

pq.write_table(
    page_index_table,
    'core/src/test/resources/page_index_test.parquet',
    use_dictionary=['category'],
    compression=None,
    data_page_version='1.0',
    data_page_size=4096,  # Small page size to produce many pages
    write_page_index=True
)

print("\nGenerated page_index_test.parquet:")
print("  - Encoding: PLAIN for id/value, DICTIONARY for category")
print("  - Compression: UNCOMPRESSED")
print(f"  - Data: {num_rows} rows with small page size (4096) and page index enabled")

# ============================================================================
# CLI Long Value Test File
# ============================================================================

cli_long_value_schema = pa.schema([
    ('s', pa.string(), False),
])
cli_long_value_values = [
    'the-quick-brown-fox-jumps-over-the-lazy-dog-0',
    'the-quick-brown-fox-jumps-over-the-lazy-dog-1',
    'the-quick-brown-fox-jumps-over-the-lazy-dog-2',
    'the-quick-brown-fox-jumps-over-the-lazy-dog-3',
]
cli_long_value_table = pa.table({'s': cli_long_value_values}, schema=cli_long_value_schema)

pq.write_table(
    cli_long_value_table,
    'core/src/test/resources/cli_long_value_test.parquet',
    use_dictionary=True,
    compression=None,
    data_page_version='1.0',
    write_statistics=True,
    write_page_index=True,
)

print("\nGenerated cli_long_value_test.parquet:")
print("  - Dictionary-encoded STRING column s")
print("  - Four distinct 45-byte values with statistics and page index")
cli_unicode_value_table = pa.table(
    {'s': ['aaaaaaaaaaaaaaaaaa😀b', 'aaaaaaaaaaaaaaaaaa😀c']},
    schema=cli_long_value_schema,
)
pq.write_table(
    cli_unicode_value_table,
    'core/src/test/resources/cli_unicode_value_test.parquet',
    use_dictionary=True,
    compression=None,
    data_page_version='1.0',
    write_statistics=True,
    write_page_index=True,
)
print("  - Two distinct values with an emoji at the truncation boundary")

# Wide glyphs occupy two terminal cells per char, so a preview cut by char count
# overflows its cell, and a cut through an emoji splits its surrogate pair. The
# CJK value is 40 chars / 80 cells; the emoji value puts the emoji's two chars
# across the dive Dictionary screen's 60-cell preview boundary. The key/value
# entry does the same against the Overview facts pane's 32-cell value column;
# the second entry carries an escape sequence in its key.
cli_wide_value_table = pa.table(
    {'s': ['\u6f22' * 40, 'a' * 58 + '\U0001F600' + 'bbbbb']},
    schema=cli_long_value_schema.with_metadata({
        b'wide.key': ('\u6f22' * 20).encode('utf-8'),
        b'ctl\x1b[31m.key': b'v',
    }),
)
pq.write_table(
    cli_wide_value_table,
    'core/src/test/resources/cli_wide_value_test.parquet',
    use_dictionary=True,
    compression=None,
    data_page_version='1.0',
)
print("\nGenerated cli_wide_value_test.parquet:")
print("  - Dictionary-encoded STRING column s: 40 CJK chars, and an emoji across the 60-cell boundary")
print("  - Key/value entries wide.key (20 CJK chars) and one whose key holds an ANSI escape")

# ============================================================================
# CRC Checksum Test Files
# ============================================================================

# 22. Plain encoding with CRC page checksums enabled
pq.write_table(simple_table, 'core/src/test/resources/plain_with_crc.parquet',
               write_page_checksum=True,
               use_dictionary=False,
               compression=None,
               data_page_version='1.0')

print("\nGenerated plain_with_crc.parquet:")
print("  - Encoding: PLAIN (use_dictionary=False)")
print("  - Compression: UNCOMPRESSED (compression=None)")
print("  - CRC: Enabled (write_page_checksum=True)")
print("  - Data: id=[1,2,3], value=[100,200,300] - NO NULLS")

# 23. Dictionary encoding with CRC page checksums enabled
pq.write_table(table_dict, 'core/src/test/resources/dictionary_with_crc.parquet',
               write_page_checksum=True,
               use_dictionary=['category'],
               compression=None,
               data_page_version='1.0')

print("\nGenerated dictionary_with_crc.parquet:")
print("  - Encoding: DICTIONARY for category column")
print("  - Compression: UNCOMPRESSED (compression=None)")
print("  - CRC: Enabled (write_page_checksum=True)")
print("  - Data: id=[1,2,3,4,5], category=['A','B','A','C','B']")

# ============================================================================
# Predicate Push-Down Test Files (multi-row-group with known statistics)
# ============================================================================

# 22. Multi-row-group file with INT64 column for predicate push-down testing
# RG1: id 1-100, value 1-100
# RG2: id 101-200, value 101-200
# RG3: id 201-300, value 201-300
filter_int_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), False),
    ('label', pa.string(), False),
])

rg1 = pa.table({
    'id': list(range(1, 101)),
    'value': list(range(1, 101)),
    'label': [f'rg1_{i}' for i in range(1, 101)],
}, schema=filter_int_schema)

rg2 = pa.table({
    'id': list(range(101, 201)),
    'value': list(range(101, 201)),
    'label': [f'rg2_{i}' for i in range(101, 201)],
}, schema=filter_int_schema)

rg3 = pa.table({
    'id': list(range(201, 301)),
    'value': list(range(201, 301)),
    'label': [f'rg3_{i}' for i in range(201, 301)],
}, schema=filter_int_schema)

combined = pa.concat_tables([rg1, rg2, rg3])

# Write with max_rows_per_row_group=100 to create 3 row groups
writer = pq.ParquetWriter(
    'core/src/test/resources/filter_pushdown_int.parquet',
    schema=filter_int_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=True,
)
writer.write_table(rg1)
writer.write_table(rg2)
writer.write_table(rg3)
writer.close()

print("\nGenerated filter_pushdown_int.parquet:")
print("  - 3 row groups: RG1 id/value 1-100, RG2 101-200, RG3 201-300")
print("  - Statistics enabled for predicate push-down testing")

# 23. Multi-row-group file with mixed types for predicate push-down testing
filter_mixed_schema = pa.schema([
    ('id', pa.int32(), False),
    ('price', pa.float64(), False),
    ('rating', pa.float32(), False),
    ('name', pa.string(), False),
    ('active', pa.bool_(), False),
])

mixed_rg1 = pa.table({
    'id': [1, 2, 3, 4, 5],
    'price': [10.0, 20.0, 30.0, 40.0, 50.0],
    'rating': [1.0, 2.0, 3.0, 4.0, 5.0],
    'name': ['apple', 'banana', 'cherry', 'date', 'elderberry'],
    'active': [True, True, True, True, True],
}, schema=filter_mixed_schema)

mixed_rg2 = pa.table({
    'id': [6, 7, 8, 9, 10],
    'price': [60.0, 70.0, 80.0, 90.0, 100.0],
    'rating': [6.0, 7.0, 8.0, 9.0, 10.0],
    'name': ['fig', 'grape', 'honeydew', 'imbe', 'jackfruit'],
    'active': [False, False, False, False, False],
}, schema=filter_mixed_schema)

mixed_rg3 = pa.table({
    'id': [11, 12, 13, 14, 15],
    'price': [110.0, 120.0, 130.0, 140.0, 150.0],
    'rating': [1.5, 2.5, 3.5, 4.5, 5.5],
    'name': ['kiwi', 'lemon', 'mango', 'nectarine', 'orange'],
    'active': [True, False, True, False, True],
}, schema=filter_mixed_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/filter_pushdown_mixed.parquet',
    schema=filter_mixed_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=True,
)
writer.write_table(mixed_rg1)
writer.write_table(mixed_rg2)
writer.write_table(mixed_rg3)
writer.close()

print("\nGenerated filter_pushdown_mixed.parquet:")
print("  - 3 row groups with mixed types (int32, float64, float32, string, bool)")
print("  - RG1: id 1-5, RG2: id 6-10, RG3: id 11-15")

# 24. Multi-row-group file with repeated (list) columns for predicate push-down testing
filter_list_schema = pa.schema([
    ('id', pa.int32(), False),
    ('scores', pa.list_(pa.int32())),
])

list_rg1 = pa.table({
    'id': [1, 2, 3],
    'scores': [[10, 20, 30], [5, 15], [25]],
}, schema=filter_list_schema)
# scores leaf values: 5..30

list_rg2 = pa.table({
    'id': [4, 5, 6],
    'scores': [[100, 200], [150], [110, 190]],
}, schema=filter_list_schema)
# scores leaf values: 100..200

list_rg3 = pa.table({
    'id': [7, 8, 9],
    'scores': [[300], [400, 500], [350, 450]],
}, schema=filter_list_schema)
# scores leaf values: 300..500

writer = pq.ParquetWriter(
    'core/src/test/resources/filter_pushdown_list.parquet',
    schema=filter_list_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=True,
)
writer.write_table(list_rg1)
writer.write_table(list_rg2)
writer.write_table(list_rg3)
writer.close()

print("\nGenerated filter_pushdown_list.parquet:")
print("  - 3 row groups with list<int32> column")
print("  - RG0: scores 5-30, RG1: scores 100-200, RG2: scores 300-500")

# 25. Multi-row-group file with nested struct columns for predicate push-down testing
filter_nested_schema = pa.schema([
    ('id', pa.int32(), False),
    ('address', pa.struct([
        ('city', pa.string()),
        ('zip', pa.int32()),
    ])),
])

nested_rg1 = pa.table({
    'id': [1, 2, 3],
    'address': [
        {'city': 'Austin', 'zip': 70000},
        {'city': 'Boston', 'zip': 71000},
        {'city': 'Chicago', 'zip': 72000},
    ],
}, schema=filter_nested_schema)
# city: Austin..Chicago, zip: 70000..72000

nested_rg2 = pa.table({
    'id': [4, 5, 6],
    'address': [
        {'city': 'Denver', 'zip': 80000},
        {'city': 'Eugene', 'zip': 81000},
        {'city': 'Fresno', 'zip': 82000},
    ],
}, schema=filter_nested_schema)
# city: Denver..Fresno, zip: 80000..82000

nested_rg3 = pa.table({
    'id': [7, 8, 9],
    'address': [
        {'city': 'Gary', 'zip': 90000},
        {'city': 'Houston', 'zip': 91000},
        {'city': 'Irvine', 'zip': 92000},
    ],
}, schema=filter_nested_schema)
# city: Gary..Irvine, zip: 90000..92000

writer = pq.ParquetWriter(
    'core/src/test/resources/filter_pushdown_nested.parquet',
    schema=filter_nested_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=True,
)
writer.write_table(nested_rg1)
writer.write_table(nested_rg2)
writer.write_table(nested_rg3)
writer.close()

print("\nGenerated filter_pushdown_nested.parquet:")
print("  - 3 row groups with struct column (address: {city, zip})")
print("  - RG0: zip 70000-72000, RG1: zip 80000-82000, RG2: zip 90000-92000")


# 25b. Multi-row-group file with a nested FLOAT32 leaf for double-IN push-down testing
filter_nested_float_schema = pa.schema([
    ('id', pa.int32(), False),
    ('m', pa.struct([
        ('d', pa.float32()),
    ])),
])

nested_float_rg1 = pa.table({
    'id': [1, 2, 3],
    'm': [{'d': 1.5}, {'d': 2.5}, {'d': 3.5}],
}, schema=filter_nested_float_schema)
# d: 1.5..3.5

nested_float_rg2 = pa.table({
    'id': [4, 5, 6],
    'm': [{'d': 4.5}, {'d': 5.5}, None],
}, schema=filter_nested_float_schema)
# d: 4.5..5.5, one null struct

nested_float_rg3 = pa.table({
    'id': [7, 8, 9],
    'm': [{'d': 6.5}, {'d': 7.5}, {'d': 8.5}],
}, schema=filter_nested_float_schema)
# d: 6.5..8.5

writer = pq.ParquetWriter(
    'core/src/test/resources/filter_pushdown_nested_float.parquet',
    schema=filter_nested_float_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=True,
)
writer.write_table(nested_float_rg1)
writer.write_table(nested_float_rg2)
writer.write_table(nested_float_rg3)
writer.close()

print("\nGenerated filter_pushdown_nested_float.parquet:")
print("  - 3 row groups with struct column (m: {d: float32})")
print("  - RG0: d 1.5-3.5, RG1: d 4.5-5.5 plus one null struct, RG2: d 6.5-8.5")

# Multi-file fixture for #577: two files with same schema and disjoint row ranges
multi_schema = pa.schema([('id', pa.int64(), False)])
for name, start, length in [('multi_file_part0', 0, 150), ('multi_file_part1', 150, 100)]:
    pq.write_table(
        pa.table({'id': list(range(start, start + length))}, schema=multi_schema),
        f'core/src/test/resources/{name}.parquet',
        use_dictionary=False,
        compression=None,
        data_page_version='2.0',
        row_group_size=50,
    )

# ===== Key-value metadata test file =====

kv_schema = pa.schema([
    ('id', pa.int64(), False),
    ('name', pa.string(), True)
])

kv_table = pa.table({
    'id': [1, 2, 3],
    'name': ['alice', 'bob', 'charlie']
}, schema=kv_schema)

kv_metadata = {
    b'app.version': b'1.2.3',
    b'writer.tool': b'hardwood-test',
    b'empty.value': b'',
}
kv_schema_with_meta = kv_schema.with_metadata(kv_metadata)
kv_table = kv_table.cast(kv_schema_with_meta)

pq.write_table(kv_table, 'core/src/test/resources/kv_metadata_test.parquet',
               use_dictionary=False,
               compression=None,
               data_page_version='1.0')

print("\nGenerated kv_metadata_test.parquet:")
print("  - Custom key-value metadata: app.version=1.2.3, writer.tool=hardwood-test, empty.value=''")
print("  - Also contains ARROW:schema metadata from pyarrow")

# ===== CLI `info` command key-value metadata test file =====
# Mirrors what real files carry in practice — Arrow's own embedded schema plus
# the row-metadata JSON Spark and pandas write — alongside the edge cases real
# writers don't reliably produce on demand: a value short enough to print in
# full, an empty one, a pair straddling the truncation boundary, and an entry
# with no value field at all.

cli_info_kv_schema = pa.schema([
    ('id', pa.int64(), False),
    ('name', pa.string(), True)
])

cli_info_kv_table = pa.table({
    'id': [1, 2, 3],
    'name': ['alice', 'bob', 'charlie']
}, schema=cli_info_kv_schema)

# JSON is minified (no spaces) so the truncation cutoff below is easy to compute:
# both are well past MAX_VALUE_WIDTH (60 cells) in InfoCommand.
cli_info_kv_pandas_metadata = (
    b'{"index_columns":["__index_level_0__"],"column_indexes":[{"name":null,'
    b'"field_name":null,"pandas_type":"unicode","numpy_type":"object","metadata":'
    b'{"encoding":"UTF-8"}}],"columns":[{"name":"order_id","field_name":"order_id",'
    b'"pandas_type":"int64","numpy_type":"int64","metadata":null},{"name":"customer",'
    b'"field_name":"customer","pandas_type":"unicode","numpy_type":"object","metadata":'
    b'null}],"creator":{"library":"pyarrow","version":"24.0.0"},"pandas_version":"2.2.0"}'
)
cli_info_kv_spark_metadata = (
    b'{"type":"struct","fields":[{"name":"order_id","type":"long","nullable":false,'
    b'"metadata":{}},{"name":"customer","type":"string","nullable":true,"metadata":{}},'
    b'{"name":"amount","type":"double","nullable":true,"metadata":{}}]}'
)

# A value of exactly MAX_VALUE_WIDTH cells prints in full; one cell more is cut
# short. The pair pins the boundary, which entries far away from it can't.
cli_info_kv_at_limit = b'b' * 60
cli_info_kv_over_limit = b'c' * 61

# Values are arbitrary writer-supplied bytes: a raw newline would break the
# column alignment and a raw escape sequence would drive the reader's terminal.
cli_info_kv_control_chars = b'line1\nline2\x1b[31m'

cli_info_kv_metadata = {
    b'short.key': b'1.2.3',
    b'empty.key': b'',
    b'absent.key': b'',
    b'at.limit.key': cli_info_kv_at_limit,
    b'over.limit.key': cli_info_kv_over_limit,
    b'control.key': cli_info_kv_control_chars,
    b'pandas': cli_info_kv_pandas_metadata,
    b'org.apache.spark.sql.parquet.row.metadata': cli_info_kv_spark_metadata,
}
cli_info_kv_schema_with_meta = cli_info_kv_schema.with_metadata(cli_info_kv_metadata)
cli_info_kv_table = cli_info_kv_table.cast(cli_info_kv_schema_with_meta)

cli_info_kv_path = 'core/src/test/resources/cli_info_kv_metadata_test.parquet'
pq.write_table(cli_info_kv_table, cli_info_kv_path,
               use_dictionary=False,
               compression=None,
               data_page_version='1.0')
# PyArrow appends its own ARROW:schema entry alongside the 8 custom ones above,
# for 9 total — left in place since it's exactly the kind of entry `info` needs
# to show a realistic reader.
# `KeyValue.value` is optional in parquet.thrift, but no writer will omit it on
# request, so `absent.key` is written with an empty value and stripped of the
# field afterwards.
clear_key_value_metadata_value(cli_info_kv_path, 'absent.key')

print("\nGenerated cli_info_kv_metadata_test.parquet:")
print("  - short.key=1.2.3 (no truncation), empty.key='' (0 bytes), absent.key (no value field)")
print("  - at.limit.key / over.limit.key: 60 and 61 chars, straddling the truncation boundary")
print("  - control.key: embedded newline and ANSI escape")
print("  - pandas / org.apache.spark.sql.parquet.row.metadata: realistic JSON (truncated)")
print("  - plus PyArrow's own ARROW:schema entry")

# ===== Column-level key-value metadata test file =====
# pyarrow doesn't write Thrift-level ColumnMetaData key_value_metadata (field 8),
# so we generate a base file and patch the Thrift footer manually.

import struct

def _write_varint(val):
    val = val & 0xFFFFFFFFFFFFFFFF
    buf = bytearray()
    while val > 0x7F:
        buf.append((val & 0x7F) | 0x80)
        val >>= 7
    buf.append(val & 0x7F)
    return bytes(buf)

def _write_zigzag(val):
    return _write_varint((val << 1) ^ (val >> 63))

_STOP = b'\x00'
_T_I32, _T_I64, _T_BIN, _T_LIST, _T_STRUCT, _T_DOUBLE = 0x05, 0x06, 0x08, 0x09, 0x0C, 0x07

class _ThriftWriter:
    def __init__(self):
        self.buf = bytearray()
        self.lf = 0
    def f(self, fid, tid):
        d = fid - self.lf
        self.buf += bytes([(d << 4) | tid]) if 0 < d <= 15 else (bytes([tid]) + _write_zigzag(fid))
        self.lf = fid
        return self
    def i32(self, v):  self.buf += _write_zigzag(v); return self
    def i64(self, v):  self.buf += _write_zigzag(v); return self
    def double(self, v):
        self.buf += struct.pack('<d', v)
        return self
    def s(self, v):    b = v.encode(); self.buf += _write_varint(len(b)) + b; return self
    def lst(self, t, n):
        self.buf += bytes([(n << 4) | t]) if n < 15 else (bytes([0xF0 | t]) + _write_varint(n))
        return self
    def raw(self, d):  self.buf += d; return self
    def end(self):     self.buf += _STOP; return self
    def out(self):     return bytes(self.buf)

def _kv_struct(k, v):
    w = _ThriftWriter(); w.f(1,_T_BIN).s(k).f(2,_T_BIN).s(v).end(); return w.out()

# SchemaElement fields: 1=type, 3=repetition_type, 4=name, 5=num_children, 6=converted_type, 10=logical_type
def _schema_elem(name, type_val=None, rep=None, num_children=None, ct=None, logical_type=None):
    w = _ThriftWriter()
    if type_val is not None: w.f(1, _T_I32).i32(type_val)
    if rep is not None:      w.f(3, _T_I32).i32(rep)
    w.f(4, _T_BIN).s(name)
    if num_children is not None: w.f(5, _T_I32).i32(num_children)
    if ct is not None:       w.f(6, _T_I32).i32(ct)
    if logical_type is not None: w.f(10, _T_STRUCT).raw(logical_type)
    w.end()
    return w.out()

# Generate base file to get data pages
col_kv_schema = pa.schema([pa.field('id', pa.int64(), False), pa.field('name', pa.string(), True)])
col_kv_table = pa.table({'id': [1, 2, 3], 'name': ['alice', 'bob', 'charlie']}, schema=col_kv_schema)
base_path = '/tmp/_col_kv_base.parquet'
pq.write_table(col_kv_table, base_path, use_dictionary=False, compression=None, data_page_version='1.0')

with open(base_path, 'rb') as f:
    base_data = f.read()
base_footer_len = struct.unpack('<I', base_data[-8:-4])[0]
pre_footer = base_data[:len(base_data) - 8 - base_footer_len]
base_pf = pq.ParquetFile(base_path)
base_rg = base_pf.metadata.row_group(0)

# Build FileMetaData with column-level kv metadata
fm = _ThriftWriter()
fm.f(1, _T_I32).i32(2)
fm.f(2, _T_LIST).lst(_T_STRUCT, 3)
fm.raw(_schema_elem("schema", num_children=2))
fm.raw(_schema_elem("id", type_val=2, rep=0))
fm.raw(_schema_elem("name", type_val=6, rep=1, ct=0))
fm.f(3, _T_I64).i64(3)
fm.f(4, _T_LIST).lst(_T_STRUCT, 1)

rw = _ThriftWriter()
rw.f(1, _T_LIST).lst(_T_STRUCT, 2)

column_kv_metadata = [
    [("col.origin", "primary-key")],
    [("col.encoding", "utf-8"), ("col.source", "user-input")],
]
enc_map = {'PLAIN': 0, 'RLE': 3, 'RLE_DICTIONARY': 8}

for ci in range(2):
    col = base_rg.column(ci)
    pt = 2 if ci == 0 else 6
    encs = [enc_map.get(str(e), 0) for e in col.encodings]

    cc = _ThriftWriter()
    cc.f(2, _T_I64).i64(col.file_offset)
    cc.f(3, _T_STRUCT)

    md = _ThriftWriter()
    md.f(1, _T_I32).i32(pt)
    md.f(2, _T_LIST).lst(_T_I32, len(encs))
    for e in encs: md.i32(e)
    md.f(3, _T_LIST).lst(_T_BIN, 1).s(col.path_in_schema)
    md.f(4, _T_I32).i32(0)
    md.f(5, _T_I64).i64(col.num_values)
    md.f(6, _T_I64).i64(col.total_uncompressed_size)
    md.f(7, _T_I64).i64(col.total_compressed_size)
    md.f(8, _T_LIST).lst(_T_STRUCT, len(column_kv_metadata[ci]))
    for k, v in column_kv_metadata[ci]: md.raw(_kv_struct(k, v))
    md.f(9, _T_I64).i64(col.data_page_offset)
    md.end()

    cc.raw(md.out()).end()
    rw.raw(cc.out())

rw.f(2, _T_I64).i64(base_rg.total_byte_size)
rw.f(3, _T_I64).i64(base_rg.num_rows)
rw.end()
fm.raw(rw.out())
fm.f(6, _T_BIN).s("hardwood-test-datagen")
fm.end()

footer_bytes = fm.out()
output = pre_footer + footer_bytes + struct.pack('<I', len(footer_bytes)) + b'PAR1'
with open('core/src/test/resources/column_kv_metadata_test.parquet', 'wb') as f:
    f.write(output)

print("\nGenerated column_kv_metadata_test.parquet:")
print("  - Column-level kv metadata on ColumnMetaData (Thrift field 8)")
print("  - id column: col.origin=primary-key")
print("  - name column: col.encoding=utf-8, col.source=user-input")

# ============================================================================
# Page-Level Column Index Push-Down Test File (Parquet v2)
# ============================================================================

# 27. Parquet v2 file with Column Index for page-level predicate pushdown testing
# Single row group, 10000 rows sorted by id, tiny pages to create ~10 pages with
# non-overlapping min/max ranges. Uses data_page_version='2.0' so PyArrow writes
# Column Index and Offset Index.
column_index_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), False),
])

column_index_table = pa.table({
    'id': list(range(0, 10000)),
    'value': list(range(1000, 11000)),
}, schema=column_index_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/column_index_pushdown.parquet',
    schema=column_index_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='2.0',
    data_page_size=128,
    write_statistics=True,
    write_page_index=True,
)
writer.write_table(column_index_table)
writer.close()

print("\nGenerated column_index_pushdown.parquet:")
print("  - 1 row group, 10000 rows, sorted id [0,9999] and value [1000,10999]")
print("  - Parquet v2 with Column Index and Offset Index")
print("  - ~10 pages of 1024 values each")

# 28. Same as above but with dictionary encoding, to test page-range I/O with dictionary pages
column_index_dict_schema = pa.schema([
    ('id', pa.int64(), False),
    ('category', pa.string(), False),
])

column_index_dict_table = pa.table({
    'id': list(range(0, 10000)),
    'category': [f'cat_{i % 10}' for i in range(10000)],
}, schema=column_index_dict_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/column_index_pushdown_dict.parquet',
    schema=column_index_dict_schema,
    use_dictionary=True,
    compression='NONE',
    data_page_version='2.0',
    data_page_size=128,
    write_statistics=True,
    write_page_index=True,
)
writer.write_table(column_index_dict_table)
writer.close()

print("\nGenerated column_index_pushdown_dict.parquet:")
print("  - 1 row group, 10000 rows, sorted id [0,9999], category with 10 distinct values")
print("  - Dictionary encoding enabled for both columns")
print("  - Parquet v2 with Column Index and Offset Index")

# Multi-row-group file with nested struct containing timestamp for predicate push-down testing
filter_nested_ts_schema = pa.schema([
    ('id', pa.int32(), False),
    ('event', pa.struct([
        ('ts', pa.timestamp('us', tz='UTC')),
        ('label', pa.string()),
    ])),
])

nested_ts_rg1 = pa.table({
    'id': [1, 2, 3],
    'event': [
        {'ts': datetime(2024, 1, 10, tzinfo=timezone.utc), 'label': 'a'},
        {'ts': datetime(2024, 1, 15, tzinfo=timezone.utc), 'label': 'b'},
        {'ts': datetime(2024, 1, 20, tzinfo=timezone.utc), 'label': 'c'},
    ],
}, schema=filter_nested_ts_schema)
# ts: 2024-01-10 .. 2024-01-20

nested_ts_rg2 = pa.table({
    'id': [4, 5, 6],
    'event': [
        {'ts': datetime(2024, 6, 1, tzinfo=timezone.utc), 'label': 'd'},
        {'ts': datetime(2024, 6, 15, tzinfo=timezone.utc), 'label': 'e'},
        {'ts': datetime(2024, 6, 30, tzinfo=timezone.utc), 'label': 'f'},
    ],
}, schema=filter_nested_ts_schema)
# ts: 2024-06-01 .. 2024-06-30

nested_ts_rg3 = pa.table({
    'id': [7, 8, 9],
    'event': [
        {'ts': datetime(2024, 12, 1, tzinfo=timezone.utc), 'label': 'g'},
        {'ts': datetime(2024, 12, 15, tzinfo=timezone.utc), 'label': 'h'},
        {'ts': datetime(2024, 12, 25, tzinfo=timezone.utc), 'label': 'i'},
    ],
}, schema=filter_nested_ts_schema)
# ts: 2024-12-01 .. 2024-12-25

writer = pq.ParquetWriter(
    'core/src/test/resources/filter_pushdown_nested_ts.parquet',
    schema=filter_nested_ts_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=True,
)
writer.write_table(nested_ts_rg1)
writer.write_table(nested_ts_rg2)
writer.write_table(nested_ts_rg3)
writer.close()

print("\nGenerated filter_pushdown_nested_ts.parquet:")
print("  - 3 row groups with struct column (event: {ts: timestamp[us, UTC], label: string})")
print("  - RG0: Jan 2024, RG1: Jun 2024, RG2: Dec 2024")

# =====================================================================
# Schema compatibility test files for issue #202
# These files share column names and physical types but differ in
# logical types, repetition types, or decimal parameters.
# =====================================================================

# --- Timestamp with MICROS ---
ts_micros_schema = pa.schema([
    ('id', pa.int64(), False),
    ('ts', pa.timestamp('us', tz='UTC'), False),
])
ts_micros_table = pa.table({
    'id': [1, 2],
    'ts': pa.array([
        datetime(2024, 1, 1, tzinfo=timezone.utc),
        datetime(2024, 6, 1, tzinfo=timezone.utc),
    ], type=pa.timestamp('us', tz='UTC')),
}, schema=ts_micros_schema)
pq.write_table(ts_micros_table, 'core/src/test/resources/compat_ts_micros.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("\nGenerated compat_ts_micros.parquet (timestamp micros UTC)")

# --- Timestamp with MILLIS ---
ts_millis_schema = pa.schema([
    ('id', pa.int64(), False),
    ('ts', pa.timestamp('ms', tz='UTC'), False),
])
ts_millis_table = pa.table({
    'id': [3, 4],
    'ts': pa.array([
        datetime(2024, 7, 1, tzinfo=timezone.utc),
        datetime(2024, 12, 1, tzinfo=timezone.utc),
    ], type=pa.timestamp('ms', tz='UTC')),
}, schema=ts_millis_schema)
pq.write_table(ts_millis_table, 'core/src/test/resources/compat_ts_millis.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_ts_millis.parquet (timestamp millis UTC)")

# --- Decimal(10, 2) stored as FIXED_LEN_BYTE_ARRAY ---
dec_10_2_schema = pa.schema([
    ('id', pa.int64(), False),
    ('amount', pa.decimal128(10, 2), False),
])
dec_10_2_table = pa.table({
    'id': [1, 2],
    'amount': pa.array([Decimal('123.45'), Decimal('678.90')], type=pa.decimal128(10, 2)),
}, schema=dec_10_2_schema)
pq.write_table(dec_10_2_table, 'core/src/test/resources/compat_decimal_10_2.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_decimal_10_2.parquet (decimal(10,2))")

# --- Decimal(10, 4) stored as FIXED_LEN_BYTE_ARRAY (same precision, different scale) ---
dec_10_4_schema = pa.schema([
    ('id', pa.int64(), False),
    ('amount', pa.decimal128(10, 4), False),
])
dec_10_4_table = pa.table({
    'id': [3, 4],
    'amount': pa.array([Decimal('123.4500'), Decimal('678.9000')], type=pa.decimal128(10, 4)),
}, schema=dec_10_4_schema)
pq.write_table(dec_10_4_table, 'core/src/test/resources/compat_decimal_10_4.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_decimal_10_4.parquet (decimal(10,4))")

# --- REQUIRED id + REQUIRED value ---
required_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), False),
])
required_table = pa.table({
    'id': [1, 2],
    'value': [100, 200],
}, schema=required_schema)
pq.write_table(required_table, 'core/src/test/resources/compat_required.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_required.parquet (all REQUIRED)")

# --- REQUIRED id + OPTIONAL value ---
optional_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), True),
])
optional_table = pa.table({
    'id': [3, 4],
    'value': [300, None],
}, schema=optional_schema)
pq.write_table(optional_table, 'core/src/test/resources/compat_optional_value.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_optional_value.parquet (value is OPTIONAL)")

# --- INT64 with no logical type (plain int) ---
plain_int_schema = pa.schema([
    ('id', pa.int64(), False),
    ('ts', pa.int64(), False),
])
plain_int_table = pa.table({
    'id': [1, 2],
    'ts': [1000, 2000],
}, schema=plain_int_schema)
pq.write_table(plain_int_table, 'core/src/test/resources/compat_plain_int64.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_plain_int64.parquet (ts is plain INT64, no logical type)")

# --- Cross-file leaf ordering (#903) ---
# Same two columns, opposite leaf order. Physical, logical and repetition types
# match per column name, so path-based schema validation accepts the pair; only
# the leaf ordinal differs.
order_ab_schema = pa.schema([
    ('a', pa.int64(), False),
    ('b', pa.int64(), False),
])
order_ab_table = pa.table({
    'a': [1, 2, 3],
    'b': [101, 102, 103],
}, schema=order_ab_schema)
pq.write_table(order_ab_table, 'core/src/test/resources/compat_order_ab.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("\nGenerated compat_order_ab.parquet (leaves a, b)")

order_ba_schema = pa.schema([
    ('b', pa.int64(), False),
    ('a', pa.int64(), False),
])
order_ba_table = pa.table({
    'b': [104, 105, 106],
    'a': [4, 5, 6],
}, schema=order_ba_schema)
pq.write_table(order_ba_table, 'core/src/test/resources/compat_order_ba.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_order_ba.parquet (leaves b, a - reordered)")

# Same reordering, but the two columns have different physical types, so reading
# the wrong ordinal yields a type mismatch rather than plausible values.
order_ab_mixed_schema = pa.schema([
    ('a', pa.int64(), False),
    ('b', pa.float64(), False),
])
order_ab_mixed_table = pa.table({
    'a': [1, 2, 3],
    'b': [1.5, 2.5, 3.5],
}, schema=order_ab_mixed_schema)
pq.write_table(order_ab_mixed_table, 'core/src/test/resources/compat_order_ab_mixed.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_order_ab_mixed.parquet (leaves a:INT64, b:DOUBLE)")

order_ba_mixed_schema = pa.schema([
    ('b', pa.float64(), False),
    ('a', pa.int64(), False),
])
order_ba_mixed_table = pa.table({
    'b': [4.5, 5.5, 6.5],
    'a': [4, 5, 6],
}, schema=order_ba_mixed_schema)
pq.write_table(order_ba_mixed_table, 'core/src/test/resources/compat_order_ba_mixed.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_order_ba_mixed.parquet (leaves b:DOUBLE, a:INT64 - reordered)")

# Extra leading column: 'a' and 'b' are present with matching types but shifted
# one ordinal to the right by a column the projection never asks for.
order_x_ab_schema = pa.schema([
    ('x', pa.int64(), False),
    ('a', pa.int64(), False),
    ('b', pa.int64(), False),
])
order_x_ab_table = pa.table({
    'x': [900, 901, 902],
    'a': [4, 5, 6],
    'b': [104, 105, 106],
}, schema=order_x_ab_schema)
pq.write_table(order_x_ab_table, 'core/src/test/resources/compat_order_x_ab.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_order_x_ab.parquet (leaves x, a, b - extra leading column)")

# Fewer columns than the reference schema: 'b' exists and matches, but sits at an
# ordinal the reference schema does not have.
order_b_only_schema = pa.schema([
    ('b', pa.int64(), False),
])
order_b_only_table = pa.table({
    'b': [104, 105, 106],
}, schema=order_b_only_schema)
pq.write_table(order_b_only_table, 'core/src/test/resources/compat_order_b_only.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_order_b_only.parquet (leaf b only)")

# FIXED_LEN_BYTE_ARRAY columns differing only in width. Physical, logical and
# repetition types are identical; typeLength is not.
flba_4_schema = pa.schema([('v', pa.binary(4), False)])
flba_4_table = pa.table({'v': [b'aaaa', b'bbbb']}, schema=flba_4_schema)
pq.write_table(flba_4_table, 'core/src/test/resources/compat_flba_4.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_flba_4.parquet (FIXED_LEN_BYTE_ARRAY(4))")

flba_8_schema = pa.schema([('v', pa.binary(8), False)])
flba_8_table = pa.table({'v': [b'cccccccc', b'dddddddd']}, schema=flba_8_schema)
pq.write_table(flba_8_table, 'core/src/test/resources/compat_flba_8.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_flba_8.parquet (FIXED_LEN_BYTE_ARRAY(8))")

# Same leaf path 'g.v' under a required vs an optional group. The leaf's own
# repetition type is REQUIRED in both; only the ancestor differs, so the max
# definition level differs.
nested_req_schema = pa.schema([
    ('g', pa.struct([pa.field('v', pa.int64(), False)]), False),
])
nested_req_table = pa.table({'g': [{'v': 1}, {'v': 2}]}, schema=nested_req_schema)
pq.write_table(nested_req_table, 'core/src/test/resources/compat_nested_req_group.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_nested_req_group.parquet (required group g)")

nested_opt_schema = pa.schema([
    ('g', pa.struct([pa.field('v', pa.int64(), False)]), True),
])
nested_opt_table = pa.table({'g': [{'v': 3}, None]}, schema=nested_opt_schema)
pq.write_table(nested_opt_table, 'core/src/test/resources/compat_nested_opt_group.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_nested_opt_group.parquet (optional group g)")

# Same leaf path 'g.list.element' under a repeated vs a non-repeated ancestor.
# Physical, logical and repetition types match, and so does the maximum
# definition level (three optional/repeated ancestors either way); only the
# maximum repetition level differs.
maxrep_list_schema = pa.schema([
    pa.field('g', pa.list_(pa.field('element', pa.int64(), nullable=True)), nullable=True),
])
maxrep_list_table = pa.table({'g': [[1, 2], [3]]}, schema=maxrep_list_schema)
pq.write_table(maxrep_list_table, 'core/src/test/resources/compat_maxrep_list.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_maxrep_list.parquet (g is a LIST - maxRepetitionLevel 1)")

maxrep_struct_schema = pa.schema([
    pa.field('g', pa.struct([
        pa.field('list', pa.struct([pa.field('element', pa.int64(), nullable=True)]), nullable=True),
    ]), nullable=True),
])
maxrep_struct_table = pa.table(
    {'g': [{'list': {'element': 7}}, {'list': {'element': 8}}]}, schema=maxrep_struct_schema)
pq.write_table(maxrep_struct_table, 'core/src/test/resources/compat_maxrep_struct.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_maxrep_struct.parquet (g is nested groups - maxRepetitionLevel 0)")

# Reordered leaves with dictionary pages, bloom filters and a page index, so that
# the dictionary, bloom and page-index pruning sources are all addressed per file.
# The two files' 'a' statistics overlap, so only the dictionary can decide.
order_ab_dict_table = pa.table({
    'a': [1, 3, 5, 7],
    'b': [201, 203, 205, 207],
}, schema=pa.schema([('a', pa.int64(), False), ('b', pa.int64(), False)]))
pq.write_table(order_ab_dict_table, 'core/src/test/resources/compat_order_ab_dict.parquet',
               use_dictionary=True, compression=None, data_page_version='1.0',
               write_page_index=True,
               bloom_filter_options={'a': {'ndv': 4, 'fpp': 0.05}, 'b': {'ndv': 4, 'fpp': 0.05}})
print("Generated compat_order_ab_dict.parquet (leaves a, b - dictionary, bloom, page index)")

order_ba_dict_table = pa.table({
    'b': [202, 204, 206, 208],
    'a': [2, 4, 6, 8],
}, schema=pa.schema([('b', pa.int64(), False), ('a', pa.int64(), False)]))
pq.write_table(order_ba_dict_table, 'core/src/test/resources/compat_order_ba_dict.parquet',
               use_dictionary=True, compression=None, data_page_version='1.0',
               write_page_index=True,
               bloom_filter_options={'b': {'ndv': 4, 'fpp': 0.05}, 'a': {'ndv': 4, 'fpp': 0.05}})
print("Generated compat_order_ba_dict.parquet (leaves b, a - reordered)")

# Reordered leaves that are nested and repeated, so the leaf paths have more than
# one element and the per-page mask gate has to resolve an ordinal rather than
# short-circuiting on maxRepetitionLevel 0.
order_nested_ab_schema = pa.schema([
    ('l1', pa.list_(pa.int64()), True),
    ('l2', pa.list_(pa.int64()), True),
])
order_nested_ab_table = pa.table({
    'l1': [[1, 2], [3]],
    'l2': [[101], [102, 103]],
}, schema=order_nested_ab_schema)
pq.write_table(order_nested_ab_table, 'core/src/test/resources/compat_order_nested_ab.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_order_nested_ab.parquet (leaves l1.list.element, l2.list.element)")

order_nested_ba_schema = pa.schema([
    ('l2', pa.list_(pa.int64()), True),
    ('l1', pa.list_(pa.int64()), True),
])
order_nested_ba_table = pa.table({
    'l2': [[104, 105], [106]],
    'l1': [[4], [5, 6]],
}, schema=order_nested_ba_schema)
pq.write_table(order_nested_ba_table, 'core/src/test/resources/compat_order_nested_ba.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("Generated compat_order_nested_ba.parquet (leaves l2.list.element, l1.list.element - reordered)")

# Internally inconsistent footer: the schema declares leaves (a, b), but the row
# group lists the two column chunks with their path_in_schema swapped. Reading
# either column by its schema ordinal picks up the other column's chunk.
swapped_base_path = '/tmp/_chunk_path_swapped_base.parquet'
pq.write_table(
    pa.table({'a': [1, 2, 3], 'b': [101, 102, 103]},
             schema=pa.schema([('a', pa.int64(), False), ('b', pa.int64(), False)])),
    swapped_base_path, use_dictionary=False, compression=None, data_page_version='1.0')

with open(swapped_base_path, 'rb') as f:
    swapped_base_data = f.read()
swapped_footer_len = struct.unpack('<I', swapped_base_data[-8:-4])[0]
swapped_pre_footer = swapped_base_data[:len(swapped_base_data) - 8 - swapped_footer_len]
swapped_base_rg = pq.ParquetFile(swapped_base_path).metadata.row_group(0)

fm = _ThriftWriter()
fm.f(1, _T_I32).i32(2)
fm.f(2, _T_LIST).lst(_T_STRUCT, 3)
fm.raw(_schema_elem("schema", num_children=2))
fm.raw(_schema_elem("a", type_val=2, rep=0))
fm.raw(_schema_elem("b", type_val=2, rep=0))
fm.f(3, _T_I64).i64(swapped_base_rg.num_rows)
fm.f(4, _T_LIST).lst(_T_STRUCT, 1)

rw = _ThriftWriter()
rw.f(1, _T_LIST).lst(_T_STRUCT, 2)
for ci in range(2):
    col = swapped_base_rg.column(ci)
    cc = _ThriftWriter()
    cc.f(2, _T_I64).i64(col.file_offset)
    cc.f(3, _T_STRUCT)

    md = _ThriftWriter()
    md.f(1, _T_I32).i32(2)
    md.f(2, _T_LIST).lst(_T_I32, 1).i32(0)
    # The swap: chunk 0 claims to be 'b', chunk 1 claims to be 'a'.
    md.f(3, _T_LIST).lst(_T_BIN, 1).s('b' if ci == 0 else 'a')
    md.f(4, _T_I32).i32(0)
    md.f(5, _T_I64).i64(col.num_values)
    md.f(6, _T_I64).i64(col.total_uncompressed_size)
    md.f(7, _T_I64).i64(col.total_compressed_size)
    md.f(9, _T_I64).i64(col.data_page_offset)
    md.end()

    cc.raw(md.out()).end()
    rw.raw(cc.out())

rw.f(2, _T_I64).i64(swapped_base_rg.total_byte_size)
rw.f(3, _T_I64).i64(swapped_base_rg.num_rows)
rw.end()
fm.raw(rw.out())
fm.f(6, _T_BIN).s("hardwood-test-datagen")
fm.end()

swapped_footer = fm.out()
with open('core/src/test/resources/compat_chunk_path_swapped.parquet', 'wb') as f:
    f.write(swapped_pre_footer + swapped_footer
            + struct.pack('<I', len(swapped_footer)) + b'PAR1')
print("Generated compat_chunk_path_swapped.parquet (chunk path_in_schema swapped vs schema order)")

# Nullable primitives test: all primitive types with null values
nullable_primitives_schema = pa.schema([
    ('id', pa.int32(), False),           # REQUIRED - row identifier
    ('nullable_int', pa.int32(), True),   # OPTIONAL
    ('nullable_long', pa.int64(), True),  # OPTIONAL
    ('nullable_float', pa.float32(), True),  # OPTIONAL
    ('nullable_double', pa.float64(), True), # OPTIONAL
    ('nullable_bool', pa.bool_(), True),     # OPTIONAL
])

nullable_primitives_table = pa.table({
    'id': [1, 2, 3, 4],
    'nullable_int': [10, None, 30, None],
    'nullable_long': [100, None, 300, None],
    'nullable_float': [1.5, None, 3.5, None],
    'nullable_double': [10.5, None, 30.5, None],
    'nullable_bool': [True, None, False, None],
}, schema=nullable_primitives_schema)

pq.write_table(nullable_primitives_table, 'core/src/test/resources/nullable_primitives_test.parquet',
               use_dictionary=False, compression=None, data_page_version='1.0')
print("\nGenerated nullable_primitives_test.parquet:")
print("  - Data: 4 rows, rows 2 and 4 have all nullable columns as null")
print("  - Types: int32, int64, float32, float64, bool")

# Convert export fidelity fixture: scalar JSON types, non-finite floats, and
# a string column that distinguishes the literal text "null" from SQL NULL.
convert_fidelity_schema = pa.schema([
    ('id', pa.int32(), False),
    ('flag', pa.bool_(), True),
    ('small', pa.int32(), True),
    ('large', pa.int64(), True),
    ('single', pa.float32(), True),
    ('double', pa.float64(), True),
    ('text', pa.string(), True),
])

convert_fidelity_table = pa.table({
    'id': [1, 2, 3, 4],
    'flag': [True, False, None, True],
    'small': [10, None, 2_147_483_647, -1],
    'large': [100, -3, None, -5],
    'single': [1.5, float('nan'), float('inf'), float('-inf')],
    'double': [2.5, float('inf'), float('nan'), -2.5],
    'text': ['null', None, 'literal', None],
}, schema=convert_fidelity_schema)

pq.write_table(
    convert_fidelity_table,
    'core/src/test/resources/convert_fidelity_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
print("\nGenerated convert_fidelity_test.parquet:")
print("  - Scalar types, non-finite floats, literal 'null', and SQL NULL")

# Unsigned int test file
unsigned_int_schema = pa.schema([
    ('id', pa.uint32(), False),
    ('uint32_val', pa.uint32(), False),
    ('uint64_val', pa.uint64(), False),
])

unsigned_int_data = {
    'id': [1, 2, 3],
    'uint32_val': [0, 2147483647, 4294967295],
    'uint64_val': [0, 9223372036854775807, 18446744073709551615],
}

unsigned_int_table = pa.table(unsigned_int_data, schema=unsigned_int_schema)
pq.write_table(
    unsigned_int_table,
    'core/src/test/resources/unsigned_int_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated unsigned_int_test.parquet:")
print("  - Data: uint32_val=[0, 2147483647, 4294967295], uint64_val=[0, 9223372036854775807, 18446744073709551615]")

# UINT32 in nested positions — struct field, list element, map value.
# Exercises the Avro materializer paths that dispatch on Avro type for
# nested UINT32 columns whose physical storage is still INT32.
unsigned_int_nested_schema = pa.schema([
    ('id', pa.int32(), False),
    ('point', pa.struct([
        pa.field('x', pa.uint32(), False),
        pa.field('y', pa.uint32(), False),
    ]), False),
    ('flags', pa.list_(pa.field('item', pa.uint32(), False)), False),
    ('counters', pa.map_(pa.string(), pa.uint32()), False),
])

unsigned_int_nested_data = {
    'id': [1, 2],
    'point': [
        {'x': 0, 'y': 2147483647},
        {'x': 4294967295, 'y': 1},
    ],
    'flags': [
        [0, 2147483647, 4294967295],
        [1, 2, 3],
    ],
    'counters': [
        [('zero', 0), ('mid', 2147483647), ('max', 4294967295)],
        [('a', 1), ('b', 2)],
    ],
}

unsigned_int_nested_table = pa.table(unsigned_int_nested_data, schema=unsigned_int_nested_schema)
pq.write_table(
    unsigned_int_nested_table,
    'core/src/test/resources/unsigned_int_nested_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)

print("\nGenerated unsigned_int_nested_test.parquet:")
print("  - UINT32 inside struct, list, and map<string,_>; values include 0, 2147483647, and 4294967295")

# ============================================================================
# Inline page statistics (no ColumnIndex) — models parquet-cpp-arrow defaults
# ============================================================================

# Files produced by parquet-cpp-arrow (and older pyarrow defaults) emit
# per-page Statistics inline in DataPageHeader but omit the out-of-band
# ColumnIndex / OffsetIndex. Used as a fixture for the inline-stats
# pushdown fallback.
inline_stats_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), True),   # nullable → optional, maxDefLevel=1 (exercises null-placeholder skip)
])

inline_stats_table = pa.table({
    'id': list(range(0, 10000)),
    'value': list(range(1000, 11000)),
}, schema=inline_stats_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/inline_page_stats.parquet',
    schema=inline_stats_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    data_page_size=1024,
    write_statistics=True,
    write_page_index=False,
)
writer.write_table(inline_stats_table)
writer.close()


# Pages null on every row, read from inline statistics alone: one row group of 1000 rows in pages
# of 100, with `value` and `address.city` null on rows [300, 600) while `address` stays present.
# Written once with v1 data pages and once with v2, since only the latter counts rows.
inline_null_pages_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), True),
    ('address', pa.struct([('city', pa.string(), True)]), True),
])
inline_null_rows = range(300, 600)
inline_null_pages_table = pa.table({
    'id': list(range(1000)),
    'value': [None if i in inline_null_rows else i for i in range(1000)],
    'address': [{'city': None if i in inline_null_rows else f'c{i}'} for i in range(1000)],
}, schema=inline_null_pages_schema)
for page_version in ('1.0', '2.0'):
    writer = pq.ParquetWriter(
        f'core/src/test/resources/inline_null_pages_v{page_version[0]}.parquet',
        schema=inline_null_pages_schema,
        use_dictionary=False,
        compression='NONE',
        data_page_version=page_version,
        max_rows_per_page=100,
        write_statistics=True,
        write_page_index=False,
    )
    writer.write_table(inline_null_pages_table, row_group_size=1000)
    writer.close()

print("\nGenerated inline_null_pages_v{1,2}.parquet:")
print("  - 1 row group, 1000 rows in pages of 100, no page index; value and address.city null on rows 300-599")

print("\nGenerated inline_page_stats.parquet:")
print("  - 1 row group, 10000 rows, sorted id [0,9999] and value [1000,10999]")
print("  - Parquet v1 with inline DataPageHeader.statistics (no ColumnIndex)")

# The reproducer from #1380, verbatim: pyarrow copies the longest value of a page into the inline
# `statistics.max_value` of its data page header, so a 1100-byte value makes the header longer than
# the reader's initial 1024-byte peek.
pq.write_table(pa.table({"moves": ["a", "b" * 1100]}), "core/src/test/resources/long_page_header_statistics.parquet",
               compression="none", write_page_index=False)

print("\nGenerated long_page_header_statistics.parquet:")
print("  - 2 rows in one string column; the data page header carries an 1100-byte max_value bound")


# ============================================================================
# Variant logical type
# ============================================================================
#
# ============================================================================
# Variant logical type — unshredded
# ============================================================================
#
# PyArrow 24.0.0 lacks a public `pa.variant()` writer, but the Variant column
# is just a group of two binary fields `{metadata, value}` — we write that
# structure with PyArrow, then post-process the footer to stamp the
# VARIANT(specification_version=1) annotation on the outer group. Same
# footer-rewrite pattern as parquet_bson_annotation.py.

# A minimal unshredded Variant column with a few rows covering the distinct
# cases: BOOLEAN_TRUE, BOOLEAN_FALSE, INT32, and STRING. Every row has
# `metadata` = empty dictionary (`01 00 00`) and `value` = the variant payload.

_empty_metadata = bytes([0x01, 0x00, 0x00])  # v1, unsorted, offset_size=1, dict_size=0, offset[0]=0

variant_unshredded_schema = pa.schema([
    ('id', pa.int32(), False),
    ('var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), True),
])

variant_unshredded_table = pa.table({
    'id': [1, 2, 3, 4],
    'var': [
        {'metadata': _empty_metadata, 'value': bytes([0x04])},                            # BOOLEAN_TRUE
        {'metadata': _empty_metadata, 'value': bytes([0x08])},                            # BOOLEAN_FALSE
        {'metadata': _empty_metadata, 'value': bytes([0x14, 42, 0, 0, 0])},               # INT32 = 42
        {'metadata': _empty_metadata, 'value': bytes([0x09, ord('h'), ord('i')])},         # short string "hi" (basic_type=1, length=2)
    ],
}, schema=variant_unshredded_schema)

pq.write_table(
    variant_unshredded_table,
    'core/src/test/resources/variant_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_test.parquet', 'var')

print("\nGenerated variant_test.parquet:")
print("  - 4 rows: BOOLEAN_TRUE, BOOLEAN_FALSE, INT32(42), short string 'hi'")
print("  - `var` is a VARIANT-annotated group of {metadata, value} binaries")

# The same file with `var` annotated VARIANT(specification_version=2), a version
# of the Variant specification the reader does not implement (hardwood-hq/hardwood#777).
pq.write_table(
    variant_unshredded_table,
    'core/src/test/resources/variant_spec_version_2_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_spec_version_2_test.parquet', 'var', spec_version=2)

print("\nGenerated variant_spec_version_2_test.parquet:")
print("  - variant_test.parquet with `var` annotated VARIANT(2)")

# A VARIANT(2) group whose children are not the version-1 shape: a group
# `header {a: int32}` first, then `payload: binary`, beside `id` 1 and 2.
variant_v2_shape_schema = pa.schema([
    ('id', pa.int32(), False),
    ('var', pa.struct([
        pa.field('header', pa.struct([pa.field('a', pa.int32(), False)]), False),
        pa.field('payload', pa.binary(), False),
    ]), True),
])
variant_v2_shape_table = pa.table({
    'id': [1, 2],
    'var': [{'header': {'a': 1}, 'payload': b'\x01'}, {'header': {'a': 2}, 'payload': b'\x02'}],
}, schema=variant_v2_shape_schema)
pq.write_table(
    variant_v2_shape_table,
    'core/src/test/resources/variant_spec_version_2_shape_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_spec_version_2_shape_test.parquet', 'var',
                          spec_version=2)

print("\nGenerated variant_spec_version_2_shape_test.parquet:")
print("  - `var` annotated VARIANT(2) over children {header {a}, payload}, not the version-1 shape")

# A Variant column that separates the two ways a cell can read as "null": row 2
# is a null Variant column (the group itself is absent), row 3 carries the
# Variant null, which is a value. `convert --null-string` applies to the first
# and not the second.

convert_variant_null_schema = pa.schema([
    ('id', pa.int32(), False),
    ('var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), True),
])

convert_variant_null_table = pa.table({
    'id': [1, 2, 3],
    'var': [
        {'metadata': _empty_metadata, 'value': bytes([0x14, 42, 0, 0, 0])},  # INT32 = 42
        None,                                                               # null column value
        {'metadata': _empty_metadata, 'value': bytes([0x00])},              # Variant null
    ],
}, schema=convert_variant_null_schema)

pq.write_table(
    convert_variant_null_table,
    'core/src/test/resources/convert_variant_null_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/convert_variant_null_test.parquet', 'var')

print("\nGenerated convert_variant_null_test.parquet:")
print("  - 3 rows: INT32(42), a null Variant column, the Variant null value")

# ============================================================================
# Variant logical type — metadata with offset_size = 2
# ============================================================================
#
# Regression fixture for the metadata offset-size parse: a Variant whose
# dictionary string section exceeds 255 bytes, so the writer must use
# offset_size = 2, encoded in bits 6-7 of the metadata header. Reading that
# field from the wrong bits corrupts the whole dictionary. The `var` value is an
# object with two long-named fields so the read path actually resolves the keys.

def _v_le(value, width):
    return bytes((value >> (8 * i)) & 0xFF for i in range(width))

# Two 160-byte keys → 320-byte string section (> 255), forcing offset_size = 2.
# Keys are lexicographically ordered to match the sorted-strings flag.
_v_k0 = b'a' * 160
_v_k1 = b'b' * 160

# metadata header 0x51 = version 1 | sorted (bit 4) | offset_size_minus_one=1 (bits 6-7)
_md_offsize2 = (
    bytes([0x51])
    + _v_le(2, 2)                                                 # dictionary_size = 2 (2-byte LE)
    + _v_le(0, 2) + _v_le(len(_v_k0), 2) + _v_le(len(_v_k0) + len(_v_k1), 2)  # offset table
    + _v_k0 + _v_k1                                               # string data
)

# value: object { k0: int8(5), k1: boolean true }
#   header 0x02 (OBJECT, idSize=1, offsetSize=1, small); numElements=2;
#   field_ids=[0,1]; field_offsets=[0,2,3]; values int8(5)=[0x0C,0x05], true=[0x04]
_val_object = bytes([
    0x02,                # object header
    0x02,                # numElements = 2
    0x00, 0x01,          # field_ids: id0, id1
    0x00, 0x02, 0x03,    # field_offsets: 0, 2, 3
    0x0C, 0x05,          # field 0 value: INT8 = 5
    0x04,                # field 1 value: BOOLEAN_TRUE
])

variant_offsize2_schema = pa.schema([
    ('id', pa.int32(), False),
    ('var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), True),
])

variant_offsize2_table = pa.table({
    'id': [1],
    'var': [{'metadata': _md_offsize2, 'value': _val_object}],
}, schema=variant_offsize2_schema)

pq.write_table(
    variant_offsize2_table,
    'core/src/test/resources/variant_metadata_offset_size2.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_metadata_offset_size2.parquet', 'var')

print("\nGenerated variant_metadata_offset_size2.parquet:")
print("  - `var` is a VARIANT object whose metadata uses offset_size=2 (320-byte dict)")
print("  - fields: ('a'*160)=INT8 5, ('b'*160)=BOOLEAN_TRUE")

# ============================================================================
# Variant logical type — malformed metadata (negative dictionary_size)
# ============================================================================
#
# A VARIANT column whose `metadata` is deliberately corrupt: header 0xC1 selects
# offset_size=4, and the 4-byte dictionary_size 0xFFFFFFFF reads back as a
# negative int. Decoding is rejected when the row is read, exercising the
# file-name enrichment on the variant read path.

variant_bad_meta_schema = pa.schema([
    ('id', pa.int32(), False),
    ('var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), True),
])

variant_bad_meta_table = pa.table({
    'id': [1],
    'var': [{'metadata': bytes([0xC1, 0xFF, 0xFF, 0xFF, 0xFF]), 'value': bytes([0x00])}],
}, schema=variant_bad_meta_schema)

pq.write_table(
    variant_bad_meta_table,
    'core/src/test/resources/variant_negative_dict_size.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_negative_dict_size.parquet', 'var')

print("\nGenerated variant_negative_dict_size.parquet:")
print("  - `var` metadata is corrupt (4-byte dictionary_size reads as negative)")

# The same corrupt metadata in Variants nested in a struct (`s.v`), a list (`l`) and
# a map (`m`), read through `PqStruct.getVariant`, `PqList.variants()` and
# `PqMap.Entry.getVariantValue`: each decode failure names the file and the
# Variant's path.
_bad_variant_type = pa.struct([
    pa.field('metadata', pa.binary(), False),
    pa.field('value', pa.binary(), False),
])
_bad_variant = {'metadata': bytes([0xC1, 0xFF, 0xFF, 0xFF, 0xFF]), 'value': bytes([0x00])}

variant_bad_meta_nested_schema = pa.schema([
    ('id', pa.int32(), False),
    ('s', pa.struct([pa.field('v', _bad_variant_type, True)]), True),
    ('l', pa.list_(_bad_variant_type), True),
    ('m', pa.map_(pa.string(), _bad_variant_type), True),
])

variant_bad_meta_nested_table = pa.table({
    'id': [1],
    's': [{'v': _bad_variant}],
    'l': [[_bad_variant]],
    'm': [[('k', _bad_variant)]],
}, schema=variant_bad_meta_nested_schema)

variant_bad_meta_nested_path = 'core/src/test/resources/variant_negative_dict_size_nested.parquet'
pq.write_table(
    variant_bad_meta_nested_table,
    variant_bad_meta_nested_path,
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_at_path_as_variant(variant_bad_meta_nested_path, ['s', 'v'])
annotate_group_at_path_as_variant(variant_bad_meta_nested_path, ['l', 'list', 'element'])
annotate_group_at_path_as_variant(variant_bad_meta_nested_path, ['m', 'key_value', 'value'])

print("\nGenerated variant_negative_dict_size_nested.parquet:")
print("  - `s.v`, `l` elements and `m` values carry corrupt metadata (dictionary_size reads as negative)")

# ============================================================================
# Variant logical type — shredded (typed_value: int64)
# ============================================================================
#
# Exercises the reassembly path: typed_value non-null → encode as Variant
# INT64; typed_value null and value non-null → pass through; both null at
# non-null group → emit Variant NULL per the parquet-java convention.

variant_shredded_schema = pa.schema([
    ('id', pa.int32(), False),
    ('var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), True),
        pa.field('typed_value', pa.int64(), True),
    ]), True),
])

variant_shredded_table = pa.table({
    'id': [1, 2, 3, 4],
    'var': [
        # Row 1: shredded — value null, typed_value = 42 → reassemble as INT64(42)
        {'metadata': _empty_metadata, 'value': None, 'typed_value': 42},
        # Row 2: unshredded — value carries the Variant bytes, typed_value null
        {'metadata': _empty_metadata, 'value': bytes([0x04]), 'typed_value': None},
        # Row 3: both null at non-null group → Variant NULL (0x00) per spec
        {'metadata': _empty_metadata, 'value': None, 'typed_value': None},
        # Row 4: shredded — typed_value = 1_000_000_000_000
        {'metadata': _empty_metadata, 'value': None, 'typed_value': 1_000_000_000_000},
    ],
}, schema=variant_shredded_schema)

pq.write_table(
    variant_shredded_table,
    'core/src/test/resources/variant_shredded_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_shredded_test.parquet', 'var')

print("\nGenerated variant_shredded_test.parquet:")
print("  - 4 rows exercising the shredded reassembly paths")
print("  - typed_value: int64 — shredded (rows 1, 4), unshredded (row 2), Variant NULL (row 3)")

# ============================================================================
# Nested shredded Variant arrays
# ============================================================================

# Neither array element has a `value` column, so the outer item's definition
# level must be found through the boolean leaf's inner-list offsets. Probing the
# leaf at the outer item's own index instead turns each `[]` into `[null]` and
# drops the element of the array after it.
_nested_bool = pa.struct([pa.field('typed_value', pa.bool_(), True)])
_nested_array = pa.struct([
    pa.field('typed_value', pa.list_(pa.field('element', _nested_bool, False)), True),
])
variant_nested_array_schema = pa.schema([
    ('var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), True),
        pa.field('typed_value', pa.list_(pa.field('element', _nested_array, False)), True),
    ]), False),
])
variant_nested_array_table = pa.table({
    'var': [
        {'metadata': _empty_metadata, 'value': None, 'typed_value': outer}
        for outer in [
            [{'typed_value': [{'typed_value': True}] * 2}],
            [],
            [{'typed_value': [{'typed_value': True}]}],
            [],
            [{'typed_value': None}],  # one element with no inner list: Variant null
        ]
    ],
}, schema=variant_nested_array_schema)
pq.write_table(
    variant_nested_array_table,
    'core/src/test/resources/variant_nested_array_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_nested_array_test.parquet', 'var')

print("\nGenerated variant_nested_array_test.parquet:")
print("  - Nested shredded arrays: [[true, true]], [], [[true]], [], [null]")

# Nested arrays with independently exercised depth and framing boundaries.
_deeper_array = pa.struct([
    pa.field('typed_value', pa.list_(pa.field('element', _nested_array, False)), True),
])
_boundary_types = {'deep': _deeper_array, 'inner': _nested_array, 'outer': _nested_array}
_boundary_rows = {
    'deep': [[[[True], [True]]], [], [[[True], [False], [True], [False], [True]]]],
    'inner': [[[True, True]], [], [[True] * 200]],
    'outer': [[[True, True]], [], [[]] * 64],
}


def _shredded_array_item(value, depth):
    return {'typed_value': value if depth == 0 or value is None else [
        _shredded_array_item(item, depth - 1) for item in value
    ]}


_boundary_schema = pa.schema([
    (name, pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), True),
        pa.field('typed_value', pa.list_(pa.field('element', item_type, False)), True),
    ]))
    for name, item_type in _boundary_types.items()
])
_boundary_columns = {
    name: [dict(metadata=_empty_metadata, value=None,
                **_shredded_array_item(row, 3 if name == 'deep' else 2)) for row in rows]
    for name, rows in _boundary_rows.items()
}
_object_element = pa.struct([pa.field('typed_value', pa.struct([
    pa.field('a', _nested_array),
]))])
_boundary_schema = _boundary_schema.append(pa.field('objects', pa.struct([
    pa.field('metadata', pa.binary(), False),
    pa.field('value', pa.binary()),
    pa.field('typed_value', pa.list_(pa.field('element', _object_element, False))),
])))
_boundary_columns['objects'] = [
    {'metadata': bytes([1, 1, 0, 1, ord('a')]), 'value': None, 'typed_value': items}
    for items in [
        [{'typed_value': {'a': _shredded_array_item([True, True], 1)}}],
        [],
        [{'typed_value': {}}, {'typed_value': {'a': _shredded_array_item([], 1)}},
         {'typed_value': None}],
    ]
]
_boundary_file = 'core/src/test/resources/variant_nested_array_boundaries.parquet'
pq.write_table(pa.table(_boundary_columns, schema=_boundary_schema), _boundary_file,
               compression='NONE', use_dictionary=False, data_page_version='1.0')
for _name in _boundary_columns:
    annotate_group_as_variant(_boundary_file, _name)

# ============================================================================
# hardwood-hq/hardwood#1371: shredded Variant nested in a struct
# ============================================================================
#
# Reads through PqStruct.getVariant rather than the top-level accessor. Row 3
# has `value` and `typed_value` both null under a present Variant group, which
# reads as Variant NULL like the top-level case; row 4 has the Variant group
# itself null, which reads as SQL NULL.

variant_shredded_in_struct_schema = pa.schema([
    ('id', pa.int32(), False),
    ('s', pa.struct([
        pa.field('v', pa.struct([
            pa.field('metadata', pa.binary(), False),
            pa.field('value', pa.binary(), True),
            pa.field('typed_value', pa.int32(), True),
        ]), True),
    ]), True),
])

variant_shredded_in_struct_table = pa.table({
    'id': [1, 2, 3, 4],
    's': [
        # Row 1: shredded — typed_value = 7 → Variant INT32(7)
        {'v': {'metadata': _empty_metadata, 'value': None, 'typed_value': 7}},
        # Row 2: unshredded — value carries BOOLEAN_TRUE
        {'v': {'metadata': _empty_metadata, 'value': bytes([0x04]), 'typed_value': None}},
        # Row 3: both null at a non-null Variant group → Variant NULL
        {'v': {'metadata': _empty_metadata, 'value': None, 'typed_value': None}},
        # Row 4: the Variant group itself is null → SQL NULL
        {'v': None},
    ],
}, schema=variant_shredded_in_struct_schema)

pq.write_table(
    variant_shredded_in_struct_table,
    'core/src/test/resources/variant_shredded_in_struct_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_at_path_as_variant(
    'core/src/test/resources/variant_shredded_in_struct_test.parquet', ['s', 'v'])

print("\nGenerated variant_shredded_in_struct_test.parquet:")
print("  - 4 rows of a shredded Variant (typed_value: int32) nested in struct `s`")
print("  - shredded (row 1), unshredded (row 2), Variant NULL (row 3), SQL NULL (row 4)")

# ============================================================================
# hardwood-hq/hardwood#464: VARIANT in repeated contexts (map values, list
# elements). Exercises the unshredded path through PqMap.Entry.getVariantValue,
# PqList.variants, and RowReader.getVariant(int). Shredded variants in
# repeated contexts remain deferred (tracked in #467).
# ============================================================================

variant_in_repeated_schema = pa.schema([
    ('id', pa.int32(), False),
    # Top-level variant — exercises RowReader.getVariant(int).
    ('top_var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), True),
    # Map<String, Variant> — exercises PqMap.Entry.getVariantValue.
    ('var_map', pa.map_(pa.string(), pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]))),
    # List<Variant> — exercises PqList.variants().
    ('var_list', pa.list_(pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]))),
])

# Variant payloads reused across columns: BOOLEAN_TRUE, INT32(7), short string "hi".
_v_true = (_empty_metadata, bytes([0x04]))
_v_int7 = (_empty_metadata, bytes([0x14, 7, 0, 0, 0]))
_v_hi = (_empty_metadata, bytes([0x09, ord('h'), ord('i')]))

variant_in_repeated_table = pa.table({
    'id': [1, 2],
    'top_var': [
        {'metadata': _v_true[0], 'value': _v_true[1]},
        {'metadata': _v_int7[0], 'value': _v_int7[1]},
    ],
    'var_map': [
        [('a', {'metadata': _v_true[0], 'value': _v_true[1]}),
         ('b', {'metadata': _v_int7[0], 'value': _v_int7[1]})],
        [('c', {'metadata': _v_hi[0], 'value': _v_hi[1]})],
    ],
    'var_list': [
        [{'metadata': _v_true[0], 'value': _v_true[1]},
         {'metadata': _v_int7[0], 'value': _v_int7[1]},
         {'metadata': _v_hi[0], 'value': _v_hi[1]}],
        [{'metadata': _v_int7[0], 'value': _v_int7[1]}],
    ],
}, schema=variant_in_repeated_schema)

pq.write_table(
    variant_in_repeated_table,
    'core/src/test/resources/variant_in_repeated_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant(
    'core/src/test/resources/variant_in_repeated_test.parquet', 'top_var')
annotate_group_at_path_as_variant(
    'core/src/test/resources/variant_in_repeated_test.parquet',
    ['var_map', 'key_value', 'value'])
annotate_group_at_path_as_variant(
    'core/src/test/resources/variant_in_repeated_test.parquet',
    ['var_list', 'list', 'element'])

print("\nGenerated variant_in_repeated_test.parquet:")
print("  - 2 rows covering top-level Variant, Map<String, Variant>, List<Variant>")
print("  - All unshredded; payloads: BOOLEAN_TRUE, INT32(7), short string 'hi'")

# The same contexts holding a shredded Variant (typed_value: int64), which a read
# refuses (#467): a list element, a map value and a struct field of a list
# element, each present in entry 0 and null in entry 1.
_shredded_variant = pa.struct([
    pa.field('metadata', pa.binary(), False),
    pa.field('value', pa.binary(), True),
    pa.field('typed_value', pa.int64(), True),
])
_shredded_42 = {'metadata': _empty_metadata, 'value': None, 'typed_value': 42}
shredded_variant_in_repeated_table = pa.table({
    'id': pa.array([1], type=pa.int32()),
    'var_list': pa.array([[_shredded_42, None]], type=pa.list_(_shredded_variant)),
    'var_map': pa.array([[('a', _shredded_42), ('b', None)]], type=pa.map_(pa.string(), _shredded_variant)),
    'struct_list': pa.array([[{'v': _shredded_42}, {'v': None}]],
                            type=pa.list_(pa.struct([pa.field('v', _shredded_variant, True)]))),
})
shredded_variant_in_repeated_path = 'core/src/test/resources/shredded_variant_in_repeated_test.parquet'
pq.write_table(shredded_variant_in_repeated_table, shredded_variant_in_repeated_path,
               compression='NONE', use_dictionary=False, data_page_version='1.0')
for _path in (['var_list', 'list', 'element'], ['var_map', 'key_value', 'value'],
              ['struct_list', 'list', 'element', 'v']):
    annotate_group_at_path_as_variant(shredded_variant_in_repeated_path, _path)

print("\nGenerated shredded_variant_in_repeated_test.parquet:")
print("  - 1 row: a shredded Variant as list element, map value and struct field of a list element; present, then null")

# ============================================================================
# Variant logical type — identity versus ordinary {metadata, value} records
# ============================================================================
#
# The ordinary records deliberately have the same required two-byte-field shape
# as a canonical Variant.  Only the two real Variant groups are annotated in the
# footer; the Avro reader must preserve that distinction from schema conversion.

variant_identity_schema = pa.schema([
    ('plain_top', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), False),
    ('plain_container', pa.struct([
        pa.field('plain_nested', pa.struct([
            pa.field('metadata', pa.binary(), False),
            pa.field('value', pa.binary(), False),
        ]), False),
    ]), False),
    ('plain_list', pa.list_(pa.field('element', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), nullable=False)), False),
    ('plain_map', pa.map_(pa.string(), pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), keys_sorted=False), False),
    ('real_variant', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), False),
    ('variant_container', pa.struct([
        pa.field('real_nested_variant', pa.struct([
            pa.field('metadata', pa.binary(), False),
            pa.field('value', pa.binary(), False),
        ]), False),
    ]), False),
])

variant_identity_table = pa.table({
    'plain_top': [{'metadata': b'plain-top-metadata', 'value': b'plain-top-value'}],
    'plain_container': [{'plain_nested': {
        'metadata': b'plain-nested-metadata', 'value': b'plain-nested-value'}}],
    'plain_list': [[
        {'metadata': b'plain-list-metadata', 'value': b'plain-list-value'}]],
    'plain_map': [[
        ('plain-key', {'metadata': b'plain-map-metadata', 'value': b'plain-map-value'})]],
    'real_variant': [{'metadata': _empty_metadata, 'value': bytes([0x04])}],
    'variant_container': [{'real_nested_variant': {
        'metadata': _empty_metadata, 'value': bytes([0x14, 42, 0, 0, 0])}}],
}, schema=variant_identity_schema)

pq.write_table(
    variant_identity_table,
    'core/src/test/resources/avro_variant_identity_test.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant(
    'core/src/test/resources/avro_variant_identity_test.parquet', 'real_variant')
annotate_group_at_path_as_variant(
    'core/src/test/resources/avro_variant_identity_test.parquet',
    ['variant_container', 'real_nested_variant'])

print("\nGenerated avro_variant_identity_test.parquet:")
print("  - Ordinary required {metadata, value} records at top, nested, list, and map positions")
print("  - Variant annotations only on real_variant and variant_container.real_nested_variant")

# ============================================================================
# Variant attributes example — EAV table backing the docs/tweet snippet
# ============================================================================
#
# Three rows of an entity-attribute-value table where the VARIANT column
# `value` carries a different shape per row: INT64, STRING, OBJECT. Backs
# VariantAttributesExampleTest (which mirrors the published code snippet).

# Metadata with empty dict (reused by rows whose value carries no object keys).
_attr_empty_metadata = bytes([0x01, 0x00, 0x00])  # v1, unsorted, offset_size=1, dict_size=0

# Metadata with dictionary ["opt_in", "theme"] (sorted by name).
#   header 0x11 = v1 + sorted + offset_size=1
#   dict_size=2, offsets=[0, 6, 11], keys="opt_in" + "theme"
_attr_object_metadata = bytes([0x11, 0x02, 0x00, 0x06, 0x0B]) + b'opt_in' + b'theme'

# INT64(42): primitive header (PRIM_INT64=6) → 0x18, then 8-byte LE payload.
_attr_value_age = bytes([0x18, 0x2A, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00])

# Short string "ada@example.com" (15 bytes): header=(15<<2)|1=0x3D, then bytes.
_attr_value_email = bytes([0x3D]) + b'ada@example.com'

# OBJECT {"opt_in": true, "theme": "dark"}:
#   header 0x02 = BASIC_TYPE_OBJECT with value_header=0 (offset_size=1,
#   id_size=1, is_large=0); n=2; field ids [0,1] (asc by field name);
#   offsets [0,1,6]; values = BOOL_TRUE (0x04) + short-string "dark" (0x11 + 'dark')
_attr_value_prefs = bytes([
    0x02,                   # object header
    0x02,                   # num_elements = 2
    0x00, 0x01,             # field ids: opt_in=0, theme=1
    0x00, 0x01, 0x06,       # offsets: 0, 1, 6
    0x04,                   # value[0]: BOOLEAN_TRUE
    0x11, ord('d'), ord('a'), ord('r'), ord('k'),  # value[1]: short-string "dark"
])

variant_attributes_schema = pa.schema([
    ('id', pa.int64(), False),
    ('name', pa.string(), False),
    ('value', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), True),
])

variant_attributes_table = pa.table({
    'id':   [1, 1, 1],
    'name': ['age', 'email', 'preferences'],
    'value': [
        {'metadata': _attr_empty_metadata,  'value': _attr_value_age},
        {'metadata': _attr_empty_metadata,  'value': _attr_value_email},
        {'metadata': _attr_object_metadata, 'value': _attr_value_prefs},
    ],
}, schema=variant_attributes_schema)

pq.write_table(
    variant_attributes_table,
    'core/src/test/resources/variant_attributes_example.parquet',
    compression='NONE',
    use_dictionary=False,
    data_page_version='1.0',
)
annotate_group_as_variant('core/src/test/resources/variant_attributes_example.parquet', 'value')

print("\nGenerated variant_attributes_example.parquet:")
print("  - EAV table (id, name, value) backing the docs/tweet Variant snippet")
print("  - 3 rows: INT64(age=42), STRING(email), OBJECT(preferences)")

# INTERVAL logical type test
# PyArrow writes pa.binary(12) as FIXED_LEN_BYTE_ARRAY(12); the annotation script then
# writes the footer parquet-java writes for an INTERVAL: converted_type=INTERVAL beside the
# LogicalType union's UNKNOWN member, the union defining no INTERVAL member.
def _interval_bytes(months, days, millis):
    return struct.pack('<III', months, days, millis)

interval_schema = pa.schema([
    ('id', pa.int32(), False),
    ('duration', pa.binary(12), True),
])

interval_table = pa.table({
    'id': [1, 2, 3],
    'duration': [
        _interval_bytes(1, 15, 3_600_000),   # 1 month, 15 days, 1 hour in millis
        _interval_bytes(0, 30, 0),            # 30 days
        None,                                 # null
    ],
}, schema=interval_schema)

pq.write_table(
    interval_table,
    'core/src/test/resources/interval_logical_type_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
annotate_column_as_interval('core/src/test/resources/interval_logical_type_test.parquet', 'duration')

print("\nGenerated interval_logical_type_test.parquet:")
print("  - Schema: id INT32, duration FIXED_LEN_BYTE_ARRAY(12) annotated INTERVAL")
print("  - 3 rows: (1mo,15d,1h), (0mo,30d,0ms), null")

# Same shape as above, but annotated with the legacy `converted_type=INTERVAL` only
# (no modern LogicalType union member). Mirrors files from parquet-mr / Spark / Hive
# predating the LogicalType union; verifies the schema-builder fallback.
pq.write_table(
    interval_table,
    'core/src/test/resources/interval_legacy_converted_type_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
annotate_column_as_interval(
    'core/src/test/resources/interval_legacy_converted_type_test.parquet',
    'duration',
    form='converted')

print("\nGenerated interval_legacy_converted_type_test.parquet:")
print("  - Same data, only the legacy converted_type=INTERVAL annotation set")

# Same shape again, with the footer parquet-java writes: `converted_type=INTERVAL` beside the
# LogicalType union's UNKNOWN member, since the union has no INTERVAL member.
pq.write_table(
    interval_table,
    'core/src/test/resources/interval_parquet_java_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
annotate_column_as_interval(
    'core/src/test/resources/interval_parquet_java_test.parquet',
    'duration',
    form='parquet-java')

print("\nGenerated interval_parquet_java_test.parquet:")
print("  - Same data, converted_type=INTERVAL beside logicalType=UNKNOWN")

# Legacy converted-type coverage (hardwood-hq/hardwood#529). Every primitive
# `converted_type` that predates the LogicalType union, written with no modern
# `logicalType` — the shape produced by older parquet-mr / Hive / Impala / Spark.
# PyArrow emits the bare physical columns (BYTE_ARRAY / INT32 / INT64); the
# annotator then stamps `converted_type` alone so the schema builder's fallback
# is exercised end-to-end. Two non-null rows per column.
legacy_ct_schema = pa.schema([
    ('utf8_col', pa.binary(), True),
    ('enum_col', pa.binary(), True),
    ('json_col', pa.binary(), True),
    ('bson_col', pa.binary(), True),
    ('date_col', pa.int32(), True),
    ('decimal_col', pa.int64(), True),
    ('time_millis_col', pa.int32(), True),
    ('time_micros_col', pa.int64(), True),
    ('timestamp_millis_col', pa.int64(), True),
    ('timestamp_micros_col', pa.int64(), True),
    ('int8_col', pa.int32(), True),
    ('int16_col', pa.int32(), True),
    ('int32_col', pa.int32(), True),
    ('int64_col', pa.int64(), True),
    ('uint8_col', pa.int32(), True),
    ('uint16_col', pa.int32(), True),
    ('uint32_col', pa.int32(), True),
    ('uint64_col', pa.int64(), True),
])

# Row 1 chosen to exercise edge values: signed-type minima, unsigned-type maxima
# stored as the raw two's-complement bit pattern (e.g. uint32 max = -1 as int32).
legacy_ct_table = pa.table({
    'utf8_col': [b'alpha', b'bravo'],
    'enum_col': [b'RED', b'GREEN'],
    'json_col': [b'{"k":1}', b'{"k":2}'],
    'bson_col': [b'\x05\x00\x00\x00\x00', b'\x05\x00\x00\x00\x00'],  # empty BSON doc
    'date_col': pa.array([0, 19723], type=pa.int32()),              # epoch, 2024-01-01
    'decimal_col': pa.array([12345, -100], type=pa.int64()),        # 123.45, -1.00 at scale 2
    'time_millis_col': pa.array([0, 3661000], type=pa.int32()),     # 00:00:00, 01:01:01
    'time_micros_col': pa.array([0, 3661000000], type=pa.int64()),
    'timestamp_millis_col': pa.array([0, 1704067200000], type=pa.int64()),       # 2024-01-01T00:00:00Z
    'timestamp_micros_col': pa.array([0, 1704067200000000], type=pa.int64()),
    'int8_col': pa.array([-128, 127], type=pa.int32()),
    'int16_col': pa.array([-32768, 32767], type=pa.int32()),
    'int32_col': pa.array([-2147483648, 2147483647], type=pa.int32()),
    'int64_col': pa.array([-100, 100], type=pa.int64()),
    'uint8_col': pa.array([0, 255], type=pa.int32()),
    'uint16_col': pa.array([0, 65535], type=pa.int32()),
    'uint32_col': pa.array([0, -1], type=pa.int32()),               # 0, 4294967295 (max uint32)
    'uint64_col': pa.array([0, -1], type=pa.int64()),               # 0, 18446744073709551615 (max uint64)
}, schema=legacy_ct_schema)

pq.write_table(
    legacy_ct_table,
    'core/src/test/resources/legacy_converted_types_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
annotate_columns_as_legacy_converted_type(
    'core/src/test/resources/legacy_converted_types_test.parquet',
    {
        'utf8_col': 'UTF8',
        'enum_col': 'ENUM',
        'json_col': 'JSON',
        'bson_col': 'BSON',
        'date_col': 'DATE',
        'decimal_col': {'ct': 'DECIMAL', 'scale': 2, 'precision': 18},
        'time_millis_col': 'TIME_MILLIS',
        'time_micros_col': 'TIME_MICROS',
        'timestamp_millis_col': 'TIMESTAMP_MILLIS',
        'timestamp_micros_col': 'TIMESTAMP_MICROS',
        'int8_col': 'INT_8',
        'int16_col': 'INT_16',
        'int32_col': 'INT_32',
        'int64_col': 'INT_64',
        'uint8_col': 'UINT_8',
        'uint16_col': 'UINT_16',
        'uint32_col': 'UINT_32',
        'uint64_col': 'UINT_64',
    },
)

print("\nGenerated legacy_converted_types_test.parquet:")
print("  - 18 columns, each carrying only a legacy converted_type (no logicalType)")
print("  - Covers UTF8/ENUM/JSON/BSON, DATE, DECIMAL, TIME_*, TIMESTAMP_*, INT_*/UINT_*")

# FLOAT16 logical type test
# IEEE 754 half-precision (binary16): sign | 5-bit exponent | 10-bit mantissa,
# stored as 2-byte FIXED_LEN_BYTE_ARRAY in little-endian. PyArrow's pa.float16()
# emits the column with the FLOAT16 LogicalType union member already set, so no
# post-hoc footer annotation is needed.
float16_schema = pa.schema([
    ('id', pa.int32(), False),
    ('half', pa.float16(), True),
])

float16_table = pa.table({
    'id': pa.array([1, 2, 3, 4, 5, 6, 7], type=pa.int32()),
    'half': pa.array(
        [
            numpy.float16(0.0),
            numpy.float16(1.0),
            numpy.float16(-1.5),
            numpy.float16(65504.0),               # max finite binary16
            numpy.float16('inf'),
            numpy.float16('nan'),
            None,                                 # null
        ],
        type=pa.float16(),
    ),
}, schema=float16_schema)

pq.write_table(
    float16_table,
    'core/src/test/resources/float16_logical_type_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)

print("\nGenerated float16_logical_type_test.parquet:")
print("  - Schema: id INT32, half FIXED_LEN_BYTE_ARRAY(2) annotated FLOAT16")
print("  - 7 rows: 0, 1, -1.5, 65504 (max), +Inf, NaN, null")

# NULL logical type test (hardwood-hq/hardwood#444). PyArrow's pa.null() column
# is written as an INT32 column annotated with the NullType union member
# (LogicalType field id 11); every row is null.
null_schema = pa.schema([
    ('id', pa.int32(), False),
    ('nothing', pa.null(), True),
])
null_table = pa.table({
    'id': pa.array([1, 2, 3], type=pa.int32()),
    'nothing': pa.array([None, None, None], type=pa.null()),
}, schema=null_schema)
pq.write_table(
    null_table,
    'core/src/test/resources/null_logical_type_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)

print("\nGenerated null_logical_type_test.parquet:")
print("  - Schema: id INT32, nothing INT32 annotated NULL (all rows null)")

# hardwood-hq/hardwood#445: typed accessors for INTERVAL inside list/map and
# TIME / DECIMAL keyed maps. Each column carries data plus a logical-type
# annotation written into the inner SchemaElement (list element or map key /
# value), which PyArrow cannot emit directly.
issue_445_schema = pa.schema([
    ('id', pa.int32(), False),
    ('intervals', pa.list_(pa.binary(12))),
    ('interval_map', pa.map_(pa.string(), pa.binary(12))),
    ('time_keyed', pa.map_(pa.int32(), pa.int32())),
    ('decimal_keyed', pa.map_(pa.binary(8), pa.int32())),
    # Map<String, JSON> — exercises decoded vs raw on PqMap.Entry.getValue()
    # for a BYTE_ARRAY column carrying the JSON logical-type annotation.
    ('json_map', pa.map_(pa.string(), pa.binary())),
    # Map<String, FLOAT16> — exercises PqMap.Entry.getFloatValue() on a
    # FLBA(2) value column annotated as FLOAT16 (parity with PqStruct /
    # PqList / the row reader, all of which already handle this).
    ('f16_map', pa.map_(pa.string(), pa.binary(2))),
    # Struct{ts: TIMESTAMP(MICROS), payload: JSON, i8: INT_8} — exercises
    # decoded vs raw on PqStruct.getValue() for INT64-backed, BYTE_ARRAY-backed,
    # and narrowed-integer logical types (INT_8 surfaces as `Byte` decoded but
    # `Integer` raw, matching the flat-reader path).
    ('nested_struct', pa.struct([
        ('ts', pa.timestamp('us', tz='UTC')),
        ('payload', pa.binary()),
        ('i8', pa.int8()),
    ])),
])

issue_445_table = pa.table({
    'id': [1, 2, 3],
    'intervals': [
        [_interval_bytes(1, 0, 0), _interval_bytes(0, 7, 0)],
        [_interval_bytes(2, 30, 1000)],
        # Row 2 exercises a null INTERVAL element inside a non-null list.
        [None, _interval_bytes(5, 0, 0)],
    ],
    'interval_map': [
        [('a', _interval_bytes(0, 1, 0))],
        [('b', _interval_bytes(3, 0, 0)), ('c', _interval_bytes(0, 0, 5000))],
        # Row 2 exercises a null INTERVAL value (non-null key).
        [('d', None)],
    ],
    'time_keyed': [
        [(12345, 100)],
        [(67890, 200), (11111, 300)],
        [],
    ],
    'decimal_keyed': [
        [(struct.pack('>q', 12345), 1)],
        [(struct.pack('>q', 99999), 2)],
        [],
    ],
    'json_map': [
        [('k1', b'{"a":1}')],
        [('k2', b'[true,false]'), ('k3', b'"hello"')],
        [],
    ],
    # struct.pack('<e', ...) writes IEEE 754 binary16 little-endian — the
    # encoding Parquet's FLOAT16 logical type expects.
    'f16_map': [
        [('a', struct.pack('<e', 1.5))],
        [('b', struct.pack('<e', -1.0)), ('c', struct.pack('<e', 2.0))],
        [],
    ],
    'nested_struct': [
        {'ts': pa.scalar(1, type=pa.timestamp('us', tz='UTC')).as_py(),
         'payload': b'{"answer":42}',
         'i8': 7},
        {'ts': pa.scalar(2_000_000, type=pa.timestamp('us', tz='UTC')).as_py(),
         'payload': b'[1,2,3]',
         'i8': -1},
        {'ts': pa.scalar(3_000_000, type=pa.timestamp('us', tz='UTC')).as_py(),
         'payload': b'null',
         'i8': 0},
    ],
}, schema=issue_445_schema)

pq.write_table(
    issue_445_table,
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
annotate_element_at_path_as_interval(
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    ['intervals', 'list', 'element'])
annotate_element_at_path_as_interval(
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    ['interval_map', 'key_value', 'value'])
annotate_element_at_path_as_time(
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    ['time_keyed', 'key_value', 'key'],
    unit='MILLIS')
annotate_element_at_path_as_decimal(
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    ['decimal_keyed', 'key_value', 'key'],
    precision=18, scale=2)
annotate_element_at_path_as_json(
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    ['json_map', 'key_value', 'value'])
annotate_element_at_path_as_json(
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    ['nested_struct', 'payload'])
annotate_element_at_path_as_float16(
    'core/src/test/resources/typed_accessors_issue_445.parquet',
    ['f16_map', 'key_value', 'value'])

print("\nGenerated typed_accessors_issue_445.parquet:")
print("  - Fixture for hardwood#445: INTERVAL list, INTERVAL-value map,")
print("    TIME-keyed map, DECIMAL-keyed map, JSON-value map, FLOAT16-value map,")
print("    struct{ts, JSON, INT_8}.")

# hardwood-hq/hardwood#1164: the typed accessors that decode an annotation, in a
# list element and a map value. Each column is one (accessor, physical type) pair —
# the axes are the accessor, and the representation its decode starts from. The
# INT32- and INT64-backed DECIMALs and the UUIDs are written as their physical type
# and annotated afterwards, neither being something PyArrow emits directly.
nested_logical_schema = pa.schema([
    ('id', pa.int32(), False),
    ('times_ms', pa.list_(pa.time32('ms'))),
    ('times_us', pa.list_(pa.time64('us'))),
    ('dates', pa.list_(pa.date32())),
    ('dec_i32', pa.list_(pa.int32())),
    ('dec_i64', pa.list_(pa.int64())),
    ('dec_flba', pa.list_(pa.decimal128(20, 4))),
    ('uuids', pa.list_(pa.binary(16))),
    ('bools', pa.list_(pa.bool_())),
    ('bins', pa.list_(pa.binary())),
    # Unannotated INT32 elements: the shape a typed accessor must reject rather
    # than decode, since it shares its int[] with a DATE column.
    ('plain_ints', pa.list_(pa.int32())),
    ('date_map', pa.map_(pa.string(), pa.date32())),
    ('time_map', pa.map_(pa.string(), pa.time32('ms'))),
    ('dec_map', pa.map_(pa.string(), pa.decimal128(20, 4))),
    ('uuid_map', pa.map_(pa.string(), pa.binary(16))),
])

_uuid_a = uuid.UUID('00112233-4455-6677-8899-aabbccddeeff').bytes
_uuid_b = uuid.UUID('ffeeddcc-bbaa-9988-7766-554433221100').bytes

nested_logical_table = pa.table({
    'id': [1, 2, 3],
    # 12:30:45.500 and 00:00:00.001, then a null element inside a non-null list.
    'times_ms': [
        [time(12, 30, 45, 500000), time(0, 0, 0, 1000)],
        [time(23, 59, 59, 999000)],
        [None],
    ],
    'times_us': [
        [time(1, 2, 3, 456789)],
        [time(0, 0, 0), time(12, 0, 0, 1)],
        [],
    ],
    'dates': [
        [date(2026, 1, 15), date(1970, 1, 1)],
        [date(1969, 12, 31)],
        [None],
    ],
    'dec_i32': [[12345, -678], [0], []],
    'dec_i64': [[123456789012, -1], [7], []],
    'dec_flba': [
        [Decimal('123.4567'), Decimal('-0.0001')],
        [Decimal('0.0000')],
        [None],
    ],
    'uuids': [[_uuid_a, _uuid_b], [_uuid_a], [None]],
    'bools': [[True, False], [False], [None]],
    'bins': [[b'\x00\x01', b''], [b'\xff'], [None]],
    'plain_ints': [[7, 8], [9], []],
    'date_map': [
        [('a', date(2026, 1, 15))],
        [('b', date(1970, 1, 2)), ('c', None)],
        [],
    ],
    'time_map': [
        [('a', time(12, 30, 45, 500000))],
        [('b', time(0, 0, 0, 1000))],
        [],
    ],
    'dec_map': [
        [('a', Decimal('123.4567'))],
        [('b', Decimal('-0.0001'))],
        [],
    ],
    'uuid_map': [[('a', _uuid_a)], [('b', _uuid_b)], []],
}, schema=nested_logical_schema)

pq.write_table(
    nested_logical_table,
    'core/src/test/resources/nested_logical_accessors.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
annotate_element_at_path_as_decimal(
    'core/src/test/resources/nested_logical_accessors.parquet',
    ['dec_i32', 'list', 'element'], precision=9, scale=2)
annotate_element_at_path_as_decimal(
    'core/src/test/resources/nested_logical_accessors.parquet',
    ['dec_i64', 'list', 'element'], precision=18, scale=4)
annotate_element_at_path_as_uuid(
    'core/src/test/resources/nested_logical_accessors.parquet',
    ['uuids', 'list', 'element'])
annotate_element_at_path_as_uuid(
    'core/src/test/resources/nested_logical_accessors.parquet',
    ['uuid_map', 'key_value', 'value'])

print("\nGenerated nested_logical_accessors.parquet:")
print("  - Fixture for hardwood#1164: TIME / DATE / DECIMAL / UUID / BOOLEAN /")
print("    BYTE_ARRAY list elements and DATE / TIME / DECIMAL / UUID map values,")
print("    plus an unannotated INT32 list for the mismatch case.")

# enum_nested_test.parquet
# Regression fixture for hardwood-hq/hardwood#847. PyArrow does not emit ENUM,
# so each BYTE_ARRAY leaf is annotated after writing. The same ENUM representation
# appears at the top level, in a struct, as a list element, and as a map value.
enum_nested_schema = pa.schema([
    ('id', pa.int32(), False),
    ('status', pa.binary(), True),
    ('tags', pa.list_(pa.binary())),
    ('meta', pa.struct([('kind', pa.binary())])),
    ('labels', pa.map_(pa.string(), pa.binary())),
])
enum_nested_table = pa.table({
    'id': [1, 2, 3],
    'status': [b'ACTIVE', b'INACTIVE', None],
    'tags': [[b'RED', b'GREEN'], [b'BLUE'], [None, b'RED']],
    'meta': [{'kind': b'PRIMARY'}, {'kind': b'SECONDARY'}, {'kind': None}],
    'labels': [[('a', b'ON')], [('b', b'OFF'), ('c', b'ON')], [('d', None)]],
}, schema=enum_nested_schema)
pq.write_table(
    enum_nested_table,
    'core/src/test/resources/enum_nested_test.parquet',
    use_dictionary=True,
    compression=None,
    data_page_version='1.0',
)
for enum_path in (
        ['status'],
        ['tags', 'list', 'element'],
        ['meta', 'kind'],
        ['labels', 'key_value', 'value'],
):
    annotate_element_at_path_as_enum(
        'core/src/test/resources/enum_nested_test.parquet', enum_path)
print("\nGenerated enum_nested_test.parquet:")
print("  - ENUM at top level, in a struct, as a list element, and as a map value")
print("  - dictionary-encoded values with nulls and repeated symbols")

# uuid_list_test.parquet
# UUID list elements: the materializers decode a UUID element to its canonical
# string form rather than the 16 raw bytes, and only the list position exercises
# that through the generic element accessor.
# PyArrow cannot infer a list of the UUID extension type from raw bytes, so the
# element array is built explicitly and wrapped in a ListArray.
uuid_list_elements = pa.ExtensionArray.from_storage(pa.uuid(), pa.array([
    uuid.UUID('12345678-1234-5678-1234-567812345678').bytes,
    uuid.UUID('87654321-4321-8765-4321-876543218765').bytes,
    None,
], type=pa.binary(16)))
uuid_list_table = pa.table({
    'id': pa.array([1, 2, 3], type=pa.int32()),
    'session_ids': pa.ListArray.from_arrays(
        pa.array([0, 2, 3, 3], type=pa.int32()), uuid_list_elements),
})
pq.write_table(
    uuid_list_table,
    'core/src/test/resources/uuid_list_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
print("\nGenerated uuid_list_test.parquet:")
print("  - list<uuid> with a two-element list, a null element, and an empty list")

# old_list_structure_test.parquet
# Tests reading the pre-standard 2-level LIST encoding (see hardwood-hq/hardwood#282).
# PyArrow only writes the standard 3-level encoding, so this fixture cannot be
# generated synthetically — it is copied from the upstream apache/parquet-testing
# corpus, which the parquet-testing-runner module clones into its target/ at build
# time. Build that module first (e.g. `./mvnw -pl parquet-testing-runner package`).
_copy_if_exists(
    Path('parquet-testing-runner/target/parquet-testing/data/old_list_structure.parquet'),
    'core/src/test/resources/old_list_structure_test.parquet',
    "build the parquet-testing-runner module to populate target/parquet-testing/")

# filter_all_pages_match.parquet
# Regression for hardwood-hq/hardwood#254: when a filter matches all pages in a row
# group (the Column Index reports every page overlaps the predicate), the reader
# must still return all rows. Requires a Column Index so the filter resolves to
# a concrete page-spanning RowRanges rather than RowRanges.ALL.
filter_all_pages_table = pa.table({
    'id': pa.array(list(range(100)), type=pa.int64()),
    'value': pa.array([i * 1.5 for i in range(100)], type=pa.float64()),
})
pq.write_table(
    filter_all_pages_table,
    'core/src/test/resources/filter_all_pages_match.parquet',
    write_page_index=True,
)

print("\nGenerated filter_all_pages_match.parquet:")
print("  - Schema: id INT64, value DOUBLE; 100 rows in one row group")
print("  - Column Index enabled")

# yellow_tripdata_sample.parquet
# Five-row slice of the real NYC TLC Yellow Taxi 2025-01 release. The sample is
# *not* synthetic: YellowTripDataTest asserts the exact published values
# (VendorID, pickup/dropoff timestamps, fares, ...). The full month is
# downloaded by the performance-testing/test-data-setup module's TaxiDataDownloader
# (run via Maven on that module first); we just copy out the first 5 rows so the
# core test suite has a small fixture without a network dependency.
yellow_source = Path('performance-testing/test-data-setup/target/tlc-trip-record-data/yellow_tripdata_2025-01.parquet')
yellow_destinations = [
    'core/src/test/resources/yellow_tripdata_sample.parquet',
    'integration-test/src/test/resources/yellow_tripdata_sample.parquet',
]
if yellow_source.exists():
    yellow_full = pq.read_table(yellow_source)
    yellow_sample = yellow_full.slice(0, 5)
    primary, *mirrors = yellow_destinations
    pq.write_table(yellow_sample, primary)
    for mirror in mirrors:
        shutil.copyfile(primary, mirror)
    print("\nGenerated yellow_tripdata_sample.parquet:")
    print(f"  - First 5 rows of {yellow_source.name}")
    print(f"  - Schema: {yellow_full.num_columns} columns from the upstream TLC release")
    print(f"  - Written to: {', '.join(yellow_destinations)}")
else:
    print("\nSkipping yellow_tripdata_sample.parquet:")
    print(f"  Source not found: {yellow_source}")
    print("  Hint: build performance-testing/test-data-setup so TaxiDataDownloader")
    print("        populates target/tlc-trip-record-data/yellow_tripdata_2025-01.parquet")

# LIST annotation recognition test files.
# Two variants of the same data: both annotations (PyArrow default) and modern-only
# (logicalType only, no converted_type). The modern-only variant is the regression
# case for LogicalTypeReader field ID 3.
_list_ann_base = 'core/src/test/resources/list_annotation_both_test.parquet'
_list_schema = pa.schema([
    ('id', pa.int32(), False),
    ('tags', pa.list_(pa.field('element', pa.string()))),
])
_list_data = pa.table({
    'id': pa.array([1, 2], type=pa.int32()),
    'tags': pa.array([['hello', 'world'], None], type=pa.list_(pa.field('element', pa.string()))),
}, schema=_list_schema)
pq.write_table(_list_data, _list_ann_base, use_dictionary=False, compression=None, data_page_version='1.0')
strip_converted_type(_list_ann_base, 'core/src/test/resources/list_annotation_modern_only_test.parquet', 'tags')

print("\nGenerated list_annotation_both/modern_only_test.parquet:")
print("  - Schema: id INT32, tags LIST<STRING>")

# MAP annotation recognition test files.
# Two variants: both annotations (PyArrow default) and modern-only (logicalType only).
# The modern-only variant is the regression case for LogicalTypeReader field ID 2.
_map_ann_base = 'core/src/test/resources/map_annotation_both_test.parquet'
_map_schema = pa.schema([
    ('id', pa.int32(), False),
    ('attrs', pa.map_(pa.string(), pa.int32())),
])
_map_data = pa.Table.from_pylist([
    {'id': 1, 'attrs': [('a', 1), ('b', 2)]},
    {'id': 2, 'attrs': None},
], schema=_map_schema)
pq.write_table(_map_data, _map_ann_base, use_dictionary=False, compression=None, data_page_version='1.0')
strip_converted_type(_map_ann_base, 'core/src/test/resources/map_annotation_modern_only_test.parquet', 'attrs')
annotate_map_as_legacy_key_value(_map_ann_base, 'core/src/test/resources/map_annotation_legacy_key_value_test.parquet', 'attrs')
# MAP_KEY_VALUE on the outer group instead, the inner group unannotated: the
# format's example of a MAP_KEY_VALUE group outside a MAP group, which a reader
# handles as a MAP-annotated group (hardwood-hq/hardwood#2013).
_map_outer_kv = 'core/src/test/resources/map_annotation_legacy_outer_key_value_test.parquet'
shutil.copyfile(_map_ann_base, _map_outer_kv)
annotate_group_at_path(_map_outer_kv, ['attrs'], converted_type='MAP_KEY_VALUE')

print("\nGenerated map_annotation_both/modern_only/legacy_key_value/legacy_outer_key_value_test.parquet:")
print("  - Schema: id INT32, attrs MAP<STRING, INT32>")

# =====================================================================
# Misaligned per-column page boundaries for issue #277
# Two columns whose pages flush at different row positions within the
# same row group, exercising cross-column row alignment under filter
# pushdown.
# =====================================================================

misaligned_schema = pa.schema([
    ('narrow', pa.int32(), False),
    ('wide', pa.binary(), False),
])

misaligned_table = pa.table({
    'narrow': list(range(10000)),
    'wide': [f"row={i:08d}-{'x' * 83}".encode() for i in range(10000)],
}, schema=misaligned_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/misaligned_pages.parquet',
    schema=misaligned_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='2.0',
    data_page_size=4096,
    # write_batch_size=17 so narrow's page period (61×17 = 1037 values) is not
    # a multiple of wide's page period (3×17 = 51 values). Narrow page
    # boundaries therefore never coincide with wide page boundaries, forcing
    # the first kept page of the two columns to start at different global rows
    # under any non-trivial filter.
    write_batch_size=17,
    write_statistics=True,
    write_page_index=True,
)
writer.write_table(misaligned_table)
writer.close()

print("\nGenerated misaligned_pages.parquet:")
print("  - 1 row group, 10000 rows, Parquet v2 with ColumnIndex + OffsetIndex")
print("  - narrow INT32 (4 B/value, ~10 pages) vs wide BYTE_ARRAY (~96 B/value, ~197 pages)")
print("  - Per-column page boundaries do not line up — exercises cross-column row alignment")

# test data for geospatial metadata reading
geospatial_schema = pa.schema([pa.field('city_name', pa.string(), False), pa.field('city_geom', pa.binary(), True)])
geospatial_table = pa.table({'city_name': ['London', 'Paris', 'Tokyo'], 'city_geom': [b'\x01', b'\x02', b'\x03']}, schema=geospatial_schema)
geospatial_base_path = '/tmp/_geospatial_base.parquet'
pq.write_table(geospatial_table, geospatial_base_path, use_dictionary=False, compression=None, data_page_version='1.0')

with open(geospatial_base_path, 'rb') as f:
    base_data = f.read()
base_footer_len = struct.unpack('<I', base_data[-8:-4])[0]
pre_footer = base_data[:len(base_data) - 8 - base_footer_len]
base_pf = pq.ParquetFile(geospatial_base_path)
base_rg = base_pf.metadata.row_group(0)

# Build FileMetaData with column-level kv metadata
fm = _ThriftWriter()
fm.f(1, _T_I32).i32(2)
fm.f(2, _T_LIST).lst(_T_STRUCT, 3)
fm.raw(_schema_elem("schema", num_children=2))
fm.raw(_schema_elem("city_name", type_val=6, rep=0))
fm.raw(_schema_elem("city_geom", type_val=6, rep=1))
fm.f(3, _T_I64).i64(3)
fm.f(4, _T_LIST).lst(_T_STRUCT, 1)

rw = _ThriftWriter()
rw.f(1, _T_LIST).lst(_T_STRUCT, 2)

for ci in range(2):
    col = base_rg.column(ci)
    pt = 6
    encs = [enc_map.get(str(e), 0) for e in col.encodings]

    # column chunk
    cc = _ThriftWriter()
    cc.f(2, _T_I64).i64(col.file_offset)
    cc.f(3, _T_STRUCT)

    md = _ThriftWriter()
    md.f(1, _T_I32).i32(pt)
    md.f(2, _T_LIST).lst(_T_I32, len(encs))
    for e in encs: md.i32(e)
    md.f(3, _T_LIST).lst(_T_BIN, 1).s(col.path_in_schema)
    md.f(4, _T_I32).i32(0)
    md.f(5, _T_I64).i64(col.num_values)
    md.f(6, _T_I64).i64(col.total_uncompressed_size)
    md.f(7, _T_I64).i64(col.total_compressed_size)
    md.f(9, _T_I64).i64(col.data_page_offset)
    if ci == 1:
        bbox = _ThriftWriter()
        bbox.f(1, _T_DOUBLE).double(-4.0)  # xmin
        bbox.f(2, _T_DOUBLE).double(7.5)   # xmax
        bbox.f(3, _T_DOUBLE).double(20.96)  # ymin
        bbox.f(4, _T_DOUBLE).double(77.08)  # ymax
        bbox.f(5, _T_DOUBLE).double(10.5)   # zmin
        bbox.f(6, _T_DOUBLE).double(90.0) # zmax
        bbox.end()

        geospatial = _ThriftWriter()
        geospatial.f(1, _T_STRUCT).raw(bbox.out())
        geospatial.f(2, _T_LIST).lst(_T_I32, 2).i32(1).i32(6)
        geospatial.end()

        md.f(17, _T_STRUCT).raw(geospatial.out())
    md.end()

    cc.raw(md.out()).end()
    rw.raw(cc.out())

rw.f(2, _T_I64).i64(base_rg.total_byte_size)
rw.f(3, _T_I64).i64(base_rg.num_rows)
rw.end()
fm.raw(rw.out())
fm.f(6, _T_BIN).s("hardwood-test-datagen")
fm.end()

footer_bytes = fm.out()
output = pre_footer + footer_bytes + struct.pack('<I', len(footer_bytes)) + b'PAR1'
with open('core/src/test/resources/geospatial_stats_test.parquet', 'wb') as f:
    f.write(output)

print("\nGenerated geospatial_stats_test.parquet:")
print("  - city_geom column has GeospatialStatistics at field 17")
print("  - BoundingBox: xmin=-4.0, xmax=7.5, ymin=20.96, ymax=77.08, zmin=10.5, zmax=90.0")
print("  - geospatial_types: [1, 6]")

# ----------------------------------------------------------------------------
# geography_algorithm.parquet — GEOGRAPHY logical type carrying a non-default
# edge-interpolation algorithm. `GeographyType.algorithm` is a Thrift *enum*
# (SPHERICAL=0 .. KARNEY=4), so it is an i32 field, not a union.
# ----------------------------------------------------------------------------

def _geography_logical_type(crs, algorithm):
    # LogicalType union field 18 = GeographyType { 1: crs, 2: algorithm }
    geography = _ThriftWriter()
    geography.f(1, _T_BIN).s(crs)
    geography.f(2, _T_I32).i32(algorithm)
    geography.end()
    w = _ThriftWriter()
    w.f(18, _T_STRUCT).raw(geography.out())
    w.end()
    return w.out()

fm = _ThriftWriter()
fm.f(1, _T_I32).i32(2)
fm.f(2, _T_LIST).lst(_T_STRUCT, 3)
fm.raw(_schema_elem("schema", num_children=2))
fm.raw(_schema_elem("city_name", type_val=6, rep=0))
fm.raw(_schema_elem("city_geom", type_val=6, rep=1,
                    logical_type=_geography_logical_type("EPSG:4326", 2)))  # THOMAS
fm.f(3, _T_I64).i64(3)
fm.f(4, _T_LIST).lst(_T_STRUCT, 1)

rw = _ThriftWriter()
rw.f(1, _T_LIST).lst(_T_STRUCT, 2)
for ci in range(2):
    col = base_rg.column(ci)
    encs = [enc_map.get(str(e), 0) for e in col.encodings]
    cc = _ThriftWriter()
    cc.f(2, _T_I64).i64(col.file_offset)
    cc.f(3, _T_STRUCT)
    md = _ThriftWriter()
    md.f(1, _T_I32).i32(6)
    md.f(2, _T_LIST).lst(_T_I32, len(encs))
    for e in encs: md.i32(e)
    md.f(3, _T_LIST).lst(_T_BIN, 1).s(col.path_in_schema)
    md.f(4, _T_I32).i32(0)
    md.f(5, _T_I64).i64(col.num_values)
    md.f(6, _T_I64).i64(col.total_uncompressed_size)
    md.f(7, _T_I64).i64(col.total_compressed_size)
    md.f(9, _T_I64).i64(col.data_page_offset)
    md.end()
    cc.raw(md.out()).end()
    rw.raw(cc.out())
rw.f(2, _T_I64).i64(base_rg.total_byte_size)
rw.f(3, _T_I64).i64(base_rg.num_rows)
rw.end()
fm.raw(rw.out())
fm.f(6, _T_BIN).s("hardwood-test-datagen")
fm.end()

footer_bytes = fm.out()
output = pre_footer + footer_bytes + struct.pack('<I', len(footer_bytes)) + b'PAR1'
with open('core/src/test/resources/geography_algorithm.parquet', 'wb') as f:
    f.write(output)

print("\nGenerated geography_algorithm.parquet:")
print("  - city_geom column is GEOGRAPHY(crs=EPSG:4326, algorithm=THOMAS)")

# ============================================================================
# Geospatial fixtures: variants that exercise optional-field handling
# ============================================================================

def _geo_variant_path(name):
    return 'core/src/test/resources/' + name

def _build_geospatial_variant(out_path, *, with_bbox, with_types):
    """Generate a one-row-group, two-column Parquet file. The second column carries
    a GeospatialStatistics struct whose bbox / types presence is controlled by the
    flags. Used by GeospatialStatisticsTest to cover bbox-absent / types-absent."""
    schema = pa.schema([pa.field('city_name', pa.string(), False),
                        pa.field('city_geom', pa.binary(), True)])
    table = pa.table({'city_name': ['London', 'Paris', 'Tokyo'],
                      'city_geom': [b'\x01', b'\x02', b'\x03']}, schema=schema)
    base_path = '/tmp/_geospatial_variant_base.parquet'
    pq.write_table(table, base_path, use_dictionary=False, compression=None,
                   data_page_version='1.0')

    with open(base_path, 'rb') as f:
        base_data = f.read()
    base_footer_len = struct.unpack('<I', base_data[-8:-4])[0]
    pre_footer = base_data[:len(base_data) - 8 - base_footer_len]
    base_pf = pq.ParquetFile(base_path)
    base_rg = base_pf.metadata.row_group(0)

    fm = _ThriftWriter()
    fm.f(1, _T_I32).i32(2)
    fm.f(2, _T_LIST).lst(_T_STRUCT, 3)
    fm.raw(_schema_elem("schema", num_children=2))
    fm.raw(_schema_elem("city_name", type_val=6, rep=0))
    fm.raw(_schema_elem("city_geom", type_val=6, rep=1))
    fm.f(3, _T_I64).i64(3)
    fm.f(4, _T_LIST).lst(_T_STRUCT, 1)

    rw = _ThriftWriter()
    rw.f(1, _T_LIST).lst(_T_STRUCT, 2)

    for ci in range(2):
        col = base_rg.column(ci)
        encs = [enc_map.get(str(e), 0) for e in col.encodings]
        cc = _ThriftWriter()
        cc.f(2, _T_I64).i64(col.file_offset)
        cc.f(3, _T_STRUCT)

        md = _ThriftWriter()
        md.f(1, _T_I32).i32(6)
        md.f(2, _T_LIST).lst(_T_I32, len(encs))
        for e in encs: md.i32(e)
        md.f(3, _T_LIST).lst(_T_BIN, 1).s(col.path_in_schema)
        md.f(4, _T_I32).i32(0)
        md.f(5, _T_I64).i64(col.num_values)
        md.f(6, _T_I64).i64(col.total_uncompressed_size)
        md.f(7, _T_I64).i64(col.total_compressed_size)
        md.f(9, _T_I64).i64(col.data_page_offset)
        if ci == 1:
            geospatial = _ThriftWriter()
            if with_bbox:
                bbox = _ThriftWriter()
                bbox.f(1, _T_DOUBLE).double(-4.0)
                bbox.f(2, _T_DOUBLE).double(7.5)
                bbox.f(3, _T_DOUBLE).double(20.96)
                bbox.f(4, _T_DOUBLE).double(77.08)
                bbox.end()
                geospatial.f(1, _T_STRUCT).raw(bbox.out())
            if with_types:
                geospatial.f(2, _T_LIST).lst(_T_I32, 1).i32(1)
            geospatial.end()
            md.f(17, _T_STRUCT).raw(geospatial.out())
        md.end()

        cc.raw(md.out()).end()
        rw.raw(cc.out())

    rw.f(2, _T_I64).i64(base_rg.total_byte_size)
    rw.f(3, _T_I64).i64(base_rg.num_rows)
    rw.end()
    fm.raw(rw.out())
    fm.f(6, _T_BIN).s("hardwood-test-datagen")
    fm.end()

    footer_bytes = fm.out()
    output = pre_footer + footer_bytes + struct.pack('<I', len(footer_bytes)) + b'PAR1'
    with open(out_path, 'wb') as f:
        f.write(output)

_build_geospatial_variant(_geo_variant_path('geospatial_stats_types_only.parquet'),
                          with_bbox=False, with_types=True)
print("\nGenerated geospatial_stats_types_only.parquet:")
print("  - GeospatialStatistics with geospatial_types=[1] and no bounding box")

_build_geospatial_variant(_geo_variant_path('geospatial_stats_bbox_only.parquet'),
                          with_bbox=True, with_types=False)
print("\nGenerated geospatial_stats_bbox_only.parquet:")
print("  - GeospatialStatistics with bounding box and no geospatial_types list")

# ============================================================================
# Geospatial end-to-end fixture: 3 row groups (Europe, Asia, Americas)
# Used by GeospatialEndToEndTest to verify spatial filter pushdown.
# ============================================================================

def wkb_point(x, y):
    # WKB Point: byte order (1=little endian) + type (1=Point) + x + y
    return struct.pack('<BIdd', 1, 1, x, y)

def _geometry_logical_type():
    # LogicalType union field 17 = GeometryType (empty struct: defaults to OGC:CRS84)
    w = _ThriftWriter()
    w.f(17, _T_STRUCT).end()
    w.end()
    return w.out()

europe_names = ['London', 'Paris', 'Berlin']
europe_points = [wkb_point(-0.12, 51.50), wkb_point(2.35, 48.85), wkb_point(13.40, 52.52)]
asia_names = ['Tokyo', 'Beijing', 'Mumbai']
asia_points = [wkb_point(139.69, 35.68), wkb_point(116.39, 39.91), wkb_point(72.87, 19.07)]
america_names = ['New York', 'Chicago', 'LA']
america_points = [wkb_point(-74.00, 40.71), wkb_point(-87.62, 41.87), wkb_point(-118.24, 34.05)]

geo_schema = pa.schema([pa.field('city_name', pa.string(), False),
                        pa.field('location', pa.binary(), False)])
geo_base_path = '/tmp/_geo_e2e_base.parquet'
writer = pq.ParquetWriter(geo_base_path, geo_schema, use_dictionary=False,
                          compression=None, data_page_version='1.0')
writer.write_table(pa.table({'city_name': europe_names, 'location': europe_points}, schema=geo_schema))
writer.write_table(pa.table({'city_name': asia_names, 'location': asia_points}, schema=geo_schema))
writer.write_table(pa.table({'city_name': america_names, 'location': america_points}, schema=geo_schema))
writer.close()

base_pf = pq.ParquetFile(geo_base_path)
with open(geo_base_path, 'rb') as f:
    base_data = f.read()
base_footer_len = struct.unpack('<I', base_data[-8:-4])[0]
pre_footer = base_data[:len(base_data) - 8 - base_footer_len]

fm = _ThriftWriter()
fm.f(1, _T_I32).i32(2)
fm.f(2, _T_LIST).lst(_T_STRUCT, 3)
fm.raw(_schema_elem("schema", num_children=2))
fm.raw(_schema_elem("city_name", type_val=6, rep=0))
fm.raw(_schema_elem("location", type_val=6, rep=0, logical_type=_geometry_logical_type()))
fm.f(3, _T_I64).i64(9)
fm.f(4, _T_LIST).lst(_T_STRUCT, 3)

continent_bbox = {
    0: [-0.12, 13.40, 48.85, 52.52],   # Europe
    1: [72.87, 139.69, 19.07, 39.91],  # Asia
    2: [-118.24, -74.00, 34.05, 41.87],# Americas
}
for rgi in range(3):
    rw = _ThriftWriter()
    rw.f(1, _T_LIST).lst(_T_STRUCT, 2)
    base_rg = base_pf.metadata.row_group(rgi)
    for ci in range(2):
        col = base_rg.column(ci)
        encs = [enc_map.get(str(e), 0) for e in col.encodings]

        cc = _ThriftWriter()
        cc.f(2, _T_I64).i64(col.file_offset)
        cc.f(3, _T_STRUCT)

        md = _ThriftWriter()
        md.f(1, _T_I32).i32(6)
        md.f(2, _T_LIST).lst(_T_I32, len(encs))
        for e in encs: md.i32(e)
        md.f(3, _T_LIST).lst(_T_BIN, 1).s(col.path_in_schema)
        md.f(4, _T_I32).i32(0)
        md.f(5, _T_I64).i64(col.num_values)
        md.f(6, _T_I64).i64(col.total_uncompressed_size)
        md.f(7, _T_I64).i64(col.total_compressed_size)
        md.f(9, _T_I64).i64(col.data_page_offset)
        if ci == 1:
            bbox = _ThriftWriter()
            bbox.f(1, _T_DOUBLE).double(continent_bbox[rgi][0])  # xmin
            bbox.f(2, _T_DOUBLE).double(continent_bbox[rgi][1])  # xmax
            bbox.f(3, _T_DOUBLE).double(continent_bbox[rgi][2])  # ymin
            bbox.f(4, _T_DOUBLE).double(continent_bbox[rgi][3])  # ymax
            bbox.f(5, _T_DOUBLE).double(10.5)
            bbox.f(6, _T_DOUBLE).double(90.0)
            bbox.end()

            geospatial = _ThriftWriter()
            geospatial.f(1, _T_STRUCT).raw(bbox.out())
            geospatial.f(2, _T_LIST).lst(_T_I32, 2).i32(1).i32(6)
            geospatial.end()

            md.f(17, _T_STRUCT).raw(geospatial.out())
        md.end()

        cc.raw(md.out()).end()
        rw.raw(cc.out())

    rw.f(2, _T_I64).i64(base_rg.total_byte_size)
    rw.f(3, _T_I64).i64(base_rg.num_rows)
    rw.end()
    fm.raw(rw.out())

fm.f(6, _T_BIN).s("hardwood-test-datagen")
fm.end()

footer_bytes = fm.out()
output = pre_footer + footer_bytes + struct.pack('<I', len(footer_bytes)) + b'PAR1'
with open('core/src/test/resources/geospatial_e2e_test.parquet', 'wb') as f:
    f.write(output)

print("\nGenerated geospatial_e2e_test.parquet:")
print("  - 3 row groups (Europe, Asia, Americas) with WKB Point geometries")
print("  - location column has GEOMETRY logical type and per-chunk GeospatialStatistics")

# =====================================================================
# Misaligned per-column page boundaries WITHOUT a Page Index. Exercises
# the SequentialFetchPlan mask path: filter pushdown and tail-mode fast
# path must keep columns row-aligned even though there's no OffsetIndex
# to carry per-page row counts. Independently sized from
# misaligned_pages.parquet so the file stays small (~80 KiB).
# =====================================================================

NO_INDEX_ROWS = 2000
no_index_misaligned_schema = pa.schema([
    ('narrow', pa.int32(), False),
    ('wide', pa.binary(), False),
])
no_index_misaligned_table = pa.table({
    'narrow': list(range(NO_INDEX_ROWS)),
    # 4-byte ASCII row prefix so the wide value self-identifies its row.
    # Total ~32 B/value (24-byte payload + 4-byte length prefix + framing).
    'wide': [f"row={i:05d}-{'x' * 19}".encode() for i in range(NO_INDEX_ROWS)],
}, schema=no_index_misaligned_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/misaligned_pages_no_index.parquet',
    schema=no_index_misaligned_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='2.0',
    data_page_size=512,
    # write_batch_size=7 keeps narrow's page period (~19×7 values) coprime
    # with wide's (~3×7 values) so per-column page boundaries don't line up.
    write_batch_size=7,
    write_statistics=True,
    write_page_index=False,
)
writer.write_table(no_index_misaligned_table)
writer.close()

print("\nGenerated misaligned_pages_no_index.parquet:")
print(f"  - 1 row group, {NO_INDEX_ROWS} rows, Parquet v2, NO ColumnIndex/OffsetIndex")
print("  - narrow INT32 vs wide ~32 B/value with coprime page periods")
print("  - Drives the SequentialFetchPlan per-page mask path for flat columns")

# =====================================================================
# Misaligned page boundaries with a nested LIST<STRING> column on a v2
# fixture without a Page Index. Drives the rep-level walk path in
# SequentialFetchPlan when the row-group-wide mask gate admits nested-v2
# columns.
# =====================================================================

NESTED_V2_ROWS = 2000
nested_v2_schema = pa.schema([
    ('narrow', pa.int32(), False),
    # Two strings per row: a row-self-identifying tag plus a label.
    ('tags', pa.list_(pa.field('element', pa.string()))),
])
nested_v2_table = pa.table({
    'narrow': list(range(NESTED_V2_ROWS)),
    'tags': [[f"row={i:05d}", f"tag-{i % 7}"] for i in range(NESTED_V2_ROWS)],
}, schema=nested_v2_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/misaligned_pages_nested_v2.parquet',
    schema=nested_v2_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='2.0',
    data_page_size=512,
    write_batch_size=7,
    write_statistics=True,
    write_page_index=False,
)
writer.write_table(nested_v2_table)
writer.close()

print("\nGenerated misaligned_pages_nested_v2.parquet:")
print(f"  - 1 row group, {NESTED_V2_ROWS} rows, Parquet v2, NO ColumnIndex/OffsetIndex")
print("  - narrow INT32 (flat) + tags LIST<STRING> (nested, 2 elements per row)")
print("  - Drives SequentialFetchPlan rep-level walk on a v2 nested column")

# =====================================================================
# Dictionary-encoded column without a Page Index whose dictionary page
# (~6 KiB) is longer than the header peek and spans several sequential
# chunk pieces at small piece sizes. Drives SequentialFetchPlan's
# dictionary-page read after a header peek that ran past the page start.
# =====================================================================

DICT_NO_INDEX_ROWS = 2000
dict_no_index_schema = pa.schema([
    ('label', pa.string(), False),
])
dict_no_index_table = pa.table({
    'label': [f"label-{i % 250:04d}-{'y' * 12}" for i in range(DICT_NO_INDEX_ROWS)],
}, schema=dict_no_index_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/misaligned_pages_dict_no_index.parquet',
    schema=dict_no_index_schema,
    use_dictionary=True,
    compression='NONE',
    data_page_version='2.0',
    data_page_size=512,
    write_batch_size=7,
    write_statistics=True,
    write_page_index=False,
)
writer.write_table(dict_no_index_table)
writer.close()

print("\nGenerated misaligned_pages_dict_no_index.parquet:")
print(f"  - 1 row group, {DICT_NO_INDEX_ROWS} rows, Parquet v2, NO ColumnIndex/OffsetIndex")
print("  - label STRING, dictionary-encoded (250 entries, ~6 KiB dictionary page)")
print("  - Drives SequentialFetchPlan's dictionary-page read across chunk pieces")

# =====================================================================
# Dictionary-encoded nested LIST<STRING> column without a Page Index whose
# footer understates data_page_offset (DuckDB before duckdb/duckdb#10829),
# once per data page version, plus a v2 variant that omits
# dictionary_page_offset and names the dictionary page as data_page_offset
# (parquet-mr 1.12, Trino before 427). The page-format probe behind the
# nested mask gate must find the first data page in each. A well-formed v2
# variant in two row groups pins the probe at one read per row group.
# =====================================================================

for _name, _version, _patch, _described, _row_group_size in (
        ('nested_dict_understated_offset_v1', '1.0', understate_data_page_offset,
         'data_page_offset without the dictionary header', None),
        ('nested_dict_understated_offset_v2', '2.0', understate_data_page_offset,
         'data_page_offset without the dictionary header', None),
        ('nested_dict_no_dict_offset_v2', '2.0', drop_dictionary_page_offset,
         'no dictionary_page_offset', None),
        ('nested_dict_v2', '2.0', None,
         'well-formed offsets, 2 row groups', 250)):
    _path = f"core/src/test/resources/{_name}.parquet"
    writer = pq.ParquetWriter(
        _path,
        schema=nested_v2_schema,
        use_dictionary=['tags.list.element'],
        compression='NONE',
        data_page_version=_version,
        data_page_size=512,
        write_batch_size=7,
        write_statistics=True,
        write_page_index=False,
    )
    writer.write_table(nested_v2_table.slice(0, 500), row_group_size=_row_group_size)
    writer.close()
    if _patch is not None:
        _patch(_path, 'tags.list.element')
    print(f"\nGenerated {_path}: 500 rows, dictionary-encoded tags, {_described}")

# =====================================================================
# Repeated columns with a Page Index, for the column readers' skip / head:
# every nested column has an OffsetIndex, so the mask gate is open and a
# skip masks the leading rows on the nested pages. Three row groups of
# 1000 rows in small v2 pages; `tags` cycles through lists of one to three
# elements, a null list and an empty list, and `nested` is a list of
# lists, empty every seventh row.
# =====================================================================

def _selection_tags(i):
    k = i % 5
    if k == 3:
        return None
    if k == 4:
        return []
    return [i * 10 + j for j in range(k + 1)]

_selection_ids = list(range(3000))
pq.write_table(
    pa.table({
        'id': pa.array(_selection_ids, pa.int64()),
        'tags': pa.array([_selection_tags(i) for i in _selection_ids], pa.list_(pa.int64())),
        'nested': pa.array([[[i] * (i % 3)] if i % 7 else [] for i in _selection_ids],
                           pa.list_(pa.list_(pa.int64()))),
    }),
    'core/src/test/resources/nested_row_selection.parquet',
    row_group_size=1000,
    data_page_size=512,
    write_batch_size=50,
    data_page_version='2.0',
    use_dictionary=False,
    compression='NONE',
    write_page_index=True,
)
print("\nGenerated core/src/test/resources/nested_row_selection.parquet: 3000 rows, 3 row groups, "
      "list and list-of-list columns with a Page Index")

# =====================================================================
# Nested LIST<STRING> column with DATA_PAGE (v1) pages and no Page Index.
# Closes the row-group-wide mask gate: the rep-level prefix lives inside
# the compressed area on a v1 page, so counting top-level records would
# require decompression — which defeats the skip-without-decompress
# optimisation. Drives the gate-closed branch in
# PagePlanner.matching (the matching rows promoted to ALL) and, through
# PreparedRead.takesMask, the tail-read fallback path that decode-and-discards leading rows
# instead of using per-page masks.
# =====================================================================

NESTED_V1_ROWS = 2000
nested_v1_schema = pa.schema([
    ('narrow', pa.int32(), False),
    ('tags', pa.list_(pa.field('element', pa.string()))),
])
nested_v1_table = pa.table({
    'narrow': list(range(NESTED_V1_ROWS)),
    'tags': [[f"row={i:05d}", f"tag-{i % 7}"] for i in range(NESTED_V1_ROWS)],
}, schema=nested_v1_schema)

writer = pq.ParquetWriter(
    'core/src/test/resources/nested_v1_no_index.parquet',
    schema=nested_v1_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    data_page_size=512,
    write_batch_size=7,
    write_statistics=True,
    write_page_index=False,
)
writer.write_table(nested_v1_table)
writer.close()

print("\nGenerated nested_v1_no_index.parquet:")
print(f"  - 1 row group, {NESTED_V1_ROWS} rows, Parquet v1, NO ColumnIndex/OffsetIndex")
print("  - narrow INT32 (flat) + tags LIST<STRING> (nested, v1 pages)")
print("  - Closes the row-group-wide mask gate; drives the fallback path")

# Nested LIST<STRING> column with V1 pages that begin inside a record: 43 of
# its 97 pages have a first repetition level of 1, so their leading values
# belong to the previous page's last record. PyArrow always cuts pages at
# record boundaries, so the chunk is recut after writing into pages of 7
# level positions.
# Lists of 1-4 elements, empty and null lists, and null elements vary the
# definition levels around the cuts.
# =====================================================================

MID_RECORD_ROWS = 300


def mid_record_tags(i):
    if i % 13 == 5:
        return None
    if i % 11 == 4:
        return []
    return [None if (i + j) % 9 == 0 else f"r{i}-e{j}" for j in range(i % 4 + 1)]


mid_record_schema = pa.schema([
    ('id', pa.int32(), False),
    ('tags', pa.list_(pa.field('element', pa.string()))),
])
mid_record_table = pa.table({
    'id': list(range(MID_RECORD_ROWS)),
    'tags': [mid_record_tags(i) for i in range(MID_RECORD_ROWS)],
}, schema=mid_record_schema)
mid_record_path = 'core/src/test/resources/nested_v1_mid_record_pages.parquet'
pq.write_table(
    mid_record_table,
    mid_record_path,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=False,
    write_page_index=False,
)
recut_v1_pages(mid_record_path, 'tags.list.element', max_rep=1, max_def=3, levels_per_page=7)

print("\nGenerated nested_v1_mid_record_pages.parquet:")
print(f"  - 1 row group, {MID_RECORD_ROWS} rows, Parquet v1, no page index")
print("  - tags LIST<STRING> recut into pages of 7 level positions, 43 of 97 beginning inside a record")

# Nested LIST<STRING> column with V1 pages that hold no record start: every 10th
# record is a list of 20 elements, which the recut into pages of 7 level positions
# spreads over at least three pages, the middle ones holding only values of that
# record. Null elements vary the definition levels inside the long records.
# =====================================================================

LONG_RECORD_ROWS = 120


def long_record_tags(i):
    if i % 17 == 8:
        return None
    if i % 10 == 3:
        return [None if j % 6 == 4 else f"long{i}-e{j}" for j in range(20)]
    return [f"r{i}-e{j}" for j in range(i % 3)]


long_record_schema = pa.schema([
    ('id', pa.int32(), False),
    ('tags', pa.list_(pa.field('element', pa.string()))),
])
long_record_table = pa.table({
    'id': list(range(LONG_RECORD_ROWS)),
    'tags': [long_record_tags(i) for i in range(LONG_RECORD_ROWS)],
}, schema=long_record_schema)
long_record_path = 'core/src/test/resources/nested_v1_long_record_pages.parquet'
pq.write_table(
    long_record_table,
    long_record_path,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=False,
    write_page_index=False,
)
recut_v1_pages(long_record_path, 'tags.list.element', max_rep=1, max_def=3, levels_per_page=7)

print("\nGenerated nested_v1_long_record_pages.parquet:")
print(f"  - 1 row group, {LONG_RECORD_ROWS} rows, Parquet v1, no page index")
print("  - tags LIST<STRING> recut into pages of 7 level positions; lists of 20 span pages without a record start")

# Nested leaves in the encodings the readers read in place: lists of INT32 and
# INT64 in DELTA_BINARY_PACKED, of FLOAT, DOUBLE, INT32 and FIXED_LEN_BYTE_ARRAY
# in BYTE_STREAM_SPLIT, of BOOLEAN in RLE, of strings in DELTA_BYTE_ARRAY and
# DELTA_LENGTH_BYTE_ARRAY, and an optional struct's DOUBLE leaf in
# BYTE_STREAM_SPLIT. Null and empty lists and null elements throughout; small
# pages and two row groups, once with V1 and once with V2 data pages.
# =====================================================================

IN_PLACE_ROWS = 300


def _in_place_list(i, value):
    if i % 13 == 6:
        return None
    if i % 11 == 2:
        return []
    return [None if (i + j) % 7 == 3 else value(i * 4 + j) for j in range(i % 5 + 1)]


in_place_columns = {
    'delta_i32': (pa.int32(), lambda n: n * 37 - 1000 + (n % 3) * 11, 'DELTA_BINARY_PACKED'),
    'delta_i64': (pa.int64(), lambda n: n * 1_000_003 - (n % 5) * 7, 'DELTA_BINARY_PACKED'),
    'bss_f32': (pa.float32(), lambda n: (n % 50) * 0.25, 'BYTE_STREAM_SPLIT'),
    'bss_f64': (pa.float64(), lambda n: (n % 80) * 0.125 + n, 'BYTE_STREAM_SPLIT'),
    'bss_i32': (pa.int32(), lambda n: n * 9_973 - 50_000, 'BYTE_STREAM_SPLIT'),
    'bss_flba': (pa.binary(3), lambda n: bytes([n % 256, (n >> 8) % 256, 7]), 'BYTE_STREAM_SPLIT'),
    'rle_bool': (pa.bool_(), lambda n: n % 3 == 0, 'RLE'),
    'dba_str': (pa.string(), lambda n: f"key-{n // 3}-{n % 3}", 'DELTA_BYTE_ARRAY'),
    'dlba_str': (pa.string(), lambda n: "v" * (n % 9) + str(n), 'DELTA_LENGTH_BYTE_ARRAY'),
}
in_place_fields = [('id', pa.int32(), False)]
in_place_data = {'id': list(range(IN_PLACE_ROWS))}
in_place_encoding = {}
for name, (value_type, value, encoding) in in_place_columns.items():
    in_place_fields.append((name, pa.list_(pa.field('element', value_type))))
    in_place_data[name] = [_in_place_list(i, value) for i in range(IN_PLACE_ROWS)]
    in_place_encoding[f'{name}.list.element'] = encoding
in_place_fields.append(('point', pa.struct([('x', pa.float64())])))
in_place_data['point'] = [None if i % 9 == 4 else {'x': None if i % 4 == 1 else i * 0.5} for i in range(IN_PLACE_ROWS)]
in_place_encoding['point.x'] = 'BYTE_STREAM_SPLIT'
in_place_table = pa.table(in_place_data, schema=pa.schema(in_place_fields))
for page_version, suffix in (('1.0', 'v1'), ('2.0', 'v2')):
    pq.write_table(
        in_place_table,
        f'core/src/test/resources/nested_in_place_encodings_{suffix}.parquet',
        use_dictionary=False,
        compression='NONE',
        data_page_version=page_version,
        column_encoding=in_place_encoding,
        data_page_size=64,
        write_batch_size=16,
        row_group_size=IN_PLACE_ROWS // 2,
    )

print("\nGenerated nested_in_place_encodings_v1.parquet / _v2.parquet:")
print(f"  - 2 row groups, {IN_PLACE_ROWS} rows, small pages, V1 and V2 data pages")
print("  - list leaves in DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT, RLE, DELTA_BYTE_ARRAY, DELTA_LENGTH_BYTE_ARRAY")

# ============================================================================
# PR #471 Review Fixtures (#463 / #470 / #473)
# ============================================================================

import struct as _binstruct  # local alias to avoid clashing with pa.struct

# 1. List<FLOAT16> — closes the test gap on PqListImpl.floats()'s FLBA(2)
#    + Float16Type branch (#470).
list_f16_schema = pa.schema([
    ('id', pa.int32(), False),
    ('scores', pa.list_(pa.binary(2))),
])
list_f16_table = pa.table({
    'id': [1, 2],
    'scores': [
        [_binstruct.pack('<e', 1.5), _binstruct.pack('<e', -2.0), _binstruct.pack('<e', 0.0)],
        [_binstruct.pack('<e', 100.0)],
    ],
}, schema=list_f16_schema)
pq.write_table(
    list_f16_table,
    'core/src/test/resources/list_float16_test.parquet',
    use_dictionary=False, compression=None, data_page_version='1.0',
)
annotate_element_at_path_as_float16(
    'core/src/test/resources/list_float16_test.parquet',
    ['scores', 'list', 'element'])

print("\nGenerated list_float16_test.parquet (#470): List<FLOAT16>")

# 2. Map<int64,*> and Map<binary,*> — closes #463's long-key and byte[]-key
#    coverage gaps in PqMapLookupTest.
map_typed_keys_schema = pa.schema([
    ('id', pa.int32(), False),
    ('long_keyed', pa.map_(pa.int64(), pa.string())),
    ('binary_keyed', pa.map_(pa.binary(), pa.int32())),
])
map_typed_keys_table = pa.table({
    'id': [1],
    'long_keyed': [[(100, 'one-hundred'), (200, 'two-hundred'), (300, 'three-hundred')]],
    'binary_keyed': [[(b'\x01\x02', 10), (b'\x03\x04', 20)]],
}, schema=map_typed_keys_schema)
pq.write_table(
    map_typed_keys_table,
    'core/src/test/resources/map_typed_keys_test.parquet',
    use_dictionary=False, compression=None, data_page_version='1.0',
)

print("Generated map_typed_keys_test.parquet (#463): Map<int64,*> + Map<binary,*>")

# 3. Wide-schema struct (one field per primitive logical type) — backs the
#    parametric by-index test in #473. UUID, INTERVAL, and VARIANT by-index
#    are covered separately by their dedicated fixtures
#    (logical_types_test / typed_accessors_issue_445 /
#    variant_in_repeated_test); inlining them here trips
#    `pa.table(..., schema=struct_with_extension_type)` on PyArrow 24.
wide_struct_schema = pa.schema([
    ('id', pa.int32(), False),
    ('fields', pa.struct([
        ('a_int', pa.int32()),
        ('b_long', pa.int64()),
        ('c_float', pa.float32()),
        ('d_double', pa.float64()),
        ('e_bool', pa.bool_()),
        ('f_string', pa.string()),
        ('g_binary', pa.binary()),
        ('h_date', pa.date32()),
        ('i_time', pa.time32('ms')),
        ('j_timestamp', pa.timestamp('us', tz='UTC')),
        ('k_decimal', pa.decimal128(10, 2)),
        ('m_list', pa.list_(pa.int32())),
        ('n_map', pa.map_(pa.string(), pa.int32())),
    ])),
])
wide_struct_table = pa.table({
    'id': [1],
    'fields': [{
        'a_int': 42,
        'b_long': 12345678901234,
        'c_float': 1.5,
        'd_double': 2.5,
        'e_bool': True,
        'f_string': 'hello',
        'g_binary': b'\xde\xad\xbe\xef',
        'h_date': date(2026, 1, 15),
        'i_time': time(12, 30, 45),
        'j_timestamp': pa.scalar(1_000_000, type=pa.timestamp('us', tz='UTC')).as_py(),
        'k_decimal': Decimal('123.45'),
        'm_list': [1, 2, 3],
        'n_map': [('alpha', 10), ('beta', 20)],
    }],
}, schema=wide_struct_schema)
pq.write_table(
    wide_struct_table,
    'core/src/test/resources/wide_struct_test.parquet',
    use_dictionary=False, compression=None, data_page_version='1.0',
)

print("Generated wide_struct_test.parquet (#473): 13-field struct (primitive logical types + list + map; UUID/INTERVAL/VARIANT covered elsewhere)")

# =====================================================================
# Depth-1 optional struct around an optional leaf — the canonical #436
# shape. Three rows pin all three states the layer model must
# disambiguate: struct null, struct present with leaf null, both
# present.
# =====================================================================

optional_struct_optional_leaf_schema = pa.schema([
    ('id', pa.int32(), False),
    ('point', pa.struct([
        ('x', pa.int32()),
    ])),
])

optional_struct_optional_leaf_data = [
    {'id': 1, 'point': None},        # struct null
    {'id': 2, 'point': {'x': None}}, # struct present, leaf null
    {'id': 3, 'point': {'x': 42}},   # both present
]

optional_struct_optional_leaf_table = pa.Table.from_pylist(
    optional_struct_optional_leaf_data,
    schema=optional_struct_optional_leaf_schema,
)
pq.write_table(
    optional_struct_optional_leaf_table,
    'core/src/test/resources/optional_struct_optional_leaf_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)

print("\nGenerated optional_struct_optional_leaf_test.parquet:")
print("  - Schema: id, point: optional struct { optional int32 x }")
print("  - Rows: struct=null / struct=present,x=null / struct=present,x=42")

# =====================================================================
# list<optional struct { optional int32 age }> — the element-wrapper
# correctness gate. One record contains both a struct-null entry and a
# struct-present-leaf-null entry inside the same list, so a consumer
# must read getLayerValidity(structLayer) AND getLeafValidity()
# independently to recover the difference. An implementation that
# re-folded list-element struct nullability into the leaf would only
# fail here.
# =====================================================================

list_of_optional_struct_schema = pa.schema([
    ('id', pa.int32(), False),
    ('items', pa.list_(pa.struct([
        ('age', pa.int32()),
    ]))),
])

list_of_optional_struct_data = [
    # Row 0: 3 entries — leaf-present, leaf-null, struct-null
    {'id': 1, 'items': [{'age': 10}, {'age': None}, None]},
    # Row 1: empty list
    {'id': 2, 'items': []},
    # Row 2: null list
    {'id': 3, 'items': None},
    # Row 3: single leaf-present entry
    {'id': 4, 'items': [{'age': 99}]},
]

list_of_optional_struct_table = pa.Table.from_pylist(
    list_of_optional_struct_data,
    schema=list_of_optional_struct_schema,
)
pq.write_table(
    list_of_optional_struct_table,
    'core/src/test/resources/list_of_optional_struct_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)

print("\nGenerated list_of_optional_struct_test.parquet:")
print("  - Schema: id, items: list<optional struct { optional int32 age }>")
print("  - Rows: [{age=10},{age=null},null] / [] / null / [{age=99}]")

# =====================================================================
# Two-column file where only one column carries a bloom filter, so a
# reader can verify both the populated and the absent shape of the
# `bloom_filter_offset` / `bloom_filter_length` fields on the same
# footer parse.
# =====================================================================

bloom_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), False),
    ('name', pa.string(), False),
    ('code', pa.int32(), False),
    ('price', pa.float32(), False),
    ('ratio', pa.float64(), False),
    ('dec', pa.decimal128(38, 0), False),
    ('ts', pa.timestamp('us', tz='UTC'), False),
    ('sparse', pa.int64(), False),
])
bloom_ts_base = datetime(2024, 1, 1, tzinfo=timezone.utc)
# 'name' values vary in length from 0 to 63 bytes so that hashing them exercises
# every xxHash64 code path: the empty input (zero-length value), the 1-byte tail
# (short names), the 4-byte tail, and the >=32-byte accumulator-lane loop (the long
# names). 'code' is INT32 (4-byte values) and 'id' is INT64 (8-byte values), covering
# the fixed-width paths too. 'price' (FLOAT) holds even multiples of 2 and 'ratio'
# (DOUBLE) multiples of 0.5, so an in-range value such as 1.0 / 0.25 is never written
# and can be proven absent only by the bloom filter, not by min/max statistics. 'dec'
# is DECIMAL(38, 0), which PyArrow stores as FIXED_LEN_BYTE_ARRAY(16); it holds even
# values too, covering the FLBA equality path with real fixed-length bytes. 'ts' is
# TIMESTAMP(us, UTC) — physically INT64 — at even-second offsets from 2024-01-01, so a
# logical-type predicate (Instant) resolves to the physical long and an odd-second
# instant is in range but absent, exercising the logical→physical bloom path. 'sparse'
# is a non-contiguous INT64 (multiples of 1000), so an in-range value such as 1 is never
# written — the only INT64 column that can produce an `eq` / `in` bloom drop ('id' is
# contiguous 0..63 with no in-range gap; 'value' carries no bloom filter).
bloom_names = ['x' * i for i in range(64)]
bloom_table = pa.table({
    'id': list(range(64)),
    'value': [v * 10 for v in range(64)],
    'name': bloom_names,
    'code': [v * 3 for v in range(64)],
    'price': [float(v * 2) for v in range(64)],
    'ratio': [v * 0.5 for v in range(64)],
    'dec': [Decimal(v * 2) for v in range(64)],
    'ts': [bloom_ts_base + timedelta(seconds=v * 2) for v in range(64)],
    'sparse': [v * 1000 for v in range(64)],
}, schema=bloom_schema)

pq.write_table(
    bloom_table,
    'core/src/test/resources/bloom_filter_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    bloom_filter_options={
        'id': {'ndv': 64, 'fpp': 0.05},
        'name': {'ndv': 64, 'fpp': 0.05},
        'code': {'ndv': 64, 'fpp': 0.05},
        'price': {'ndv': 64, 'fpp': 0.05},
        'ratio': {'ndv': 64, 'fpp': 0.05},
        'dec': {'ndv': 64, 'fpp': 0.05},
        'ts': {'ndv': 64, 'fpp': 0.05},
        'sparse': {'ndv': 64, 'fpp': 0.05},
    },
)

print("\nGenerated bloom_filter_test.parquet:")
print("  - 1 row group, 64 rows, INT64 id + INT64 value + STRING name + INT32 code"
      " + FLOAT price + DOUBLE ratio + DECIMAL(38,0)/FLBA dec + TIMESTAMP(us,UTC) ts"
      " + INT64 sparse")
print("  - Bloom filters on 'id', 'name', 'code', 'price', 'ratio', 'dec', 'ts', 'sparse';"
      " 'value' has none")

# =====================================================================
# Multi-row-group bloom-filter fixture (#735). Five row groups whose
# bloom filters for each column are written contiguously, so a coalescing
# prefetch can fetch a column's filters in one ranged GET instead of one
# per row group. `code` cycles within every row group so each row group's
# statistics range overlaps the others — one in-range absent value makes
# every row group a bloom candidate. `id` stays strictly increasing, so a
# point lookup's statistics keep a single row group (the lone-candidate
# case). No dictionary, no compression and no page index, so a filtered
# read's request-count differential isolates bloom reads.
# =====================================================================

multi_rg_bloom_table = pa.table({
    'id': list(range(1000)),
    'value': [v * 10 for v in range(1000)],
    'name': ['x' * (v % 64) for v in range(1000)],
    'code': [(v % 4) * 3 for v in range(1000)],
}, schema=pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), False),
    ('name', pa.string(), False),
    ('code', pa.int32(), False),
]))

pq.write_table(
    multi_rg_bloom_table,
    'core/src/test/resources/bloom_filter_multi_rg_test.parquet',
    row_group_size=200,
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    write_page_index=False,
    bloom_filter_options={
        'id': {'ndv': 1000, 'fpp': 0.05},
        'name': {'ndv': 1000, 'fpp': 0.05},
        'code': {'ndv': 1000, 'fpp': 0.05},
    },
)

print("\nGenerated bloom_filter_multi_rg_test.parquet:")
print("  - 5 row groups of 200 rows, INT64 id + INT64 value + STRING name + INT32 code")
print("  - Bloom filters on 'id', 'name', 'code'; 'value' has none")
print("  - No dictionary, compression, or page index, so filtered-read request"
      " counts isolate bloom fetches")

# The same rows with dictionary encoding and a page index (#735), so a read
# shows the order of its pruning reads: a row group its bloom filter drops
# reads no dictionary, and a window whose row groups are all dropped reads
# no page index.
pq.write_table(
    multi_rg_bloom_table,
    'core/src/test/resources/bloom_filter_multi_rg_dict_index_test.parquet',
    row_group_size=200,
    use_dictionary=True,
    compression=None,
    data_page_version='1.0',
    write_page_index=True,
    bloom_filter_options={
        'id': {'ndv': 1000, 'fpp': 0.05},
        'name': {'ndv': 1000, 'fpp': 0.05},
        'code': {'ndv': 1000, 'fpp': 0.05},
    },
)

print("\nGenerated bloom_filter_multi_rg_dict_index_test.parquet:")
print("  - bloom_filter_multi_rg_test.parquet's rows, dictionary-encoded, with a page index")

# =====================================================================
# FLOAT / DOUBLE signed-zero bloom-filter fixture (#829). Both columns
# contain only -0.0, whose raw IEEE-754 bloom hash differs from +0.0.
# Statistics are disabled so row-group decisions isolate bloom-filter
# behavior: +0.0 is absent, -0.0 is present, and NaN probes must stay
# conservative because raw-bit hashing distinguishes NaN payloads while
# Float.compare / Double.compare do not.
# =====================================================================

signed_zero_bloom_schema = pa.schema([
    ('float_value', pa.float32(), False),
    ('double_value', pa.float64(), False),
])
signed_zero_bloom_table = pa.table({
    'float_value': [-0.0] * 16,
    'double_value': [-0.0] * 16,
}, schema=signed_zero_bloom_schema)

pq.write_table(
    signed_zero_bloom_table,
    'core/src/test/resources/bloom_filter_signed_zero_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    write_statistics=False,
    bloom_filter_options={
        'float_value': {'ndv': 1, 'fpp': 0.01},
        'double_value': {'ndv': 1, 'fpp': 0.01},
    },
)

print("\nGenerated bloom_filter_signed_zero_test.parquet:")
print("  - 1 row group, 16 rows, FLOAT float_value + DOUBLE double_value, all -0.0")
print("  - Bloom filters on both columns; statistics disabled")

# =====================================================================
# Local-wall-clock TIMESTAMP fixture (#568). PyArrow's `pa.timestamp(unit)`
# with no `tz=` argument emits TIMESTAMP(isAdjustedToUTC=false), the
# "naive" / wall-clock case. The companion UTC-adjusted column lets the
# read-side test exercise both kinds against the same fixture.
# =====================================================================

local_timestamp_schema = pa.schema([
    ('id', pa.int32(), False),
    ('local_millis', pa.timestamp('ms'), False),         # NTZ MILLIS
    ('local_micros', pa.timestamp('us'), False),         # NTZ MICROS
    ('utc_micros',   pa.timestamp('us', tz='UTC'), False),  # adjusted MICROS
    # Nested coverage so the per-impl `require` dispatch on PqStruct, PqList,
    # and PqMap.Entry is exercised end-to-end.
    ('nested', pa.struct([
        ('local_ts', pa.timestamp('us')),
        ('utc_ts',   pa.timestamp('us', tz='UTC')),
    ]), False),
    ('local_ts_list', pa.list_(pa.timestamp('us')), False),
    ('local_ts_map',  pa.map_(pa.string(), pa.timestamp('us')), False),
])
local_timestamp_table = pa.table({
    'id': [1, 2],
    'local_millis': [
        datetime(2026, 3, 5, 9, 30, 0),
        datetime(2026, 3, 5, 17, 45, 30),
    ],
    'local_micros': [
        datetime(2026, 3, 5, 9, 30, 0, 123456),
        datetime(2026, 3, 5, 17, 45, 30, 654321),
    ],
    'utc_micros': [
        datetime(2026, 3, 5, 9, 30, 0, 123456),
        datetime(2026, 3, 5, 17, 45, 30, 654321),
    ],
    'nested': [
        {'local_ts': datetime(2026, 3, 5, 9, 30, 0, 123456),
         'utc_ts':   datetime(2026, 3, 5, 9, 30, 0, 123456)},
        {'local_ts': datetime(2026, 3, 5, 17, 45, 30, 654321),
         'utc_ts':   datetime(2026, 3, 5, 17, 45, 30, 654321)},
    ],
    'local_ts_list': [
        [datetime(2026, 3, 5, 9, 30, 0), datetime(2026, 3, 5, 10, 0, 0)],
        [datetime(2026, 3, 5, 17, 45, 30)],
    ],
    'local_ts_map': [
        [('start', datetime(2026, 3, 5, 9, 30, 0)),
         ('end',   datetime(2026, 3, 5, 10, 0, 0))],
        [('start', datetime(2026, 3, 5, 17, 45, 30))],
    ],
}, schema=local_timestamp_schema)

pq.write_table(
    local_timestamp_table,
    'core/src/test/resources/local_timestamp_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)

print("\nGenerated local_timestamp_test.parquet (#568):")
print("  - 2 rows, NTZ MILLIS + NTZ MICROS + UTC MICROS columns,")
print("    plus nested struct/list/map with NTZ children")

# Companion fixture: INT96 TIMESTAMP. PyArrow only writes INT96 under the
# `use_deprecated_int96_timestamps=True` flag (it is a legacy Spark/Hive
# convention and has no isAdjustedToUTC field). One row, one column — just
# enough to pin the INT96 fallthrough behavior of both timestamp accessors.
int96_schema = pa.schema([
    ('ts', pa.timestamp('us', tz='UTC'), False),
])
int96_table = pa.table({
    'ts': [datetime(2026, 3, 5, 9, 30, 0, 123456)],
}, schema=int96_schema)
pq.write_table(
    int96_table,
    'core/src/test/resources/int96_timestamp_test.parquet',
    use_dictionary=False,
    compression=None,
    use_deprecated_int96_timestamps=True,
    data_page_version='1.0',
)
print("\nGenerated int96_timestamp_test.parquet (#568):")
print("  - 1 row, single INT96 TIMESTAMP column")

# Nested INT96: the same legacy timestamp inside a struct, a list and a map
# (#1151). The flyweights reach the value through the SchemaNode-aware shim
# rather than the row reader's per-column dispatch, so a nested INT96 leaf
# exercises a decode path the flat fixture above never reaches.
# `at` is a top-level leaf in a file whose schema is nested.
nested_int96_schema = pa.schema([
    ('at', pa.timestamp('us', tz='UTC'), True),
    ('event', pa.struct([('at', pa.timestamp('us', tz='UTC'))]), True),
    ('samples', pa.list_(pa.timestamp('us', tz='UTC')), True),
    ('marks', pa.map_(pa.string(), pa.timestamp('us', tz='UTC')), True),
])
nested_int96_table = pa.table({
    'at': [datetime(2026, 3, 5, 9, 30, 0, 123456)],
    'event': [{'at': datetime(2026, 3, 5, 9, 30, 0, 123456)}],
    'samples': [[datetime(2026, 3, 5, 9, 30, 0, 123456),
                 datetime(2026, 3, 5, 17, 45, 30)]],
    'marks': [[('start', datetime(2026, 3, 5, 9, 30, 0, 123456))]],
}, schema=nested_int96_schema)
pq.write_table(
    nested_int96_table,
    'core/src/test/resources/nested_int96_timestamp_test.parquet',
    use_dictionary=False,
    compression=None,
    use_deprecated_int96_timestamps=True,
    data_page_version='1.0',
)
print("\nGenerated nested_int96_timestamp_test.parquet (#1151):")
print("  - 1 row, INT96 TIMESTAMP at the top level and inside a struct, a list and a map")

# An INT96 map key (#2166): PqMap looks it up by the Instant it decodes to and
# by its twelve stored bytes, as a predicate takes either literal.
int96_map_key_schema = pa.schema([
    ('by_at', pa.map_(pa.timestamp('us', tz='UTC'), pa.int32()), True),
])
int96_map_key_table = pa.table({
    'by_at': [[(datetime(2026, 3, 5, 9, 30, 0, 123456), 1),
               (datetime(2026, 3, 5, 17, 45, 30), 2)]],
}, schema=int96_map_key_schema)
pq.write_table(
    int96_map_key_table,
    'core/src/test/resources/int96_map_key_test.parquet',
    use_dictionary=False,
    compression=None,
    use_deprecated_int96_timestamps=True,
    data_page_version='1.0',
)
print("\nGenerated int96_map_key_test.parquet (#2166):")
print("  - 1 row, a map keyed by an INT96 TIMESTAMP")

# =====================================================================
# Dive screenshots fixture (docs/content/assets/cli/*.svg)
# Not a test corpus file: this realistic, wide, nested/list/map dataset
# with multiple row groups and dictionary columns is the input the
# `screenshots` Maven profile dives into when regenerating the docs
# screenshots. See docs/screenshots/README.md.
# =====================================================================

dive_screenshots_schema = pa.schema([
    ('id', pa.string(), False),
    ('version', pa.int32(), False),
    ('confidence', pa.float64(), True),
    ('bbox', pa.struct([
        ('xmin', pa.float64()),
        ('xmax', pa.float64()),
        ('ymin', pa.float64()),
        ('ymax', pa.float64()),
    ])),
    ('names', pa.struct([
        ('primary', pa.string()),
        ('common', pa.map_(pa.string(), pa.string())),
    ])),
    ('sources', pa.list_(pa.struct([
        ('dataset', pa.string()),
        ('record_id', pa.string()),
        ('license', pa.string()),
    ]))),
    ('addresses', pa.list_(pa.struct([
        ('freeform', pa.string()),
        ('locality', pa.string()),
        ('region', pa.string()),
        ('country', pa.string()),
    ]))),
    ('websites', pa.list_(pa.string())),
    ('category', pa.string(), False),
    ('status', pa.string(), False),
    ('city', pa.string(), True),
    ('country_code', pa.string(), True),
    ('metric_a', pa.int64(), False),
    ('metric_b', pa.int64(), False),
    ('metric_c', pa.int64(), False),
    ('metric_d', pa.int64(), False),
    ('metric_e', pa.int64(), False),
    ('metric_f', pa.int64(), False),
    ('metric_g', pa.int64(), False),
    ('metric_h', pa.int64(), False),
])


def _build_dive_screenshots_chunk(start, count):
    rows = []
    categories = ['restaurant', 'cafe', 'grocery', 'pharmacy', 'hotel', 'museum']
    statuses = ['active', 'active', 'active', 'inactive']
    cities = ['New York', 'Boston', 'Chicago', 'Austin', 'Seattle', 'Denver']

    for i in range(start, start + count):
        cat = categories[i % len(categories)]
        rows.append({
            'id': f'place-{i:06d}',
            'version': 1000 + i,
            'confidence': round(0.35 + ((i % 60) / 100.0), 2),
            'bbox': {
                'xmin': -123.0 + (i % 50) * 0.01,
                'xmax': -122.5 + (i % 50) * 0.01,
                'ymin': 37.0 + (i % 50) * 0.005,
                'ymax': 37.4 + (i % 50) * 0.005,
            },
            'names': {
                'primary': f'{cat.title()} #{i}',
                'common': {
                    'en': f'{cat.title()} {i}',
                    'es': f'{cat.title()} {i} ES',
                },
            },
            'sources': [
                {'dataset': 'synthetic', 'record_id': f'syn-{i}', 'license': 'CC-BY'},
                {'dataset': 'seed', 'record_id': f'seed-{i}', 'license': 'ODbL'},
            ],
            'addresses': [
                {
                    'freeform': f'{100 + (i % 900)} Main St',
                    'locality': cities[i % len(cities)],
                    'region': 'NA',
                    'country': 'United States',
                }
            ],
            'websites': [f'https://example.org/{cat}/{i}', f'https://m.example.org/{i}'],
            'category': cat,
            'status': statuses[i % len(statuses)],
            'city': cities[i % len(cities)],
            'country_code': 'US',
            'metric_a': i * 3 + 1,
            'metric_b': i * 3 + 2,
            'metric_c': i * 3 + 3,
            'metric_d': i * 3 + 4,
            'metric_e': i * 3 + 5,
            'metric_f': i * 3 + 6,
            'metric_g': i * 3 + 7,
            'metric_h': i * 3 + 8,
        })
    return pa.Table.from_pylist(rows, schema=dive_screenshots_schema)


dive_screenshots_writer = pq.ParquetWriter(
    'cli/src/test/resources/dive_screenshots_fixture.parquet',
    schema=dive_screenshots_schema,
    compression='zstd',
    use_dictionary=['category', 'status', 'city', 'country_code', 'names.primary'],
    data_page_version='1.0',
)
for dive_rg_start in (0, 150, 300, 450):
    dive_screenshots_writer.write_table(_build_dive_screenshots_chunk(dive_rg_start, 150))
dive_screenshots_writer.close()

print("\nGenerated dive_screenshots_fixture.parquet (in cli):")
print("  - 4 row groups, 600 rows, nested/list/map fields + dictionary columns")
print("  - Wide metric_* tail columns for horizontal scrolling in data preview")


# Struct followed by a top-level primitive (guard fixture for #525).
# Schema: id INT, point STRUCT{x, y}, tag STRING, score INT
#
# Leaf-column indices:    id=0, point.x=1, point.y=2, tag=3, score=4
# Top-level field indices: id=0, point=1,            tag=2, score=3
#
# `score` is a top-level primitive whose LEAF-column index (4) differs from its
# top-level FIELD index (3): the `point` struct contributes two extra leaf
# columns in front of it. `tag` is a string column; a predicate on a BYTE_ARRAY
# column is not batch-matcher eligible, so AND-ing it with an int predicate on
# `score` forces the whole query onto the record-side (FilteredRowReader)
# filter path — the path that must keep field-index and leaf-column-index
# distinct for a struct of primitives.
struct_then_primitive_schema = pa.schema([
    ('id', pa.int32(), False),
    ('point', pa.struct([
        ('x', pa.int32()),
        ('y', pa.int32()),
    ])),
    ('tag', pa.string(), False),
    ('score', pa.int32(), False),
])
struct_then_primitive_table = pa.table({
    'id': [1, 2, 3, 4],
    'point': [
        {'x': 10, 'y': 11},
        {'x': 20, 'y': 21},
        {'x': 30, 'y': 31},
        {'x': 40, 'y': 41},
    ],
    'tag': ['keep', 'keep', 'keep', 'keep'],
    'score': [50, 60, 70, 80],
}, schema=struct_then_primitive_schema)
pq.write_table(
    struct_then_primitive_table,
    'core/src/test/resources/struct_then_primitive_test.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
)
print("\nGenerated struct_then_primitive_test.parquet:")
print("  - id=[1,2,3,4], point={x,y}, tag='keep', score=[50,60,70,80]")
print("  - score: field index 3 but leaf-column index 4")

# ---------------------------------------------------------------------------
# Differential-testing corpus (DuckDB oracle harness, #548).
#
# Flat, deterministic fixtures carrying a synthetic `__row__` column equal to the
# physical row position, so that file order is recoverable as ORDER BY __row__ and
# hardwood's file-order head/tail/skip map one-to-one onto SQL LIMIT/OFFSET. Two
# files share one schema and differ only in row-group layout (single vs. multi).
# Values are computed deterministically (no RNG) so the bytes are stable.
# ---------------------------------------------------------------------------
diff_dir = Path('core/src/test/resources/differential')
diff_dir.mkdir(parents=True, exist_ok=True)

DIFF_ROWS = 250
diff_schema = pa.schema([
    ('__row__', pa.int64(), False),   # physical row position 0..N-1
    ('id', pa.int64(), False),        # = __row__ + 1
    ('score', pa.float64(), False),
    ('category', pa.string(), False),
    ('note', pa.string(), True),      # OPTIONAL — every 7th row is null
])
diff_table = pa.table({
    '__row__': list(range(DIFF_ROWS)),
    'id': [r + 1 for r in range(DIFF_ROWS)],
    'score': [float(r % 100) + 0.25 for r in range(DIFF_ROWS)],
    'category': ['ABCDE'[r % 5] for r in range(DIFF_ROWS)],
    'note': [None if r % 7 == 0 else f'note-{r}' for r in range(DIFF_ROWS)],
}, schema=diff_schema)

for diff_name, diff_rg_size in [('diff_numbers_single', DIFF_ROWS), ('diff_numbers_multi', 50)]:
    pq.write_table(
        diff_table,
        str(diff_dir / f'{diff_name}.parquet'),
        use_dictionary=False,
        compression=None,
        data_page_version='2.0',
        row_group_size=diff_rg_size,
    )
print("\nGenerated differential corpus:")
print(f"  - diff_numbers_single.parquet: {DIFF_ROWS} rows, 1 row group")
print(f"  - diff_numbers_multi.parquet:  {DIFF_ROWS} rows, row groups of 50")

# Typed differential corpus (value-comparison harness, #548 P2). One row group,
# every physical/logical type the value comparator covers, all REQUIRED so the
# values themselves — not null handling — are what's compared.
DIFF_TYPES_ROWS = 200
diff_types_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('i32', pa.int32(), False),
    ('i64', pa.int64(), False),
    ('f32', pa.float32(), False),
    ('f64', pa.float64(), False),
    ('flag', pa.bool_(), False),
    ('s', pa.string(), False),
    ('d', pa.date32(), False),
    ('ts', pa.timestamp('us', tz='UTC'), False),
    ('dec', pa.decimal128(10, 2), False),
    ('bin', pa.binary(), False),
])
_date_base = date(2000, 1, 1).toordinal()
diff_types_table = pa.table({
    '__row__': list(range(DIFF_TYPES_ROWS)),
    'i32': [r - 100 for r in range(DIFF_TYPES_ROWS)],
    'i64': [r * 1000 - 50 for r in range(DIFF_TYPES_ROWS)],
    'f32': [r * 0.5 for r in range(DIFF_TYPES_ROWS)],
    'f64': [r / 8.0 for r in range(DIFF_TYPES_ROWS)],
    'flag': [r % 2 == 0 for r in range(DIFF_TYPES_ROWS)],
    's': [f'row-{r}' for r in range(DIFF_TYPES_ROWS)],
    'd': [date.fromordinal(_date_base + r) for r in range(DIFF_TYPES_ROWS)],
    'ts': [datetime.fromtimestamp(1577836800 + r, tz=timezone.utc).replace(microsecond=(r * 137) % 1000000)
           for r in range(DIFF_TYPES_ROWS)],
    'dec': [Decimal(f'{r}.25') for r in range(DIFF_TYPES_ROWS)],
    'bin': [bytes([r % 256, (r + 1) % 256, (r + 2) % 256]) for r in range(DIFF_TYPES_ROWS)],
}, schema=diff_types_schema)
pq.write_table(
    diff_types_table,
    str(diff_dir / 'diff_types.parquet'),
    use_dictionary=False,
    compression=None,
    data_page_version='2.0',
)
print(f"  - diff_types.parquet:          {DIFF_TYPES_ROWS} rows, typed value-comparison corpus")

# Column-order differential corpus (#1082). Columns whose sort order is not the order of their
# stored bits or bytes: UINT_32 / UINT_64 order by unsigned magnitude, FLOAT16 by the half its two
# little-endian bytes encode, a FIXED_LEN_BYTE_ARRAY DECIMAL by its signed unscaled value. Every
# column rises with __row__ and crosses the point where the two orders part (2^31, 2^63, zero), so
# in the multi-row-group layouts some groups sit wholly past it and one straddles it. Written with
# a page index, and once dictionary-encoded, so every pruning path reads these bounds.
DIFF_ORDER_ROWS = 200
diff_order_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('u32', pa.uint32(), False),           # r * 21_474_836: crosses 2^31 after row 100
    ('u64', pa.uint64(), False),           # r * 92_233_720_368_547_758: crosses 2^63 after row 100
    ('h', pa.float16(), False),            # (r - 100) / 8: -12.5 .. 12.375, all exact halves
    ('dec', pa.decimal128(9, 2), False),   # (r - 100) * 1.25, stored as FIXED_LEN_BYTE_ARRAY(4)
])
diff_order_table = pa.table({
    '__row__': list(range(DIFF_ORDER_ROWS)),
    'u32': [r * 21_474_836 for r in range(DIFF_ORDER_ROWS)],
    'u64': [r * 92_233_720_368_547_758 for r in range(DIFF_ORDER_ROWS)],
    'h': numpy.array([(r - 100) / 8 for r in range(DIFF_ORDER_ROWS)], dtype=numpy.float16),
    'dec': [Decimal(r - 100) * Decimal('1.25') for r in range(DIFF_ORDER_ROWS)],
}, schema=diff_order_schema)
for diff_name, diff_rg_size, diff_dictionary in [
        ('diff_order_single', DIFF_ORDER_ROWS, False),
        ('diff_order_multi', 50, False),
        ('diff_order_dict', 50, True)]:
    pq.write_table(
        diff_order_table,
        str(diff_dir / f'{diff_name}.parquet'),
        use_dictionary=diff_dictionary,
        compression=None,
        data_page_version='2.0',
        row_group_size=diff_rg_size,
        write_page_index=True,
    )
print(f"  - diff_order_{{single,multi,dict}}.parquet: {DIFF_ORDER_ROWS} rows, column-order corpus")

# Fixed-size-list differential corpus: clean fixed-k LIST columns the read fast
# path engages, validated against the DuckDB oracle. `vec_f32` is plain-encoded
# (the primitive fast-path route), `vec_i32` is dictionary-encoded (the dict
# route), and `vec_null` is a nullable list with scattered null rows that must
# fall back to the regular path. `vec_i64`, `vec_f64`, and `vec_bool` cover the
# remaining primitive element types the fast path bulk-copies (INT64/DOUBLE/
# BOOLEAN) so every `copyValueRun` arm is exercised end-to-end; `vec_i64` uses
# values beyond the INT32 range to prove the 64-bit copy is not truncated. All
# required-element lists are uniform-length so the fast path applies; DuckDB reads
# each as a SQL array.
FSL_DIFF_ROWS = 120
fsl_diff_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('vec_f32', pa.list_(pa.field('element', pa.float32(), nullable=False))),
    ('vec_i32', pa.list_(pa.field('element', pa.int32(), nullable=False))),
    ('vec_i64', pa.list_(pa.field('element', pa.int64(), nullable=False))),
    ('vec_f64', pa.list_(pa.field('element', pa.float64(), nullable=False))),
    ('vec_bool', pa.list_(pa.field('element', pa.bool_(), nullable=False))),
    ('vec_null', pa.list_(pa.field('element', pa.float32(), nullable=False))),
])
fsl_diff_table = pa.table({
    '__row__': list(range(FSL_DIFF_ROWS)),
    'vec_f32': [[(r * 4 + i) * 0.5 for i in range(4)] for r in range(FSL_DIFF_ROWS)],
    'vec_i32': [[(r * 3 + i) % 7 for i in range(3)] for r in range(FSL_DIFF_ROWS)],
    'vec_i64': [[(r * 4 + i) * 10_000_000_000 for i in range(4)] for r in range(FSL_DIFF_ROWS)],
    'vec_f64': [[(r * 8 + i) * 0.1 for i in range(8)] for r in range(FSL_DIFF_ROWS)],
    'vec_bool': [[(r + i) % 2 == 0 for i in range(2)] for r in range(FSL_DIFF_ROWS)],
    'vec_null': [None if r % 7 == 3 else [(r + i) * 1.25 for i in range(5)]
                 for r in range(FSL_DIFF_ROWS)],
}, schema=fsl_diff_schema)
pq.write_table(
    fsl_diff_table,
    str(diff_dir / 'diff_fixed_size_list.parquet'),
    use_dictionary=['vec_i32.list.element'],
    compression=None,
    data_page_version='2.0',
)
print(f"  - diff_fixed_size_list.parquet: {FSL_DIFF_ROWS} rows, fixed-size-list vs oracle")

# Compressed variants of the same corpus. Decompression happens before the read
# fast path inspects a page, so a compressed clean fixed-k column must still
# engage and still match the oracle. Snappy and zstd cover the two codecs the
# fast path is most likely to meet in the field.
for _codec in ('snappy', 'zstd'):
    pq.write_table(
        fsl_diff_table,
        str(diff_dir / f'diff_fixed_size_list_{_codec}.parquet'),
        use_dictionary=['vec_i32.list.element'],
        compression=_codec,
        data_page_version='2.0',
    )
    print(f"  - diff_fixed_size_list_{_codec}.parquet: {FSL_DIFF_ROWS} rows, "
          f"{_codec}-compressed fixed-size-list vs oracle")

# Paged / multi-row-group corpus. Small data pages and row groups force the
# fast-path column across many page and row-group boundaries. `vec_clean` is a
# uniform-length required-element list (fast path throughout); `vec_mixed`
# sprinkles null rows sparsely so some pages are all-clean (fast path) while
# others carry a null and fall back — a batch spanning both kinds exercises the
# batch-homogeneity flush. All validated against the DuckDB oracle.
FSL_PAGED_ROWS = 400
fsl_paged_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('vec_clean', pa.list_(pa.field('element', pa.float32(), nullable=False))),
    ('vec_mixed', pa.list_(pa.field('element', pa.float32(), nullable=False))),
])
fsl_paged_table = pa.table({
    '__row__': list(range(FSL_PAGED_ROWS)),
    'vec_clean': [[(r * 4 + i) * 0.5 for i in range(4)] for r in range(FSL_PAGED_ROWS)],
    'vec_mixed': [None if r % 55 == 20 else [(r + i) * 1.25 for i in range(4)]
                  for r in range(FSL_PAGED_ROWS)],
}, schema=fsl_paged_schema)
pq.write_table(
    fsl_paged_table,
    str(diff_dir / 'diff_fixed_size_list_paged.parquet'),
    use_dictionary=False,
    compression=None,
    data_page_version='2.0',
    data_page_size=512,
    row_group_size=96,
)
print(f"  - diff_fixed_size_list_paged.parquet: {FSL_PAGED_ROWS} rows, "
      f"multi-page/multi-row-group fixed-size-list vs oracle")

# Nulls corpus (filter null-semantics harness, #548 P2). A nullable column with
# scattered nulls, so a comparison predicate must drop the null rows (SQL
# three-valued logic) to agree with the oracle.
DIFF_NULLS_ROWS = 150
diff_nulls_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('val', pa.int64(), True),  # OPTIONAL — null every 3rd row
])
diff_nulls_table = pa.table({
    '__row__': list(range(DIFF_NULLS_ROWS)),
    'val': [None if r % 3 == 0 else r * 2 for r in range(DIFF_NULLS_ROWS)],
}, schema=diff_nulls_schema)
pq.write_table(
    diff_nulls_table,
    str(diff_dir / 'diff_nulls.parquet'),
    use_dictionary=False,
    compression=None,
    data_page_version='2.0',
)
print(f"  - diff_nulls.parquet:          {DIFF_NULLS_ROWS} rows, nullable column for filter null-semantics")


# Nullable typed differential corpus (#578): diff_types.parquet's columns, all OPTIONAL, with
# every third row null in each value column, so the value comparison also checks the
# definition-level decode.
DIFF_TYPES_OPTIONAL_ROWS = 200
diff_types_optional_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('i32', pa.int32(), True),
    ('i64', pa.int64(), True),
    ('f32', pa.float32(), True),
    ('f64', pa.float64(), True),
    ('flag', pa.bool_(), True),
    ('s', pa.string(), True),
    ('d', pa.date32(), True),
    ('ts', pa.timestamp('us', tz='UTC'), True),
    ('dec', pa.decimal128(10, 2), True),
    ('bin', pa.binary(), True),
])

def _null_every_third(r, value):
    # Deterministic, so regenerating the file reproduces the same nulls.
    return None if r % 3 == 0 else value

_date_base = date(2000, 1, 1).toordinal()
diff_types_optional_table = pa.table({
    '__row__': list(range(DIFF_TYPES_OPTIONAL_ROWS)),
    'i32': [_null_every_third(r, r - 100) for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'i64': [_null_every_third(r, r * 1000 - 50) for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'f32': [_null_every_third(r, r * 0.5) for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'f64': [_null_every_third(r, r / 8.0) for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'flag': [_null_every_third(r, r % 2 == 0) for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    's': [_null_every_third(r, f'row-{r}') for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'd': [_null_every_third(r, date.fromordinal(_date_base + r)) for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'ts': [_null_every_third(r, datetime.fromtimestamp(1577836800 + r, tz=timezone.utc)
                              .replace(microsecond=(r * 137) % 1000000))
           for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'dec': [_null_every_third(r, Decimal(f'{r}.25')) for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
    'bin': [_null_every_third(r, bytes([r % 256, (r + 1) % 256, (r + 2) % 256]))
            for r in range(DIFF_TYPES_OPTIONAL_ROWS)],
}, schema=diff_types_optional_schema)
pq.write_table(
    diff_types_optional_table,
    str(diff_dir / 'diff_types_optional.parquet'),
    use_dictionary=False,
    compression=None,
    data_page_version='2.0',
)
print(f"  - diff_types_optional.parquet: {DIFF_TYPES_OPTIONAL_ROWS} rows, typed nullable value-comparison corpus")

# ============================================================================
# Encrypted Test Files (Parquet Modular Encryption)
# ============================================================================
#
# Hardwood does not support decryption (hardwood-hq/hardwood#600); these fixtures
# exist purely so the reader can be asserted to fail *gracefully* — with a clear
# "encrypted Parquet files are not supported" error rather than a misleading
# "invalid magic number" or an unattributable page-scan crash.
#
# Unlike every other fixture here, these are NOT byte-stable across reruns: AES-GCM
# draws a fresh random nonce per write, so regenerating produces a different (but
# equivalent) file. That is fine — the graceful-failure tests assert on the error,
# not on exact bytes — but do not be alarmed by a non-empty git diff after a rerun.


class _InMemoryKmsClient(pe.KmsClient):
    """Toy KMS that 'wraps' a data key by base64-encoding it. Sufficient for
    PyArrow to emit a syntactically valid encrypted file; provides no real
    protection, which is irrelevant for fixtures that are never decrypted."""

    def __init__(self, config):
        super().__init__()
        self.master_keys = config.custom_kms_conf

    def wrap_key(self, key_bytes, master_key_id):
        return base64.b64encode(key_bytes)

    def unwrap_key(self, wrapped_key, master_key_id):
        return base64.b64decode(wrapped_key)


_encryption_table = pa.table({
    'id': [1, 2, 3],
    'value': [100, 200, 300],
}, schema=pa.schema([('id', pa.int64(), False), ('value', pa.int64(), False)]))

_kms_conf = pe.KmsConnectionConfig(custom_kms_conf={
    'footer_key': base64.b64encode(b'0123456789012345').decode(),
    'column_key': base64.b64encode(b'1234567890123450').decode(),
})


def _write_encrypted(path, plaintext_footer):
    crypto_factory = pe.CryptoFactory(lambda conf: _InMemoryKmsClient(conf))
    enc_config = pe.EncryptionConfiguration(
        footer_key='footer_key',
        column_keys={'column_key': ['value']},
        plaintext_footer=plaintext_footer,
    )
    props = crypto_factory.file_encryption_properties(_kms_conf, enc_config)
    with pq.ParquetWriter(path, _encryption_table.schema, encryption_properties=props) as writer:
        writer.write_table(_encryption_table)


# Encrypted-footer mode: the footer itself is encrypted and the magic bytes are
# 'PARE' instead of 'PAR1'.
_write_encrypted('core/src/test/resources/encrypted_footer.parquet', plaintext_footer=False)
print("\nGenerated encrypted_footer.parquet:")
print("  - Parquet Modular Encryption, encrypted-footer mode (PARE magic)")

# Plaintext-footer mode: the footer is readable (PAR1 magic) and carries
# encryption_algorithm, but the column data is encrypted.
_write_encrypted('core/src/test/resources/encrypted_plaintext_footer.parquet', plaintext_footer=True)
print("\nGenerated encrypted_plaintext_footer.parquet:")
print("  - Parquet Modular Encryption, plaintext-footer mode (PAR1 magic, encrypted data)")

# ============================================================================
# Malformed Metadata Test Files (hardwood-hq/hardwood#604)
# ============================================================================
#
# A structurally valid file whose footer carries a negative data_page_offset.
# The reader must reject it at metadata-parse time with a controlled,
# file-attributed IOException rather than letting the negative value reach a
# buffer slice. Written by rewriting a valid single-column file's footer.

_negative_offset_path = 'core/src/test/resources/negative_data_page_offset.parquet'
pq.write_table(
    pa.table({'id': [1, 2, 3]}, schema=pa.schema([('id', pa.int64(), False)])),
    _negative_offset_path,
    use_dictionary=False,
    compression=None,
)
corrupt_data_page_offset_negative(_negative_offset_path)
print("\nGenerated negative_data_page_offset.parquet:")
print("  - valid footer with data_page_offset = -1 (controlled-rejection fixture)")

# ============================================================================
# Lying-Statistics Test File (hardwood-hq/hardwood#797)
# ============================================================================
#
# Same 3-row-group layout as filter_pushdown_int.parquet (RG1 id 1-100, RG2
# 101-200, RG3 201-300), but RG3's `id` statistics are rewritten to advertise a
# false [101, 200] range. A reader trusting the footer prunes RG3 for
# gt(id, 200) and returns zero rows; the real data holds 201-300, so the correct
# answer is 100 rows. The `hardwood.metadata-filtering` opt-out must recover
# those rows by ignoring the statistics and evaluating every row.

_lying_stats_path = 'core/src/test/resources/filter_pushdown_int_lying_stats.parquet'
_lying_writer = pq.ParquetWriter(
    _lying_stats_path,
    schema=filter_int_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    write_statistics=True,
)
_lying_writer.write_table(rg1)
_lying_writer.write_table(rg2)
_lying_writer.write_table(rg3)
_lying_writer.close()
falsify_int64_row_group_minmax(_lying_stats_path, 'id', 2, fake_min=101, fake_max=200)
print("\nGenerated filter_pushdown_int_lying_stats.parquet:")
print("  - RG3 `id` statistics falsified to [101, 200]; real data is 201-300")
print("  - gt(id, 200) yields 0 rows if stats are trusted, 100 rows if ignored")

# ============================================================================
# Column index disagreeing with chunk statistics (hardwood-hq/hardwood#1274)
# ============================================================================
#
# Two row groups of 1000 rows, `id` running 0-1999, in pages of 100 rows. RG0's
# `id` chunk statistics are rewritten to [500, 999] while its column index still
# records the real page bounds. `gte(id, 500) AND lt(id, 1250)` then proves RG0
# fully matching from the chunk statistics, which the read trusts: it returns all
# of RG0 without consulting its column index. RG1 is left to the record filter.

_index_disagrees_path = 'core/src/test/resources/filter_only_column_index_disagrees.parquet'
_index_disagrees_ids = list(range(2000))
_index_disagrees_table = pa.table({
    'id': pa.array(_index_disagrees_ids, type=pa.int64()),
    'label': pa.array([f'L{i:05d}' for i in _index_disagrees_ids], type=pa.string()),
}, schema=pa.schema([('id', pa.int64(), False), ('label', pa.string(), False)]))
pq.write_table(
    _index_disagrees_table,
    _index_disagrees_path,
    row_group_size=1000,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    data_page_size=800,
    write_batch_size=100,
    write_statistics=True,
    write_page_index=True,
)
falsify_int64_row_group_minmax(_index_disagrees_path, 'id', 0, fake_min=500, fake_max=999)
print("\nGenerated filter_only_column_index_disagrees.parquet:")
print("  - RG0 `id` chunk statistics falsified to [500, 999]; its column index keeps 0-999")


# Key-only map (set) fixture (#657).
# Spec: the MAP value field "can be required, optional, or omitted"; if omitted
# "it can be represented as a map with all null values or as a set of keys."
# https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#maps
# Schema: id INT, tags MAP<STRING, INT>
_map_schema = pa.schema([
    ('id', pa.int32(), False),
    ('tags', pa.map_(pa.string(), pa.int32()), True),
])
_map_data = pa.table({
    'id': [1, 2],
    'tags': [[('a', 1), ('b', 2)], [('c', 3)]],
}, schema=_map_schema)
_map_base = 'core/src/test/resources/map_key_only_base.parquet'
pq.write_table(_map_data, _map_base, use_dictionary=False, compression=None, data_page_version='1.0')
remove_map_value_field(_map_base, 'core/src/test/resources/map_key_only_test.parquet', 'tags')
import os
os.remove(_map_base)
print("\nGenerated map_key_only_test.parquet:")
print("  - id=[1, 2], tags MAP<STRING, (missing value)>")


# ============================================================================
# Dictionary String reuse fixtures (hardwood-hq/hardwood#636)
# ============================================================================
#
# The row reader interns each dictionary entry's String once per column chunk;
# these exercise that reuse across the reader's accessor paths.

# Cross-batch: one row group larger than a row-reader batch with low cardinality,
# so a value recurs across batches of the same chunk (interned per chunk, not per
# batch).
CROSS_BATCH_ROWS = 600_000
CROSS_BATCH_LABELS = ['red', 'green', 'blue']

cross_batch_table = pa.table(
    {'label': [CROSS_BATCH_LABELS[i % 3] for i in range(CROSS_BATCH_ROWS)]},
)
pq.write_table(
    cross_batch_table,
    'core/src/test/resources/dict_cross_batch.parquet',
    use_dictionary=True,
    compression='snappy',
    data_page_version='1.0',
    row_group_size=CROSS_BATCH_ROWS,
)
print("\nGenerated dict_cross_batch.parquet:")
print(f"  - {CROSS_BATCH_ROWS} rows in one row group, label (dictionary-encoded, 3 distinct; reused across batches)")

# Repeated values + nulls, small enough to be a single batch, for interning
# across the struct / list / generic accessors.
NESTED_REPEAT_ROWS = 200
NESTED_REPEAT_POOL = ['alpha', 'beta', 'gamma', 'delta']


def _nested_repeat_info(i):
    # struct is null on every 13th row; otherwise a repeated pool value
    return None if i % 13 == 0 else {'name': NESTED_REPEAT_POOL[i % 4]}


def _nested_repeat_tags(i):
    # 0, 1 or 2 elements (some empty lists) drawn from the repeated pool
    return [NESTED_REPEAT_POOL[(i + j) % 4] for j in range(i % 3)]


nested_repeats_table = pa.table(
    {
        'info': pa.array([_nested_repeat_info(i) for i in range(NESTED_REPEAT_ROWS)],
                         type=pa.struct([('name', pa.string())])),
        'tags': pa.array([_nested_repeat_tags(i) for i in range(NESTED_REPEAT_ROWS)],
                         type=pa.list_(pa.string())),
    },
)
pq.write_table(
    nested_repeats_table,
    'core/src/test/resources/dict_nested_repeats.parquet',
    use_dictionary=True,
    compression='snappy',
    data_page_version='1.0',
)
print("\nGenerated dict_nested_repeats.parquet:")
print(f"  - {NESTED_REPEAT_ROWS} rows, info.name + tags (dictionary-encoded strings, repeated values + nulls)")


# Cross-CHUNK straddle: two row groups (two column chunks -> two dictionaries)
# with DISJOINT value pools, total rows below the row reader's 16384 batch floor
# so the whole file is read as one batch spanning both chunks. Exercises the
# single dictionary slot's straddle fallback -- the batch keeps chunk 0's
# dictionary and byte-decodes chunk 1's values, whose entry ordinals would
# otherwise mis-index chunk 0's dictionary.
CROSS_CHUNK_RG = 100
CROSS_CHUNK_POOL_A = ['alpha', 'bravo', 'charlie']
CROSS_CHUNK_POOL_B = ['delta', 'echo', 'foxtrot']
cross_chunk_labels = [
    (CROSS_CHUNK_POOL_A if i < CROSS_CHUNK_RG else CROSS_CHUNK_POOL_B)[i % 3]
    for i in range(2 * CROSS_CHUNK_RG)
]
pq.write_table(
    pa.table({'label': cross_chunk_labels}),
    'core/src/test/resources/dict_cross_chunk.parquet',
    use_dictionary=True,
    compression='snappy',
    data_page_version='1.0',
    row_group_size=CROSS_CHUNK_RG,
)
print("\nGenerated dict_cross_chunk.parquet:")
print(f"  - {2 * CROSS_CHUNK_RG} rows in two row groups, label (dictionary-encoded, disjoint pools per chunk)")

# Dictionary-encoded map<string,string> with repeated keys + values, for interning
# across the generic PqMap key/value accessors.
STRING_MAP_ROWS = 200
STRING_MAP_VALS = ['red', 'green', 'blue', 'amber']
string_map_props = [
    [('color', STRING_MAP_VALS[i % 4]), ('size', STRING_MAP_VALS[(i + 1) % 4])]
    for i in range(STRING_MAP_ROWS)
]
pq.write_table(
    pa.table({
        'id': pa.array(range(STRING_MAP_ROWS), type=pa.int32()),
        'props': pa.array(string_map_props, type=pa.map_(pa.string(), pa.string())),
    }),
    'core/src/test/resources/dict_string_map.parquet',
    use_dictionary=True,
    compression='snappy',
    data_page_version='1.0',
)
print("\nGenerated dict_string_map.parquet:")
print(f"  - {STRING_MAP_ROWS} rows, props map<string,string> (dictionary-encoded keys + values)")

# ---------------------------------------------------------------------------
# Fixed-size-list fast-path fixtures.
#
# A LIST column where every row is a present list of exactly k float32 elements
# (no null rows, no null elements) — the shape Arrow FixedSizeList / fixed-shape
# tensors take under the standard 3-level LIST encoding. The element field is
# required so the leaf max definition level is 2 (0 = list null, 1 = empty list,
# 2 = element present) and every leaf sits at def == 2.
#
# Each configuration is written twice: DataPageV2 (which the reader's
# fixed-size-list fast path detects) and DataPageV1 (which it never detects, so
# it stays on the regular record-reconstruction path). Reading both and
# comparing proves the fast path is a faithful, transparent optimization.
def write_fixed_size_list(path_stem, k, rows, page_version, page_size=None):
    values_field = pa.field('element', pa.float32(), nullable=False)
    schema = pa.schema([
        ('id', pa.int32(), False),
        ('vec', pa.list_(values_field)),
    ])
    # Deterministic, high-cardinality values so encoders don't dictionary-encode.
    flat = (numpy.arange(rows * k, dtype=numpy.float32) * numpy.float32(1.5)
            + numpy.float32(0.25))
    offsets = numpy.arange(rows + 1, dtype=numpy.int32) * k
    vec = pa.ListArray.from_arrays(pa.array(offsets), pa.array(flat, type=pa.float32()))
    table = pa.table(
        {'id': pa.array(numpy.arange(rows, dtype=numpy.int32)), 'vec': vec},
        schema=schema)
    kwargs = dict(use_dictionary=False, compression=None, data_page_version=page_version)
    if page_size is not None:
        kwargs['data_page_size'] = page_size
    pq.write_table(table, path_stem, **kwargs)


for _k, _rows, _psize in [(1, 200, None), (4, 300, 512), (8, 128, None), (768, 40, None)]:
    for _ver, _suffix in [('2.0', 'v2'), ('1.0', 'v1')]:
        _path = f'core/src/test/resources/fixed_size_list_k{_k}_{_suffix}.parquet'
        write_fixed_size_list(_path, _k, _rows, _ver, _psize)
    print(f"Generated fixed_size_list_k{_k}_{{v1,v2}}.parquet: {_rows} rows x {_k} float32")


# A fixed-size-list column whose first row group is wholly present (fast-path
# pages) and whose second row group opens with a null list. Read with a small
# batch size that spans the row-group boundary, the fixed-width run fills more
# values than the initial level arrays hold, so when the null page forces the
# open fast-path batch to materialize its levels, those arrays must grow. This
# is the fixture for `FixedSizeListFastPathReadTest`'s lazy level-growth check.
def write_fixed_size_list_leadfast(path):
    k = 4
    rows = 40
    values_field = pa.field('element', pa.float32(), nullable=False)
    schema = pa.schema([('vec', pa.list_(values_field))])
    null_rows = {20, 27, 33}
    data = [None if r in null_rows
            else [(r * k + i) * 1.5 + 0.25 for i in range(k)]
            for r in range(rows)]
    table = pa.table({'vec': pa.array(data, type=pa.list_(values_field))}, schema=schema)
    # row_group_size=20 puts rows 0..19 (all present -> fast pages) in the first
    # group and the first null (row 20) at the head of the second group.
    pq.write_table(table, path, use_dictionary=False, compression=None,
                   data_page_version='2.0', row_group_size=20)


_leadfast = 'core/src/test/resources/fixed_size_list_k4_leadfast_v2.parquet'
write_fixed_size_list_leadfast(_leadfast)
print("Generated fixed_size_list_k4_leadfast_v2.parquet: 40 rows x 4 float32, "
      "3 null lists, present run then null across a row-group boundary")


# A list column, every list present and every element present, whose first 40 rows hold 4
# elements each and whose next 40 hold 1 to 6. Small V2 pages put the first rows on
# fixed-size-list fast-path pages and the rest on pages of varying lengths, so a batch spanning
# both is all present but not fixed-width: its record offsets come from each page's record
# starts, arithmetic on a fast-path page.
def write_fixed_then_varying_list(path):
    values_field = pa.field('element', pa.float32(), nullable=False)
    schema = pa.schema([('vec', pa.list_(values_field))])
    lengths = [4] * 40 + [1 + (r * 5) % 6 for r in range(40)]
    data = []
    v = 0
    for n in lengths:
        data.append([v + i + 0.5 for i in range(n)])
        v += n
    table = pa.table({'vec': pa.array(data, type=pa.list_(values_field))}, schema=schema)
    pq.write_table(table, path, use_dictionary=False, compression=None,
                   data_page_version='2.0', data_page_size=256, write_batch_size=8)


write_fixed_then_varying_list('core/src/test/resources/fixed_then_varying_list_v2.parquet')
print("Generated fixed_then_varying_list_v2.parquet: 40 rows x 4 float32, then 40 rows of 1-6, all present")


# CLI native-image compression codec fixtures (#804).
# One small file per supported codec, read by cli's NativeCompressionCodecIT to
# prove the native binary decodes each codec. JVM tests can't catch native-image
# codec gaps: the codec libraries load native code and resolve their
# implementations reflectively, so a codec can decode on the JVM yet crash in
# the image without the right reachability / JNI config.
_codec_dir = 'cli/src/test/resources/compression'
Path(_codec_dir).mkdir(parents=True, exist_ok=True)
_codec_table = pa.table({
    'id': [1, 2, 3],
    'name': ['Alice', 'Bob', 'Carol'],
    'value': [100, 200, 300],
})
for _name, _codec in [
    ('uncompressed', None),
    ('snappy', 'snappy'),
    ('gzip', 'gzip'),
    ('zstd', 'zstd'),
    ('brotli', 'brotli'),
    ('lz4_raw', 'lz4_raw'),
]:
    pq.write_table(_codec_table, f'{_codec_dir}/{_name}.parquet', compression=_codec)
print("\nGenerated cli compression codec fixtures:")
print(f"  - {_codec_dir}/{{uncompressed,snappy,gzip,zstd,brotli,lz4_raw}}.parquet")

# Hadoop-LZ4 (the deprecated block format) exercises a different decompressor
# than LZ4_RAW. PyArrow only ever writes LZ4_RAW, so this variant is vendored
# from the apache/parquet-testing data set that parquet-testing-runner checks
# out; it can't be regenerated from PyArrow.
_copy_if_exists(
    Path('parquet-testing-runner/target/parquet-testing/data/hadoop_lz4_compressed.parquet'),
    f'{_codec_dir}/lz4_hadoop.parquet',
    'build parquet-testing-runner to fetch the apache/parquet-testing data set',
)

# A column whose chunk declares LZO, a codec Hardwood does not implement: reading it fails with
# the UnsupportedOperationException that names the codec, which the CLI's print and convert report
# as a read error. Read by cli's NativeBinarySmokeIT too, since a native image must keep the type
# through the file context core adds to it.
_lzo_path = 'core/src/test/resources/lzo_codec.parquet'
pq.write_table(
    pa.table({
        'id': pa.array([1, 2], type=pa.int32()),
        'name': pa.array(['a', 'b'], type=pa.string()),
    }),
    _lzo_path,
    compression=None,
    use_dictionary=False,
)
relabel_codec_as_lzo(_lzo_path, 'name')
print(f"\nGenerated {_lzo_path}: column 'name' declares the LZO codec")

# Dictionary-encoded FLOAT / DOUBLE columns holding -0.0 but never +0.0, so a
# +0.0 probe is provably absent from the dictionary while a -0.0 probe is
# present. A dictionary holds exact stored values and is compared with
# Float.compare / Double.compare, the same total order the row matchers apply,
# so this prunes on every column regardless of the column's ColumnOrder.
_signed_zero_schema = pa.schema([
    ('f', pa.float32(), False),
    ('d', pa.float64(), False),
])
_signed_zero_values = [-0.0, 1.5, 2.5, 3.5]
_signed_zero_table = pa.table({
    'f': [_signed_zero_values[i % 4] for i in range(4096)],
    'd': [_signed_zero_values[i % 4] for i in range(4096)],
}, schema=_signed_zero_schema)
pq.write_table(
    _signed_zero_table,
    'core/src/test/resources/dict_signed_zero.parquet',
    use_dictionary=True,
    compression='NONE',
    write_statistics=True,
)
print("\nGenerated dict_signed_zero.parquet:")
print("  - 4096 rows, dictionary-encoded FLOAT 'f' and DOUBLE 'd'")
print("  - values {-0.0, 1.5, 2.5, 3.5}; +0.0 is absent from both dictionaries")

# A column chunk that omits dictionary_page_offset, leaving data_page_offset to name the
# dictionary page at the chunk start.
#
# dictionary_page_offset is optional in parquet.thrift, and files that omit it are ordinary rather
# than corrupt: apache/parquet-testing's alltypes_tiny_pages.parquet, written by parquet-mr 1.12,
# omits it on every one of its PLAIN_DICTIONARY columns, and Trino did the same before 427
# (trinodb/trino#19032). Current parquet-java writes it whenever a dictionary page exists, so a
# reader cannot rely on its presence but will usually see it. Readers locate the page the way
# parquet-java's ColumnChunkMetaData.getStartingPos() does: fall back to the first data page
# offset, which for such a chunk is the dictionary page.
#
# PyArrow always writes the offset, so the footer is rewritten afterwards. Every page stays
# byte-for-byte where PyArrow put it, so the file reads and prunes exactly like its conventional
# twin.
#
# 'id' keeps conventional offsets, so one file carries both shapes.
_missing_dict_offset_schema = pa.schema([
    ('id', pa.int64(), False),
    ('label', pa.string(), False),
])
_missing_dict_offset_rows = 2000
_missing_dict_offset_table = pa.table({
    'id': list(range(_missing_dict_offset_rows)),
    'label': [f'label_{i % 50}' for i in range(_missing_dict_offset_rows)],
}, schema=_missing_dict_offset_schema)
pq.write_table(
    _missing_dict_offset_table,
    'core/src/test/resources/dict_missing_page_offset.parquet',
    use_dictionary=True,
    compression='NONE',
    write_statistics=True,
    write_page_index=True,
)
drop_dictionary_page_offset('core/src/test/resources/dict_missing_page_offset.parquet', 'label')

# A page-indexed, dictionary-encoded column whose footer declares the dictionary page one byte past
# the first data page, with data_page_offset at the chunk start: a reader has to reject it rather
# than guess where the dictionary is.
dict_misplaced_path = 'core/src/test/resources/dict_misplaced_page_offset.parquet'
pq.write_table(
    pa.table({'label': pa.array([f'v{i % 7}' for i in range(1000)], type=pa.string())}),
    dict_misplaced_path,
    use_dictionary=['label'],
    compression=None,
    write_page_index=True,
)
misplace_dictionary_page_offset(dict_misplaced_path, 'label')
print(f"\nGenerated {dict_misplaced_path}: dictionary_page_offset past the first data page")
print("\nGenerated dict_missing_page_offset.parquet:")
print("  - 1 row group, 2000 rows, fully dictionary-encoded 'id' and 'label'")
print("  - 'label' omits the optional dictionary_page_offset; 'id' is conventional")

# Dictionary-encoded INT32 / INT64 / FLOAT / DOUBLE columns whose values leave gaps inside their
# own min/max range, so a probe for a missing in-range value is provable only by the dictionary and
# never by statistics. Covers the numeric arms of dictionary push-down that the STRING fixtures
# cannot reach.
#
# The float columns also carry NaN, so that the total-order equality dictionary push-down uses --
# which treats all NaNs as equal -- can be asserted against a real NaN dictionary entry.
_dict_numeric_schema = pa.schema([
    ('i32', pa.int32(), False),
    ('i64', pa.int64(), False),
    ('f32', pa.float32(), False),
    ('f64', pa.float64(), False),
])
_dict_numeric_rows = 4096
_dict_numeric_i32 = [0, 3, 6, 9]
_dict_numeric_i64 = [0, 1000, 2000, 3000]
_dict_numeric_float = [1.5, 2.5, float('nan'), 4.5]
_dict_numeric_table = pa.table({
    'i32': [_dict_numeric_i32[i % 4] for i in range(_dict_numeric_rows)],
    'i64': [_dict_numeric_i64[i % 4] for i in range(_dict_numeric_rows)],
    'f32': [_dict_numeric_float[i % 4] for i in range(_dict_numeric_rows)],
    'f64': [_dict_numeric_float[i % 4] for i in range(_dict_numeric_rows)],
}, schema=_dict_numeric_schema)
pq.write_table(
    _dict_numeric_table,
    'core/src/test/resources/dict_numeric_pushdown.parquet',
    use_dictionary=True,
    compression='NONE',
    write_statistics=True,
)
print("\nGenerated dict_numeric_pushdown.parquet:")
print("  - 4096 rows, dictionary-encoded INT32 'i32' {0,3,6,9}, INT64 'i64' {0,1000,2000,3000}")
print("  - FLOAT 'f32' / DOUBLE 'f64' {1.5, 2.5, NaN, 4.5}")
print("  - every column leaves in-range gaps only the dictionary can prove absent")

# A dictionary-encoded FIXED_LEN_BYTE_ARRAY column. FLBA shares the ByteArrayDictionary arm with
# BYTE_ARRAY but reaches it through a distinct physical type, and no other fixture carries a
# dictionary-encoded one. The codes are fixed-width ASCII so they can be probed through the
# String-valued predicate factories, and they leave lexicographic gaps ('aa05', 'aa07') inside the
# ['aa00', 'aa09'] range statistics advertise, so only the dictionary can prove a probe absent.
_dict_flba_schema = pa.schema([('code', pa.binary(4), False)])
_dict_flba_rows = 4096
_dict_flba_codes = [b'aa00', b'aa03', b'aa06', b'aa09']
_dict_flba_table = pa.table({
    'code': [_dict_flba_codes[i % 4] for i in range(_dict_flba_rows)],
}, schema=_dict_flba_schema)
pq.write_table(
    _dict_flba_table,
    'core/src/test/resources/dict_flba_pushdown.parquet',
    use_dictionary=True,
    compression='NONE',
    write_statistics=True,
)
print("\nGenerated dict_flba_pushdown.parquet:")
print("  - 4096 rows, dictionary-encoded FIXED_LEN_BYTE_ARRAY(4) 'code'")
print("  - values {aa00, aa03, aa06, aa09}; 'aa05' / 'aa07' are in-range but absent")

# A single FLBA column chunk that starts with dictionary-encoded pages and
# falls back to PLAIN after its deliberately tiny dictionary budget fills.
# The repeated prefix ensures useful dictionary pages are emitted before the
# distinct suffix forces the transition.
_mixed_flba_prefix = [b'aa00', b'aa03', b'aa06', b'aa09'] * 256
_mixed_flba_suffix = [f'{i:04x}'.encode() for i in range(2048)]
_mixed_flba_table = pa.table({
    'code': pa.array(_mixed_flba_prefix + _mixed_flba_suffix, type=pa.binary(4)),
})
pq.write_table(
    _mixed_flba_table,
    'core/src/test/resources/dict_mixed_encoding_flba.parquet',
    use_dictionary=True,
    compression='NONE',
    data_page_size=512,
    dictionary_pagesize_limit=64,
    write_batch_size=128,
    row_group_size=len(_mixed_flba_prefix) + len(_mixed_flba_suffix),
)
print("\nGenerated dict_mixed_encoding_flba.parquet:")
print("  - 3072 rows in one FIXED_LEN_BYTE_ARRAY(4) chunk")
print("  - dictionary-encoded repeated prefix followed by a PLAIN distinct suffix")

# A dictionary-encoded FLOAT16 column. FLOAT16 is FIXED_LEN_BYTE_ARRAY(2) annotated Float16Type,
# so it shares the ByteArrayDictionary arm with the other binary types but is probed through the
# float-valued predicate factories. float16_logical_type_test.parquet is written plain, so it
# cannot exercise push-down. Every value here is exactly representable in binary16, so the probes
# say what they look like: 3.0 and 6.0 fall inside the [1.0, 8.0] range statistics advertise while
# being absent from the dictionary.
_dict_float16_schema = pa.schema([('half', pa.float16(), False)])
_dict_float16_rows = 4096
_dict_float16_values = [numpy.float16(v) for v in (1.0, 2.0, 4.0, 8.0)]
_dict_float16_table = pa.table({
    'half': [_dict_float16_values[i % 4] for i in range(_dict_float16_rows)],
}, schema=_dict_float16_schema)
pq.write_table(
    _dict_float16_table,
    'core/src/test/resources/dict_float16_pushdown.parquet',
    use_dictionary=True,
    compression='NONE',
    write_statistics=True,
)
print("\nGenerated dict_float16_pushdown.parquet:")
print("  - 4096 rows, dictionary-encoded FLOAT16 'half'")
print("  - values {1.0, 2.0, 4.0, 8.0}; 3.0 / 6.0 are in-range but absent")

# A dictionary page whose compressed size differs sharply from its uncompressed size, so a reader
# that sizes the dictionary read from `uncompressed_page_size` instead of `compressed_page_size`
# over-reads measurably. Every other dictionary fixture is written with compression off, where the
# two are equal and the mistake is invisible.
#
# 256 distinct labels sharing a 40-character run of filler compress to roughly a tenth of their
# plain size. Only even suffixes are written, so `pad_1_...` stays lexicographically inside the
# column's min/max while being absent from the dictionary.
_dict_compressed_schema = pa.schema([
    ('label', pa.string(), False),
    ('payload', pa.int64(), False),
])
_dict_compressed_rows = 20000
_dict_compressed_names = [f'pad_{2 * i}_' + 'z' * 40 for i in range(256)]
_dict_compressed_table = pa.table({
    'label': [_dict_compressed_names[i % 256] for i in range(_dict_compressed_rows)],
    'payload': list(range(_dict_compressed_rows)),
}, schema=_dict_compressed_schema)
pq.write_table(
    _dict_compressed_table,
    'core/src/test/resources/dict_compressed_page.parquet',
    use_dictionary=True,
    compression='snappy',
    write_statistics=True,
)
print("\nGenerated dict_compressed_page.parquet:")
print("  - 1 row group, 20000 rows, Snappy-compressed dictionary-encoded 'label'")
print("  - dictionary page compresses ~10x, so compressed and uncompressed sizes diverge")

# Size statistics and level histograms (#607).
# PyArrow writes SizeStatistics (ColumnMetaData field 16) by default and, with
# write_page_index, the per-page histograms and unencoded BYTE_ARRAY sizes in the
# ColumnIndex / OffsetIndex. The three columns cover the shapes that make those
# fields non-trivial:
#   - name:  BYTE_ARRAY with a null, so unencoded_byte_array_data_bytes is set and
#            the definition-level histogram has a non-zero null bucket
#   - tags:  a LIST, the only shape with a repetition-level histogram
#   - score: DOUBLE including a NaN. No nan_count is written — no available writer
#            emits Statistics field 9 or ColumnIndex field 8 — so those two fields
#            have unit coverage only.
# One row group, one page per column, so each histogram covers the whole column.
_size_stats_table = pa.table({
    'name': pa.array(['alpha', None, 'gamma', 'delta'], pa.string()),
    'tags': pa.array([[1, 2], [], None, [3]], pa.list_(pa.int32())),
    'score': pa.array([1.5, float('nan'), 3.0, None], pa.float64()),
})
pq.write_table(
    _size_stats_table,
    'core/src/test/resources/size_statistics_test.parquet',
    use_dictionary=False,
    compression=None,
    write_page_index=True,
)
print("\nGenerated size_statistics_test.parquet:")
print("  - Schema: name: string, tags: list<int32>, score: double")
print("  - 4 rows, one row group: SizeStatistics per chunk, histograms in the page index")

# Unannotated BYTE_ARRAY at every nesting position (#1012).
# A bare BYTE_ARRAY carries bytes the schema gives no interpretation for, and the
# CLI decides text vs. binary from the bytes themselves. `convert` has to carry
# the value rather than describe it, so it renders binary as full hex — including
# for a payload nested inside a list, a struct or a map, which reach the renderer
# by a different path than a top-level leaf.
# The payload is a 21-byte WKB Point, the shape GeoParquet 1.x stores in a bare
# BYTE_ARRAY geometry column: too long for a table cell and not valid UTF-8.
_wkb_point = bytes.fromhex('010100000000000000005366c0f71622f0fa1955c0')
_wkb_point_2 = bytes.fromhex('0101000000f71622f0fa1955c000000000005366c0')
# The same payload in a FIXED_LEN_BYTE_ARRAY column, at the same positions.
# The two physical types render identically; the pair is here so a change that
# reintroduced a per-type rule would be caught.
#
# A Variant column carries a BINARY payload far past any cell budget. The
# record modal renders a value whole, so the payload is the tripwire for a
# budget leaking into that path: it would be cut with nothing to mark the cut.
_variant_blob = bytes(range(256)) * 12  # 3072 bytes, never valid UTF-8
_variant_binary_value = (bytes([0x3C])                       # primitive header, type 15 = binary
                         + len(_variant_blob).to_bytes(4, 'little')
                         + _variant_blob)
_nested_binary_schema = pa.schema([
    ('id', pa.int32(), False),
    ('blob', pa.binary(), True),
    ('blobs', pa.list_(pa.binary())),
    ('holder', pa.struct([('payload', pa.binary())])),
    ('by_name', pa.map_(pa.string(), pa.binary())),
    ('fixed', pa.binary(21), True),
    ('fixeds', pa.list_(pa.binary(21))),
    ('fixed_holder', pa.struct([('payload', pa.binary(21))])),
    ('fixed_by_name', pa.map_(pa.string(), pa.binary(21))),
    ('var', pa.struct([
        pa.field('metadata', pa.binary(), False),
        pa.field('value', pa.binary(), False),
    ]), True),
])
_nested_binary_table = pa.table({
    'id': pa.array([1, 2], pa.int32()),
    'blob': [_wkb_point, None],
    'blobs': [[_wkb_point, _wkb_point_2], []],
    'holder': [{'payload': _wkb_point}, {'payload': None}],
    'by_name': [[('geom', _wkb_point)], []],
    'fixed': pa.array([_wkb_point, None], pa.binary(21)),
    'fixeds': pa.array([[_wkb_point, _wkb_point_2], []], pa.list_(pa.binary(21))),
    'fixed_holder': pa.array([{'payload': _wkb_point}, {'payload': None}],
                             pa.struct([('payload', pa.binary(21))])),
    'fixed_by_name': pa.array([[('geom', _wkb_point)], []], pa.map_(pa.string(), pa.binary(21))),
    'var': [
        {'metadata': _empty_metadata, 'value': _variant_binary_value},
        {'metadata': _empty_metadata, 'value': bytes([0x04])},
    ],
}, schema=_nested_binary_schema)
pq.write_table(
    _nested_binary_table,
    'core/src/test/resources/nested_binary_test.parquet',
    # Dictionary-encoded, as GeoParquet writers encode geometry, so the dive
    # dictionary screen has opaque entries as well as opaque bounds.
    use_dictionary=True,
    compression=None,
    write_statistics=True,
    write_page_index=True,
)
annotate_group_as_variant('core/src/test/resources/nested_binary_test.parquet', 'var')

print("\nGenerated nested_binary_test.parquet:")
print("  - Bare BYTE_ARRAY (WKB Point payload) at top level, as a list element,")
print("    as a struct field and as a map value, and the same four positions")
print("    again as FIXED_LEN_BYTE_ARRAY(21)")
print("  - a VARIANT column whose first row holds a 3072-byte BINARY payload")
print("  - page index written, so the dive column-index screen has opaque bounds")

# ---------------------------------------------------------------------------
# Avro name resolution (hardwood-hq/hardwood#895).
# Three shapes that the Avro schema converter has to rename or namespace, in one
# file so a reader test can prove the renamed names still address real values:
#   - home.address / work.address: two records sharing a simple name. Avro
#     identifies a named type by its full name, so both need a namespace.
#   - 'acme.address': a group name outside the Avro grammar [A-Za-z_][A-Za-z0-9_]*,
#     rewritten to 'acme_address'. Its 'city' child is legal and keeps its name, so
#     reading it exercises a rewritten struct addressed by its Parquet name.
#   - 'a-b': the same rewrite at a flat top-level column.
_avro_names_schema = pa.schema([
    ('home', pa.struct([('address', pa.struct([('city', pa.string())]))])),
    ('work', pa.struct([('address', pa.struct([('zip', pa.int32())]))])),
    ('acme.address', pa.struct([('city', pa.string())])),
    ('a-b', pa.int32()),
])
_avro_names_table = pa.table({
    'home': [{'address': {'city': 'Timbuktu'}}, {'address': {'city': 'Reykjavik'}}],
    'work': [{'address': {'zip': 73}}, {'address': {'zip': 101}}],
    'acme.address': [{'city': 'Valparaiso'}, None],
    'a-b': [42, 7],
}, schema=_avro_names_schema)
pq.write_table(
    _avro_names_table,
    'core/src/test/resources/avro_name_resolution.parquet',
    use_dictionary=False,
    compression=None,
    data_page_version='1.0'
)
print("\nGenerated avro_name_resolution.parquet:")
print("  - Schema: home.address.city, work.address.zip, 'acme.address'.city, 'a-b'")
print("  - 2 rows: duplicate nested record names plus names outside the Avro grammar")

# ============================================================================
# Multi-Row-Group File Carrying a Page Index
# ============================================================================

# A file with several row groups *and* a column/offset index per chunk. Every other
# page-index fixture holds a single row group, which cannot exercise the reader's
# planning of the second work item onwards — where the row group and the page it
# reports for a failure come from different places.
_multi_rg_index_schema = pa.schema([
    ('id', pa.int64(), False),
    ('value', pa.int64(), False),
])
_multi_rg_index_table = pa.table({
    'id': list(range(0, 3000)),
    'value': list(range(1000, 4000)),
}, schema=_multi_rg_index_schema)
_multi_rg_index_writer = pq.ParquetWriter(
    'core/src/test/resources/multi_row_group_page_index.parquet',
    schema=_multi_rg_index_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_version='2.0',
    data_page_size=128,
    write_statistics=True,
    write_page_index=True,
)
for _chunk_start in range(0, 3000, 1000):
    _multi_rg_index_writer.write_table(_multi_rg_index_table.slice(_chunk_start, 1000))
_multi_rg_index_writer.close()
print("\nGenerated multi_row_group_page_index.parquet:")
print("  - 3 row groups of 1000 rows, id ascending across the file")
print("  - column index and offset index per chunk, ~10 pages each")

# A multi-row-group file with a page index and many small pages per row group. A column
# reader with small batches stays inside the first row group while planning that row
# group has started the second one's prefetch, which reads through the offset index.
_prefetch_index_schema = pa.schema([('id', pa.int64(), False)])
_prefetch_index_writer = pq.ParquetWriter(
    'core/src/test/resources/prefetch_page_index.parquet',
    schema=_prefetch_index_schema,
    use_dictionary=False,
    compression='NONE',
    data_page_size=256,
    write_batch_size=32,
    write_statistics=False,
    write_page_index=True,
)
for _chunk_start in range(0, 6000, 2000):
    _prefetch_index_writer.write_table(
        pa.table({'id': list(range(_chunk_start, _chunk_start + 2000))}, schema=_prefetch_index_schema))
_prefetch_index_writer.close()
print("\nGenerated prefetch_page_index.parquet:")
print("  - 3 row groups of 2000 rows, 32 rows per page, offset index per chunk")

# ---------------------------------------------------------------------------
# A schema that declares no columns (hardwood-hq/hardwood#1146).
# Nothing in parquet.thrift requires a leaf, and Arrow writes such a file
# without complaint, so one exists in the wild even though Hardwood's writer
# refuses to produce one. The footer carries a childless root, no row group
# column chunks and no rows, which is the only route by which a FileSchema
# with zero columns reaches the reader or the writer.
pq.write_table(
    pa.table({}),
    'core/src/test/resources/no_columns.parquet',
    compression=None
)
print("\nGenerated no_columns.parquet:")
print("  - Childless root schema: no columns, no rows")

# ============================================================================
# Predicate-literal corpus (hardwood-hq/hardwood#1198)
# ============================================================================

# One column per row of the per-column table in `_designs/PREDICATE_MODEL.md`, so that a
# predicate can be put to every literal type, operator and read path over the same 400 rows.
# Every value column but `i32_req` is optional and shares one null mask, which lets a filter's answer
# be compared against a rule that never matches a null.
#
# `i32_req` holds `i32`'s values without its nulls, so a row group whose every value matches can be
# proven to match in full, which a column holding a null never allows.
#
# `f32` and `f64` carry both NaN payloads, a negative zero and both infinities, since those are
# the values whose comparison and whose statistics bounds diverge. `str` ends on a full-width
# tilde and an emoji, outside the ASCII range where UTF-8 and byte order coincide trivially.
#
# Four layouts: one row group, several row groups, dictionary-encoded, and several row groups with a
# Bloom filter on every value column. Small pages and a page index bring the row-group bounds, the
# page index, the dictionary and the Bloom filter into play, so a literal resolved into the wrong
# order or the wrong bytes shows up as a missing or extra row rather than only in a record-level
# comparison.
PRED_ROWS = 400


def _pred_null(r):
    return r % 37 == 5


def _pred_opt(values):
    return [None if _pred_null(r) else v for r, v in enumerate(values)]


def _pred_f32(r):
    if r in (10, 390):
        return float('nan')
    if r == 150:
        return numpy.frombuffer(bytes.fromhex('ffc00000'), dtype='>f4')[0].item()  # NaN, sign bit set
    if r == 100:
        return -0.0
    if r == 300:
        return float('inf')
    if r == 301:
        return float('-inf')
    return (r - 200) * 0.5


_PRED_BASE_MS = 1_700_000_000_000
_pred_range = list(range(PRED_ROWS))

pred_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('zz', pa.binary(), False),
    ('bool', pa.bool_()),
    ('i32', pa.int32()),
    ('i64', pa.int64()),
    ('i8', pa.int8()),
    ('u8', pa.uint8()),
    ('u32', pa.uint32()),
    ('u64', pa.uint64()),
    ('f32', pa.float32()),
    ('f64', pa.float64()),
    ('f16', pa.float16()),
    ('date', pa.date32()),
    ('time_ms', pa.time32('ms')),
    ('time_us', pa.time64('us')),
    ('time_ns', pa.time64('ns')),
    ('ts_ms_utc', pa.timestamp('ms', tz='UTC')),
    ('ts_us_utc', pa.timestamp('us', tz='UTC')),
    ('ts_ns_utc', pa.timestamp('ns', tz='UTC')),
    ('ts_us_local', pa.timestamp('us')),
    ('dec_i32', pa.decimal128(9, 2)),
    ('dec_i64', pa.decimal128(18, 2)),
    ('dec_flba', pa.decimal128(20, 2)),
    ('str', pa.string()),
    ('json', pa.json_()),
    ('ba', pa.binary()),
    ('flba5', pa.binary(5)),
    ('uuid', pa.uuid()),
    ('enum', pa.binary()),          # post-annotated as ENUM
    ('i32_req', pa.int32(), False),
])
pred_table = pa.table({
    '__row__': _pred_range,
    'zz': [b'z'] * PRED_ROWS,
    'bool': _pred_opt([r >= 250 for r in _pred_range]),
    'i32': _pred_opt([(r - 200) * 2 for r in _pred_range]),
    'i64': _pred_opt([(r - 200) * 2 * 10**10 for r in _pred_range]),
    'i8': _pred_opt([(r - 200) // 2 for r in _pred_range]),
    'u8': _pred_opt([r * 255 // (PRED_ROWS - 1) for r in _pred_range]),
    'u32': _pred_opt([2**31 - 200 * 10**6 + r * 10**6 for r in _pred_range]),
    'u64': _pred_opt([2**63 - 200 * 10**15 + r * 10**15 for r in _pred_range]),
    'f32': _pred_opt([_pred_f32(r) for r in _pred_range]),
    'f64': _pred_opt([_pred_f32(r) for r in _pred_range]),
    'f16': pa.array(_pred_opt(numpy.array([_pred_f32(r) / 2 for r in _pred_range], dtype=numpy.float16)),
                    pa.float16()),
    'date': _pred_opt([19000 + (r - 200) * 2 for r in _pred_range]),
    'time_ms': _pred_opt([3_600_000 + r * 60_000 for r in _pred_range]),
    'time_us': _pred_opt([r * 60_000_000 + r for r in _pred_range]),
    'time_ns': _pred_opt([r * 60_000_000_000 + r for r in _pred_range]),
    'ts_ms_utc': _pred_opt([_PRED_BASE_MS + (r - 200) * 3_600_000 for r in _pred_range]),
    'ts_us_utc': _pred_opt([_PRED_BASE_MS * 1000 + (r - 200) * 3_600_000_000 + r for r in _pred_range]),
    'ts_ns_utc': _pred_opt([_PRED_BASE_MS * 10**6 + (r - 200) * 3_600_000_000_000 + r for r in _pred_range]),
    'ts_us_local': _pred_opt([_PRED_BASE_MS * 1000 + (r - 200) * 3_600_000_000 + r for r in _pred_range]),
    'dec_i32': _pred_opt([Decimal(r - 200) * Decimal('1.25') for r in _pred_range]),
    'dec_i64': _pred_opt([Decimal((r - 200) * 1234567) / 100 for r in _pred_range]),
    'dec_flba': _pred_opt([Decimal(r - 200) * Decimal('1.25') for r in _pred_range]),
    'str': _pred_opt(['～' if r == 398 else '\U0001F600' if r == 399 else f'k{r:04d}' for r in _pred_range]),
    'json': _pred_opt([f'{{"k":"k{r:04d}"}}' for r in _pred_range]),
    'ba': _pred_opt([bytes([r >> 8, r & 0xFF]) for r in _pred_range]),
    'flba5': _pred_opt([bytes([r // 2, 0, 0, 0, r & 0xFF]) for r in _pred_range]),
    'uuid': _pred_opt([bytes([r // 2]) + bytes(14) + bytes([r & 0xFF]) for r in _pred_range]),
    'enum': _pred_opt([f'E{r % 7}'.encode() for r in _pred_range]),
    'i32_req': [(r - 200) * 2 for r in _pred_range],
}, schema=pred_schema)

def _pred_bloom(table):
    """A Bloom filter on every value column of `table` that can carry one, sized for a 100-row row
    group. Parquet defines none for `BOOLEAN`, and a column of nulls has no value to hash."""
    return {field.name: {'ndv': 100, 'fpp': 0.01} for field in table.schema
            if field.name not in ('__row__', 'zz') and field.type not in (pa.bool_(), pa.null())}


# Every corpus below gets a `<corpus>.values.tsv.gz` beside its files: for each row and column, the
# value its logical accessor and its physical accessor return in a reader that decodes correctly,
# taken from what this script wrote rather than from reading the files back.
# `PredicateCorpusTest` holds the reader to it, so the oracle of `PredicatePathAgreementTest`, which reads
# values through the reader, cannot share a decoding defect with the predicate it checks.
#
# Each value is tagged with the Java type the accessor returns, in a form the test renders without
# decoding anything: integers in decimal, floating point as raw bits, bytes and strings as hex (a
# string as its UTF-8), a date as its epoch day, a time as its nanosecond of the day, an instant or a
# local date-time as its epoch second and nanosecond, a decimal as its unscaled value and scale, and
# an interval as its three components. A null leaf is `null` for both.
def _pv_signed(value, bits):
    return value - (1 << bits) if value >= 1 << (bits - 1) else value


def _pv_hex(data):
    return data.hex()


def _pv_instant(tag, nanos):
    return f'{tag}:{nanos // 10**9}:{nanos % 10**9}'


def _pv_decimal_width(precision):
    width = 1
    while 2 ** (8 * width - 1) <= 10 ** precision - 1:
        width += 1
    return width


def _pv_write(corpus, columns):
    """Writes `corpus`'s sidecar, gzipped with a zero timestamp so the bytes do not change between
    runs. `columns` maps a column path to a function from a row to `None` for a null leaf, or to
    its logical and physical value."""
    lines = ['# Written by tools/simple-datagen.py: row, column, logical value, physical value.\n']
    for r in range(PRED_ROWS):
        for name, value in columns.items():
            pair = value(r)
            logical, physical = ('null', 'null') if pair is None else pair
            lines.append(f'{r}\t{name}\t{logical}\t{physical}\n')
    path = f'core/src/test/resources/predicate/{corpus}.values.tsv.gz'
    with open(path, 'wb') as raw, gzip.GzipFile(filename='', mode='wb', fileobj=raw, mtime=0) as out:
        out.write(''.join(lines).encode('utf-8'))


def _pv_leaves(array):
    """The Python values of an Arrow column, or of a struct's leaves with the struct's nulls applied,
    by leaf path."""
    array = array.combine_chunks() if isinstance(array, pa.ChunkedArray) else array
    if pa.types.is_struct(array.type):
        return {f'{array.type.field(i).name}': leaf for i, leaf in enumerate(array.flatten())}
    return {'': array}


def _pv_floats(array, dtype):
    raw = numpy.frombuffer(array.buffers()[1], dtype=dtype, count=len(array) + array.offset)[array.offset:]
    return [None if not valid else raw[i] for i, valid in enumerate(array.is_valid().to_pylist())]


def _pv_column(array, logical_kind, **options):
    """A sidecar column for an Arrow leaf whose logical accessor returns `logical_kind`."""
    if isinstance(array, pa.ExtensionArray):
        array = array.storage
    arrow_type = array.type
    if pa.types.is_float32(arrow_type) or pa.types.is_float64(arrow_type) or pa.types.is_float16(arrow_type):
        raw = _pv_floats(array, {4: '<f4', 8: '<f8', 2: '<f2'}[arrow_type.bit_width // 8])
    elif pa.types.is_date32(arrow_type) or pa.types.is_time32(arrow_type):
        raw = array.cast(pa.int32()).to_pylist()
    elif pa.types.is_time64(arrow_type) or pa.types.is_timestamp(arrow_type):
        raw = array.cast(pa.int64()).to_pylist()
    else:
        raw = array.to_pylist()

    def render(r):
        v = raw[r]
        if v is None:
            return None
        if pa.types.is_boolean(arrow_type):
            return f'boolean:{str(v).lower()}', f'boolean:{str(v).lower()}'
        if pa.types.is_float32(arrow_type):
            bits = f'float:{v.view("<u4"):08x}'
            return bits, bits
        if pa.types.is_float64(arrow_type):
            bits = f'double:{v.view("<u8"):016x}'
            return bits, bits
        if pa.types.is_float16(arrow_type):
            return f'float:{v.astype("<f4").view("<u4"):08x}', f'bytes:{_pv_hex(v.tobytes())}'
        if pa.types.is_integer(arrow_type):
            if arrow_type.bit_width == 64:
                stored = f'long:{_pv_signed(v, 64)}'
                return stored, stored
            stored = _pv_signed(v, 32) if arrow_type.bit_width == 32 else v
            return f'{logical_kind}:{stored}', f'int:{stored}'
        if pa.types.is_date32(arrow_type):
            return f'date:{v}', f'int:{v}'
        if pa.types.is_time(arrow_type) or pa.types.is_timestamp(arrow_type):
            per = {'s': 10**9, 'ms': 10**6, 'us': 10**3, 'ns': 1}[arrow_type.unit]
            physical = f'int:{v}' if pa.types.is_time32(arrow_type) else f'long:{v}'
            if pa.types.is_time(arrow_type):
                return f'time:{v * per}', physical
            return _pv_instant('instant' if arrow_type.tz else 'datetime', v * per), physical
        if pa.types.is_decimal(arrow_type):
            unscaled = int(v.scaleb(arrow_type.scale))
            logical = f'decimal:{unscaled}:{arrow_type.scale}'
            if arrow_type.precision <= 9:
                return logical, f'int:{unscaled}'
            if arrow_type.precision <= 18:
                return logical, f'long:{unscaled}'
            width = _pv_decimal_width(arrow_type.precision)
            return logical, f'bytes:{_pv_hex(unscaled.to_bytes(width, "big", signed=True))}'
        data = v.encode('utf-8') if isinstance(v, str) else v
        physical = f'bytes:{_pv_hex(data)}'
        if logical_kind == 'string':
            return f'string:{_pv_hex(data)}', physical
        if logical_kind == 'uuid':
            return f'uuid:{uuid.UUID(bytes=data)}', physical
        if logical_kind == 'interval':
            months, days, millis = (int.from_bytes(data[i:i + 4], 'little') for i in (0, 4, 8))
            return f'interval:{months}:{days}:{millis}', physical
        if logical_kind == 'decimal':
            return f'decimal:{int.from_bytes(data, "big", signed=True)}:{options["scale"]}', physical
        return physical, physical

    return render


for pred_name, pred_rg_size, pred_dictionary, pred_bloom in [
        ('predicate_single', PRED_ROWS, False, False),
        ('predicate_multi', 100, False, False),
        ('predicate_dict', 100, True, False),
        ('predicate_bloom', 100, False, True)]:
    pred_path = f'core/src/test/resources/predicate/{pred_name}.parquet'
    pq.write_table(
        pred_table,
        pred_path,
        use_dictionary=pred_dictionary,
        compression=None,
        data_page_version='2.0',
        row_group_size=pred_rg_size,
        data_page_size=512,
        write_batch_size=40,
        write_statistics=True,
        write_page_index=True,
        store_decimal_as_integer=True,
        bloom_filter_options=_pred_bloom(pred_table) if pred_bloom else None,
    )
    annotate_element_at_path_as_enum(pred_path, ['enum'])


_pv_write('predicate', {
    name: _pv_column(pred_table.column(name).combine_chunks(), kind)
    for name, kind in [('bool', 'boolean'), ('i32', 'int'), ('i64', 'long'), ('i8', 'byte'), ('u8', 'int'),
                       ('u32', 'int'), ('u64', 'long'), ('f32', 'float'), ('f64', 'double'), ('f16', 'float'),
                       ('date', 'date'), ('time_ms', 'time'), ('time_us', 'time'), ('time_ns', 'time'),
                       ('ts_ms_utc', 'instant'), ('ts_us_utc', 'instant'), ('ts_ns_utc', 'instant'),
                       ('ts_us_local', 'datetime'), ('dec_i32', 'decimal'), ('dec_i64', 'decimal'),
                       ('dec_flba', 'decimal'), ('str', 'string'), ('json', 'string'), ('ba', 'bytes'),
                       ('flba5', 'bytes'), ('uuid', 'uuid'), ('enum', 'string'), ('i32_req', 'int')]
})

# Columns the corpus above cannot carry live in one of their own, which the differential oracle
# does not read:
# - `bson` and `iv` (INTERVAL): DuckDB refuses to open any file holding a BSON column.
# - `dec_ba`, a DECIMAL(30, 3) over BYTE_ARRAY, which PyArrow does not write. Most values take the
#   fewest bytes, as a conforming writer stores them; row 200 is zero stored as no bytes at all,
#   row 202 carries a sign-extension byte and row 198 a redundant 0xFF, so an equality shortcut
#   testing exact bytes and a comparison by value part on those rows. It has no statistics:
#   PyArrow would record them in the byte order of an unannotated column.
# - `nul`, which PyArrow annotates UNKNOWN and holds only nulls.
# - `geom`, WKB points annotated GEOMETRY.
def _pred_dec_ba(r):
    unscaled = (r - 200) * 1250
    if r == 200:
        return b''
    if r == 202:
        return b'\x00' + unscaled.to_bytes((unscaled.bit_length() + 8) // 8, 'big', signed=True)
    if r == 198:
        return b'\xff' + unscaled.to_bytes((unscaled.bit_length() + 8) // 8, 'big', signed=True)
    return unscaled.to_bytes((unscaled.bit_length() + 8) // 8, 'big', signed=True)


pred_opaque_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('zz', pa.binary(), False),
    ('bson', pa.binary()),          # post-annotated as BSON
    ('iv', pa.binary(12)),          # post-annotated as INTERVAL
    ('dec_ba', pa.binary()),        # post-annotated as DECIMAL(30, 3)
    ('nul', pa.null()),
    ('geom', pa.binary()),          # post-annotated as GEOMETRY
])
pred_opaque_table = pa.table({
    '__row__': _pred_range,
    'zz': [b'z'] * PRED_ROWS,
    'bson': _pred_opt([bytes([r >> 8, r & 0xFF, 0]) for r in _pred_range]),
    'iv': _pred_opt([(r % 13).to_bytes(4, 'little') + (r % 29).to_bytes(4, 'little')
                     + (r * 1000).to_bytes(4, 'little') for r in _pred_range]),
    'dec_ba': _pred_opt([_pred_dec_ba(r) for r in _pred_range]),
    'nul': pa.nulls(PRED_ROWS),
    'geom': _pred_opt([b'\x01\x01\x00\x00\x00' + struct.pack('<dd', r - 200.0, r * 0.5) for r in _pred_range]),
}, schema=pred_opaque_schema)
for pred_name, pred_rg_size, pred_dictionary, pred_bloom in [
        ('predicate_opaque_single', PRED_ROWS, False, False),
        ('predicate_opaque_dict', 100, True, False),
        ('predicate_opaque_bloom', 100, False, True)]:
    pred_path = f'core/src/test/resources/predicate/{pred_name}.parquet'
    pq.write_table(
        pred_opaque_table,
        pred_path,
        use_dictionary=pred_dictionary,
        compression=None,
        data_page_version='2.0',
        row_group_size=pred_rg_size,
        data_page_size=512,
        write_batch_size=40,
        write_statistics=[name for name in pred_opaque_table.column_names if name != 'dec_ba'],
        write_page_index=True,
        bloom_filter_options=_pred_bloom(pred_opaque_table) if pred_bloom else None,
    )
    annotate_column_as_bson(pred_path, 'bson')
    annotate_column_as_interval(pred_path, 'iv', form='parquet-java')
    annotate_element_at_path_as_decimal(pred_path, ['dec_ba'], precision=30, scale=3)
    annotate_element_at_path_as_geometry(pred_path, ['geom'])


_pv_write('predicate_opaque', {
    'bson': _pv_column(pred_opaque_table.column('bson').combine_chunks(), 'bytes'),
    'iv': _pv_column(pred_opaque_table.column('iv').combine_chunks(), 'interval'),
    'dec_ba': _pv_column(pred_opaque_table.column('dec_ba').combine_chunks(), 'decimal', scale=3),
    'nul': lambda r: None,
    'geom': _pv_column(pred_opaque_table.column('geom').combine_chunks(), 'bytes'),
})

# A struct whose leaf is null under a present struct, alongside a leaf below a repeated path.
# The first separates "the group is absent" from "the leaf is null", which the column reader's
# row view has to derive from definition levels; the second is the shape a predicate is rejected
# on.
pred_nested_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('zz', pa.binary(), False),
    ('s', pa.struct([('x', pa.int32()), ('name', pa.string()), ('dec', pa.decimal128(9, 2))])),
    ('l', pa.list_(pa.int32())),
])
pred_nested_table = pa.table({
    '__row__': _pred_range,
    'zz': [b'z'] * PRED_ROWS,
    's': [None if r % 41 == 7 else {'x': None if r % 43 == 9 else r * 3 - 600,
                                    'name': f'n{r:04d}',
                                    'dec': Decimal(r - 200) * Decimal('1.25')}
          for r in _pred_range],
    'l': [None if r % 13 == 0 else [r, r + 1] for r in _pred_range],
}, schema=pred_nested_schema)
for pred_name, pred_rg_size in [('predicate_nested_single', PRED_ROWS), ('predicate_nested_multi', 100)]:
    pq.write_table(
        pred_nested_table,
        f'core/src/test/resources/predicate/{pred_name}.parquet',
        use_dictionary=False,
        compression=None,
        data_page_version='2.0',
        row_group_size=pred_rg_size,
        data_page_size=512,
        write_batch_size=40,
        write_statistics=True,
        write_page_index=True,
        store_decimal_as_integer=True,
    )


_pv_nested = _pv_leaves(pred_nested_table.column('s'))
_pv_write('predicate_nested', {
    's.x': _pv_column(_pv_nested['x'], 'int'),
    's.name': _pv_column(_pv_nested['name'], 'string'),
    's.dec': _pv_column(_pv_nested['dec'], 'decimal'),
})

# INT96 in a corpus of its own, since PyArrow writes every timestamp of a file as INT96 once asked
# to. `ts96` crosses day boundaries and the epoch; `s.ts96` is null under a present struct.
#
# Row 250 is re-encoded after writing as the same instant under a day one lower and a
# nanoseconds-of-day field one day longer, which the format can express and a conforming writer
# does not produce. An equality shortcut testing exact bytes misses it.
#
# PyArrow writes no INT96 statistics. The multi-row-group and dictionary layouts get bounds that
# order the stored bytes as a big-endian signed integer rather than as instants, so pruning against
# them drops rows that match.
_PRED_DAY_NS = 86_400 * 10**9
_PRED_JULIAN_EPOCH_DAY = 2_440_588
_PRED_NON_CANONICAL_ROW = 250


def _pred_ts96_ns(r):
    if r == 3:
        return -1                                   # 1969-12-31T23:59:59.999999999Z
    if r == 4:
        return -2_208_988_800 * 10**9               # 1900-01-01T00:00:00Z
    if r == 6:
        return 1_699_920_000 * 10**9                # 2023-11-14T00:00:00Z, a midnight
    return _PRED_BASE_MS * 10**6 + (r - 200) * 3_600_000_000_123 + r


def _pred_int96_bytes(nanos_of_day, julian_day):
    return nanos_of_day.to_bytes(8, 'little', signed=True) + julian_day.to_bytes(4, 'little', signed=True)


def _pred_int96_canonical(ns):
    return _pred_int96_bytes(ns % _PRED_DAY_NS, ns // _PRED_DAY_NS + _PRED_JULIAN_EPOCH_DAY)


def _pred_int96_stored(r):
    ns = _pred_ts96_ns(r)
    if r == _PRED_NON_CANONICAL_ROW:
        return _pred_int96_bytes(ns % _PRED_DAY_NS + _PRED_DAY_NS, ns // _PRED_DAY_NS + _PRED_JULIAN_EPOCH_DAY - 1)
    return _pred_int96_canonical(ns)


def _pred_ts96_values():
    return _pred_opt([_pred_ts96_ns(r) for r in _pred_range])


pred_int96_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('zz', pa.binary(), False),
    ('ts96', pa.timestamp('ns', tz='UTC')),
    ('s', pa.struct([('ts96', pa.timestamp('ns', tz='UTC'))])),
])
pred_int96_table = pa.table({
    '__row__': _pred_range,
    'zz': [b'z'] * PRED_ROWS,
    'ts96': pa.array(_pred_ts96_values(), pa.timestamp('ns', tz='UTC')),
    's': pa.array([None if r % 41 == 7 else {'ts96': None if r % 43 == 9 else _pred_ts96_ns(r)}
                   for r in _pred_range],
                  pa.struct([('ts96', pa.timestamp('ns', tz='UTC'))])),
}, schema=pred_int96_schema)


def _pred_write_int96(pred_path, pred_rg_size, pred_dictionary):
    pq.write_table(
        pred_int96_table,
        pred_path,
        use_dictionary=pred_dictionary,
        compression=None,
        data_page_version='1.0',
        row_group_size=pred_rg_size,
        data_page_size=512,
        write_batch_size=40,
        write_statistics=True,
        use_deprecated_int96_timestamps=True,
    )


for pred_name, pred_rg_size, pred_dictionary in [
        ('predicate_int96_single', PRED_ROWS, False),
        ('predicate_int96_multi', 100, False),
        ('predicate_int96_dict', 100, True)]:
    pred_path = f'core/src/test/resources/predicate/{pred_name}.parquet'
    _pred_write_int96(pred_path, pred_rg_size, pred_dictionary)
    with open(pred_path, 'rb') as f:
        pred_raw = f.read()
    canonical = _pred_int96_canonical(_pred_ts96_ns(_PRED_NON_CANONICAL_ROW))
    # Once in `ts96` and once in `s.ts96`, as a value in a page or as a dictionary entry.
    if pred_raw.count(canonical) != 2:
        raise ValueError(f"{pred_path}: expected row {_PRED_NON_CANONICAL_ROW}'s INT96 value twice, "
                         f"found it {pred_raw.count(canonical)} times")
    with open(pred_path, 'wb') as f:
        f.write(pred_raw.replace(canonical, _pred_int96_stored(_PRED_NON_CANONICAL_ROW)))
    if pred_rg_size < PRED_ROWS:
        for rg in range(PRED_ROWS // pred_rg_size):
            stored = [_pred_int96_stored(r) for r in range(rg * pred_rg_size, (rg + 1) * pred_rg_size)
                      if not _pred_null(r)]
            by_bytes = sorted(stored, key=lambda b: int.from_bytes(b, 'big', signed=True))
            set_row_group_min_max(pred_path, 'ts96', rg, by_bytes[0], by_bytes[-1])


def _pv_int96(present, stored):
    def render(r):
        if not present(r):
            return None
        return _pv_instant('instant', _pred_ts96_ns(r)), f'bytes:{_pv_hex(stored(r))}'
    return render


_pv_write('predicate_int96', {
    'ts96': _pv_int96(lambda r: not _pred_null(r), _pred_int96_stored),
    's.ts96': _pv_int96(lambda r: r % 41 != 7 and r % 43 != 9, _pred_int96_stored),
})

# The same INT96 values in a corpus of their own, every one stored canonically, under
# INT96_TIMESTAMP_ORDER (#1417) on both INT96 leaves. Its writers keep each value's nanoseconds of
# the day within one day, which is what makes the order chronological, so this corpus holds no
# re-encoded row. Each ten-row row group's bounds on both leaves are its earliest and latest
# instants, with its null count, so a null-free row group can be decided in full.
pred_path = 'core/src/test/resources/predicate/predicate_int96_ordered_multi.parquet'
_pred_write_int96(pred_path, 10, False)
for leaf, present in (('ts96', lambda r: not _pred_null(r)), ('s.ts96', lambda r: r % 41 != 7 and r % 43 != 9)):
    for rg in range(PRED_ROWS // 10):
        rows = range(rg * 10, (rg + 1) * 10)
        held = [_pred_ts96_ns(r) for r in rows if present(r)]
        set_row_group_min_max(pred_path, leaf, rg,
                              _pred_int96_canonical(min(held)), _pred_int96_canonical(max(held)),
                              null_count=len(rows) - len(held))
for leaf in (['ts96'], ['s', 'ts96']):
    set_column_order(pred_path, leaf, 'INT96_TIMESTAMP_ORDER')

_pv_write('predicate_int96_ordered', {
    'ts96': _pv_int96(lambda r: not _pred_null(r), lambda r: _pred_int96_canonical(_pred_ts96_ns(r))),
    's.ts96': _pv_int96(lambda r: r % 41 != 7 and r % 43 != 9,
                        lambda r: _pred_int96_canonical(_pred_ts96_ns(r))),
})

# TIMESTAMP over FIXED_LEN_BYTE_ARRAY(12) in a corpus of its own: a signed two's complement
# little-endian count of the unit since the epoch, which PyArrow does not write, so the columns
# are written as binary(12) and annotated afterwards. `ts12_ns` steps 50 years a row from about
# 8030 BCE, crossing the epoch and the INT64 nanosecond range in both directions; rows 3 and 6 hold
# the nanosecond before the epoch and the last one of year 9999. `ts12_us_local` and `ts12_ms` hold
# the same instants floored to their unit, and `s.ts12` is null under a present struct.
#
# PyArrow would record the bounds of a binary(12) column in unsigned byte order, so the columns
# get none from it, and each row group gets bounds in the order of the values instead. The `pages`
# layout writes one value per page with a page index: a page's minimum is its maximum, so the
# column index PyArrow writes holds bounds that are right in any order.
_PRED_TS12_STEP_NS = 50 * 31_557_600 * 10**9


def _pred_ts12_ns(r):
    if r == 3:
        return -1                                   # 1969-12-31T23:59:59.999999999Z
    if r == 6:
        return 253_402_300_799 * 10**9 + 999_999_999  # 9999-12-31T23:59:59.999999999Z
    return (r - 200) * _PRED_TS12_STEP_NS + r * 1_000_001


def _ts12(count):
    return count.to_bytes(12, 'little', signed=True)


_PRED_TS12_COLUMNS = {'ts12_ns': 1, 'ts12_us_local': 1_000, 'ts12_ms': 1_000_000}

pred_ts12_schema = pa.schema([
    ('__row__', pa.int64(), False),
    ('zz', pa.binary(), False),
    ('ts12_ns', pa.binary(12)),
    ('ts12_us_local', pa.binary(12)),
    ('ts12_ms', pa.binary(12)),
    ('s', pa.struct([('ts12', pa.binary(12))])),
])
pred_ts12_table = pa.table({
    '__row__': _pred_range,
    'zz': [b'z'] * PRED_ROWS,
    **{name: _pred_opt([_ts12(_pred_ts12_ns(r) // per) for r in _pred_range])
       for name, per in _PRED_TS12_COLUMNS.items()},
    's': pa.array([None if r % 41 == 7 else {'ts12': None if r % 43 == 9 else _ts12(_pred_ts12_ns(r))}
                   for r in _pred_range],
                  pa.struct([('ts12', pa.binary(12))])),
}, schema=pred_ts12_schema)
for pred_name, pred_rg_size, pred_dictionary, pred_bloom, pred_pages in [
        ('predicate_ts12_single', PRED_ROWS, False, False, False),
        ('predicate_ts12_multi', 100, False, False, False),
        ('predicate_ts12_dict', 100, True, False, False),
        ('predicate_ts12_bloom', 100, False, True, False),
        ('predicate_ts12_pages', PRED_ROWS, False, False, True)]:
    pred_path = f'core/src/test/resources/predicate/{pred_name}.parquet'
    pq.write_table(
        pred_ts12_table,
        pred_path,
        use_dictionary=pred_dictionary,
        compression=None,
        data_page_version='2.0',
        row_group_size=pred_rg_size,
        data_page_size=1 if pred_pages else 512,
        write_batch_size=1 if pred_pages else 40,
        write_statistics=['__row__', 'zz', *_PRED_TS12_COLUMNS] if pred_pages else ['__row__', 'zz'],
        write_page_index=pred_pages,
        bloom_filter_options=_pred_bloom(pred_ts12_table) if pred_bloom else None,
    )
    annotate_element_at_path_as_timestamp(pred_path, ['ts12_ns'], unit='NANOS', is_adjusted_to_utc=True)
    annotate_element_at_path_as_timestamp(pred_path, ['ts12_us_local'], unit='MICROS', is_adjusted_to_utc=False)
    annotate_element_at_path_as_timestamp(pred_path, ['ts12_ms'], unit='MILLIS', is_adjusted_to_utc=True)
    annotate_element_at_path_as_timestamp(pred_path, ['s', 'ts12'], unit='NANOS', is_adjusted_to_utc=True)
    for rg in range(PRED_ROWS // pred_rg_size):
        for name, per in _PRED_TS12_COLUMNS.items():
            held = [_pred_ts12_ns(r) // per for r in range(rg * pred_rg_size, (rg + 1) * pred_rg_size)
                    if not _pred_null(r)]
            set_row_group_min_max(pred_path, name, rg, _ts12(min(held)), _ts12(max(held)))



def _pv_ts12(per, tag, present):
    def render(r):
        if not present(r):
            return None
        count = _pred_ts12_ns(r) // per
        return _pv_instant(tag, count * per), f'bytes:{_pv_hex(_ts12(count))}'
    return render


_pv_write('predicate_ts12', {
    'ts12_ns': _pv_ts12(1, 'instant', lambda r: not _pred_null(r)),
    'ts12_us_local': _pv_ts12(1_000, 'datetime', lambda r: not _pred_null(r)),
    'ts12_ms': _pv_ts12(1_000_000, 'instant', lambda r: not _pred_null(r)),
    's.ts12': _pv_ts12(1, 'instant', lambda r: r % 41 != 7 and r % 43 != 9),
})

# TIMESTAMP over FIXED_LEN_BYTE_ARRAY(12) for the accessors: every unit and both UTC settings, a
# dictionary-encoded column, and a list. Year 1 and year 9999 lie outside the INT64 nanosecond
# range; one nanosecond before the epoch floors to the previous second. `int64_ns` holds the same
# instants where an INT64 of nanoseconds can.
_TS12_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _ts12_nanos(when):
    delta = when - _TS12_EPOCH
    return (delta.days * 86_400 + delta.seconds) * 10**9 + delta.microseconds * 1_000


_ts12_ns = [
    _ts12_nanos(datetime(1, 1, 1, tzinfo=timezone.utc)),
    -1,
    0,
    _ts12_nanos(datetime(2026, 8, 13, 12, 34, 56, 123456, tzinfo=timezone.utc)) + 789,
    _ts12_nanos(datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)) + 999,
    None,
]


def _ts12_floored(per):
    return [None if v is None else _ts12(v // per) for v in _ts12_ns]


ts12_path = 'core/src/test/resources/flba12_timestamp_test.parquet'
pq.write_table(
    pa.table({
        'id': pa.array(range(1, 7), type=pa.int32()),
        'utc_ns': pa.array(_ts12_floored(1), type=pa.binary(12)),
        'local_us': pa.array(_ts12_floored(1_000), type=pa.binary(12)),
        'utc_ms': pa.array(_ts12_floored(1_000_000), type=pa.binary(12)),
        'dict_us': pa.array([_ts12(0), _ts12(-1), _ts12(0), _ts12(-1), _ts12(0), None], type=pa.binary(12)),
        'list_ns': pa.array([_ts12_floored(1)[:3], [], None, _ts12_floored(1)[3:], [_ts12(-1)], [_ts12(0)]],
                            type=pa.list_(pa.binary(12))),
        'int64_ns': pa.array([None, -1, 0, _ts12_ns[3], None, None], type=pa.int64()),
    }),
    ts12_path,
    use_dictionary=['dict_us'],
    compression=None,
    write_statistics=['id', 'int64_ns'],
)
annotate_element_at_path_as_timestamp(ts12_path, ['utc_ns'], unit='NANOS', is_adjusted_to_utc=True)
annotate_element_at_path_as_timestamp(ts12_path, ['local_us'], unit='MICROS', is_adjusted_to_utc=False)
annotate_element_at_path_as_timestamp(ts12_path, ['utc_ms'], unit='MILLIS', is_adjusted_to_utc=True)
annotate_element_at_path_as_timestamp(ts12_path, ['dict_us'], unit='MICROS', is_adjusted_to_utc=True)
annotate_element_at_path_as_timestamp(ts12_path, ['list_ns', 'list', 'element'], unit='NANOS',
                                      is_adjusted_to_utc=True)
annotate_element_at_path_as_timestamp(ts12_path, ['int64_ns'], unit='NANOS', is_adjusted_to_utc=True)
for name, per in (('utc_ns', 1), ('local_us', 1_000), ('utc_ms', 1_000_000)):
    held = [v // per for v in _ts12_ns if v is not None]
    set_row_group_min_max(ts12_path, name, 0, _ts12(min(held)), _ts12(max(held)))
print(f"\nGenerated {ts12_path}: FIXED_LEN_BYTE_ARRAY(12) TIMESTAMP columns of every unit, a dictionary and a list")

# INT(8) and INT(16) columns storing values outside the range their annotation states, which the
# format does not forbid: getValue refuses such a value and reads one inside the range as Byte /
# Short (signed) or Integer (unsigned); getInt and predicates see them as stored.
int_past_path = 'core/src/test/resources/int_past_annotation.parquet'
pq.write_table(
    pa.table({
        'i8': pa.array([-1000, -129, -128, 127, 128, 200, 1000, 100000], type=pa.int32()),
        'i16': pa.array([-40000, -32769, -32768, 32767, 32768, 40000, 70000, 100000], type=pa.int32()),
        'u8': pa.array([-1000, -1, 0, 127, 128, 255, 1000, 100000], type=pa.int32()),
    }),
    int_past_path,
    compression=None,
)
annotate_element_at_path_as_int(int_past_path, ['i8'], bit_width=8, is_signed=True)
annotate_element_at_path_as_int(int_past_path, ['i16'], bit_width=16, is_signed=True)
annotate_element_at_path_as_int(int_past_path, ['u8'], bit_width=8, is_signed=False)
print(f"\nGenerated {int_past_path}: INT(8) / INT(16) columns storing values past their annotation")

# Row 0 stores a value its annotation does not admit in each annotated column: an INT(8) of 300,
# a UINT(8) whose INT32 is -1 (4294967295 unsigned) and a TIME(MILLIS) of a full day. Row 1 keeps
# to every annotation. The CLI's viewing commands render the first as markers, convert refuses it.
undecodable_path = 'core/src/test/resources/undecodable_values.parquet'
pq.write_table(
    pa.table({
        'id': pa.array([1, 2], type=pa.int32()),
        'i8': pa.array([300, 5], type=pa.int32()),
        'u8': pa.array([-1, 7], type=pa.int32()),
        't': pa.array([86_400_000, 1_000], type=pa.time32('ms')),
    }),
    undecodable_path,
    compression=None,
)
annotate_element_at_path_as_int(undecodable_path, ['i8'], bit_width=8, is_signed=True)
annotate_element_at_path_as_int(undecodable_path, ['u8'], bit_width=8, is_signed=False)
print(f"\nGenerated {undecodable_path}: a row of values past their annotation, and one within it")

# The same refusals inside nested values: a struct field, a list element, a map key and value, and
# a shredded Variant whose INT(8) typed_value holds 300. Row 0 stores the values the annotations
# do not admit, row 1 values within them.
undecodable_nested_path = 'core/src/test/resources/undecodable_nested_values.parquet'
pq.write_table(
    pa.table({
        'id': pa.array([1, 2], type=pa.int32()),
        's': pa.array([{'i8': 300}, {'i8': 5}], type=pa.struct([pa.field('i8', pa.int32())])),
        # The refused element is the fourth, past the three a dive preview cell shows
        'l': pa.array([[1, 2, 3, 300], [5]], type=pa.list_(pa.int32())),
        'm': pa.array([[(300, 86_400_000)], [(5, 1_000)]], type=pa.map_(pa.int32(), pa.time32('ms'))),
        'var': pa.array([
            {'metadata': _empty_metadata, 'value': None, 'typed_value': 300},
            {'metadata': _empty_metadata, 'value': None, 'typed_value': 5},
        ], type=pa.struct([
            pa.field('metadata', pa.binary(), False),
            pa.field('value', pa.binary(), True),
            pa.field('typed_value', pa.int32(), True),
        ])),
    }),
    undecodable_nested_path,
    compression=None,
)
annotate_element_at_path_as_int(undecodable_nested_path, ['s', 'i8'], bit_width=8, is_signed=True)
annotate_element_at_path_as_int(undecodable_nested_path, ['l', 'list', 'element'], bit_width=8, is_signed=True)
annotate_element_at_path_as_int(undecodable_nested_path, ['m', 'key_value', 'key'], bit_width=8, is_signed=True)
annotate_element_at_path_as_int(undecodable_nested_path, ['var', 'typed_value'], bit_width=8, is_signed=True)
annotate_group_as_variant(undecodable_nested_path, 'var')
print(f"\nGenerated {undecodable_nested_path}: values past their annotation inside a struct, list, map and Variant")

# A dictionary-encoded column whose values matching `== 'zzzz'` sit in the last pages of a chunk
# with more than 1 MiB of data pages between them and the dictionary page. A page-pruned read of
# it must fetch the dictionary page and the tail pages, not the span in between (#1037).
dict_tail_path = 'core/src/test/resources/dictionary_tail_match.parquet'
dict_tail_rows = 1_300_000
dict_tail_matches = 1_000
pq.write_table(
    pa.table({
        'category': pa.array(
            [f'v{(i * 2654435761) % 251:03d}' for i in range(dict_tail_rows - dict_tail_matches)]
            + ['zzzz'] * dict_tail_matches,
            type=pa.string()),
    }),
    dict_tail_path,
    row_group_size=dict_tail_rows,
    use_dictionary=['category'],
    compression=None,
    data_page_version='1.0',
    data_page_size=64 * 1024,
    write_page_index=True,
)
print(f"\nGenerated {dict_tail_path}: {dict_tail_rows} rows, dictionary-encoded, {dict_tail_matches} tail rows 'zzzz'")

print("\nGenerated predicate/*.parquet:")
print(f"  - predicate_{{single,multi,dict,bloom}}.parquet: {PRED_ROWS} rows, one column per predicate literal type")
print(f"  - predicate_nested_{{single,multi}}.parquet: {PRED_ROWS} rows, struct with a nullable leaf, and a list")
print(f"  - predicate_opaque_{{single,dict,bloom}}.parquet: {PRED_ROWS} rows, BSON, INTERVAL, BYTE_ARRAY DECIMAL, NULL and GEOMETRY")
print(f"  - predicate_int96_{{single,multi,dict}}.parquet: {PRED_ROWS} rows, INT96 timestamps, one non-canonical")
print(f"  - predicate_ts12_{{single,multi,dict,bloom,pages}}.parquet: {PRED_ROWS} rows, FIXED_LEN_BYTE_ARRAY(12) timestamps")

# Twelve row groups of 400 rows over twenty INT64 columns, pages of 100 rows, with a page index.
# `c00` counts 0..399 within every row group, so `c00 < 100` keeps the first page of each and
# every row group's page index is consulted. Twenty columns stride one column's index slices
# through each block, as a wide schema does (#708).
index_windows_path = 'core/src/test/resources/page_index_windows.parquet'
index_windows_rgs = 12
index_windows_rg_rows = 400
pq.write_table(
    pa.table({
        f'c{c:02d}': pa.array(
            [(i % index_windows_rg_rows) if c == 0 else i * 20 + c
             for i in range(index_windows_rgs * index_windows_rg_rows)],
            type=pa.int64())
        for c in range(20)
    }),
    index_windows_path,
    row_group_size=index_windows_rg_rows,
    use_dictionary=False,
    compression=None,
    data_page_version='1.0',
    write_batch_size=100,
    data_page_size=1,
    write_page_index=True,
)
print(f"\nGenerated {index_windows_path}: {index_windows_rgs} row groups x {index_windows_rg_rows} rows, 20 INT64 columns, pages of 100 rows, page index")

# Dictionary fallback part-way through a chunk: one row group whose string column
# starts with a few repeated values (dictionary-encoded pages) and then turns to
# distinct ones, so the dictionary outgrows its page size limit and the remaining
# data pages go out PLAIN. A column reader exposes dictionary ids only for batches
# whose every value came from the dictionary.
FALLBACK_REPEATED_ROWS = 2000
FALLBACK_DISTINCT_ROWS = 2000
fallback_labels = (
    [['alpha', 'bravo', 'charlie'][i % 3] for i in range(FALLBACK_REPEATED_ROWS)]
    + [f'distinct-{i:06d}' for i in range(FALLBACK_DISTINCT_ROWS)]
)
pq.write_table(
    pa.table({'label': fallback_labels}),
    'core/src/test/resources/dict_plain_fallback.parquet',
    use_dictionary=True,
    compression='none',
    data_page_version='1.0',
    dictionary_pagesize_limit=1024,
    write_batch_size=500,
    data_page_size=1,
)
print("\nGenerated dict_plain_fallback.parquet:")
print(f"  - {FALLBACK_REPEATED_ROWS + FALLBACK_DISTINCT_ROWS} rows, label: dictionary pages, then PLAIN once the dictionary outgrows 1 KiB")

# The same fallback over an optional column with nulls, on page edges and inside
# pages, beside a required INT64 column, so a batch mixes dictionary ids, plain
# values and nulls across pages of both encodings.
FALLBACK_NULLS_ROWS = 4000
fallback_null_labels = [
    None if i % 7 == 3 or i % 300 in (0, 299)
    else (['alpha', 'bravo', 'charlie'][i % 3] if i < 2000 else f'distinct-{i:06d}')
    for i in range(FALLBACK_NULLS_ROWS)
]
pq.write_table(
    pa.table({
        'label': pa.array(fallback_null_labels, type=pa.string()),
        'id': pa.array(range(FALLBACK_NULLS_ROWS), type=pa.int64()),
    }, schema=pa.schema([
        pa.field('label', pa.string(), nullable=True),
        pa.field('id', pa.int64(), nullable=False),
    ])),
    'core/src/test/resources/dict_plain_fallback_nulls.parquet',
    use_dictionary=['label'],
    compression='none',
    data_page_version='1.0',
    dictionary_pagesize_limit=1024,
    write_batch_size=300,
    data_page_size=1,
)
print("\nGenerated dict_plain_fallback_nulls.parquet:")
print(f"  - {FALLBACK_NULLS_ROWS} rows, label (optional): dictionary pages, then PLAIN once the dictionary outgrows 1 KiB; nulls on page edges and every 7th row; id: INT64")

# The fallback on a repeated leaf: `labels` holds two optional strings per row, three
# repeated values over the first 1,500 rows (dictionary pages) and distinct ones after (PLAIN
# pages); pages hold 150 rows, both elements are null on each page's first row and the first
# one every fifth row. A batch then mixes entry ids, plain values and nulls across pages of
# both encodings.
FALLBACK_NESTED_ROWS = 3000
def _fallback_nested_label(row, element):
    if row % 150 == 0 or (element == 0 and row % 5 == 2):
        return None
    return ['alpha', 'bravo', 'charlie'][(row + element) % 3] if row < 1500 else f'distinct-{row:06d}-{element}'
pq.write_table(
    pa.table({
        'labels': pa.array([[_fallback_nested_label(i, e) for e in range(2)] for i in range(FALLBACK_NESTED_ROWS)],
                           type=pa.list_(pa.string())),
        'id': pa.array(range(FALLBACK_NESTED_ROWS), type=pa.int64()),
    }, schema=pa.schema([
        pa.field('labels', pa.list_(pa.string()), nullable=False),
        pa.field('id', pa.int64(), nullable=False),
    ])),
    'core/src/test/resources/dict_plain_fallback_nested.parquet',
    use_dictionary=['labels.list.element'],
    compression='none',
    data_page_version='1.0',
    dictionary_pagesize_limit=1024,
    write_batch_size=300,
    data_page_size=1,
)
print("\nGenerated dict_plain_fallback_nested.parquet:")
print(f"  - {FALLBACK_NESTED_ROWS} rows, labels: list<string> of two, dictionary pages, then PLAIN once the dictionary outgrows 1 KiB; nulls on page edges and every 5th row; id: INT64")

# The fallback on a repeated leaf whose lists may be null or empty: `labels` as in
# dict_plain_fallback_nested.parquet, but a row's list is null every 11th row and on each page's
# last row, and empty every 13th row and on each page's second row. A batch then mixes entry ids,
# plain values, null elements and positions of null and empty lists across pages of both
# encodings.
def _fallback_phantom_labels(row):
    if row % 11 == 3 or row % 150 == 149:
        return None
    if row % 13 == 4 or row % 150 == 1:
        return []
    return [_fallback_nested_label(row, e) for e in range(2)]
pq.write_table(
    pa.table({
        'labels': pa.array([_fallback_phantom_labels(i) for i in range(FALLBACK_NESTED_ROWS)],
                           type=pa.list_(pa.string())),
        'id': pa.array(range(FALLBACK_NESTED_ROWS), type=pa.int64()),
    }, schema=pa.schema([
        pa.field('labels', pa.list_(pa.string()), nullable=True),
        pa.field('id', pa.int64(), nullable=False),
    ])),
    'core/src/test/resources/dict_plain_fallback_nested_phantoms.parquet',
    use_dictionary=['labels.list.element'],
    compression='none',
    data_page_version='1.0',
    dictionary_pagesize_limit=1024,
    write_batch_size=300,
    data_page_size=1,
)
print("\nGenerated dict_plain_fallback_nested_phantoms.parquet:")
print(f"  - {FALLBACK_NESTED_ROWS} rows, labels: as dict_plain_fallback_nested.parquet, with null and empty lists every 11th/13th row and on page edges; id: INT64")

# Dictionary-encoded INT96 timestamps: a few distinct instants repeated, written in
# the legacy INT96 form, so a column reader exposes dictionary ids for an INT96 column.
INT96_DICT_ROWS = 300
int96_dict_instants = [
    datetime(2024, 1, 1, 12, 0, 0),
    datetime(2024, 6, 15, 8, 30, 0),
    datetime(2025, 3, 3, 23, 59, 59),
]
pq.write_table(
    pa.table({'ts': pa.array([int96_dict_instants[i % 3] for i in range(INT96_DICT_ROWS)],
                             type=pa.timestamp('ns'))}),
    'core/src/test/resources/dict_int96.parquet',
    use_dictionary=True,
    use_deprecated_int96_timestamps=True,
    compression='none',
    data_page_version='1.0',
)
print("\nGenerated dict_int96.parquet:")
print(f"  - {INT96_DICT_ROWS} rows, ts: INT96 timestamps from three distinct instants, dictionary-encoded")

# One row group whose filter column 'id' has a Page Index while 'value' and 'tags' have none.
# 'id' holds 0-49 in its first 50-row page and 100-149 in its second, so the row-group
# statistics (0-149) admit `id = 75` while the Column Index rules out both pages, leaving no row
# ranges at all. 'value' is flat and leaves the mask gate open; 'tags' is nested with v1 pages
# and closes it.
_empty_ranges_schema = pa.schema([
    ('value', pa.int32(), False),
    ('id', pa.int32(), False),
    ('tags', pa.list_(pa.field('element', pa.int32(), False)), False),
])
_empty_ranges_path = 'core/src/test/resources/page_index_empty_ranges_unindexed_column.parquet'
pq.write_table(
    pa.table({
        'value': list(range(100)),
        'id': list(range(50)) + list(range(100, 150)),
        'tags': [[i, i] for i in range(100)],
    }, schema=_empty_ranges_schema),
    _empty_ranges_path,
    use_dictionary=False,
    compression='NONE',
    data_page_version='1.0',
    max_rows_per_page=50,
    row_group_size=100,
    write_statistics=True,
    write_page_index=True,
)
drop_page_index(_empty_ranges_path, 'value')
drop_page_index(_empty_ranges_path, 'tags.list.element')
print("\nGenerated page_index_empty_ranges_unindexed_column.parquet:")
print("  - 100 rows, 1 row group; id: Page Index, pages 0-49 and 100-149")
print("  - value (flat) and tags (nested, v1 pages): no Page Index")

# ===== Snappy page whose header understates its stream =====
# The first data page header's uncompressed_page_size is patched from 160000 to 80000 (both a
# three-byte varint, so the header keeps its length); the page's Snappy stream still holds
# 160000 bytes. Read from a mapped file, the page goes through the direct-buffer decompress path.
_snappy_understated_path = 'core/src/test/resources/snappy_understated_page_size.parquet'
pq.write_table(
    pa.table({'id': pa.array(range(20_000), pa.int64())},
             schema=pa.schema([pa.field('id', pa.int64(), False)])),
    _snappy_understated_path,
    use_dictionary=False,
    compression='snappy',
    data_page_version='1.0',
    write_statistics=False,
)
_offset = pq.ParquetFile(_snappy_understated_path).metadata.row_group(0).column(0).data_page_offset
with open(_snappy_understated_path, 'r+b') as f:
    f.seek(_offset)
    # field 1 (type, i32) = DATA_PAGE, then field 2 (uncompressed_page_size, i32)
    assert f.read(3) == b'\x15\x00\x15'
    _actual = _write_zigzag(160_000)
    assert f.read(len(_actual)) == _actual
    _understated = _write_zigzag(80_000)
    assert len(_understated) == len(_actual)
    f.seek(_offset + 3)
    f.write(_understated)
print("\nGenerated snappy_understated_page_size.parquet:")
print("  - 20000 INT64 rows, SNAPPY, one data page declaring 80000 of its 160000 uncompressed bytes")

# ===== A file whose only row group holds no rows =====
# PyArrow writes an empty table as one row group of 0 rows (Hardwood's writer writes none).
pq.write_table(
    pa.table({'id': pa.array([], pa.int64())}, schema=pa.schema([pa.field('id', pa.int64(), False)])),
    'core/src/test/resources/empty_row_group.parquet',
)
print("\nGenerated empty_row_group.parquet:")
print("  - one required INT64 column 'id', one row group of 0 rows")

# ===== A struct whose sibling fields share a name =====
# Parquet does not forbid two siblings of one name, and PyArrow writes them. The two `v` fields
# differ in type and repetition, so a reader that resolves either by name shows the other's
# value, type or levels; `w` sits behind them so a projection of it alone moves it to field 0.
_dup_mixed = pa.struct([pa.field('v', pa.int32(), False),
                        pa.field('v', pa.string(), True),
                        pa.field('w', pa.date32(), False)])
pq.write_table(
    pa.Table.from_arrays(
        [pa.StructArray.from_arrays([pa.array([3, 4], pa.int32()),
                                     pa.array(['a', None], pa.string()),
                                     pa.array([date(2024, 1, 2), date(2024, 3, 4)], pa.date32())],
                                    fields=list(_dup_mixed))],
        schema=pa.schema([pa.field('s', _dup_mixed, False)])),
    'core/src/test/resources/duplicate_struct_field_names.parquet',
)
print("\nGenerated duplicate_struct_field_names.parquet:")
print("  - a required struct 's' of a required INT32 'v' (3, 4), an optional STRING 'v' ('a', null)")
print("    and a required DATE 'w' (2024-01-02, 2024-03-04)")

# Two top-level columns of one name, read by the flat row reader.
pq.write_table(
    pa.Table.from_arrays([pa.array([1, 2], pa.int64()), pa.array([10, 20], pa.int64())],
                         schema=pa.schema([pa.field('id', pa.int64(), False),
                                           pa.field('id', pa.int64(), False)])),
    'core/src/test/resources/duplicate_top_level_columns.parquet',
)
print("\nGenerated duplicate_top_level_columns.parquet:")
print("  - two required INT64 columns both named 'id': 1, 2 and 10, 20")

# Two top-level structs of one name, the second holding a nested struct 'g': the path 't.g.b'
# names one column, but a walk to it by name passes the ambiguous 't'.
_t_first = pa.struct([pa.field('a', pa.int32(), False)])
_t_second = pa.struct([pa.field('g', pa.struct([pa.field('b', pa.int32(), True)]), True)])
pq.write_table(
    pa.Table.from_arrays(
        [pa.array([1, 2, 3], pa.int64()),
         pa.array([{'a': 1}, {'a': 2}, None], _t_first),
         pa.array([{'g': {'b': 5}}, {'g': None}, None], _t_second)],
        schema=pa.schema([pa.field('id', pa.int64(), False),
                          pa.field('t', _t_first, True),
                          pa.field('t', _t_second, True)])),
    'core/src/test/resources/duplicate_top_level_structs.parquet',
)
print("\nGenerated duplicate_top_level_structs.parquet:")
print("  - INT64 'id' (1, 2, 3), struct 't' {a} ({1}, {2}, null) and struct 't' {g {b}}")
print("    ({g: {b: 5}}, {g: null}, null)")

# ===== Field ids on every field =====
# PyArrow writes a field's `PARQUET:field_id` metadata as the schema element's field_id. Every
# user-declared field carries one: the primitive columns, the struct and its children, the list
# and its element, the map and its key and value. The root and the synthetic `list` and
# `key_value` groups carry none.
def _with_id(name, type_, field_id, nullable=True):
    return pa.field(name, type_, nullable, metadata={b'PARQUET:field_id': str(field_id).encode()})

_field_ids_schema = pa.schema([
    _with_id('id', pa.int64(), 1, nullable=False),
    _with_id('name', pa.string(), 2),
    _with_id('location', pa.struct([
        _with_id('lat', pa.float64(), 4, nullable=False),
        _with_id('lon', pa.float64(), 5, nullable=False),
    ]), 3),
    _with_id('tags', pa.list_(_with_id('element', pa.string(), 7, nullable=False)), 6),
    _with_id('props', pa.map_(_with_id('key', pa.string(), 9, nullable=False),
                              _with_id('value', pa.int64(), 10)), 8),
])
pq.write_table(
    pa.table({
        'id': [1, 2],
        'name': ['a', None],
        'location': [{'lat': 1.0, 'lon': 2.0}, None],
        'tags': [['x', 'y'], None],
        'props': [[('k', 1)], None],
    }, schema=_field_ids_schema),
    'core/src/test/resources/field_ids_test.parquet',
)
print("\nGenerated field_ids_test.parquet:")
print("  - field ids 1-10 on every declared field; none on the root, list and key_value groups")

# The fixture of the CLI release smoke test (tools/release/cli-smoke-test.sh), which
# checks its row count, row groups, schema and the first and last rows.
smoke_rows = 100
smoke_table = pa.table({
    "id": pa.array(range(smoke_rows), pa.int64()),
    "station": pa.array([f"station-{i % 7}" for i in range(smoke_rows)], pa.string()),
    "distance": pa.array([i * 0.25 for i in range(smoke_rows)], pa.float64()),
    "pickup": pa.array([datetime(2026, 1, 1) + timedelta(minutes=i) for i in range(smoke_rows)], pa.timestamp("us")),
})
pq.write_table(smoke_table, 'tools/release/smoke-test/smoke.parquet', compression='zstd', row_group_size=50)
print("\nGenerated tools/release/smoke-test/smoke.parquet")

# MAPs whose key is a group: a struct, a LIST, a LIST key with a LIST value, MAPs with a LIST key
# inside a LIST, a struct key whose first field is a LIST, and a FINITE_VECTOR key.
group_key_map_path = 'core/src/test/resources/map_group_keys_test.parquet'
pq.write_table(pa.table({
    'id': [0, 1, 2, 3],
    'struct_keyed': [[({'a': 1, 'b': 2}, 'x'), ({'a': 3, 'b': 4}, 'y')], [({'a': 5, 'b': 6}, 'z')], [], None],
    'list_keyed': [[([1, 2, 9], 'x'), ([3], 'y')], [([5, 6], 'z')], [], None],
    'list_keyed_list_valued': [[([1, 2], [10, 20, 30]), ([3], None)], [([4, 5, 6], [40])], [], None],
    'listed_list_keyed': [[[([1, 2], 'x'), ([3], 'y')], [], None], [[([4], 'z')]], [], None],
    'struct_list_keyed': [[({'a': [1, 2], 'b': 1}, 'x'), ({'a': [], 'b': 2}, 'y')],
                          [({'a': None, 'b': 3}, 'z')], [], None],
    'vector_keyed': [[([1.0, 2.0], 1.0), ([3.0, 4.0], 2.0)], [([5.0, 6.0], 3.0)], [], None],
}, schema=pa.schema([
    ('id', pa.int32(), False),
    ('struct_keyed', pa.map_(pa.struct([pa.field('a', pa.int32(), nullable=False),
                                        pa.field('b', pa.int32(), nullable=False)]), pa.string())),
    ('list_keyed', pa.map_(pa.list_(pa.int64()), pa.string())),
    ('list_keyed_list_valued', pa.map_(pa.list_(pa.int64()), pa.list_(pa.int64()))),
    ('listed_list_keyed', pa.list_(pa.map_(pa.list_(pa.int64()), pa.string()))),
    ('struct_list_keyed', pa.map_(pa.struct([pa.field('a', pa.list_(pa.int64())),
                                             pa.field('b', pa.int32(), nullable=False)]), pa.string())),
    ('vector_keyed', pa.map_(pa.list_(pa.field('element', pa.float32(), nullable=False)), pa.float64())),
])), group_key_map_path)
annotate_group_at_path_as_finite_vector(group_key_map_path, ['vector_keyed', 'key_value', 'key'], 2)
print("\nGenerated map_group_keys_test.parquet:")
print("  - MAPs keyed by a struct, a LIST, a LIST with a LIST value, a LIST inside a LIST of maps,")
print("    a struct whose first field is a LIST, and a FINITE_VECTOR(2); each with an empty and a null map")

# FINITE_VECTOR (parquet-format GH-430): PyArrow writes the three-level LIST structure, and the
# footer is stamped with the union member beside the LIST converted type. The valid fixture holds
# a nullable vector, a required one, and nullable vectors as list elements; the others each break
# the declared length in one way.
FINITE_VECTOR_ROWS = 20


def finite_vector_pairs(i):
    if i % 7 == 2:
        return None
    if i % 7 == 4:
        return []
    if i % 7 == 5:
        return [None, [1.0, 2.0]]
    return [[float(i), 1.0], [2.0, float(i)]]


finite_vector_schema = pa.schema([
    ('id', pa.int32(), False),
    ('embedding', pa.list_(pa.field('element', pa.float32(), nullable=False))),
    ('counts', pa.list_(pa.field('element', pa.int64(), nullable=False)), False),
    ('pairs', pa.list_(pa.field('element', pa.list_(pa.field('element', pa.float64(), nullable=False))))),
])
finite_vector_table = pa.table({
    'id': list(range(FINITE_VECTOR_ROWS)),
    'embedding': [None if i % 5 == 3 else [float(i), i + 0.5, i + 0.25] for i in range(FINITE_VECTOR_ROWS)],
    'counts': [[i, -i] for i in range(FINITE_VECTOR_ROWS)],
    'pairs': [finite_vector_pairs(i) for i in range(FINITE_VECTOR_ROWS)],
}, schema=finite_vector_schema)
finite_vector_as_list_path = 'core/src/test/resources/finite_vector_as_list.parquet'
pq.write_table(finite_vector_table, finite_vector_as_list_path)
finite_vector_path = 'core/src/test/resources/finite_vector.parquet'
pq.write_table(finite_vector_table, finite_vector_path)
annotate_group_at_path_as_finite_vector(finite_vector_path, ['embedding'], 3)
annotate_group_at_path_as_finite_vector(finite_vector_path, ['counts'], 2)
annotate_group_at_path_as_finite_vector(finite_vector_path, ['pairs', 'list', 'element'], 2)
print("\nGenerated finite_vector.parquet and finite_vector_as_list.parquet:")
print("  - embedding FINITE_VECTOR(3) of float, null every 5th row; counts FINITE_VECTOR(2) of int64, required;")
print("    pairs a list of FINITE_VECTOR(2) of double; the _as_list file holds the same data as plain LISTs")


def write_finite_vector(path, rows, num_elements, element_type=pa.float32(), nullable=True):
    schema = pa.schema([('vector', pa.list_(pa.field('element', element_type, nullable=False)), nullable)])
    pq.write_table(pa.table({'vector': rows}, schema=schema), path, use_dictionary=False,
                   compression='NONE', data_page_version='1.0', write_statistics=False,
                   write_page_index=False)
    annotate_group_at_path_as_finite_vector(path, ['vector'], num_elements)


write_finite_vector('core/src/test/resources/finite_vector_wrong_length.parquet',
                    [[1.0, 2.0, 3.0], None, [4.0, 5.0], [6.0, 7.0, 8.0]], 3)
write_finite_vector('core/src/test/resources/finite_vector_empty.parquet',
                    [[1.0, 2.0], [], [3.0, 4.0]], 2)
write_finite_vector('core/src/test/resources/finite_vector_uniform_wrong_length.parquet',
                    [[float(i), float(i)] for i in range(64)], 3, nullable=False)
print("\nGenerated finite_vector_wrong_length.parquet, finite_vector_empty.parquet and"
      " finite_vector_uniform_wrong_length.parquet:")
print("  - FINITE_VECTOR(3) whose third row holds 2 elements; FINITE_VECTOR(2) whose second row is empty;")
print("    FINITE_VECTOR(3) whose every row holds 2 elements, the shape the fixed-size-list fast path reads")

spanning_path = 'core/src/test/resources/finite_vector_spanning_pages.parquet'
write_finite_vector(spanning_path,
                    [None if i % 6 == 1 else [float(i * 5 + j) for j in range(5)] for i in range(24)], 5)
recut_v1_pages(spanning_path, 'vector.list.element', max_rep=1, max_def=2, levels_per_page=3)
spanning_wrong_path = 'core/src/test/resources/finite_vector_spanning_pages_wrong_length.parquet'
write_finite_vector(spanning_wrong_path,
                    [[float(i * 5 + j) for j in range(6 if i == 3 else 5)] for i in range(24)], 5)
recut_v1_pages(spanning_wrong_path, 'vector.list.element', max_rep=1, max_def=2, levels_per_page=3)
print("\nGenerated finite_vector_spanning_pages.parquet and finite_vector_spanning_pages_wrong_length.parquet:")
print("  - FINITE_VECTOR(5) cut into V1 pages of 3 level positions, so vectors span pages;")
print("    the second holds one vector of 6 elements")

# Wrong lengths below the top level: vectors as list elements, where a vector starts at repetition
# level 1, and a vector inside an optional struct, whose null rows sit below the vector's own level.
nested_vector_schema = pa.schema([
    ('pairs', pa.list_(pa.field('element', pa.list_(pa.field('element', pa.float64(), nullable=False))))),
])
for name, rows in [
    ('finite_vector_nested_wrong_length', [[[1.0, 2.0]], None, [[3.0, 4.0], None, [5.0, 6.0, 7.0]]]),
    ('finite_vector_nested_empty', [[[1.0, 2.0]], [], [[3.0, 4.0], []]]),
]:
    nested_path = f'core/src/test/resources/{name}.parquet'
    pq.write_table(pa.table({'pairs': rows}, schema=nested_vector_schema), nested_path)
    annotate_group_at_path_as_finite_vector(nested_path, ['pairs', 'list', 'element'], 2)
struct_vector_schema = pa.schema([
    ('s', pa.struct([('v', pa.list_(pa.field('element', pa.int32(), nullable=False)), False)])),
])
struct_vector_path = 'core/src/test/resources/finite_vector_in_struct_wrong_length.parquet'
pq.write_table(pa.table({'s': [{'v': [1, 2]}, None, {'v': [3]}]}, schema=struct_vector_schema),
               struct_vector_path)
annotate_group_at_path_as_finite_vector(struct_vector_path, ['s', 'v'], 2)
print("\nGenerated finite_vector_nested_wrong_length.parquet, finite_vector_nested_empty.parquet and"
      " finite_vector_in_struct_wrong_length.parquet:")
print("  - lists of FINITE_VECTOR(2) holding a vector of 3 elements, and an empty vector;")
print("    a FINITE_VECTOR(2) in an optional struct, null in the second row, of 1 element in the third")

# FINITE_VECTOR groups the format does not define, beside a valid one. The reader drops their
# annotation and reads these as lists: one whose element is optional, one whose element is a string,
# one of structs, one whose FLOAT16 element is three bytes wide, one whose INT32 element carries
# INT(64) (judged before the element's annotation is dropped, so the vector goes with it), and one
# with an optional element whose footer leaves out the LIST converted type. A struct annotated
# FINITE_VECTOR reads as a struct.
malformed_vector_schema = pa.schema([
    ('id', pa.int32(), False),
    ('optional_element', pa.list_(pa.field('element', pa.float32(), nullable=True))),
    ('strings', pa.list_(pa.field('element', pa.string(), nullable=False))),
    ('structs', pa.list_(pa.field('element', pa.struct([('x', pa.float32(), False)]), nullable=False))),
    ('halves', pa.list_(pa.field('element', pa.binary(3), nullable=False))),
    ('wide_ints', pa.list_(pa.field('element', pa.int32(), nullable=False))),
    ('unlisted', pa.list_(pa.field('element', pa.float32(), nullable=True))),
    ('pair', pa.struct([('a', pa.float32(), False), ('b', pa.float32(), False)])),
    ('embedding', pa.list_(pa.field('element', pa.float32(), nullable=False))),
])
malformed_vector_path = 'core/src/test/resources/finite_vector_malformed.parquet'
pq.write_table(pa.table({
    'id': [0, 1, 2],
    'optional_element': [[1.0, None], None, [2.0, 3.0]],
    'strings': [['a', 'b'], ['c', 'd'], None],
    'structs': [[{'x': 1.0}, {'x': 2.0}], None, [{'x': 3.0}, {'x': 4.0}]],
    'halves': [[b'abc', b'def'], [b'ghi', b'jkl'], None],
    'wide_ints': [[1, 2], [3, 4], [5, 6]],
    'unlisted': [[1.0, None], None, [3.0, 4.0]],
    'pair': [{'a': 1.0, 'b': 2.0}, None, {'a': 3.0, 'b': 4.0}],
    'embedding': [[1.0, 2.0], [3.0, 4.0], [5.0, 6.0]],
}, schema=malformed_vector_schema), malformed_vector_path)
for column in ['optional_element', 'strings', 'structs', 'halves', 'wide_ints', 'pair', 'embedding']:
    annotate_group_at_path_as_finite_vector(malformed_vector_path, [column], 2)
annotate_element_at_path_as_float16(malformed_vector_path, ['halves', 'list', 'element'])
annotate_element_at_path_as_int(malformed_vector_path, ['wide_ints', 'list', 'element'], bit_width=64, is_signed=True)
annotate_group_at_path_as_finite_vector(malformed_vector_path, ['unlisted'], 2, converted_type=False)
print("\nGenerated finite_vector_malformed.parquet:")
print("  - FINITE_VECTOR(2) groups with an optional float element, a string element, struct elements,")
print("    a three-byte FLOAT16 element, an INT32 element annotated INT(64), an optional element and no LIST converted type, a struct, and a valid one")

# A FINITE_VECTOR group as the value of each entry of a MAP.
map_value_vector_path = 'core/src/test/resources/finite_vector_map_value.parquet'
pq.write_table(pa.table({
    'id': [0, 1, 2],
    'vectors': [[('x', [1.0, 2.0]), ('y', None)], [], None],
}, schema=pa.schema([('id', pa.int32(), False),
                     ('vectors', pa.map_(pa.string(), pa.list_(pa.field('element', pa.float32(), nullable=False))))])),
    map_value_vector_path)
annotate_group_at_path_as_finite_vector(map_value_vector_path, ['vectors', 'key_value', 'value'], 2)
print("\nGenerated finite_vector_map_value.parquet:")
print("  - a MAP of string to FINITE_VECTOR(2) of float, with a null value, an empty map and a null map")

# ============================================================================
# Sibling columns that disagree on the structure of the list they lie below
# ============================================================================

# `pairs: list<struct<x: int, y: int>>`, in which `x` and `y` hold the same number of values and
# records but split them into elements differently: row 0 holds two elements by `x` and one by
# `y`. A reader takes a list's structure from one column and its leaves from all of them, so
# the file is malformed. Written as two lists of the same levels, `x: list<int>` and
# `y: list<int>`, whose footer then names them leaves of one list of structs.
sibling_base_path = '/tmp/_sibling_base.parquet'
pq.write_table(pa.table({
    'x': [[1, 2], [3]],
    'y': [[10], [20, 30]],
}, schema=pa.schema([('x', pa.list_(pa.field('element', pa.int32(), nullable=False))),
                     ('y', pa.list_(pa.field('element', pa.int32(), nullable=False)))])),
    sibling_base_path, use_dictionary=False, compression=None, data_page_version='1.0',
    write_statistics=False)
with open(sibling_base_path, 'rb') as f:
    sibling_base = f.read()
sibling_footer_len = struct.unpack('<I', sibling_base[-8:-4])[0]
sibling_pre_footer = sibling_base[:len(sibling_base) - 8 - sibling_footer_len]
sibling_rg = pq.ParquetFile(sibling_base_path).metadata.row_group(0)

fm = _ThriftWriter()
fm.f(1, _T_I32).i32(2)
fm.f(2, _T_LIST).lst(_T_STRUCT, 6)
fm.raw(_schema_elem("schema", num_children=1))
fm.raw(_schema_elem("pairs", rep=1, num_children=1, ct=3))
fm.raw(_schema_elem("list", rep=2, num_children=1))
fm.raw(_schema_elem("element", rep=0, num_children=2))
fm.raw(_schema_elem("x", type_val=1, rep=0))
fm.raw(_schema_elem("y", type_val=1, rep=0))
fm.f(3, _T_I64).i64(2)
fm.f(4, _T_LIST).lst(_T_STRUCT, 1)
rw = _ThriftWriter()
rw.f(1, _T_LIST).lst(_T_STRUCT, 2)
for ci, leaf in enumerate(['x', 'y']):
    col = sibling_rg.column(ci)
    cc = _ThriftWriter()
    cc.f(2, _T_I64).i64(col.file_offset)
    cc.f(3, _T_STRUCT)
    md = _ThriftWriter()
    md.f(1, _T_I32).i32(1)
    md.f(2, _T_LIST).lst(_T_I32, 2).i32(0).i32(3)
    md.f(3, _T_LIST).lst(_T_BIN, 4).s('pairs').s('list').s('element').s(leaf)
    md.f(4, _T_I32).i32(0)
    md.f(5, _T_I64).i64(col.num_values)
    md.f(6, _T_I64).i64(col.total_uncompressed_size)
    md.f(7, _T_I64).i64(col.total_compressed_size)
    md.f(9, _T_I64).i64(col.data_page_offset)
    md.end()
    cc.raw(md.out()).end()
    rw.raw(cc.out())
rw.f(2, _T_I64).i64(sibling_rg.total_byte_size)
rw.f(3, _T_I64).i64(sibling_rg.num_rows)
rw.end()
fm.raw(rw.out())
fm.f(6, _T_BIN).s("hardwood-test-datagen")
fm.end()
sibling_footer = fm.out()
with open('core/src/test/resources/list_siblings_disagree.parquet', 'wb') as f:
    f.write(sibling_pre_footer + sibling_footer + struct.pack('<I', len(sibling_footer)) + b'PAR1')
print("\nGenerated list_siblings_disagree.parquet:")
print("  - list<struct<x, y>> whose x and y split the same values into elements differently")

# The same for a map: `m: map<string, int>`, whose key and value columns hold the same number of
# entries and records but split them into rows differently, row 0 holding two entries by its keys
# and one by its values. Written as `x: list<string>` and `y: list<int>` of the levels a map's key
# and optional value have.
map_sibling_base_path = '/tmp/_map_sibling_base.parquet'
pq.write_table(pa.table({
    'x': [['a', 'b'], ['c']],
    'y': [[1], [2, 3]],
}, schema=pa.schema([('x', pa.list_(pa.field('element', pa.string(), nullable=False))),
                     ('y', pa.list_(pa.field('element', pa.int32(), nullable=True)))])),
    map_sibling_base_path, use_dictionary=False, compression=None, data_page_version='1.0',
    write_statistics=False)
with open(map_sibling_base_path, 'rb') as f:
    map_sibling_base = f.read()
map_sibling_footer_len = struct.unpack('<I', map_sibling_base[-8:-4])[0]
map_sibling_pre_footer = map_sibling_base[:len(map_sibling_base) - 8 - map_sibling_footer_len]
map_sibling_rg = pq.ParquetFile(map_sibling_base_path).metadata.row_group(0)

fm = _ThriftWriter()
fm.f(1, _T_I32).i32(2)
fm.f(2, _T_LIST).lst(_T_STRUCT, 5)
fm.raw(_schema_elem("schema", num_children=1))
fm.raw(_schema_elem("m", rep=1, num_children=1, ct=1))
fm.raw(_schema_elem("key_value", rep=2, num_children=2))
fm.raw(_schema_elem("key", type_val=6, rep=0, ct=0))
fm.raw(_schema_elem("value", type_val=1, rep=1))
fm.f(3, _T_I64).i64(2)
fm.f(4, _T_LIST).lst(_T_STRUCT, 1)
rw = _ThriftWriter()
rw.f(1, _T_LIST).lst(_T_STRUCT, 2)
for ci, (leaf, physical) in enumerate([('key', 6), ('value', 1)]):
    col = map_sibling_rg.column(ci)
    cc = _ThriftWriter()
    cc.f(2, _T_I64).i64(col.file_offset)
    cc.f(3, _T_STRUCT)
    md = _ThriftWriter()
    md.f(1, _T_I32).i32(physical)
    md.f(2, _T_LIST).lst(_T_I32, 2).i32(0).i32(3)
    md.f(3, _T_LIST).lst(_T_BIN, 3).s('m').s('key_value').s(leaf)
    md.f(4, _T_I32).i32(0)
    md.f(5, _T_I64).i64(col.num_values)
    md.f(6, _T_I64).i64(col.total_uncompressed_size)
    md.f(7, _T_I64).i64(col.total_compressed_size)
    md.f(9, _T_I64).i64(col.data_page_offset)
    md.end()
    cc.raw(md.out()).end()
    rw.raw(cc.out())
rw.f(2, _T_I64).i64(map_sibling_rg.total_byte_size)
rw.f(3, _T_I64).i64(map_sibling_rg.num_rows)
rw.end()
fm.raw(rw.out())
fm.f(6, _T_BIN).s("hardwood-test-datagen")
fm.end()
map_sibling_footer = fm.out()
with open('core/src/test/resources/map_siblings_disagree.parquet', 'wb') as f:
    f.write(map_sibling_pre_footer + map_sibling_footer + struct.pack('<I', len(map_sibling_footer)) + b'PAR1')
print("\nGenerated map_siblings_disagree.parquet:")
print("  - map<string, int> whose key and value split the same entries into rows differently")
# hardwood-hq/hardwood#2087: nested columns of every layer shape beside a flat `id`, which a
# filter selects scattered records by, for comparing a filtered column read of each nested column
# with its unfiltered read. Lists hold null and empty lists and null elements, structs sit above
# and below lists, and a list is nested in a list; a null test on a list or a map is answered from
# its repeated leaf. Small pages and two row groups give every column many pages, at boundaries the
# columns do not share.
COMPACTION_SHAPES_ROWS = 1000


def _compaction_shape(i, period):
    # null on every `period`th row, empty on the next
    return None if i % period == 0 else [] if i % period == 1 else 'value'


compaction_shapes_schema = pa.schema([
    ('id', pa.int32(), False),
    ('ints', pa.list_(pa.int32())),
    ('flags', pa.list_(pa.bool_())),
    ('strings', pa.list_(pa.string())),
    ('matrix', pa.list_(pa.list_(pa.int64()))),
    ('points', pa.list_(pa.struct([('x', pa.int32()), ('label', pa.string())]))),
    ('attributes', pa.map_(pa.string(), pa.float64())),
    ('outer', pa.struct([('inner', pa.struct([('values', pa.list_(pa.int32()))]))])),
    ('meta', pa.struct([('score', pa.int32())])),
])


def _compaction_ints(i):
    shape = _compaction_shape(i, 7)
    return shape if shape != 'value' else [None if (i + j) % 5 == 0 else i * 10 + j for j in range(i % 4 + 1)]


def _compaction_flags(i):
    shape = _compaction_shape(i, 6)
    return shape if shape != 'value' else [None if (i + j) % 7 == 0 else (i + j) % 3 == 0 for j in range(i % 5 + 1)]


def _compaction_strings(i):
    shape = _compaction_shape(i, 9)
    return shape if shape != 'value' else [None if (i + j) % 4 == 0 else f"s{i}-{j}" for j in range(i % 3 + 1)]


def _compaction_matrix(i):
    shape = _compaction_shape(i, 6)
    if shape != 'value':
        return shape
    return [None if j == 2 and i % 2 == 0 else [i * 100 + j * 10 + k for k in range((i + j) % 3)]
            for j in range(i % 4 + 1)]


def _compaction_points(i):
    shape = _compaction_shape(i, 8)
    if shape != 'value':
        return shape
    return [None if (i + j) % 6 == 0 else {'x': None if j == 1 else i + j, 'label': f"p{i}-{j}"}
            for j in range(i % 3 + 1)]


def _compaction_attributes(i):
    shape = _compaction_shape(i, 5)
    return shape if shape != 'value' else [(f"k{j}", None if (i + j) % 3 == 0 else i + j / 4) for j in range(i % 3 + 1)]


def _compaction_outer(i):
    if i % 11 == 0:
        return None
    if i % 11 == 1:
        return {'inner': None}
    return {'inner': {'values': _compaction_shape(i, 4) if i % 4 < 2 else list(range(i % 5))}}


compaction_shapes_table = pa.table({
    'id': list(range(COMPACTION_SHAPES_ROWS)),
    'ints': [_compaction_ints(i) for i in range(COMPACTION_SHAPES_ROWS)],
    'flags': [_compaction_flags(i) for i in range(COMPACTION_SHAPES_ROWS)],
    'strings': [_compaction_strings(i) for i in range(COMPACTION_SHAPES_ROWS)],
    'matrix': [_compaction_matrix(i) for i in range(COMPACTION_SHAPES_ROWS)],
    'points': [_compaction_points(i) for i in range(COMPACTION_SHAPES_ROWS)],
    'attributes': [_compaction_attributes(i) for i in range(COMPACTION_SHAPES_ROWS)],
    'outer': [_compaction_outer(i) for i in range(COMPACTION_SHAPES_ROWS)],
    'meta': [None if i % 10 == 0 else {'score': (i * 37) % 100} for i in range(COMPACTION_SHAPES_ROWS)],
}, schema=compaction_shapes_schema)
pq.write_table(compaction_shapes_table, 'core/src/test/resources/nested_compaction_shapes.parquet',
               row_group_size=600, data_page_size=256, write_batch_size=16, use_dictionary=['strings'],
               compression=None, data_page_version='2.0')
print("\nGenerated nested_compaction_shapes.parquet:")
print(f"  - {COMPACTION_SHAPES_ROWS} rows in two row groups: id, and lists, a list of lists, a list of structs,")
print("    a map, a list below two structs and a struct leaf, with null and empty lists and null elements,")
print("    in small pages")
