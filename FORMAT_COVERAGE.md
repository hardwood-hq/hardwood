# Parquet Format Coverage

For every struct/union in the Parquet
[`parquet.thrift`](https://github.com/apache/parquet-format/blob/apache-parquet-format-2.14.0/src/main/thrift/parquet.thrift)
metadata definition of parquet-format 2.14.0, this table records whether Hardwood reads the field, whether it
acts on it, and whether it writes it. `FINITE_VECTOR` and `FiniteVectorType` come from the parquet-format
`master` branch and are in no release yet.

It tracks *metadata fields*. Capabilities (types, encodings, codecs, metadata
structures, storage) and whether each is read or written are in
[Format Support](docs/content/reference/format-support.md).

## Legend

**read**

- ✅ **processed**: parsed and used by the reader/decoder/filter pipeline, or surfaced to a user through the CLI / dive.
- 🟡 **read-only**: parsed but with no functional consumer.
- ❌ **skipped**: not read (the reader's `default` branch, or an explicit skip case).

**write**

- ✅ **written**: emitted wherever the field applies, such as `bloom_filter_offset` for a column that has a filter.
- ❌ **not written**: never emitted.

The 🟡-vs-✅ distinction is a maintained judgment (whether a parsed value is
*meaningfully* consumed cannot be derived automatically; for example,
`ColumnMetaData.key_value_metadata` is decoded onto the public metadata records, and
nothing reads it back). Sitting on a public record is not on its own enough for ✅.
The read-vs-skipped axis matches the `switch`-on-field-id in each `internal.thrift`
reader, and the write axis the fields each `internal.thrift` writer emits.

An empty struct has no table of its own: it appears as the row of the union member or field that holds it, such as `STRING` in `LogicalType`, `TYPE_ORDER` in `ColumnOrder` or `index_page_header` in `PageHeader`.

---

## File metadata

### FileMetaData
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | version | ✅ | ✅ | |
| 2 | schema | ✅ | ✅ | |
| 3 | num_rows | ✅ | ✅ | |
| 4 | row_groups | ✅ | ✅ | |
| 5 | key_value_metadata | ✅ | ✅ | |
| 6 | created_by | ✅ | ✅ | |
| 7 | column_orders | ✅ | ✅ | |
| 8 | encryption_algorithm | ❌ | ❌ | encrypted footers fail fast; [#128](https://github.com/hardwood-hq/hardwood/issues/128) |
| 9 | footer_signing_key_metadata | ❌ | ❌ | [#128](https://github.com/hardwood-hq/hardwood/issues/128) |

### KeyValue
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | key | ✅ | ✅ | |
| 2 | value | ✅ | ✅ | |

### SchemaElement
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | type | ✅ | ✅ | |
| 2 | type_length | ✅ | ✅ | |
| 3 | repetition_type | ✅ | ✅ | |
| 4 | name | ✅ | ✅ | |
| 5 | num_children | ✅ | ✅ | |
| 6 | converted_type | ✅ | ✅ | |
| 7 | scale | ✅ | ✅ | |
| 8 | precision | ✅ | ✅ | |
| 9 | field_id | ✅ | ✅ | |
| 10 | logicalType | ✅ | ✅ | |

### Encryption
Parquet Modular Encryption is unsupported, and encrypted files fail fast ([#128](https://github.com/hardwood-hq/hardwood/issues/128)), so none of its
structs is read or written.

#### FileCryptoMetaData
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | encryption_algorithm | ❌ | ❌ | |
| 2 | key_metadata | ❌ | ❌ | |

#### EncryptionAlgorithm (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | AES_GCM_V1 | ❌ | ❌ | |
| 2 | AES_GCM_CTR_V1 | ❌ | ❌ | |

#### AesGcmV1 · AesGcmCtrV1
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | aad_prefix | ❌ | ❌ | |
| 2 | aad_file_unique | ❌ | ❌ | |
| 3 | supply_aad_prefix | ❌ | ❌ | |

#### ColumnCryptoMetaData (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | ENCRYPTION_WITH_FOOTER_KEY | ❌ | ❌ | |
| 2 | ENCRYPTION_WITH_COLUMN_KEY | ❌ | ❌ | |

#### EncryptionWithColumnKey
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | path_in_schema | ❌ | ❌ | |
| 2 | key_metadata | ❌ | ❌ | |

### ColumnOrder (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | TYPE_ORDER | ✅ | ✅ | |
| 2 | IEEE_754_TOTAL_ORDER | ✅ | ❌ | every column is written under `TYPE_ORDER` |
| 3 | INT96_TIMESTAMP_ORDER | ✅ | ❌ | every column is written under `TYPE_ORDER` |

---

## Row group & column

### RowGroup
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | columns | ✅ | ✅ | |
| 2 | total_byte_size | ✅ | ✅ | |
| 3 | num_rows | ✅ | ✅ | |
| 4 | sorting_columns | ❌ | ✅ | [#483](https://github.com/hardwood-hq/hardwood/issues/483), [#838](https://github.com/hardwood-hq/hardwood/issues/838) |
| 5 | file_offset | ❌ | ❌ | [#483](https://github.com/hardwood-hq/hardwood/issues/483) |
| 6 | total_compressed_size | ❌ | ❌ | [#483](https://github.com/hardwood-hq/hardwood/issues/483) |
| 7 | ordinal | ❌ | ❌ | [#483](https://github.com/hardwood-hq/hardwood/issues/483) |

### SortingColumn
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | column_idx | ❌ | ✅ | [#483](https://github.com/hardwood-hq/hardwood/issues/483), [#838](https://github.com/hardwood-hq/hardwood/issues/838) |
| 2 | descending | ❌ | ✅ | [#483](https://github.com/hardwood-hq/hardwood/issues/483), [#838](https://github.com/hardwood-hq/hardwood/issues/838) |
| 3 | nulls_first | ❌ | ✅ | [#483](https://github.com/hardwood-hq/hardwood/issues/483), [#838](https://github.com/hardwood-hq/hardwood/issues/838) |

### ColumnChunk
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | file_path | 🟡 | ❌ | shown by the CLI; the referenced file is not resolved, so reading a chunk with a non-empty value fails |
| 2 | file_offset | 🟡 | ✅ | required on read, its value unused; [#483](https://github.com/hardwood-hq/hardwood/issues/483) |
| 3 | meta_data | ✅ | ✅ | |
| 4 | offset_index_offset | ✅ | ✅ | |
| 5 | offset_index_length | ✅ | ✅ | 0 is read as an absent index |
| 6 | column_index_offset | ✅ | ✅ | |
| 7 | column_index_length | ✅ | ✅ | 0 is read as an absent index |
| 8 | crypto_metadata | ❌ | ❌ | [#128](https://github.com/hardwood-hq/hardwood/issues/128) |
| 9 | encrypted_column_metadata | ❌ | ❌ | [#128](https://github.com/hardwood-hq/hardwood/issues/128) |

### ColumnMetaData
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | type | ✅ | ✅ | |
| 2 | encodings | ✅ | ✅ | |
| 3 | path_in_schema | ✅ | ✅ | |
| 4 | codec | ✅ | ✅ | |
| 5 | num_values | ✅ | ✅ | |
| 6 | total_uncompressed_size | ✅ | ✅ | |
| 7 | total_compressed_size | ✅ | ✅ | |
| 8 | key_value_metadata | 🟡 | ❌ | [#1809](https://github.com/hardwood-hq/hardwood/issues/1809) |
| 9 | data_page_offset | ✅ | ✅ | |
| 10 | index_page_offset | ❌ | ❌ | index pages are superseded by the page index; [#483](https://github.com/hardwood-hq/hardwood/issues/483) |
| 11 | dictionary_page_offset | ✅ | ✅ | |
| 12 | statistics | ✅ | ✅ | |
| 13 | encoding_stats | ✅ | ✅ | |
| 14 | bloom_filter_offset | ✅ | ✅ | |
| 15 | bloom_filter_length | ✅ | ✅ | |
| 16 | size_statistics | ✅ | ✅ | |
| 17 | geospatial_statistics | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486) |

### PageEncodingStats
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | page_type | ✅ | ✅ | |
| 2 | encoding | ✅ | ✅ | |
| 3 | count | ✅ | ✅ | |

---

## Statistics

### Statistics
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | max (deprecated) | ✅ | ❌ | superseded by `max_value`, which is written |
| 2 | min (deprecated) | ✅ | ❌ | superseded by `min_value`, which is written |
| 3 | null_count | ✅ | ✅ | negative is read as absent |
| 4 | distinct_count | 🟡 | ✅ | [#483](https://github.com/hardwood-hq/hardwood/issues/483) |
| 5 | max_value | ✅ | ✅ | |
| 6 | min_value | ✅ | ✅ | |
| 7 | is_max_value_exact | 🟡 | ✅ | [#483](https://github.com/hardwood-hq/hardwood/issues/483) |
| 8 | is_min_value_exact | 🟡 | ✅ | [#483](https://github.com/hardwood-hq/hardwood/issues/483) |
| 9 | nan_count | ✅ | ✅ | negative is read as absent |

### SizeStatistics
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | unencoded_byte_array_data_bytes | ✅ | ✅ | |
| 2 | repetition_level_histogram | ✅ | ✅ | |
| 3 | definition_level_histogram | ✅ | ✅ | |

### GeospatialStatistics
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | bbox | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486) |
| 2 | geospatial_types | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486) |

### BoundingBox
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | xmin | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486); a `NaN` makes the box absent |
| 2 | xmax | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486); a `NaN` makes the box absent |
| 3 | ymin | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486); a `NaN` makes the box absent |
| 4 | ymax | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486); a `NaN` makes the box absent |
| 5 | zmin | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486) |
| 6 | zmax | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486) |
| 7 | mmin | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486) |
| 8 | mmax | ✅ | ❌ | [#1486](https://github.com/hardwood-hq/hardwood/issues/1486) |

---

## Page headers

### PageHeader
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | type | ✅ | ✅ | |
| 2 | uncompressed_page_size | ✅ | ✅ | |
| 3 | compressed_page_size | ✅ | ✅ | |
| 4 | crc | ✅ | ✅ | |
| 5 | data_page_header | ✅ | ✅ | |
| 6 | index_page_header | ❌ | ❌ | index pages are unused in practice |
| 7 | dictionary_page_header | ✅ | ✅ | |
| 8 | data_page_header_v2 | ✅ | ✅ | |

### DataPageHeader
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | num_values | ✅ | ✅ | |
| 2 | encoding | ✅ | ✅ | |
| 3 | definition_level_encoding | ✅ | ✅ | |
| 4 | repetition_level_encoding | ✅ | ✅ | |
| 5 | statistics | ✅ | ❌ | page bounds are written to the page index |

### DataPageHeaderV2
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | num_values | ✅ | ✅ | |
| 2 | num_nulls | ✅ | ✅ | |
| 3 | num_rows | ✅ | ✅ | |
| 4 | encoding | ✅ | ✅ | |
| 5 | definition_levels_byte_length | ✅ | ✅ | |
| 6 | repetition_levels_byte_length | ✅ | ✅ | |
| 7 | is_compressed | ✅ | ✅ | |
| 8 | statistics | ✅ | ❌ | page bounds are written to the page index |

### DictionaryPageHeader
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | num_values | ✅ | ✅ | |
| 2 | encoding | ✅ | ✅ | |
| 3 | is_sorted | ❌ | ❌ | [#1258](https://github.com/hardwood-hq/hardwood/issues/1258) |

---

## Page index

### ColumnIndex
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | null_pages | ✅ | ✅ | |
| 2 | min_values | ✅ | ✅ | |
| 3 | max_values | ✅ | ✅ | |
| 4 | boundary_order | ✅ | ✅ | |
| 5 | null_counts | ✅ | ✅ | absent where an entry is negative |
| 6 | repetition_level_histograms | ✅ | ✅ | |
| 7 | definition_level_histograms | ✅ | ✅ | |
| 8 | nan_counts | ✅ | ✅ | absent where an entry is negative |

### OffsetIndex
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | page_locations | ✅ | ✅ | |
| 2 | unencoded_byte_array_data_bytes | ✅ | ✅ | |

### PageLocation
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | offset | ✅ | ✅ | |
| 2 | compressed_page_size | ✅ | ✅ | |
| 3 | first_row_index | ✅ | ✅ | |

---

## Logical types

### LogicalType (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | STRING | ✅ | ✅ | |
| 2 | MAP | ✅ | ✅ | |
| 3 | LIST | ✅ | ✅ | |
| 4 | ENUM | ✅ | ✅ | |
| 5 | DECIMAL | ✅ | ✅ | |
| 6 | DATE | ✅ | ✅ | |
| 7 | TIME | ✅ | ✅ | |
| 8 | TIMESTAMP | ✅ | ✅ | |
| 9 | — | — | — | reserved for `INTERVAL`, which is read and written as `ConvertedType` `INTERVAL` |
| 10 | INTEGER | ✅ | ✅ | |
| 11 | UNKNOWN | ✅ | ✅ | |
| 12 | JSON | ✅ | ✅ | |
| 13 | BSON | ✅ | ✅ | |
| 14 | UUID | ✅ | ✅ | |
| 15 | FLOAT16 | ✅ | ✅ | |
| 16 | VARIANT | ✅ | ✅ | |
| 17 | GEOMETRY | ✅ | ✅ | |
| 18 | GEOGRAPHY | ✅ | ✅ | |
| 19 | FILE | ✅ | ✅ | |
| 20 | FINITE_VECTOR | ✅ | ✅ | |

#### DecimalType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | scale | ✅ | ✅ | |
| 2 | precision | ✅ | ✅ | |

#### TimeType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | isAdjustedToUTC | ✅ | ✅ | |
| 2 | unit | ✅ | ✅ | |

#### TimestampType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | isAdjustedToUTC | ✅ | ✅ | |
| 2 | unit | ✅ | ✅ | |

#### TimeUnit (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | MILLIS | ✅ | ✅ | |
| 2 | MICROS | ✅ | ✅ | |
| 3 | NANOS | ✅ | ✅ | |

#### IntType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | bitWidth | ✅ | ✅ | |
| 2 | isSigned | ✅ | ✅ | |

#### VariantType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | specification_version | ✅ | ✅ | |

#### GeometryType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | crs | ✅ | ✅ | |

#### GeographyType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | crs | ✅ | ✅ | |
| 2 | algorithm | ✅ | ✅ | |

#### FiniteVectorType
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | num_elements | ✅ | ✅ | |

No release of parquet-format-structures has `FileType` or `FiniteVectorType` yet.

---

## Bloom filter

### BloomFilterHeader
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | numBytes | ✅ | ✅ | |
| 2 | algorithm | ✅ | ✅ | |
| 3 | hash | ✅ | ✅ | |
| 4 | compression | ✅ | ✅ | |

### BloomFilterAlgorithm (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | BLOCK | ✅ | ✅ | |

### BloomFilterHash (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | XXHASH | ✅ | ✅ | |

### BloomFilterCompression (union)
| id | field | read | write | notes |
|----|-------|------|-------|-------|
| 1 | UNCOMPRESSED | ✅ | ✅ | |

---

## Capability gaps at a glance

The ❌ rows cluster into a handful of capabilities:

- **Modular encryption**: not supported; encrypted files fail fast. [#128](https://github.com/hardwood-hq/hardwood/issues/128).
- **Statistics completeness**: distinct_count and the exactness flags are parsed but drive no filtering. [#483](https://github.com/hardwood-hq/hardwood/issues/483).
- **Declared sort order**: `sorting_columns` is written but not read, and `is_sorted` is neither. [#483](https://github.com/hardwood-hq/hardwood/issues/483), [#838](https://github.com/hardwood-hq/hardwood/issues/838), [#1258](https://github.com/hardwood-hq/hardwood/issues/1258).
- **Row-group bookkeeping**: `RowGroup.file_offset`, `total_compressed_size` and `ordinal` are neither read nor written, and `ColumnChunk.file_offset` is written and read but unused. [#483](https://github.com/hardwood-hq/hardwood/issues/483).
- **Not written**: page-header statistics, column orders other than `TYPE_ORDER`, `geospatial_statistics` ([#1486](https://github.com/hardwood-hq/hardwood/issues/1486)) and a column's `key_value_metadata` ([#1809](https://github.com/hardwood-hq/hardwood/issues/1809)).
- **Deprecated / niche**: the deprecated `min` / `max` statistics (read, not written), split-file `file_path`, and index pages have no planned support; [#483](https://github.com/hardwood-hq/hardwood/issues/483) tracks only exposing `index_page_offset`.
