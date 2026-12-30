<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Column Readers

`ColumnReader` and `ColumnReaders` return batches of typed arrays. [Read Column by Column](../how-to/column-reader.md) shows how to use them; every member is described in the JavaDoc of [`ColumnReader`](/api/latest/dev/hardwood/reader/ColumnReader.html) and [`ColumnReaders`](/api/latest/dev/hardwood/reader/ColumnReaders.html).

## Value accessors

| Physical type | Accessor | Returns |
|---|---|---|
| `BOOLEAN` | `getBooleans()` | `boolean[]` |
| `INT32` | `getInts()` | `int[]` |
| `INT64` | `getLongs()` | `long[]` |
| `FLOAT`, and `FIXED_LEN_BYTE_ARRAY(2)` annotated `FLOAT16` | `getFloats()` | `float[]` |
| `DOUBLE` | `getDoubles()` | `double[]` |
| `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY`, `INT96` | `getBinaryValues()` | `BinaryValues`, the values in place |
| | `getBinaries()` | `byte[][]`, a copy per value |
| | `getDictionaryIds()`, `getBinaryDictionary()` | the values as [dictionary entries](#dictionary-ids) |
| [Text columns](accessors.md#text-columns) | `getStrings()` | `String[]` |

Each array holds one slot per leaf value, `getValueCount()` in all. At a null value, `getStrings()` and `getBinaries()` hold `null`, and a primitive array an unspecified value; `getLeafValidity()` tells which values are null.

In `BinaryValues`, value `i` is the bytes `[start(i), end(i))` of the array `buffer(i)`. Values may lie in different arrays. A null value's range is empty.

## Batches

- The batch size caps the **records** of a batch. A record is never split, so on a repeated column `getValueCount()` can exceed the batch size.
- Without `batchSize(int)`, the size is chosen from the widths of the projected columns.
- When a read includes a `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` or `INT96` column, filter columns included, every batch ends at a row-group boundary, so a batch can hold fewer records than the batch size.
- A filtered reader returns the matching rows only, and no empty batches.

By default, each batch has arrays of its own, which later batches do not overwrite. With `reuseArrays()`, read or copy arrays, validity, dictionary ids and binary views before `nextBatch()` or `close()`. You can keep the `BinaryDictionary` across batches because its entries never change. Three objects are shared between batches, and must not be written to: `Validity.NO_NULLS`, the `BinaryDictionary`, and the array `getBinaryValues().buffer(i)` returns for a dictionary-encoded value.

## Dictionary ids

`getDictionaryIds()` returns each value's entry in the column chunk's dictionary, and `-1` for a null value. `getBinaryDictionary()` returns that dictionary.

- Both return `null` for a batch holding a non-null value without an entry, as in a column chunk that is not dictionary-encoded, or only in part. Other batches of the same column can still have ids.
- A batch draws on one dictionary, and every batch drawing on it returns the same `BinaryDictionary` instance. Each row group has its own dictionary, so an id means nothing in another row group.
- On an `INT32`, `INT64`, `FLOAT`, `DOUBLE` or `BOOLEAN` column, `getDictionaryIds()` returns `null` and `getBinaryDictionary()` fails. A `FLOAT16` column has no ids either.
- The returned ids are read-only: they also back `getStrings()` for the batch.

## Validity

`getLeafValidity()` and `getLayerValidity(k)` return a [`Validity`](/api/latest/dev/hardwood/Validity.html). For a batch without nulls it is `Validity.NO_NULLS`, whose `words()` is `null`. Otherwise `words()` is the backing bitmap, in which a set bit means present. It must not be written to, and its bits at and past the number of items it covers are undefined: `getValueCount()` for the leaf, the item count of layer `k` for a layer.
