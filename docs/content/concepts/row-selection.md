<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Row Selection

The row and column readers first restrict the physical input, then apply a record
filter, then count matching records for `skip` and `head`. Only the row reader supports
`tail`.

## Two questions: which rows, and where they live

- **Where to read.** Choose a physical interval of records with `rowRange` or a set of
  whole row groups with `RowGroupPredicate.byteRange`.
- **Which rows to return.** Apply a `FilterPredicate` and count positions in the result.

## The result set

The `FilterPredicate` defines a **result set**: the rows that match, in file order. The
positional controls count over that result set, exactly like SQL clauses count over the rows that
survive a `WHERE`:

| Control   | SQL analogue | Meaning over the result set                          |
|-----------|--------------|------------------------------------------------------|
| `filter`  | `WHERE`      | the rows that match the predicate, in file order     |
| `head(n)` | `LIMIT n`    | the first `n` matching rows                          |
| `skip(n)` | `OFFSET n`   | discard the first `n` matching rows, keep the rest   |

So `skip(n).head(k)` is `OFFSET n LIMIT k`: it returns at most `k` matching rows, starting after
the first `n` matches. None of these count physical rows, so a matching row sitting deep in the
file is the first row `head(1)` returns. (`tail` is not in this table because it cannot
combine with a filter; see [Supported combinations](#supported-combinations).)

## The no-filter coincidence

With **no filter or physical split**, every row matches, so the result set is the whole file and a logical
position coincides with a physical one. That is the case where `skip(n)` can be a true seek:
it begins at physical row `n`, and earlier row groups are never opened. It is an O(1-row-group) jump
that fetches none of the bytes in between. `head(n)` is the first `n` rows of the file.

Add a filter and the coincidence breaks. Row-group statistics bound the *values* in a group, not
the *count* of rows that match, so the reader cannot know how many matches lie ahead without
looking. `head` and `skip` then stream over the matched rows, decoding earlier groups to count
them, though groups whose statistics prove no row can match are skipped wholesale.

## Physical splitting is separate

`byteRange(start, end)` assigns each row group to exactly one of a set of disjoint byte ranges, so
that parallel readers divide a file between them. It composes with the logical controls by
intersection: under `byteRange(...).filter(p).skip(n).head(k)`, the result set is the matching rows
*within this reader's row groups*, and `skip`/`head` count over that.

A [physical row range](../how-to/query-controls.md#physical-row-range) can begin or end
inside a row group. For example, if only even positions match, `rowRange(5, 12)` leaves
matches at positions 6, 8 and 10. Adding `skip(1).head(2)` returns positions 8 and 10.
A group rejected by statistics still occupies its physical positions.

## Supported combinations

`rowRange` composes with a record predicate, `head` and `skip`. It cannot be combined
with a row-group predicate or `tail`.

`head`, `skip`, and `byteRange` each compose with a `FilterPredicate`. `tail` does not: statistics
do not say how many rows match, so finding the *last* `n` matching rows would take a reverse scan over the
whole file. [Row selection](../reference/query-controls.md#row-selection) lists every combination.

## Further reading

- [Filter, Project, Limit, and Split](../how-to/query-controls.md) — the
  step-by-step guide for each control.
- [How a Parquet File Is Laid Out](parquet-layout.md) — row groups, pages, and why statistics
  let whole groups be skipped.
