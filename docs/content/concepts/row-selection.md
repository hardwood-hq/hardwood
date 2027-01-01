<!--

     SPDX-License-Identifier: CC-BY-SA-4.0

     Copyright The original authors

     Licensed under the Creative Commons Attribution-ShareAlike 4.0 International License;
     you may not use this file except in compliance with the License.
     You may obtain a copy of the License at https://creativecommons.org/licenses/by-sa/4.0/

-->
# Row Selection

Hardwood gives a `RowReader` six controls for
narrowing what comes back: `filter`, `excludeRows`, `head`, `tail`, `skip`, and the `byteRange`
row-group predicate. The column readers take the same controls except `tail`. **Row selection counts over
the result set, not over the file.**

## Two questions: which rows, and where they live

Selection has two independent axes, and each control belongs to exactly one of them.

- **Which rows you want: the logical result.** A `FilterPredicate` (`WHERE`), the rows
  `excludeRows` takes out, and the positional controls `head`, `tail`, and `skip`.
- **Where data lives in the file: the physical layout.** `RowGroupPredicate.byteRange(...)`,
  at row-group granularity. This is the lever for splitting a file across parallel readers.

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

`excludeRows` takes rows out of the file before the filter defines the result set: a row it leaves
out is as good as absent, whether it matches or not. It names rows by their index in the file, so it
is the one logical control that depends on where a row lies. Table formats use such indexes to delete
rows without rewriting the file.

## The no-filter coincidence

With **no filter**, every row matches, so the result set *is* the whole file and a logical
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

## Supported combinations

`head`, `skip`, and `byteRange` each compose with a `FilterPredicate`. `tail` does not: statistics
do not say how many rows match, so finding the *last* `n` matching rows would take a reverse scan over the
whole file. `excludeRows` composes with a filter and `byteRange`, but not with `head`, `skip` or
`tail`. [Row selection](../reference/query-controls.md#row-selection) lists every combination.

## Further reading

- [Filter, Project, Limit, and Split](../how-to/query-controls.md) — the
  step-by-step guide for each control.
- [How a Parquet File Is Laid Out](parquet-layout.md) — row groups, pages, and why statistics
  let whole groups be skipped.
