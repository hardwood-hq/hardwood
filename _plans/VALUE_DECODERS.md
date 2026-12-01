# Plan: one decoder interface for the in-place page readers

Tracking issue: #2017.

`NumericPageValues` holds the state of every encoding it reads, and tells the encoding from which
of those fields is set: `ids != null`, `alpLimit > 0`, `deltaLimit > 0`, `stride > 0`,
`plainValues != null`, all taken through one 13-argument constructor and branched on in
`copyDense`, `skipTo` and `cursor()`. Part of each encoding's decoding lives in the page reader
rather than in its decoder: the `ALP` vector buffer and its position (five fields,
`alpDecoder`, `bufferAlpVector`, `copyAlp`), the delta decoder's position (`deltaPos`,
`deltaAt`), the dictionary lookup of ids (`copyIds`, `fill`, `gather`), and `PLAIN` and its
booleans, which have no decoder at all. `BinaryPageValues` has the same shape for its encodings.

This plan gives the decoders one interface, moves each encoding's state into its decoder, and
leaves the page readers with the levels and the cursor.

## The interface

```java
/// The present values of a page's value section in one encoding, read in order.
public interface ValueDecoder {
    void readBooleans(boolean[] out, int destPos, int n);
    void readInts(int[] out, int destPos, int n);
    void readLongs(long[] out, int destPos, int n);
    void readFloats(float[] out, int destPos, int n);
    void readDoubles(double[] out, int destPos, int n);
    /// Passes over the next `n` values.
    void skip(int n);
    /// A decoder of the same values, positioned at the first.
    ValueDecoder copy();
}
```

- **Typed reads, no `Object`.** One method per output type, as `DeltaBinaryPackedDecoder`
  already has (`readInts`, `readLongs`). A decoder implements the types its encoding is
  defined over; the others throw `IllegalStateException`, which no read reaches, since
  `PageDecoder.requireReader` refuses an encoding over a type it is not defined for before a
  decoder is built.
- **Each decoder owns its position.** `read*` and `skip` advance it; no caller passes a value
  index.
- **The decoder knows nothing of levels, rows, slots or nulls.** The page reader asks it for
  the next `n` present values and spreads them.

The page reader switches on the physical type once per call, where `copyDense` switches today,
and calls the matching `read*`. Since #2003 a page with nulls is read by runs, so that is one
interface call per run; the N300 probe on #2017 measured even one megamorphic call per value as
free.

## Stage 1: fixed-width values (`NumericPageValues`)

| Encoding | Decoder | Change |
|---|---|---|
| `PLAIN`, from an array | new `PlainDecoder` | today's `plainBytes` bulk copies; booleans bit-packed |
| `PLAIN`, from a direct buffer | new `PlainBufferDecoder` | as above over the buffer, read without copying |
| `BYTE_STREAM_SPLIT` | `ByteStreamSplitDecoder` | becomes an instance holding the section, the stride and its position; the static kernels stay for the binary reader |
| `DELTA_BINARY_PACKED` | `DeltaBinaryPackedDecoder` | implements the interface over its existing `readInts`, `readLongs`, `skip` |
| `ALP` | `AlpDecoder` | takes over the vector buffer and the position from `NumericPageValues` |
| dictionary ids, `RLE` booleans | new `DictionaryDecoder` (`internal.reader.decode`) | `DictionaryIndices.SpanCursor` and the dictionary's values; takes over `copyIds`, `fill` and `gather` |

`NumericPageValues` keeps the type, the levels, the counts, the row cursor, the spreads and one
`ValueDecoder`. Its factories keep their signatures and every check they make today (section
sizes, the delta header, `AlpDecoder.validate`, the dictionary's type), and differ only in the
decoder they build. `cursor()` copies the decoder.

`DeltaBinaryPackedDecoder` and `AlpDecoder` keep their other users (the binary reader's length
streams, `ALP`'s own use of delta), whose calls do not change.

## Stage 2: binary values (`BinaryPageValues`)

`BinaryPageValues` writes bytes and views, or dictionary entry ids, not typed arrays, so it does
not take `ValueDecoder`. The same rule applies to it: its encoding state moves out of the page
reader into a binary decoder per encoding (fixed-width `PLAIN` and `BYTE_STREAM_SPLIT`,
length-prefixed `PLAIN` and the two delta encodings, ids), behind one small interface of its
own. The byte prefix stays with the page reader, since the measure reads it. Its exact shape is
decided once stage 1 is in place.

Both stages go into one PR, as separate commits: stage 1, then stage 2, then the design
documents with this plan deleted.

## Gate

- **Behaviour.** No behaviour changes; the existing tests pass unchanged apart from the readers
  they construct. Before writing code, check that a fill starting past a page's first row
  (`skip`, then `read`) is covered for every encoding, and add a case to
  `InPlaceReaderOracleTest` for any that is not. Each new decoder (`PlainDecoder`,
  `PlainBufferDecoder`, `DictionaryDecoder`) is covered through the page readers, which
  `InPlaceReaderOracleTest` checks against `ReferencePageDecoder`.
- **Speed.** On the N300, pinned, after asking. Expect no difference; anything beyond noise
  is examined before the PR.
  - An A/B of the fixed-width decode benchmarks, each encoding with and without nulls, with
    the dispatch polluted as in the #2017 probe.
  - A filtered read with fine page masks (the `filter` or `window` regression script against
    nightly). Each kept run costs a `skip` and a `read`, two interface calls for what may be a
    handful of rows; this is where a megamorphic call could show.
  - The `quick` profile against nightly, for inlining shifts outside the decoders: moving
    code between methods changes C2's inlining budgets (#1950, #1971).
- **Docs.** `VALUE_DECODE.md`, **Encodings and readers**: the reader column of the encodings
  table names the decoders, and the **Cursor** paragraph says each decoder keeps its own
  position. The plan is deleted in the PR that completes it.

## Not in scope

- The level representation, the counts and the spreads (#2036).
- Running RLE runs of ids or levels as runs (#726).
- Nested pages read through the same `NumericPageValues` and `BinaryPageValues`, so they take the
  decoders with no change of their own.
