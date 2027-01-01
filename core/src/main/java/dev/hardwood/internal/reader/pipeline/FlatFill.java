/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.encoding.simd.SimdOperations;
import dev.hardwood.internal.encoding.simd.VectorSupport;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.decode.KeptRuns;
import dev.hardwood.internal.reader.decode.NumericPageValues;
import dev.hardwood.internal.reader.decode.PageDecoder;

/// Fills a [FlatSegment] of a flat fixed-width column's cell from its page's values in place
/// ([NumericPageValues]).
///
/// The segment's kept records `[recordStart, recordEnd)` are walked through the trimmed page's runs
/// ([KeptRuns]) to the page rows they sit at, in page order. Each run's values are written to the
/// segment's place in the cell's array, and its validity is recorded in the cell's bitmap.
///
/// Segments of one cell are filled concurrently, each by its own page's task. They write disjoint
/// ranges of the values, and of the validity bits, but a word of the bitmap holds the bits of 64
/// values and two neighbouring segments can share the word at their common edge. A segment
/// therefore writes the words at its edges, where its range does not start or end on a word
/// boundary, with an atomic OR, and every other word plainly: only it touches those.
///
/// Validity is a set bit per present value. The cell's bitmap is installed by the first segment
/// that meets a null ([FlatCell#installValidity]); a segment without a null writes no bit, and the
/// cell's completion sets the bits of every such segment once the bitmap exists
/// ([#backfillValidity]). A cell that meets no null publishes `null`, the representation of
/// "every value present".
public final class FlatFill {

    private static final SimdOperations SIMD = VectorSupport.operations();
    private static final VarHandle WORDS = MethodHandles.arrayElementVarHandle(long[].class);
    private static final DecodeBuffers.Slot<PageDecoder.LevelScratch> SCRATCH = DecodeBuffers.slot();
    private static final DecodeBuffers.Slot<Object[]> SPANS = DecodeBuffers.slot();
    /// The page rows a span holds at most, and the rows between two runs up to which it covers both.
    private static final int SPAN_ROWS = 1024;
    private static final int SPAN_GAP = 16;

    private FlatFill() {
    }

    /// The level scratch a flat page's decode uses in `buffers`.
    public static PageDecoder.LevelScratch scratch(DecodeBuffers buffers) {
        PageDecoder.LevelScratch scratch = buffers.get(SCRATCH);
        if (scratch == null) {
            scratch = new PageDecoder.LevelScratch();
            buffers.set(SCRATCH, scratch);
        }
        return scratch;
    }

    /// Fills `segment` from its page's `values`, read in place, into the cell's array `out`.
    ///
    /// @param runs where a trimmed page's kept values lie in the page, `null` for a page as decoded
    /// @param maxDefinitionLevel the column's, below which a value is null
    public static void fill(FlatSegment segment, KeptRuns runs, NumericPageValues values, Object out,
                            int maxDefinitionLevel, BatchValueForm form, DecodeBuffers buffers) {
        ValidityWriter validity = new ValidityWriter(segment, maxDefinitionLevel);
        if (runs != null) {
            fillTrimmed(segment, runs, values, out, validity, form, buffers);
            return;
        }
        forEachRun(segment, runs, (pageRow, destPos, length) -> {
            values.copy(pageRow, out, destPos, length);
            validity.mark(values.definitionLevels(), pageRow - values.firstLevelRow(), destPos, length);
            return destPos + length;
        });
    }

    /// [#fill] from a trimmed page. Runs close to each other are read as one span of the page into a
    /// buffer, from which each is copied, since each read of the page's decoder has a cost of its own.
    private static void fillTrimmed(FlatSegment segment, KeptRuns runs, NumericPageValues values, Object out,
                                    ValidityWriter validity, BatchValueForm form, DecodeBuffers buffers) {
        int kept = segment.recordStart;
        int to = segment.recordEnd;
        if (kept >= to) {
            return;
        }
        int dest = segment.cellOffset;
        Object span = null;
        int spanStart = 0;
        int spanEnd = 0;
        int run = runs.runOf(kept);
        while (kept < to) {
            int length = Math.min(to - kept, runs.remaining(run, kept));
            int row = runs.pagePosition(run, kept);
            if (row >= spanEnd) {
                int end = runs.spanEnd(run, kept, to, SPAN_GAP, SPAN_ROWS);
                if (end > row + length) {
                    span = span == null ? span(form, buffers) : span;
                    values.copy(row, span, 0, end - row);
                    spanStart = row;
                    spanEnd = end;
                }
            }
            if (row < spanEnd) {
                length = Math.min(length, spanEnd - row);
                copy(form, span, row - spanStart, out, dest, length);
            }
            else {
                values.copy(row, out, dest, length);
            }
            validity.mark(values.definitionLevels(), row - values.firstLevelRow(), dest, length);
            dest += length;
            kept += length;
            if (kept < to && runs.remaining(run, kept) == 0) {
                run++;
            }
        }
    }

    private static Object span(BatchValueForm form, DecodeBuffers buffers) {
        Object[] spans = buffers.get(SPANS);
        if (spans == null) {
            spans = new Object[BatchValueForm.values().length];
            buffers.set(SPANS, spans);
        }
        if (spans[form.ordinal()] == null) {
            spans[form.ordinal()] = form.allocate(SPAN_ROWS);
        }
        return spans[form.ordinal()];
    }

    private static void copy(BatchValueForm form, Object from, int start, Object to, int dest, int length) {
        switch (form) {
            case BOOLEAN -> System.arraycopy((boolean[]) from, start, (boolean[]) to, dest, length);
            case INT -> System.arraycopy((int[]) from, start, (int[]) to, dest, length);
            case LONG -> System.arraycopy((long[]) from, start, (long[]) to, dest, length);
            case FLOAT -> System.arraycopy((float[]) from, start, (float[]) to, dest, length);
            case DOUBLE -> System.arraycopy((double[]) from, start, (double[]) to, dest, length);
            default -> throw new IllegalStateException("Not held in a primitive array: " + form);
        }
    }

    /// Copies `segment`'s definition levels from its page's `levels` into the cell's `out`, run by
    /// run as [#fill] writes its values. Segments of one cell write disjoint ranges of `out`.
    ///
    /// @param firstLevelRow the page row of the first of `levels`
    /// @param levels the page's definition levels, or `null` for a page without any, every
    ///        value of which is at `maxDefinitionLevel`
    /// @param out the cell's levels, or `null` for a column that keeps none, which copies nothing
    public static void copyDefinitionLevels(FlatSegment segment, KeptRuns runs, int[] levels, int firstLevelRow, int[] out,
                                            int maxDefinitionLevel) {
        if (out == null) {
            return;
        }
        forEachRun(segment, runs, (pageRow, destPos, length) -> {
            if (levels == null) {
                Arrays.fill(out, destPos, destPos + length, maxDefinitionLevel);
            }
            else {
                System.arraycopy(levels, pageRow - firstLevelRow, out, destPos, length);
            }
            return destPos + length;
        });
    }

    /// Walks the segment's kept records `[recordStart, recordEnd)`, which on a flat page are its
    /// kept values, as runs of consecutive page rows written to the cell from the segment's offset on.
    static void forEachRun(FlatSegment segment, KeptRuns runs, KeptRuns.Run run) {
        KeptRuns.walk(runs, segment.recordStart, segment.recordEnd, segment.cellOffset, run);
    }

    /// Sets the validity bits of every segment of `cell` that wrote none, as it held no null, once
    /// a segment installed the cell's bitmap. Runs on the task that completes the cell, after every
    /// fill of it.
    public static void backfillValidity(FlatCell cell) {
        long[] validity = cell.validity();
        if (validity == null) {
            return;
        }
        for (FlatSegment segment : cell.segments()) {
            if (!segment.wroteValidity) {
                BitmapWords.setRange(validity, segment.cellOffset, segment.cellOffset + segment.records());
            }
        }
    }

    /// Writes one segment's validity bits, run by run, into its cell's bitmap.
    static final class ValidityWriter {

        private final FlatSegment segment;
        private final int maxDefinitionLevel;
        /// The segment's first and last word, and whether a neighbour may share each.
        private final int firstWord;
        private final int lastWord;
        private final boolean firstShared;
        private final boolean lastShared;
        /// The cell's bitmap, `null` until the segment meets its first null.
        private long[] words;

        ValidityWriter(FlatSegment segment, int maxDefinitionLevel) {
            this.segment = segment;
            this.maxDefinitionLevel = maxDefinitionLevel;
            int start = segment.cellOffset;
            int end = start + segment.records();
            this.firstWord = start >>> 6;
            this.lastWord = (end - 1) >>> 6;
            this.firstShared = (start & 63) != 0;
            this.lastShared = (end & 63) != 0;
        }

        /// Records the validity of a run of values just written. A page without definition levels
        /// has no null, and writes no bit until the segment met one.
        void mark(int[] defLevels, int srcPos, int destPos, int length) {
            if (defLevels == null) {
                if (words != null) {
                    setRange(destPos, destPos + length);
                }
                return;
            }
            int end = destPos + length;
            int bit = destPos;
            while (bit < end) {
                int wordEnd = Math.min(end, (bit | 63) + 1);
                long word = presentBits(defLevels, srcPos + bit - destPos, bit, wordEnd);
                if (words == null) {
                    long nulls = ~word & (~0L << bit) & (~0L >>> -wordEnd);
                    if (nulls != 0) {
                        install((bit & ~63) + Long.numberOfTrailingZeros(nulls));
                    }
                }
                if (words != null && word != 0) {
                    or(bit >>> 6, word);
                }
                bit = wordEnd;
            }
        }

        /// The bits `[from, to)`, all within one word, of the values whose definition levels start
        /// at `src`: set where the level is the maximum, and clear below and above it, as
        /// [SimdOperations#countNonNulls] counts. A complete word goes to [SimdOperations#presentWord];
        /// a partial one is built here, without a branch on the levels.
        private long presentBits(int[] defLevels, int src, int from, int to) {
            if (to - from == Long.SIZE) {
                return SIMD.presentWord(defLevels, src, maxDefinitionLevel);
            }
            long word = 0;
            for (int bit = from; bit < to; bit++, src++) {
                word |= (long) (((defLevels[src] ^ maxDefinitionLevel) - 1) >>> 31) << bit;
            }
            return word;
        }

        /// Takes the cell's bitmap at the segment's first null, `bit`, and sets the bits of the
        /// segment's values before it, all present.
        private void install(int bit) {
            words = segment.cell.installValidity();
            segment.wroteValidity = true;
            setRange(segment.cellOffset, bit);
        }

        private void setRange(int from, int to) {
            if (from >= to) {
                return;
            }
            int first = from >>> 6;
            int last = (to - 1) >>> 6;
            long firstMask = ~0L << from;
            long lastMask = ~0L >>> -to;
            if (first == last) {
                or(first, firstMask & lastMask);
                return;
            }
            or(first, firstMask);
            for (int w = first + 1; w < last; w++) {
                or(w, ~0L);
            }
            or(last, lastMask);
        }

        /// ORs `bits` into word `word`, atomically where a neighbouring segment can share it.
        private void or(int word, long bits) {
            if ((word == firstWord && firstShared) || (word == lastWord && lastShared)) {
                WORDS.getAndBitwiseOr(words, word, bits);
            }
            else {
                words[word] |= bits;
            }
        }
    }
}
