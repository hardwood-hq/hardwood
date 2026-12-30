/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32;

import dev.hardwood.Validity;
import dev.hardwood.internal.bloomfilter.SplitBlockBloomFilterBuilder;
import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.encoding.AlpEncoder;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.ByteStreamSplitEncoder;
import dev.hardwood.internal.encoding.DeltaBinaryPackedEncoder;
import dev.hardwood.internal.encoding.DeltaByteArrayEncoder;
import dev.hardwood.internal.encoding.DeltaLengthByteArrayEncoder;
import dev.hardwood.internal.encoding.DictionaryEncoder;
import dev.hardwood.internal.encoding.LevelEncoder;
import dev.hardwood.internal.encoding.PlainEncoder;
import dev.hardwood.internal.encoding.RleBitPackingHybridEncoder;
import dev.hardwood.internal.encoding.ValueEncoder;
import dev.hardwood.internal.thrift.PageHeaderWriter;
import dev.hardwood.internal.thrift.PageLimit;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.internal.util.ByteArrayPool;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.PageEncodingStats;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.metadata.PageType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.DataPageVersion;

/// Accumulates one column's chunk for the current row group in two phases.
///
/// **While records arrive**, a record range's entries are appended to this buffer. For a column
/// that repeats nowhere on its path every record is one entry, so the range is taken a run of
/// present or absent records at a time, as the column's [presence][RecordShredder#presence]
/// splits it; for any other column the [RecordShredder] streams the entries in one by one through
/// [#accept] (as a [RecordShredder.LevelSink]). Either way the stores end up the same and nothing
/// is encoded: the levels are retained a byte per entry, and each present value is interned into
/// the dictionary or copied into the [ChunkValues] store. No page is cut yet.
///
/// **At flush**, the chunk is encoded: the dictionary page where the chunk has one, then the data
/// pages one by one, each *cut* (its extent planned) and its levels and values framed, compressed
/// and handed to a [ChunkSink]: the file, or a buffer held until the chunks ahead of it in schema
/// order are written ([RowGroupFlush]). A page takes whole records while they fit the page's byte
/// and record targets, and at least one record, so a record larger than the byte target occupies
/// a page of its own: the page index addresses pages by their first record, which requires every
/// page to start at a record boundary. Each page's statistics, level histograms and unencoded
/// `BYTE_ARRAY` bytes are collected as it is written, and make up the chunk's `ColumnIndex`,
/// `OffsetIndex`, chunk statistics and `SizeStatistics`. Retaining the values rather
/// than the encoded pages is what lets a page's bytes be produced after the whole chunk is known;
/// it costs no copy that streaming did not already make, since a value is copied out of the
/// caller's array either way.
///
/// This buffer owns the **type-agnostic** half of a column chunk — the repetition and
/// definition level streams, page cutting, compression, CRC, and (in dictionary mode) the
/// integer index stream. The **type-specific** half — reading the typed value, the `PLAIN`
/// value section, the dictionary, and statistics — lives in a per-type [ChunkValues], driven
/// run by run for a flat column, value by value as the shredder's entries arrive for a nested
/// one, and page by page at flush. Both paths pass only source positions, so this buffer never
/// sees a typed value.
///
/// A page body is `[rep levels?][def levels?][value section]`. The value section is `[1-byte
/// index bit width][RLE/bit-packed indices]` for a dictionary-encoded chunk (`RLE_DICTIONARY`),
/// and otherwise the present values under whichever encoding the column's [ColumnEncoding]
/// resolves to — `PLAIN`, one of the delta encodings, `BYTE_STREAM_SPLIT` or `ALP`. Under
/// [DataPageVersion#V1] each level stream is prefixed by its 4-byte little-endian length and the
/// whole body is compressed with the chunk's [Compressor]; under [DataPageVersion#V2] the stream
/// lengths go into the page header and only the value section is compressed ([DataPageWriter]).
/// The page header records both the uncompressed and the stored size; the dictionary page body is
/// compressed whole. The CRC-32 is taken over the page as stored, matching what the reader
/// validates.
///
/// **A chunk is encoded one way throughout**, under the column's [ColumnEncoding].
///
/// Under [ColumnEncoding#AUTO] the writer decides: present values are interned in first-seen
/// order through the [ChunkValues], which makes the chunk's cardinality exact, and at flush the
/// dictionary page plus an index stream is weighed against the values as `PLAIN`; the smaller
/// wins, and a chunk that decides against a dictionary resolves its indices back into values and
/// writes no dictionary page. Each page still declares its own index bit width, sized from that
/// page's largest index rather than the dictionary's final size, so a page whose values sit low
/// in the dictionary pays only for the bits they need.
///
/// **While values arrive**, the dictionary is judged first at a quarter of the values the chunk is
/// projected to hold, between 1,024 and 8,192, then each time the values it holds double
/// ([#probeDictionary]): its distinct count is
/// extrapolated to the projected length, and a dictionary predicted to lose there twice in a row is
/// given up, so a column whose values are all distinct stops interning early rather than hashing a
/// row group's worth into a table flush would reject. A
/// prefix can misjudge the chunk: at flush, a chunk given up at a verdict estimates its distinct
/// values from a sketch of what it stored ([HyperLogLog]) and is interned again where a
/// dictionary might win, the exact comparison then deciding.
///
/// Under any other policy the encoding is settled before a value arrives: no dictionary is built,
/// so the chunk pays neither the interning nor the index array and states no `distinct_count`.
final class ColumnChunkBuffer implements RecordShredder.LevelSink {

    private final PhysicalType type;
    private final int maxDefLevel;
    private final int maxRepLevel;
    private final long defLevelBits; // RLE level-stream bits charged per entry (0 when unlevelled)
    private final long repLevelBits;
    private final long levelBitsPerEntry; // the two above, which every entry pays
    /// Bytes retained per entry: a byte for each level stream the column has, the streams being
    /// held a byte per entry until a page's boundaries are known.
    private final int levelBytesPerEntry;
    private final long pageTargetBits; // encoded bits after which a data page is cut
    private final int pageTargetRows; // records after which a data page is cut
    private final int maxPageEntries; // entries after which a data page is cut, the reader's limit

    /// This chunk's repetition and definition levels, one unsigned byte per entry, `null` when the
    /// column is unlevelled. Levels are retained rather than encoded as they arrive because a
    /// page's level stream can only be cut once the page's boundaries are known at flush.
    private final ByteArrayBuilder repLevels;
    private final ByteArrayBuilder defLevels;

    /// This chunk's dictionary indices, for the entries encoded against the dictionary. Values
    /// the chunk did not intern live in the [ChunkValues] store instead. Grows from
    /// [ChunkValues#startingCapacity] as the chunk fills, and stays [#NO_INDICES] for a column
    /// that never interns.
    private int[] indices;

    /// The index store of a column that cannot dictionary-encode: `BOOLEAN`, or any column whose
    /// policy names an encoding outright.
    private static final int[] NO_INDICES = new int[0];

    /// The largest dictionary of a `BYTE_ARRAY` or `FIXED_LEN_BYTE_ARRAY` column whose entries a
    /// page scan tracks one by one, which costs two `int`s per entry held from flush to flush. A
    /// larger one's pages are taken value by value, as a numeric column's always are.
    private static final int MAX_TRACKED_DICTIONARY_ENTRIES = 1 << 16;
    /// The fewest distinct entries of a page the tracking arrays make room for.
    private static final int MIN_PAGE_ENTRIES = 64;
    /// Per dictionary entry of a tracked dictionary, the stamp of the last page that named it and
    /// its slot in [#pageEntries] for that page; see [#collectPageEntries].
    private int[] entryStamps = NO_INDICES;
    private int[] entrySlots = NO_INDICES;
    private int pageStamp;
    /// The distinct entries of the tracked page being written and how often each occurs.
    private int[] pageEntries = NO_INDICES;
    private int[] pageEntryOccurrences = NO_INDICES;
    /// The largest dictionary entry of the tracked page being written.
    private int trackedMaxIndex;
    private int indexCount;
    private int plainCount;  // values appended to the value encoder's store
    private int entryCount;  // level entries accumulated across the chunk

    /// How many present values this chunk holds, which is what its `PLAIN` size is computed from
    /// for every column whose width the schema fixes.
    private long presentCount;

    /// The page body under construction, reused across the chunk's pages: a fresh builder per
    /// page would regrow from nothing to the page size every time. A body handed to a worker takes
    /// the array along ([DataPageWriter]).
    private final ByteArrayBuilder body = new ByteArrayBuilder();
    private final ByteArrayPool bodyArrays;

    /// The RLE encoder every one of this chunk's streams runs through — the level streams and,
    /// for a dictionary-encoded chunk, each page's index stream. Reset per stream rather than
    /// allocated per stream, for the same reason [#body] is: each would otherwise regrow its
    /// buffer from 64 bytes to the stream's size, three times per page.
    private final RleBitPackingHybridEncoder rle = new RleBitPackingHybridEncoder(0);
    private long numValues;        // total level entries across the chunk's pages
    private long dictionaryPageUncompressedSize; // header + uncompressed body of the dictionary page

    private final Compressor compressor;
    private final CompressionCodec codec;
    private final DataPageVersion pageVersion;
    /// The byte lengths of the repetition and definition level streams [#buildBody] last wrote,
    /// length prefixes excluded.
    private int pageRepetitionLevelsLength;
    private int pageDefinitionLevelsLength;

    private final ChunkValues values;
    /// Writes the value section of a page of a chunk without a dictionary.
    private final ValueEncoder valueEncoder;
    private final boolean boundedStatistics; // whether min/max are well defined for this column's order
    private boolean dictionaryAlive; // false once the chunk has given up its dictionary
    /// False once the chunk has thrown away what it was counting distinct values with, after
    /// which it can no longer state its cardinality and writes no `distinct_count`.
    private boolean cardinalityKnown = true;

    /// Present-value count at which this chunk next acts on its dictionary: first to calibrate, then
    /// to judge it, at a quarter of the values it is projected to hold and doubling from there.
    /// Counted in values rather than pages, a chunk's pages not existing until it is flushed.
    private int nextProbeValues = CALIBRATION_VALUES;
    /// Whether this chunk has estimated what it will hold from what interning costs it.
    private boolean calibrated;
    /// The values the chunk is projected to hold when its row group is cut: estimated at
    /// calibration, then the row group's projection at each slice end ([#publishProjection]).
    private long projectedValues;
    /// Verdicts taken so far; the first falls at a fraction of the projection, which a later
    /// projection may move until it is taken.
    private int verdicts;
    /// The interned values and distinct values at the previous verdict, or at calibration before
    /// the first, from which a verdict extrapolates where the distinct count is heading.
    private int anchorValues;
    private int anchorDistinct;
    /// Records of a repeated column begun in this chunk, from which its values per record convert
    /// the row group's record counts into values.
    private int recordCount;
    /// Consecutive verdicts at which the dictionary was predicted to lose. The dictionary is given
    /// up on the second: one reading of a short prefix can mistake a column whose distinct values
    /// are front-loaded, or a noisy one, for one that keeps minting new values.
    private int losingVerdicts;

    /// Interned values at which a chunk measures what interning costs it per value, from which it
    /// estimates what it will hold before any slice has ended ([#calibrate]).
    static final int CALIBRATION_VALUES = 512;

    /// Bounds on the first verdict, which falls at a quarter of the values the chunk is projected to
    /// hold: the lower keeps a short prefix's noise from reading as a trend, the upper keeps a chunk
    /// with room for many values from interning far before it is first judged.
    static final int MIN_FIRST_VERDICT_VALUES = 1024;
    static final int MAX_FIRST_VERDICT_VALUES = 8192;

    /// The share of the projected values at which the first verdict falls.
    private static final int FIRST_VERDICT_DIVISOR = 4;

    /// Consecutive losing verdicts that give the dictionary up.
    private static final int LOSING_VERDICTS_TO_ABANDON = 2;

    /// The equal share of the row group's byte target this chunk can expect to hold, and the
    /// row group's record target: together they bound how many values the chunk will take until
    /// the row group projects it.
    private final long budgetBytes;
    private final int targetRows;

    /// Whether a verdict gave the dictionary up, so flush sketches the stored values and interns the
    /// chunk again where the dictionary might have won after all.
    private boolean abandonedAtVerdict;

    /// This column's resolved encoding policy. [ColumnEncoding#AUTO] leaves the choice to the
    /// size comparison at flush; anything else names the encoding every chunk of this column
    /// carries, and no dictionary is built at all.
    private final ColumnEncoding encoding;

    /// The most any of this chunk's `int`-indexed stores may hold; see
    /// [RowGroupBuffer#MAX_STORE_CAPACITY].
    private final int storeCapacity;

    /// The false-positive probability of this column's Bloom filter, or [#NO_BLOOM_FILTER].
    private final double bloomFilterFpp;

    /// Stands for a column that writes no Bloom filter.
    static final double NO_BLOOM_FILTER = 0;

    /// The dictionary index whose assignment fills the dictionary's table, after which the chunk
    /// gives the dictionary up rather than let the table outgrow what an array can hold.
    private static final int LAST_DICTIONARY_INDEX = DictionaryEncoder.MAX_SIZE - 1;

    /// The most bytes a data page is cut at, whatever `pageTargetBytes` asks for: half the largest
    /// page a reader accepts ([PageLimit#MAX_PAGE_BYTES]). The cut charges a page's levels and
    /// values, not the framing around them (run headers, level length prefixes), so a page cut at
    /// the limit itself could come out a few bytes past it; at half, that framing stays far
    /// inside.
    static final int MAX_PAGE_TARGET_BYTES = PageLimit.MAX_PAGE_BYTES / 2;

    /// @param column the column's schema (physical type, level depths)
    /// @param pageTargetBytes encoded bytes after which a data page is cut, at most
    ///        [#MAX_PAGE_TARGET_BYTES]
    /// @param pageTargetRows records after which a data page is cut
    /// @param maxPageEntries entries after which a data page is cut whatever the two targets
    ///        allow, the most a reader accepts in a page ([PageLimit#MAX_PAGE_VALUES])
    /// @param encoding this column's resolved encoding policy
    /// @param compressor compresses each page body before framing
    /// @param codec the codec `compressor` applies, recorded in the chunk metadata
    /// @param pageVersion the header and layout of every data page
    /// @param storeCapacity the most any of this chunk's `int`-indexed stores may hold
    /// @param bloomFilterFpp the false-positive probability of the column's Bloom filter, or
    ///        [#NO_BLOOM_FILTER]
    /// @param bodyArrays shared by the writer's chunks: arrays for page bodies handed to workers
    /// @param budgetBytesPerColumn the row group's byte target divided among its columns
    /// @param targetRows the records at which the row group is cut
    ColumnChunkBuffer(ColumnSchema column, int pageTargetBytes, int pageTargetRows, int maxPageEntries,
                      long budgetBytesPerColumn, int targetRows, ColumnEncoding encoding, int statisticsTruncationLength,
                      Compressor compressor, CompressionCodec codec, DataPageVersion pageVersion, int storeCapacity,
                      double bloomFilterFpp, ByteArrayPool bodyArrays) {
        this.budgetBytes = budgetBytesPerColumn;
        this.targetRows = targetRows;
        this.type = column.type();
        this.maxDefLevel = column.maxDefinitionLevel();
        this.maxRepLevel = column.maxRepetitionLevel();
        this.defLevelBits = maxDefLevel > 0 ? LevelEncoder.bitWidth(maxDefLevel) : 0;
        this.repLevelBits = maxRepLevel > 0 ? LevelEncoder.bitWidth(maxRepLevel) : 0;
        // Settled by WriterSchemaShape before the destination is opened; kept as a guard for
        // the byte-wide level store below.
        WriterSchemaShape.requireStorableLevels(column);
        this.levelBitsPerEntry = defLevelBits + repLevelBits;
        this.levelBytesPerEntry = (maxDefLevel > 0 ? 1 : 0) + (maxRepLevel > 0 ? 1 : 0);
        this.pageTargetBits = (long) cutTargetBytes(pageTargetBytes) * Byte.SIZE;
        this.pageTargetRows = pageTargetRows;
        this.maxPageEntries = maxPageEntries;
        this.encoding = encoding;
        int startingCapacity = ChunkValues.startingCapacity(budgetBytesPerColumn,
                ChunkValues.eagerBytesPerValue(column,
                        encoding == ColumnEncoding.AUTO && EncodingSupport.dictionaryCapable(column.type()),
                        this.levelBytesPerEntry),
                targetRows);
        this.values = ChunkValues.forColumn(column, encoding, statisticsTruncationLength, startingCapacity);
        this.valueEncoder = valueEncoder(storedEncoding(), type);
        this.boundedStatistics = StatisticsOrder.supportsBounds(column);
        this.dictionaryAlive = values.dictionaryCapable();
        // A column that cannot intern never writes an index, so it starts with no index store at
        // all rather than one it will not use.
        this.indices = dictionaryAlive ? new int[startingCapacity] : NO_INDICES;
        this.defLevels = maxDefLevel > 0 ? new ByteArrayBuilder(startingCapacity) : null;
        this.repLevels = maxRepLevel > 0 ? new ByteArrayBuilder(startingCapacity) : null;
        this.compressor = compressor;
        this.codec = codec;
        this.pageVersion = pageVersion;
        this.storeCapacity = storeCapacity;
        this.bloomFilterFpp = bloomFilterFpp;
        this.bodyArrays = bodyArrays;
    }

    /// The byte target a page is cut at for a configured `pageTargetBytes`: that target, clamped to
    /// [#MAX_PAGE_TARGET_BYTES] so that no configuration writes a page a reader refuses.
    static int cutTargetBytes(int pageTargetBytes) {
        return Math.min(pageTargetBytes, MAX_PAGE_TARGET_BYTES);
    }

    /// Binds the value encoder to this batch's source, then appends records
    /// `[fromRecord, fromRecord + count)` of this column to the chunk's level and value stores:
    /// a [flat][RecordShredder#isFlat] column a run of present values at a time, any other through
    /// the shredder an entry at a time. No page is cut until the row group is flushed.
    void append(RecordShredder shredder, ColumnSource source, int columnIndex, int fromRecord, int count) {
        if (shredder.isFlat(columnIndex)) {
            // A flat column's value index is its record index.
            values.reset(source, fromRecord + count);
            appendFlat(shredder, columnIndex, fromRecord, count);
        }
        else {
            appendShredded(shredder, source, columnIndex, fromRecord, count);
        }
    }

    /// Appends records `[fromRecord, fromRecord + count)` an entry at a time, as the shredder
    /// emits them. Holds for every column; [#append] takes it only for one that repeats.
    void appendShredded(RecordShredder shredder, ColumnSource source, int columnIndex, int fromRecord,
                        int count) {
        long leaves = shredder.leafRange(columnIndex, fromRecord, count);
        values.reset(source, (int) (leaves >>> Integer.SIZE) + (int) leaves);
        shredder.shred(columnIndex, fromRecord, count, this);
    }

    /// Appends records `[from, from + count)` of a column that repeats nowhere on its path. Every
    /// record is one entry at its own position in the source, so the range splits into runs of
    /// present and absent records by the column's [presence][RecordShredder#presence], and each
    /// run is taken whole: a present run's levels in one fill and its values in one call to the
    /// value encoder, an absent run's levels alone. The stores end up holding what
    /// [#appendShredded] would have put there.
    private void appendFlat(RecordShredder shredder, int columnIndex, int from, int count) {
        Validity presence = shredder.presence(columnIndex);
        int end = from + count;
        if (!presence.hasNulls()) {
            appendPresent(from, count);
        }
        else {
            int at = from;
            while (at < end) {
                int absentFrom = presence.nextNull(at, end);
                if (absentFrom == -1) {
                    appendPresent(at, end - at);
                    break;
                }
                appendPresent(at, absentFrom - at);
                int presentFrom = presence.nextNotNull(absentFrom, end);
                int absentEnd = presentFrom == -1 ? end : presentFrom;
                appendAbsent(shredder, columnIndex, absentFrom, absentEnd - absentFrom);
                at = absentEnd;
            }
        }
        entryCount += count;
    }

    /// Appends the run of present values `[from, from + count)`, interned or stored as [#accept]
    /// takes each one. Interning goes in steps that end where `accept` would act on a value
    /// before taking the next: at the next verdict on the dictionary, and before the value that
    /// could fill it.
    private void appendPresent(int from, int count) {
        if (defLevels != null) {
            defLevels.fill(maxDefLevel, count);
        }
        int at = from;
        int remaining = count;
        while (remaining > 0) {
            int taken = remaining;
            if (dictionaryAlive) {
                // Doubling takes the verdict count past `Integer.MAX_VALUE` once a chunk has held a
                // billion values, after which no index count reaches it and no verdict is taken.
                int toProbe = nextProbeValues > 0 ? nextProbeValues - indexCount : Integer.MAX_VALUE;
                // Each value adds at most one entry, so a step this long cannot assign the last
                // index before its final value.
                int toFull = Math.max(1, LAST_DICTIONARY_INDEX - values.dictionarySize());
                taken = Math.min(taken, Math.min(toProbe, toFull));
                if (indexCount + taken > indices.length) {
                    indices = Arrays.copyOf(indices, ChunkValues.grownCapacity(indices.length, indexCount + taken));
                }
                values.internRun(at, taken, indices, indexCount);
                indexCount += taken;
                presentCount += taken;
                if (values.dictionarySize() > LAST_DICTIONARY_INDEX) {
                    giveUpDictionary();
                }
                else if (indexCount == nextProbeValues) {
                    probeDictionary();
                }
            }
            else {
                values.storeRun(at, taken);
                plainCount += taken;
                presentCount += taken;
            }
            at += taken;
            remaining -= taken;
        }
    }

    /// Appends the definition levels of the absent run `[from, from + count)`, which carries no
    /// value. Where the column's maximum definition level is 1, every absent slot sits at 0;
    /// deeper, each slot's level is where its path first turns null.
    private void appendAbsent(RecordShredder shredder, int columnIndex, int from, int count) {
        if (maxDefLevel == 1) {
            defLevels.fill(0, count);
            return;
        }
        for (int record = from; record < from + count; record++) {
            defLevels.write(shredder.absentDefinitionLevel(columnIndex, record));
        }
    }

    @Override
    public void accept(int repetitionLevel, int definitionLevel, int valueIndex) {
        boolean present = valueIndex >= 0;
        if (repetitionLevel == 0) {
            recordCount++;
        }
        if (maxRepLevel > 0) {
            repLevels.write(repetitionLevel);
        }
        if (maxDefLevel > 0) {
            defLevels.write(definitionLevel);
        }
        if (present) {
            if (dictionaryAlive) {
                if (indexCount == indices.length) {
                    indices = Arrays.copyOf(indices, ChunkValues.grownCapacity(indices.length));
                }
                int index = values.intern(valueIndex);
                indices[indexCount++] = index;
                if (index == LAST_DICTIONARY_INDEX) {
                    // The dictionary is full; its values go to the store, which the row group's
                    // cut keeps able to take every present value of the chunk.
                    giveUpDictionary();
                }
            }
            else {
                values.store(valueIndex);
                plainCount++;
            }
            presentCount++;
            // After the count takes this value, so the verdict weighs exactly what the chunk
            // holds.
            if (dictionaryAlive && indexCount == nextProbeValues) {
                probeDictionary();
            }
        }
        entryCount++;
    }

    /// Calibrates on the first call and judges the dictionary on every later one: it is predicted
    /// over the values the chunk is projected to hold ([#mayWinAt]), and given up on the second
    /// consecutive prediction that it loses. A verdict reads the projection the row group last
    /// published, which every column holds alike, so it does not depend on where in the slice the
    /// chunk is appended.
    private void probeDictionary() {
        if (!calibrated) {
            calibrate();
            return;
        }
        verdicts++;
        long horizon = Math.max(indexCount, projectedValues);
        boolean loses = !mayWinAt(horizon, anchorValues, anchorDistinct);
        if (loses && ++losingVerdicts == LOSING_VERDICTS_TO_ABANDON) {
            abandonDictionary();
            return;
        }
        if (!loses) {
            losingVerdicts = 0;
        }
        anchorValues = indexCount;
        anchorDistinct = values.dictionarySize();
        nextProbeValues = (int) Math.min(Integer.MAX_VALUE, 2L * indexCount);
    }

    /// Takes the row group's projection of the records it holds when it is cut, at the end of a
    /// slice, as the values this chunk will hold at its values per record. Before the first verdict
    /// it also moves that verdict to a quarter of the new projection, or to the next value where
    /// the chunk is already past it.
    ///
    /// @param projectedRecords the records the row group is projected to hold when it is cut
    void publishProjection(long projectedRecords) {
        projectedValues = (long) (projectedRecords * valuesPerRecord());
        if (calibrated && verdicts == 0 && dictionaryAlive) {
            nextProbeValues = Math.max(indexCount + 1, firstVerdict());
        }
    }

    private int firstVerdict() {
        return (int) Math.clamp(projectedValues / FIRST_VERDICT_DIVISOR, MIN_FIRST_VERDICT_VALUES, MAX_FIRST_VERDICT_VALUES);
    }

    /// Present values per record: one for a column that repeats nowhere, at most one where it is
    /// null, and what the chunk has seen so far for a repeated one.
    private double valuesPerRecord() {
        return maxRepLevel == 0 ? 1 : (double) presentCount / Math.max(1, recordCount);
    }

    /// Whether the dictionary is predicted to win over `horizon` values, from `distinctThen`
    /// distinct values at `valuesThen` and what the chunk holds now.
    ///
    /// A column drawing from a bounded set of values mints new ones ever more slowly, so its
    /// distinct ratio falls as the chunk fills and a dictionary that loses on a prefix can win over
    /// the chunk. Values drawn uniformly from `D` distinct ones reach `D(1 − e^(−n/D))` after `n`;
    /// the growth between the two points fixes `D`, and the curve through the current point gives
    /// the count at `horizon`. A count that grew as fast as the values extrapolates linearly. The
    /// prediction errs towards the dictionary on data that saturates faster than uniform draws,
    /// which keeps the chunk interning and leaves the decision to the exact comparison at flush.
    private boolean mayWinAt(long horizon, int valuesThen, int distinctThen) {
        int valuesNow = indexCount;
        int distinctNow = values.dictionarySize();
        double growth = (double) distinctNow / distinctThen;
        double span = (double) valuesNow / valuesThen;
        double distinct;
        if (growth >= span) {
            distinct = (double) distinctNow * horizon / valuesNow;
        }
        else if (growth <= 1) {
            distinct = distinctNow;
        }
        else {
            double d = uniformRange(valuesThen, valuesNow, growth);
            distinct = distinctNow * -Math.expm1(-horizon / d) / -Math.expm1(-valuesNow / d);
        }
        double entryBits = (double) values.dictionaryPlainBytes() * Byte.SIZE / distinctNow;
        double plainBits = (double) values.plainValueBits(presentCount) / presentCount;
        double dictionaryBits = distinct * entryBits
                + (double) horizon * LevelEncoder.bitWidth((int) Math.min(Math.ceil(distinct) - 1, Integer.MAX_VALUE));
        return dictionaryBits < horizon * plainBits;
    }

    /// The `D` for which uniform draws from `D` values grow by `growth` from `valuesThen` draws
    /// to `valuesNow`: a growth that rises with `D`, from 1 towards `valuesNow / valuesThen`,
    /// so a bisection on its logarithm finds it.
    private static double uniformRange(int valuesThen, int valuesNow, double growth) {
        double low = Math.log(valuesThen * 1e-3);
        double high = Math.log(valuesNow * 1e9);
        for (int i = 0; i < 64; i++) {
            double mid = (low + high) / 2;
            double d = Math.exp(mid);
            double atMid = -Math.expm1(-valuesNow / d) / -Math.expm1(-valuesThen / d);
            if (atMid < growth) {
                low = mid;
            }
            else {
                high = mid;
            }
        }
        return Math.exp((low + high) / 2);
    }

    /// Estimates the values this chunk will hold until the row group first projects them, and sets
    /// the first verdict at a quarter of that, within [#MIN_FIRST_VERDICT_VALUES] and
    /// [#MAX_FIRST_VERDICT_VALUES].
    ///
    /// What a value costs is measured rather than derived from the type: a dictionary entry's
    /// cost depends on value lengths the schema does not state. The estimate takes the chunk's
    /// equal share of the row group's byte target and its record target; a projection the row
    /// group has already published takes precedence.
    private void calibrate() {
        calibrated = true;
        // The value side as held, and the levels at their per-entry charge: a flat run's levels
        // are filled ahead of its values, so the level stores are not yet where the values are.
        long held = Math.max(1, values.retainedBytes() + (long) indexCount * (Integer.BYTES + levelBytesPerEntry));
        // Divided first where the product would overflow, a target that large leaving the
        // estimate far above the cap either way.
        long fromBudget = budgetBytes <= Long.MAX_VALUE / indexCount
                ? budgetBytes * indexCount / held
                : budgetBytes / held * indexCount;
        if (projectedValues == 0) {
            projectedValues = Math.min(fromBudget, (long) (targetRows * valuesPerRecord()));
        }
        anchorValues = indexCount;
        anchorDistinct = values.dictionarySize();
        nextProbeValues = Math.max(indexCount + 1, firstVerdict());
    }

    /// Gives the dictionary up after its second losing verdict, leaving flush to tell whether a
    /// dictionary might win over the whole chunk after all.
    private void abandonDictionary() {
        giveUpDictionary();
        abandonedAtVerdict = true;
    }

    /// Interns the chunk again where a sketch of its stored values says a dictionary might win
    /// over the whole chunk; the flush comparison then decides on the exact count. A chunk whose
    /// values could fill the dictionary's table is not recovered.
    private void recoverDictionary() {
        abandonedAtVerdict = false;
        if (plainCount >= LAST_DICTIONARY_INDEX) {
            return;
        }
        HyperLogLog sketch = new HyperLogLog();
        values.sketchStored(0, plainCount, sketch);
        if (!sketch.dictionaryMightWin(presentCount, ceilDiv(values.plainValueBits(presentCount), Byte.SIZE))) {
            return;
        }
        if (indices.length < plainCount) {
            indices = new int[ChunkValues.grownCapacity(indices.length, plainCount)];
        }
        values.reinternStored(indices);
        indexCount = plainCount;
        plainCount = 0;
        dictionaryAlive = true;
        cardinalityKnown = true;
    }

    /// Turns the values interned so far back into stored values and releases the dictionary, so
    /// the chunk carries its values once rather than twice. Called when two verdicts in a row
    /// predict the dictionary losing, and at flush when the comparison decides against it.
    private void giveUpDictionary() {
        for (int i = 0; i < indexCount; i++) {
            values.storeDictionaryValue(indices[i]);
        }
        plainCount += indexCount;
        indexCount = 0;
        values.dropDictionary();
        dictionaryAlive = false;
        cardinalityKnown = false;
    }

    /// Starts the next row group's chunk of this column, keeping every buffer this one grew: the
    /// level stores, the index store, the page plan and the value encoder's store are emptied by
    /// resetting their counts, and the dictionary and statistics — which describe one chunk and
    /// must never carry into the next — start over.
    void reset() {
        if (repLevels != null) {
            repLevels.reset();
        }
        if (defLevels != null) {
            defLevels.reset();
        }
        values.startChunk();
        indexCount = 0;
        plainCount = 0;
        entryCount = 0;
        numValues = 0;
        presentCount = 0;
        dictionaryPageUncompressedSize = 0;
        dictionaryAlive = values.dictionaryCapable();
        cardinalityKnown = true;
        nextProbeValues = CALIBRATION_VALUES;
        calibrated = false;
        projectedValues = 0;
        verdicts = 0;
        anchorValues = 0;
        anchorDistinct = 0;
        recordCount = 0;
        losingVerdicts = 0;
        abandonedAtVerdict = false;
    }

    /// Whether a verdict has given this chunk's dictionary up since the chunk started. Flush clears
    /// it as it decides whether to intern the chunk again, so it is meaningful only before
    /// [#encodeTo].
    boolean abandonedAtVerdict() {
        return abandonedAtVerdict;
    }

    /// The bytes this chunk retains: its level streams a byte per entry, its dictionary indices,
    /// and whatever the value encoder holds. This is what the row-group writer sums to decide when
    /// to flush, and it is measured rather than accumulated — every term is a length the buffers
    /// already track, so a value costs nothing to account for on the way in.
    ///
    /// It charges what the chunk holds, not what its buffers have grown to. The stores keep their
    /// capacity across row groups so that the writer's largest allocation is made once per file,
    /// and charging that capacity would report a freshly reset chunk as already full.
    long retainedBytes() {
        long bytes = values.retainedBytes() + (long) indexCount * Integer.BYTES;
        if (repLevels != null) {
            bytes += repLevels.length();
        }
        if (defLevels != null) {
            bytes += defLevels.length();
        }
        return bytes;
    }

    /// The most this chunk can grow by when records `[fromRecord, fromRecord + count)` of its column
    /// are appended to it.
    ///
    /// An upper bound, not a cost. Every leaf slot is charged a present value and a new
    /// dictionary entry, and every list an entry it may not emit, because what a value
    /// actually retains is only known once its dictionary has been asked about it. The writer
    /// sizes a slice with this and then cuts the row group on what the slice turned out to cost,
    /// so being conservative here shortens the last slices of a row group rather than the row
    /// group itself.
    ///
    /// [#EXCEEDS_STORES] where the range could encode to more than the codec takes in one page
    /// ([#maxPageBytes]), which a single record must fit, or could take one of the chunk's
    /// `int`-indexed stores past [#storeCapacity]: the entries it may add, which bound every
    /// level, index and value store, or the content it would add to a binary column's packed
    /// store, counted as though every present value of the chunk were stored — which is where a
    /// dictionary's values go when the chunk gives it up.
    long maxRetainedBytesFor(RecordShredder shredder, ColumnSource source, int columnIndex, int fromRecord,
                             int count) {
        long leaves = shredder.leafRange(columnIndex, fromRecord, count);
        int leafCount = (int) leaves;
        long entries = shredder.maxEntries(columnIndex, fromRecord, count);
        long content = values.contentBytesFor(source, (int) (leaves >>> Integer.SIZE), leafCount);
        if (!canTake(entries, leafCount, content)) {
            // A slice of several records is halved instead, so only a single one is counted.
            if (count > 1) {
                return EXCEEDS_STORES;
            }
            RecordCount counted = count(shredder, source, columnIndex, fromRecord);
            if (!canTake(counted.entries, counted.values, counted.content)) {
                return EXCEEDS_STORES;
            }
        }
        long bytes = entries * levelBytesPerEntry;
        long perValue = values.maxRetainedBytesPerValue();
        if (perValue != ChunkValues.VARIABLE_RETAINED_BYTES) {
            return bytes + leafCount * perValue;
        }
        return bytes + leafCount * BinaryChunkValues.variableValueOverheadBytes() + content;
    }

    /// Stands for a record range that one of the chunk's stores, or a page, cannot take.
    static final long EXCEEDS_STORES = -1;

    /// Whether the stores can take `entries` more entries and `content` more bytes of packed
    /// content. Entries are held one below the capacity, since a value store keeps one offset past
    /// its last value.
    private boolean storesCanTake(long entries, long content) {
        return entryCount + entries < storeCapacity
                && values.contentBytes(presentCount) + content <= storeCapacity;
    }

    /// The most bytes the body of a page takes that holds `entries` entries with `valueCount`
    /// values, `content` bytes of packed content among them, in the encoding the chunk writes
    /// without a dictionary: whether a dictionary will be kept is not known while values arrive,
    /// and an index stream takes no more than the values where it is.
    ///
    /// A run-length encoded stream takes at most a bit per entry more than its bit width: eight
    /// entries cost a run header and either their packed bits or one value. The value section is
    /// charged the same for the block headers of the delta encodings.
    private long maxPageBytes(long entries, int valueCount, long content) {
        long uniformValueBits = values.uniformValueBits();
        long valueBits = uniformValueBits == ChunkValues.VARIABLE_VALUE_BITS
                ? (content + (long) valueCount * Integer.BYTES) * Byte.SIZE
                : valueCount * valueEncoder.maxValueBits(uniformValueBits);
        // A byte retained per entry for each level stream, so as many streams.
        long levelBits = entries * (levelBitsPerEntry + levelBytesPerEntry);
        return ceilDiv(levelBits + valueBits + valueCount + valueEncoder.pageOverheadBits(), Byte.SIZE)
                + PAGE_FRAMING_BYTES;
    }

    /// More than the parts of a page body that do not grow with it take, besides what the encoder
    /// states ([ValueEncoder#pageOverheadBits]): the length prefixes of the level streams, the index
    /// bit width and the padding that ends each of these streams.
    private static final int PAGE_FRAMING_BYTES = 64;

    /// Whether the chunk can take `entries` more entries with `valueCount` values, `content` bytes
    /// of packed content among them: in its stores, and in one page.
    private boolean canTake(long entries, int valueCount, long content) {
        return storesCanTake(entries, content) && compressor.accepts(maxPageBytes(entries, valueCount, content));
    }

    /// Shreds record `record` to count what it holds, where its offsets give only the most it could:
    /// a null element takes no value.
    private RecordCount count(RecordShredder shredder, ColumnSource source, int columnIndex, int record) {
        RecordCount counted = new RecordCount(values, source);
        shredder.shred(columnIndex, record, 1, counted);
        return counted;
    }

    /// Counts the entries, the present values and their packed content shredded into it.
    private static final class RecordCount implements RecordShredder.LevelSink {

        private final ChunkValues chunkValues;
        private final ColumnSource source;
        private long entries;
        private int values;
        private long content;

        RecordCount(ChunkValues chunkValues, ColumnSource source) {
            this.chunkValues = chunkValues;
            this.source = source;
        }

        @Override
        public void accept(int repetitionLevel, int definitionLevel, int valueIndex) {
            entries++;
            if (valueIndex >= 0) {
                values++;
                content += chunkValues.contentBytesFor(source, valueIndex, 1);
            }
        }
    }

    /// The failure for a single record that this chunk cannot take even when empty, and which no
    /// row group can therefore hold: one its stores cannot take, or one that no page can.
    IllegalArgumentException recordTooLarge(RecordShredder shredder, ColumnSchema column, ColumnSource source,
                                            int columnIndex, int record) {
        RecordCount counted = count(shredder, source, columnIndex, record);
        if (storesCanTake(counted.entries, counted.content)) {
            return new IllegalArgumentException("A record is too large for a data page: its values for column '"
                    + column.fieldPath() + "' take up to "
                    + maxPageBytes(counted.entries, counted.values, counted.content)
                    + " bytes encoded, more than a page compressed with " + codec + " can hold");
        }
        return new IllegalArgumentException("A record is too large for a row group: its values for column '"
                + column.fieldPath() + "' take " + counted.entries + " entries and "
                + counted.content + " bytes, and a column chunk holds at most "
                + (storeCapacity - 1) + " entries and " + storeCapacity + " bytes of values");
    }

    /// A column chunk as written: its metadata, its page index and its Bloom filter.
    ///
    /// @param columnIndex the chunk's `ColumnIndex`, `null` where the chunk cannot have one
    /// @param bloomFilter the chunk's Bloom filter bitset, `null` where its column has none
    record Flushed(ColumnMetaData metaData, ColumnIndex columnIndex, OffsetIndex offsetIndex, byte[] bloomFilter) {

        /// This chunk with its offsets, which [#encodeTo] records from the chunk's first byte,
        /// moved to where that byte lands in the file.
        Flushed at(long chunkStart) {
            ColumnMetaData m = metaData;
            ColumnMetaData placed = new ColumnMetaData(m.type(), m.encodings(), m.pathInSchema(), m.codec(),
                    m.numValues(), m.totalUncompressedSize(), m.totalCompressedSize(), m.keyValueMetadata(),
                    m.dataPageOffset() + chunkStart,
                    m.dictionaryPageOffset() == null ? null : m.dictionaryPageOffset() + chunkStart,
                    m.statistics(), m.geospatialStatistics(), m.bloomFilterOffset(), m.bloomFilterLength(),
                    m.encodingStats(), m.sizeStatistics());
            List<PageLocation> pages = new ArrayList<>(offsetIndex.pageLocations().size());
            for (PageLocation page : offsetIndex.pageLocations()) {
                pages.add(new PageLocation(page.offset() + chunkStart, page.compressedPageSize(),
                        page.firstRowIndex()));
            }
            return new Flushed(placed, columnIndex,
                    new OffsetIndex(List.copyOf(pages), offsetIndex.unencodedByteArrayDataBytes()), bloomFilter);
        }
    }

    /// Encodes the whole column chunk — dictionary page (when present) then data pages — into
    /// `sink`, and returns its metadata and page index with every offset counted from the chunk's
    /// first byte; [Flushed#at] places them in the file.
    ///
    /// Touches nothing but this chunk's own state, the shared, thread-safe [Compressor] and array
    /// pool, and its page bodies until it hands them to `handoff`, so the chunks of one row group can
    /// be encoded on different threads.
    ///
    /// @param handoff where page bodies are handed to workers, or `null` to compress every
    ///        page on the calling thread
    Flushed encodeTo(ChunkSink sink, ColumnSchema column, PageHandOff handoff) throws IOException {
        if (abandonedAtVerdict) {
            recoverDictionary();
        }
        // Read the cardinality before the dictionary can be given up below: a chunk that still
        // has the structure it counted with can state the count exactly, whichever encoding the
        // comparison then chooses.
        long distinctCount = cardinalityKnown ? values.exactDistinctCount() : ChunkValues.UNKNOWN_DISTINCT_COUNT;
        boolean hasDictionary = dictionaryWins();
        if (!hasDictionary && indexCount > 0) {
            // The values are interned but the chunk is not paying for a dictionary, so resolve
            // them back into stored values and encode those.
            giveUpDictionary();
        }
        int dictionarySize = hasDictionary ? values.dictionarySize() : 0;
        long dataPageOffset = 0;
        Long dictionaryPageOffset = null;
        long dictionaryCompressedSize = 0;
        long dictionaryUncompressedSize = 0;
        if (hasDictionary) {
            dictionaryPageOffset = 0L;
            dictionaryCompressedSize = writeDictionaryPage(sink);
            dataPageOffset = dictionaryCompressedSize;
            dictionaryUncompressedSize = dictionaryPageUncompressedSize;
        }
        // What a value costs is settled now that the encoding is: an index against the
        // dictionary, or the value itself. Read once for the whole chunk where every value costs
        // the same, which is every column but a variable-width `BYTE_ARRAY` one.
        long indexBits = hasDictionary ? LevelEncoder.bitWidth(dictionarySize - 1) : 0;
        long uniformValueBits = hasDictionary ? indexBits : valueEncoder.maxValueBits(values.uniformValueBits());
        long pageOverheadBits = hasDictionary ? 0 : valueEncoder.pageOverheadBits();
        if (!hasDictionary) {
            values.prepareEncoding(valueEncoder);
        }
        // A dictionary chunk's values are its indices, one width whatever the values behind them
        // were, so its store's offsets say nothing about what its pages carry.
        int[] valueOffsets = hasDictionary ? null : values.storedValueOffsets();
        // A binary dictionary small enough to track per entry is scanned page by page for the
        // distinct entries each page names, so its statistics compare each entry once rather than
        // each value. Any other page is read once, value by value, a dictionary page for its
        // bounds and its largest index together.
        boolean trackEntries = hasDictionary && !values.scansDictionaryPagesByValue()
                && dictionarySize <= MAX_TRACKED_DICTIONARY_ENTRIES;
        ColumnIndexBuilder columnIndex = new ColumnIndexBuilder(values, boundedStatistics);
        SizeStatisticsBuilder sizes = new SizeStatisticsBuilder(column);
        byte[] repetitions = maxRepLevel > 0 ? repLevels.array() : null;
        byte[] definitions = maxDefLevel > 0 ? defLevels.array() : null;
        DataPageWriter pages = new DataPageWriter(sink, codec, compressor, pageVersion, handoff, bodyArrays,
                dataPageOffset);
        int dataPageCount = 0;
        int entryFrom = 0;
        int valueFrom = 0;
        long firstRow = 0;
        try {
            while (entryFrom < entryCount) {
                long cut = pageCut(entryFrom, valueFrom, uniformValueBits, pageOverheadBits, valueOffsets);
                int entries = (int) (cut >>> Integer.SIZE);
                int valueCount = (int) cut;
                long nulls = entries - valueCount;
                int maxIndex = 0;
                if (trackEntries) {
                    int distinct = collectPageEntries(valueFrom, valueCount, dictionarySize);
                    maxIndex = trackedMaxIndex;
                    columnIndex.add(values.dictionaryPageStatistics(pageEntries, pageEntryOccurrences, distinct,
                            valueCount, nulls));
                }
                else if (hasDictionary) {
                    PageBounds bounds = values.pageStatistics(indices, valueFrom, valueCount, nulls);
                    maxIndex = bounds.dictionaryMaxIndex();
                    columnIndex.add(bounds);
                }
                else {
                    columnIndex.add(values.pageStatistics(null, valueFrom, valueCount, nulls));
                }
                long unencodedBytes = sizes.countsBytes()
                        ? values.unencodedBytes(hasDictionary ? indices : null, valueFrom, valueCount)
                        : 0;
                sizes.add(repetitions, definitions, entryFrom, entries, unencodedBytes);
                buildBody(entryFrom, entries, valueFrom, valueCount, dictionarySize, maxIndex);
                int rows = records(entryFrom, entries);
                pages.write(body, new DataPageWriter.Shape(entries, entries - valueCount, rows,
                        pageRepetitionLevelsLength, pageDefinitionLevelsLength,
                        dictionarySize > 0 ? Encoding.RLE_DICTIONARY : valueEncoder.encoding(), firstRow));
                dataPageCount++;
                firstRow += rows;
                entryFrom += entries;
                valueFrom += valueCount;
                numValues += entries;
            }
            pages.finish();
        }
        catch (Throwable t) {
            // No other thread may still compress one of this chunk's bodies once the failure
            // leaves.
            pages.abandon();
            throw t;
        }
        PageType dataPageType = pageVersion == DataPageVersion.V2 ? PageType.DATA_PAGE_V2 : PageType.DATA_PAGE;
        // Page headers are stored uncompressed either way; only the bodies differ, so the
        // compressed total is what was actually written and the uncompressed total restores
        // each body to its pre-compression size.
        long totalCompressed = dictionaryCompressedSize + pages.storedBytes();
        long totalUncompressed = dictionaryUncompressedSize + pages.uncompressedBytes();
        ColumnMetaData metaData = new ColumnMetaData(
                type,
                encodings(hasDictionary),
                column.fieldPath(),
                codec,
                numValues,
                totalUncompressed,
                totalCompressed,
                Map.of(),
                dataPageOffset,
                dictionaryPageOffset,
                statistics(distinctCount),
                null,
                null,
                null,
                hasDictionary
                        ? List.of(
                                new PageEncodingStats(PageType.DICTIONARY_PAGE, Encoding.PLAIN, 1),
                                new PageEncodingStats(dataPageType, Encoding.RLE_DICTIONARY, dataPageCount))
                        : List.of(new PageEncodingStats(dataPageType, valueEncoder.encoding(), dataPageCount)),
                sizes.build());
        return new Flushed(metaData,
                columnIndex.build(sizes.repetitionLevelHistograms(), sizes.definitionLevelHistograms()),
                new OffsetIndex(List.copyOf(pages.locations()), sizes.unencodedByteArrayDataBytes()),
                bloomFilter(hasDictionary, distinctCount));
    }

    /// The chunk's Bloom filter bitset, or `null` where its column has none.
    ///
    /// Sized for the chunk's distinct values where it knows them, and for its present values,
    /// which bound them, where it does not; then folded to the fewest blocks that still meet the
    /// target probability on the bits set, which gives back what a bound overstated. A dictionary
    /// chunk hashes its entries rather than its values, each distinct value once.
    ///
    /// @param hasDictionary whether the chunk is written with its dictionary
    /// @param distinctCount the chunk's exact cardinality, or [ChunkValues#UNKNOWN_DISTINCT_COUNT]
    private byte[] bloomFilter(boolean hasDictionary, long distinctCount) {
        if (bloomFilterFpp == NO_BLOOM_FILTER) {
            return null;
        }
        long expected = distinctCount != ChunkValues.UNKNOWN_DISTINCT_COUNT ? distinctCount : presentCount;
        SplitBlockBloomFilterBuilder filter = SplitBlockBloomFilterBuilder.forDistinctValues(expected,
                bloomFilterFpp);
        values.insertInto(filter, hasDictionary);
        filter.foldToTargetFpp(bloomFilterFpp);
        return filter.toBytes();
    }

    /// The records that start among the `entries` entries from `entryFrom`. A page starts at a
    /// record boundary, so these are the records the page holds.
    private int records(int entryFrom, int entries) {
        if (maxRepLevel == 0) {
            return entries;
        }
        byte[] levels = repLevels.array();
        int records = 0;
        for (int entry = entryFrom; entry < entryFrom + entries; entry++) {
            if (levels[entry] == 0) {
                records++;
            }
        }
        return records;
    }

    /// Whether the dictionary is worth keeping over what this chunk holds: the dictionary body
    /// plus an index stream at the bit width its cardinality needs, against the values written
    /// `PLAIN`. At flush this decides the chunk's encoding; against a prefix it is what
    /// [#probeDictionary] weighs, which is the same question asked earlier and of less data.
    /// Sizes are compared uncompressed — comparing compressed sizes would
    /// mean trial-compressing both forms, which is not repaid by the rare chunk where compression
    /// reverses the ranking — and the index stream's run headers are left out of the estimate,
    /// being a fraction of a percent of it.
    private boolean dictionaryWins() {
        if (!dictionaryAlive || values.dictionarySize() == 0) {
            return false;
        }
        // A dictionary whose page the codec cannot take is no option at all.
        if (!compressor.accepts(values.dictionaryPlainBytes())) {
            return false;
        }
        long indexBits = (long) indexCount * LevelEncoder.bitWidth(values.dictionarySize() - 1);
        long dictionaryBytes = values.dictionaryPlainBytes() + ceilDiv(indexBits, Byte.SIZE);
        return dictionaryBytes < ceilDiv(values.plainValueBits(presentCount), Byte.SIZE);
    }

    private static long ceilDiv(long numerator, long denominator) {
        return (numerator + denominator - 1) / denominator;
    }

    /// The chunk statistics, carrying the exact distinct count where the chunk knows it, and with
    /// the bounds dropped when this column's sort order is not the one its collector computes in.
    /// See [StatisticsOrder].
    private Statistics statistics(long distinctCount) {
        Statistics statistics = values.statistics();
        if (distinctCount != ChunkValues.UNKNOWN_DISTINCT_COUNT) {
            statistics = new Statistics(statistics.minValue(), statistics.maxValue(), statistics.nullCount(),
                    distinctCount, statistics.isMinMaxDeprecated(), statistics.isMinValueExact(),
                    statistics.isMaxValueExact(), statistics.nanCount());
        }
        return boundedStatistics ? statistics : StatisticsOrder.withoutBounds(statistics);
    }

    /// Where the page starting at `entryFrom` ends: its entry count in the high half of the
    /// result and the present values among them in the low half, the two being found in one walk
    /// because the second follows from the first. It takes whole records while they fit the byte
    /// target, the record target and the entry limit, and at least one record, since the page
    /// index requires every page to start at a record boundary: a record larger than the byte
    /// target or the entry limit ends the page it starts.
    ///
    /// A page is cut here rather than while records arrive because only here is what it costs
    /// known. The chunk's encoding is settled, so a value costs the index that will represent it
    /// rather than the value it was measured as on the way in — the difference between a page of
    /// a dictionary column carrying its target in values and carrying its target in indices.
    /// Levels are charged the width their stream encodes at, which the RLE beats on any column
    /// whose levels run, so a levelled page comes out at or under the target rather than over it.
    ///
    /// `pageOverheadBits` is what the page's value section costs beyond its values, charged
    /// before the first of them.
    private long pageCut(int entryFrom, int valueFrom, long uniformValueBits, long pageOverheadBits,
                         int[] offsets) {
        // Every entry costs the same wherever the column is unlevelled and its values are one
        // width — a dictionary chunk included, its indices being one width by construction — and
        // every entry is a record. An `OPTIONAL` column whose remaining entries are all present, as
        // many values left as entries, is such a column too, its definition levels charged alike.
        // Then where the page ends is arithmetic, and the walk below is for the columns that need it.
        if (offsets == null && maxRepLevel == 0
                && (maxDefLevel == 0 || entryCount - entryFrom == presentCount - valueFrom)) {
            long entryBits = levelBitsPerEntry + uniformValueBits;
            long fit = Math.min(Math.min(pageTargetRows, maxPageEntries),
                    Math.max(1, (pageTargetBits - pageOverheadBits) / Math.max(1, entryBits)));
            int entries = (int) Math.min(entryCount - entryFrom, fit);
            return pageCut(entries, entries);
        }
        byte[] definitions = maxDefLevel > 0 ? defLevels.array() : null;
        byte[] repetitions = maxRepLevel > 0 ? repLevels.array() : null;
        long bits = pageOverheadBits;
        int value = valueFrom;
        int records = 0;
        // The start of the page's last record, and the present values before it: where the page
        // ends if the record it is in overflows the byte target.
        int recordStart = entryFrom;
        int valuesBeforeRecord = valueFrom;
        // Set once the page's first record alone overflows the byte target or the entry limit:
        // the page ends where that record does.
        boolean full = false;
        for (int entry = entryFrom; entry < entryCount; entry++) {
            if (repetitions == null || repetitions[entry] == 0) {
                if (entry > entryFrom && (full || records == pageTargetRows)) {
                    return pageCut(entry - entryFrom, value - valueFrom);
                }
                recordStart = entry;
                valuesBeforeRecord = value;
                records++;
            }
            boolean present = definitions == null || (definitions[entry] & 0xFF) == maxDefLevel;
            long entryBits = levelBitsPerEntry;
            if (present) {
                entryBits += offsets == null
                        ? uniformValueBits
                        : (long) (Integer.BYTES + offsets[value + 1] - offsets[value]) * Byte.SIZE;
            }
            if (!full && entry > entryFrom
                    && (bits + entryBits > pageTargetBits || entry - entryFrom == maxPageEntries)) {
                if (recordStart > entryFrom) {
                    return pageCut(recordStart - entryFrom, valuesBeforeRecord - valueFrom);
                }
                full = true;
            }
            bits += entryBits;
            if (present) {
                value++;
            }
        }
        return pageCut(entryCount - entryFrom, value - valueFrom);
    }

    private static long pageCut(int entries, int valueCount) {
        return ((long) entries << Integer.SIZE) | Integer.toUnsignedLong(valueCount);
    }

    /// Frames one page's body: the repetition and definition level streams (each RLE, and under
    /// [DataPageVersion#V1] each prefixed by a 4-byte little-endian length) ahead of the value
    /// section, recording the streams' lengths in [#pageRepetitionLevelsLength] and
    /// [#pageDefinitionLevelsLength]. For a dictionary
    /// page the value section is a 1-byte index bit width followed by the RLE/bit-packed indices
    /// (running to the page end, not length-prefixed); otherwise it is the page's present values
    /// under [#storedEncoding]. `dictionarySize` is the chunk's dictionary size, which says only
    /// whether the chunk is dictionary-encoded; the page's index bit width comes from its own
    /// largest index, `maxIndex`.
    private void buildBody(int entryFrom, int entries, int valueFrom, int valueCount, int dictionarySize,
                           int maxIndex) {
        body.reset();
        pageRepetitionLevelsLength = maxRepLevel > 0
                ? writeLevels(body, repLevels, entryFrom, entries, maxRepLevel)
                : 0;
        pageDefinitionLevelsLength = maxDefLevel > 0
                ? writeLevels(body, defLevels, entryFrom, entries, maxDefLevel)
                : 0;
        if (dictionarySize > 0) {
            // Each page declares its own index bit width, so a page carries only the bits its own
            // largest index needs rather than the bits the dictionary's final size would need.
            // A page with no present value has no index to size, and falls back to the chunk's.
            int bitWidth = valueCount > 0
                    ? LevelEncoder.bitWidth(maxIndex)
                    : LevelEncoder.bitWidth(dictionarySize - 1);
            body.write(bitWidth);
            rle.reset(bitWidth);
            rle.writeInts(indices, valueFrom, valueCount);
            // Finished first and into a local: finishing may replace the encoder's buffer, and
            // argument evaluation would otherwise take the array before the length that describes
            // it.
            int encoded = rle.finished();
            body.write(rle.buffer(), 0, encoded);
        }
        else {
            values.encodeInto(body, valueEncoder, valueFrom, valueCount);
        }
    }

    /// The encoding a chunk without a dictionary writes its values with: the column's policy,
    /// with [ColumnEncoding#AUTO] resolving to `PLAIN` — the outcome of a comparison the
    /// dictionary lost, or of a chunk with nothing to intern.
    private ColumnEncoding storedEncoding() {
        return encoding == ColumnEncoding.AUTO ? ColumnEncoding.PLAIN : encoding;
    }

    /// The encoder of `encoding`, the [#storedEncoding] of a column of `type`. Configuration
    /// validation has already refused every pair the type cannot carry, so one reaching here is a
    /// writer defect rather than a caller's mistake.
    private static ValueEncoder valueEncoder(ColumnEncoding encoding, PhysicalType type) {
        if (!EncodingSupport.supports(encoding, type)) {
            throw new IllegalStateException("Encoding " + encoding + " is not applicable to a " + type + " column");
        }
        return switch (encoding) {
            case PLAIN -> PlainEncoder.INSTANCE;
            case BYTE_STREAM_SPLIT -> ByteStreamSplitEncoder.INSTANCE;
            case DELTA_BINARY_PACKED -> new DeltaBinaryPackedEncoder();
            case DELTA_LENGTH_BYTE_ARRAY -> new DeltaLengthByteArrayEncoder();
            case DELTA_BYTE_ARRAY -> new DeltaByteArrayEncoder();
            case ALP -> new AlpEncoder(type == PhysicalType.DOUBLE ? Double.BYTES : Float.BYTES);
            case AUTO -> throw new IllegalStateException("AUTO resolves before it is written");
        };
    }

    /// Collects the distinct dictionary entries the page's values `[valueFrom, valueFrom +
    /// valueCount)` name into [#pageEntries], in first-seen order, with how often each occurs in
    /// [#pageEntryOccurrences], and the largest of them into [#trackedMaxIndex]. Returns how many
    /// there are. An entry is marked with the page's stamp, so no per-page clearing is needed.
    private int collectPageEntries(int valueFrom, int valueCount, int dictionarySize) {
        if (entryStamps.length < dictionarySize) {
            entryStamps = new int[dictionarySize];
            entrySlots = new int[dictionarySize];
            pageStamp = 0;
        }
        else if (pageStamp == Integer.MAX_VALUE) {
            Arrays.fill(entryStamps, 0);
            pageStamp = 0;
        }
        int stamp = ++pageStamp;
        int distinct = 0;
        int max = 0;
        for (int i = valueFrom; i < valueFrom + valueCount; i++) {
            int entry = indices[i];
            max = Math.max(max, entry);
            if (entryStamps[entry] == stamp) {
                pageEntryOccurrences[entrySlots[entry]]++;
                continue;
            }
            if (distinct == pageEntries.length) {
                int capacity = Math.max(MIN_PAGE_ENTRIES, distinct * 2);
                pageEntries = Arrays.copyOf(pageEntries, capacity);
                pageEntryOccurrences = Arrays.copyOf(pageEntryOccurrences, capacity);
            }
            entryStamps[entry] = stamp;
            entrySlots[entry] = distinct;
            pageEntries[distinct] = entry;
            pageEntryOccurrences[distinct++] = 1;
        }
        trackedMaxIndex = max;
        return distinct;
    }

    /// Writes the dictionary page to `sink`: a `DICTIONARY_PAGE` header, then the distinct values,
    /// `PLAIN`-encoded in index order and compressed with the chunk's codec. Records the page's
    /// uncompressed size (header plus uncompressed body) for the chunk metadata.
    ///
    /// @return the page's size as stored, header included
    private long writeDictionaryPage(ChunkSink sink) throws IOException {
        ByteArrayBuilder body = new ByteArrayBuilder();
        values.encodeDictionaryBody(body);
        int bodyLength = body.length();
        byte[] stored = codec == CompressionCodec.UNCOMPRESSED
                ? body.array()
                : compressor.compress(body.array(), 0, bodyLength);
        int storedLength = codec == CompressionCodec.UNCOMPRESSED ? bodyLength : stored.length;
        CRC32 crc = new CRC32();
        crc.update(stored, 0, storedLength);
        ThriftCompactWriter header = new ThriftCompactWriter();
        PageHeaderWriter.writeDictionaryPageV1(header, values.dictionarySize(), bodyLength, storedLength,
                (int) crc.getValue(), Encoding.PLAIN);
        byte[] headerBytes = header.toByteArray();
        dictionaryPageUncompressedSize = (long) headerBytes.length + bodyLength;
        sink.write(headerBytes, 0, headerBytes.length, false);
        sink.write(stored, 0, storedLength, false);
        return (long) headerBytes.length + storedLength;
    }

    /// The deduplicated set of encodings the chunk actually uses: `RLE` for the level streams
    /// where the column is levelled, the encoding its data pages carry, and `PLAIN` additionally
    /// where a dictionary page is present, that body being `PLAIN` itself.
    ///
    /// `PLAIN` is listed only when something in the chunk is actually plain. Listing it
    /// unconditionally was true while a chunk was either `PLAIN` or a dictionary whose body is,
    /// and stops being true of a chunk written with an optional encoding.
    private List<Encoding> encodings(boolean hasDictionary) {
        List<Encoding> encodings = new ArrayList<>(3);
        if (maxDefLevel > 0 || maxRepLevel > 0) {
            encodings.add(Encoding.RLE);
        }
        if (hasDictionary) {
            encodings.add(Encoding.PLAIN);
            encodings.add(Encoding.RLE_DICTIONARY);
        }
        else {
            encodings.add(valueEncoder.encoding());
        }
        return encodings;
    }

    /// Appends one level stream to the page body and returns its length: under
    /// [DataPageVersion#V1] a 4-byte little-endian length, then the stream; under
    /// [DataPageVersion#V2] the stream alone, its length going into the page header. The length
    /// is only known once the stream is encoded, so its four bytes are reserved and filled
    /// afterwards rather than the stream being built elsewhere to be measured and copied.
    private int writeLevels(ByteArrayBuilder body, ByteArrayBuilder levels, int from, int count, int maxLevel) {
        boolean prefixed = pageVersion == DataPageVersion.V1;
        int lengthAt = prefixed ? body.reserve(Integer.BYTES) : -1;
        int start = body.length();
        LevelEncoder.writeInto(rle, levels.array(), from, count, maxLevel);
        int encoded = rle.finished();
        body.write(rle.buffer(), 0, encoded);
        int length = body.length() - start;
        if (prefixed) {
            // After the stream has been written: appending may have replaced the backing array.
            writeIntLittleEndian(body.array(), lengthAt, length);
        }
        return length;
    }

    private static void writeIntLittleEndian(byte[] dest, int at, int value) {
        dest[at] = (byte) value;
        dest[at + 1] = (byte) (value >>> 8);
        dest[at + 2] = (byte) (value >>> 16);
        dest[at + 3] = (byte) (value >>> 24);
    }
}
