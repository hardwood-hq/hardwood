/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.internal;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import dev.hardwood.InputFile;
import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.reader.decode.DictionaryParser;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PageEncodingStats;
import dev.hardwood.metadata.PageType;

/// How a column chunk's values are encoded, as opposed to the flat `encodings`
/// list the chunk declares. Shared by `dive` and `hardwood inspect columns` so
/// the same chunk reads the same on both.
public final class Encodings {

    private Encodings() {
    }

    /// The encodings the chunk's *data* pages use. Read from `encoding_stats`
    /// where the writer records it, since that distinguishes dictionary-encoded
    /// data pages from the dictionary page itself and exposes a mid-chunk
    /// fallback — `PLAIN+DICT`, a dictionary the writer abandoned partway — that
    /// the flat `encodings` list cannot express. Falls back to that list,
    /// without the level encodings, when the field is absent.
    public static Set<Encoding> dataPages(ColumnMetaData metaData) {
        Set<Encoding> encodings = new TreeSet<>();
        for (PageEncodingStats stat : metaData.encodingStats()) {
            if (stat.count() > 0 && isDataPage(stat.pageType())) {
                encodings.add(stat.encoding());
            }
        }
        if (encodings.isEmpty()) {
            encodings.addAll(metaData.encodings());
            // The level streams are RLE regardless of how the values are
            // encoded, so it says nothing about the values themselves.
            encodings.remove(Encoding.RLE);
            encodings.remove(Encoding.BIT_PACKED);
        }
        return encodings;
    }

    /// One line per encoding the chunk's data pages use, for a reader to see
    /// how much of the chunk each one covers: with its page count and share
    /// where the writer recorded `encoding_stats`, by name alone where
    /// [#dataPages] fell back to the declared list. Dictionary encodings come
    /// first and the rest follow in enum order. That is the order a writer that
    /// abandons its dictionary produces, but `encoding_stats` records no page
    /// order, so the lines claim none. Names are padded to a common width so
    /// the counts line up.
    ///
    /// @return the lines, or a single [Strings#ABSENT_VALUE] for a chunk
    ///         declaring nothing but the level encodings
    public static List<String> dataPageLines(ColumnMetaData metaData) {
        Map<Encoding, Integer> counts = new EnumMap<>(Encoding.class);
        for (PageEncodingStats stat : metaData.encodingStats()) {
            if (stat.count() > 0 && isDataPage(stat.pageType())) {
                counts.merge(stat.encoding(), stat.count(), Integer::sum);
            }
        }
        if (counts.isEmpty()) {
            List<Encoding> names = dictionaryFirst(dataPages(metaData));
            if (names.isEmpty()) {
                return List.of(Strings.ABSENT_VALUE);
            }
            List<String> lines = new ArrayList<>(names.size());
            for (Encoding encoding : names) {
                lines.add(encoding.name());
            }
            return lines;
        }
        List<Encoding> encodings = dictionaryFirst(counts.keySet());
        int[] pages = new int[encodings.size()];
        int nameWidth = 0;
        for (int i = 0; i < encodings.size(); i++) {
            pages[i] = counts.get(encodings.get(i));
            nameWidth = Math.max(nameWidth, encodings.get(i).name().length());
        }
        int[] shares = shares(pages);
        List<String> lines = new ArrayList<>(encodings.size());
        for (int i = 0; i < encodings.size(); i++) {
            lines.add(Strings.padRight(encodings.get(i).name(), nameWidth)
                    + Fmt.fmt("  %,d ", pages[i])
                    + (pages[i] == 1 ? "page" : "pages")
                    + "  (" + (shares[i] == 0 ? "<1" : String.valueOf(shares[i])) + "%)");
        }
        return lines;
    }

    /// The dictionary's cardinality: its entry count against the values it
    /// could hold an entry for, and the share that makes.
    ///
    /// The share separates a dictionary that pays for itself from one that is a
    /// verbatim second copy of the column. At 100% every value is distinct, so
    /// the values are stored once in the dictionary page and once more as a
    /// stream of distinct indices, and no codec undoes the second copy — the
    /// indices are high-entropy by construction.
    ///
    /// @param entries distinct values the dictionary holds; not negative
    /// @param values values it could hold an entry for — the present-value
    ///        count where that is known, since nulls never reach a dictionary;
    ///        greater than zero
    public static String cardinality(long entries, long values) {
        if (entries < 0 || values <= 0) {
            throw new IllegalArgumentException(
                    "Cardinality needs a known entry count and at least one value, got " + entries + " entries for " + values + " values");
        }
        return Fmt.fmt("%,d %s for %,d values  (%s)", entries, entries == 1 ? "entry" : "entries", values,
                percentage(entries, values));
    }

    private static List<Encoding> dictionaryFirst(Collection<Encoding> encodings) {
        List<Encoding> ordered = new ArrayList<>(encodings.size());
        for (Encoding encoding : new TreeSet<>(encodings)) {
            if (isDictionary(encoding)) {
                ordered.add(encoding);
            }
        }
        for (Encoding encoding : new TreeSet<>(encodings)) {
            if (!isDictionary(encoding)) {
                ordered.add(encoding);
            }
        }
        return ordered;
    }

    private static boolean isDictionary(Encoding encoding) {
        return encoding == Encoding.PLAIN_DICTIONARY || encoding == Encoding.RLE_DICTIONARY;
    }

    /// Whole-percent shares of the total by largest remainder, so that they
    /// add up to 100 where rounding each on its own could give 99 or 101. A tie
    /// goes to the entry listed first.
    private static int[] shares(int[] pages) {
        long total = 0;
        for (int count : pages) {
            total += count;
        }
        int[] shares = new int[pages.length];
        long[] remainders = new long[pages.length];
        long assigned = 0;
        for (int i = 0; i < pages.length; i++) {
            long scaled = 100L * pages[i];
            shares[i] = Math.toIntExact(scaled / total);
            remainders[i] = scaled % total;
            assigned += shares[i];
        }
        for (long left = 100 - assigned; left > 0; left--) {
            int largest = 0;
            for (int i = 1; i < pages.length; i++) {
                if (remainders[i] > remainders[largest]) {
                    largest = i;
                }
            }
            shares[largest]++;
            remainders[largest] = -1;
        }
        return shares;
    }

    private static boolean isDataPage(PageType pageType) {
        return pageType == PageType.DATA_PAGE || pageType == PageType.DATA_PAGE_V2;
    }

    /// How many distinct values the chunk's dictionary holds, or -1 when the
    /// chunk has none, or keeps its data in another file under the split-file
    /// layout, where the offsets address that file and not this one.
    ///
    /// The dictionary page is located as the dictionary load locates it
    /// ([DictionaryParser#readPageHeader]): at `dictionary_page_offset`, or, for a
    /// chunk that omits that optional field, at the chunk's first page. A chunk that
    /// omits it and declares no dictionary encoding has no dictionary page, and is
    /// answered without a read.
    ///
    /// Only the dictionary page's *header* is read, so the cost is one short
    /// seek and no decode however large the dictionary is — the entry count is
    /// `num_values` on that header, and nothing here touches the entries.
    ///
    /// A header that cannot be read is a damaged file rather than an unknown
    /// count, so the failure propagates for the caller to place and report.
    ///
    /// @throws IOException if the header bytes cannot be read
    public static long dictionaryEntries(ColumnChunk chunk, InputFile inputFile) throws IOException {
        ColumnMetaData metaData = chunk.metaData();
        if (!chunk.filePath().isEmpty()
                || (metaData.dictionaryPageOffset() == null && !declaresDictionaryEncoding(metaData))) {
            return -1;
        }
        PageHeader header = DictionaryParser.readPageHeader(inputFile, chunk, "");
        return header != null && header.dictionaryPageHeader() != null
                ? header.dictionaryPageHeader().numValues()
                : -1;
    }

    private static boolean declaresDictionaryEncoding(ColumnMetaData metaData) {
        return metaData.encodings().contains(Encoding.PLAIN_DICTIONARY)
                || metaData.encodings().contains(Encoding.RLE_DICTIONARY);
    }

    /// Abbreviated, `+`-joined label for a set of encodings. Ordered by the
    /// enum rather than by the caller's iteration order, so the same chunk
    /// reads the same however the set reached here — a `Set.of` iterates in an
    /// order that varies between JVM runs, and this string is what a reader
    /// compares between two invocations.
    ///
    /// @return the label, or [Strings#ABSENT_VALUE] for an empty set — a chunk
    ///         declaring nothing but the level encodings has no data-page
    ///         encoding to name
    public static String label(Collection<Encoding> encodings) {
        if (encodings.isEmpty()) {
            return Strings.ABSENT_VALUE;
        }
        StringBuilder label = new StringBuilder();
        for (Encoding encoding : new TreeSet<>(encodings)) {
            if (!label.isEmpty()) {
                label.append('+');
            }
            label.append(abbreviate(encoding));
        }
        return label.toString();
    }

    /// The encoding label with the dictionary's cardinality appended, as the
    /// share of the values it holds an entry for.
    ///
    /// `DICT` alone cannot separate a dictionary that pays for itself from one
    /// that is a verbatim second copy of the column: both read the same. At
    /// 100% every value is distinct, so the values are stored once in the
    /// dictionary page and once more as a stream of distinct indices, and no
    /// codec undoes the second copy — the indices are high-entropy by
    /// construction. Reading `100%` is the signal to look at the column;
    /// what to encode it as instead is not a question the footer can answer.
    ///
    /// @param entries distinct values the dictionary holds, or -1 when unknown
    /// @param values values it could hold an entry for — the present-value
    ///        count where that is known, since nulls never reach a dictionary
    public static String label(Collection<Encoding> encodings, long entries, long values) {
        String label = label(encodings);
        if (entries < 0 || values <= 0 || !usesDictionary(encodings)) {
            return label;
        }
        return label + " " + percentage(entries, values);
    }

    /// Rounds to whole percent — the reading is "all of them" or "hardly any",
    /// not a measurement. A non-zero cardinality that rounds to zero renders
    /// `<1%` so it cannot be read as "no dictionary".
    private static String percentage(long entries, long values) {
        double share = 100.0 * entries / values;
        if (share > 0 && share < 0.5) {
            return "<1%";
        }
        return Math.round(share) + "%";
    }

    private static boolean usesDictionary(Collection<Encoding> encodings) {
        return encodings.contains(Encoding.RLE_DICTIONARY)
                || encodings.contains(Encoding.PLAIN_DICTIONARY);
    }

    private static String abbreviate(Encoding encoding) {
        return switch (encoding) {
            case PLAIN_DICTIONARY, RLE_DICTIONARY -> "DICT";
            case DELTA_BINARY_PACKED -> "DELTA";
            case DELTA_LENGTH_BYTE_ARRAY -> "DELTA_LEN";
            case DELTA_BYTE_ARRAY -> "DELTA_BA";
            case BYTE_STREAM_SPLIT -> "BSS";
            default -> encoding.name();
        };
    }
}
