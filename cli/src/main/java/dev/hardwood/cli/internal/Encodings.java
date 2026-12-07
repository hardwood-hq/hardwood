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
import java.util.Comparator;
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

    private static final Comparator<EncodingBreakdown> MIX_ORDER = Comparator
            .comparingLong(EncodingBreakdown::compressedBytes).reversed()
            .thenComparing(Comparator.comparingInt(EncodingBreakdown::pages).reversed())
            .thenComparing(EncodingBreakdown::encoding);

    /// Per-encoding count and compressed byte total across a column chunk's data
    /// pages. `compressedBytes` is `-1` when derived from footer `encoding_stats`,
    /// which records page counts without byte totals.
    public record EncodingBreakdown(Encoding encoding, int pages, long compressedBytes) {
    }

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

    /// Per-encoding page counts for the chunk's data pages from footer
    /// `encoding_stats`, ordered by page count descending and then by enum order.
    /// Returns an empty list when `encoding_stats` is absent or lists no data pages.
    public static List<EncodingBreakdown> pageMix(ColumnMetaData metaData) {
        Map<Encoding, Integer> counts = new EnumMap<>(Encoding.class);
        for (PageEncodingStats stat : metaData.encodingStats()) {
            if (stat.count() > 0 && isDataPage(stat.pageType())) {
                counts.merge(stat.encoding(), stat.count(), Integer::sum);
            }
        }
        if (counts.isEmpty()) {
            return List.of();
        }
        List<EncodingBreakdown> mix = new ArrayList<>(counts.size());
        for (Map.Entry<Encoding, Integer> entry : counts.entrySet()) {
            mix.add(new EncodingBreakdown(entry.getKey(), entry.getValue(), -1L));
        }
        mix.sort(MIX_ORDER);
        return List.copyOf(mix);
    }

    /// Per-encoding page counts and compressed byte totals across the data pages
    /// in `headers` (ignoring dictionary and index pages), ordered by compressed
    /// bytes descending so fallback bloat surfaces first.
    public static List<EncodingBreakdown> pageMix(List<PageHeader> headers) {
        Map<Encoding, MixAccumulator> byEncoding = new EnumMap<>(Encoding.class);
        for (PageHeader header : headers) {
            Encoding encoding = dataPageEncoding(header);
            if (encoding == null) {
                continue;
            }
            MixAccumulator acc = byEncoding.computeIfAbsent(encoding, ignored -> new MixAccumulator());
            acc.pages++;
            acc.compressedBytes += header.compressedPageSize();
        }
        if (byEncoding.isEmpty()) {
            return List.of();
        }
        List<EncodingBreakdown> mix = new ArrayList<>(byEncoding.size());
        for (Map.Entry<Encoding, MixAccumulator> entry : byEncoding.entrySet()) {
            MixAccumulator acc = entry.getValue();
            mix.add(new EncodingBreakdown(entry.getKey(), acc.pages, acc.compressedBytes));
        }
        mix.sort(MIX_ORDER);
        return List.copyOf(mix);
    }

    /// Formats a page-encoding distribution as a comma-separated summary showing
    /// page counts, shares, and (when read from page headers) compressed bytes.
    public static String formatMix(List<EncodingBreakdown> mix) {
        if (mix.isEmpty()) {
            return Strings.ABSENT_VALUE;
        }
        long totalPages = 0;
        boolean hasBytes = true;
        for (EncodingBreakdown entry : mix) {
            totalPages += entry.pages();
            if (entry.compressedBytes() < 0) {
                hasBytes = false;
            }
        }
        StringBuilder out = new StringBuilder();
        for (EncodingBreakdown entry : mix) {
            if (!out.isEmpty()) {
                out.append(", ");
            }
            out.append(entry.encoding().name())
                    .append(' ')
                    .append(entry.pages())
                    .append(entry.pages() == 1 ? " page" : " pages")
                    .append(" (")
                    .append(percentage(entry.pages(), totalPages));
            if (hasBytes) {
                out.append(", ").append(Sizes.format(entry.compressedBytes()));
            }
            out.append(')');
        }
        return out.toString();
    }

    private static boolean isDataPage(PageType pageType) {
        return pageType == PageType.DATA_PAGE || pageType == PageType.DATA_PAGE_V2;
    }

    private static Encoding dataPageEncoding(PageHeader header) {
        if (header.type() == PageType.DATA_PAGE && header.dataPageHeader() != null) {
            return header.dataPageHeader().encoding();
        }
        if (header.type() == PageType.DATA_PAGE_V2 && header.dataPageHeaderV2() != null) {
            return header.dataPageHeaderV2().encoding();
        }
        return null;
    }

    private static final class MixAccumulator {
        private int pages;
        private long compressedBytes;
    }

    /// Whether the chunk records `encoding_stats`, and so whether
    /// [#dataPages] says anything the declared list does not.
    public static boolean hasEncodingStats(ColumnMetaData metaData) {
        return !metaData.encodingStats().isEmpty();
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
