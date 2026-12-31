/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.internal;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.RowGroup;

/// Footer facts that `hardwood footer` and dive's Footer screen both print.
///
/// The two surfaces share the sections, the labels and the formatted values.
/// The command prints them as plain text. Dive adds the cursor, the drill-down
/// markers, and the leading indent of its facts pane.
public final class FooterSummary {

    private FooterSummary() {
    }

    /// One labeled value, already spelled for display.
    public record Fact(String label, String value) {
    }

    /// A titled group of facts, in the order both surfaces print them.
    public record Section(String title, List<Fact> facts) {
    }

    /// The sections, the drill-down counts, and the size of the footer plus
    /// indexes past the data region.
    public record Report(
            List<Section> sections,
            int columnIndexCount,
            int offsetIndexCount,
            int dictionaryCount,
            long footerAndIndexBytes) {
    }

    /// File size, footer offset and footer length. These three come from the
    /// trailer and the file length, so they can be printed before the footer
    /// metadata is parsed.
    public static List<Fact> trailerFacts(long fileSize, long footerOffset, int footerLength) {
        return List.of(
                new Fact("File size", Sizes.dualFormat(fileSize)),
                new Fact("Footer offset", Fmt.fmt("%,d", footerOffset)),
                new Fact("Footer length", Sizes.dualFormat(footerLength)));
    }

    /// Builds the report from parsed footer metadata.
    ///
    /// A bloom filter is counted when the chunk records a `bloom_filter_offset`.
    /// The byte total adds only the filters whose length is known, because
    /// `bloom_filter_length` is optional.
    public static Report of(FileMetaData metadata, long fileSize, long footerOffset, int footerLength) {
        Stats stats = collect(metadata, fileSize);

        List<Fact> layout = new ArrayList<>(trailerFacts(fileSize, footerOffset, footerLength));
        layout.add(new Fact("Format version", String.valueOf(metadata.version())));
        layout.add(new Fact("Created by",
                metadata.createdBy() != null ? metadata.createdBy() : "unknown"));
        if (stats.minDataOffset() < Long.MAX_VALUE) {
            layout.add(new Fact("Data region",
                    Fmt.fmt("%,d .. %,d  (%s)",
                            stats.minDataOffset(), stats.maxDataEnd(),
                            Sizes.format(stats.maxDataEnd() - stats.minDataOffset()))));
            layout.add(new Fact("Footer + indexes", Sizes.dualFormat(stats.footerAndIndexBytes())));
        }

        List<Fact> encodings = new ArrayList<>();
        for (Map.Entry<Encoding, Integer> e : stats.encodingHistogram().entrySet()) {
            encodings.add(new Fact(e.getKey().name(), chunks(e.getValue())));
        }

        List<Fact> codecs = new ArrayList<>();
        for (Map.Entry<CompressionCodec, Integer> e : stats.codecHistogram().entrySet()) {
            int pct = stats.totalChunks() == 0 ? 0
                    : (int) Math.round(100.0 * e.getValue() / stats.totalChunks());
            codecs.add(new Fact(e.getKey().name(), chunks(e.getValue()) + "  (" + pct + "%)"));
        }

        List<Section> sections = List.of(
                new Section("File layout", List.copyOf(layout)),
                new Section("Encodings", List.copyOf(encodings)),
                new Section("Codecs", List.copyOf(codecs)),
                new Section("Page indexes", List.of(
                        new Fact("Column indexes",
                                Sizes.dualFormat(stats.columnIndexBytes()) + "  ("
                                        + coverage(stats.columnIndexCount(), stats.totalChunks()) + ")"),
                        new Fact("Offset indexes",
                                Sizes.dualFormat(stats.offsetIndexBytes()) + "  ("
                                        + coverage(stats.offsetIndexCount(), stats.totalChunks()) + ")"))),
                new Section("Bloom filters", List.of(
                        new Fact("Bloom filters",
                                Sizes.dualFormat(stats.bloomFilterBytes()) + "  ("
                                        + coverage(stats.bloomFilterCount(), stats.totalChunks()) + ")"))),
                new Section("Dictionary", List.of(
                        new Fact("With dictionary",
                                coverage(stats.dictionaryCount(), stats.totalChunks())))),
                new Section("Aggregate", List.of(
                        new Fact("Compressed data", Sizes.dualFormat(stats.compressedBytes())),
                        new Fact("Uncompressed data", Sizes.dualFormat(stats.uncompressedBytes())),
                        new Fact("Compression",
                                Sizes.compression(stats.compressedBytes(), stats.uncompressedBytes())))));

        return new Report(sections, stats.columnIndexCount(), stats.offsetIndexCount(),
                stats.dictionaryCount(), stats.footerAndIndexBytes());
    }

    /// Bytes occupied by the footer thrift, the page indexes and the trailer:
    /// everything past the last column chunk.
    public static long footerAndIndexBytes(FileMetaData metadata, long fileSize) {
        return collect(metadata, fileSize).footerAndIndexBytes();
    }

    private static Stats collect(FileMetaData metadata, long fileSize) {
        long minDataOffset = Long.MAX_VALUE;
        long maxDataEnd = 0;
        int totalChunks = 0;
        int columnIndexCount = 0;
        long columnIndexBytes = 0;
        int offsetIndexCount = 0;
        long offsetIndexBytes = 0;
        int bloomFilterCount = 0;
        long bloomFilterBytes = 0;
        int dictionaryCount = 0;
        long compressedBytes = 0;
        long uncompressedBytes = 0;
        Map<Encoding, Integer> encodingHistogram = new TreeMap<>();
        Map<CompressionCodec, Integer> codecHistogram = new TreeMap<>();
        for (RowGroup rg : metadata.rowGroups()) {
            for (ColumnChunk cc : rg.columns()) {
                totalChunks++;
                ColumnMetaData cmd = cc.metaData();
                Long dict = cmd.dictionaryPageOffset();
                long start = dict != null ? Math.min(dict, cmd.dataPageOffset()) : cmd.dataPageOffset();
                long end = start + cmd.totalCompressedSize();
                if (start < minDataOffset) {
                    minDataOffset = start;
                }
                if (end > maxDataEnd) {
                    maxDataEnd = end;
                }
                if (cc.columnIndexLength() != null) {
                    columnIndexCount++;
                    columnIndexBytes += cc.columnIndexLength();
                }
                if (cc.offsetIndexLength() != null) {
                    offsetIndexCount++;
                    offsetIndexBytes += cc.offsetIndexLength();
                }
                if (cmd.bloomFilterOffset() != null) {
                    bloomFilterCount++;
                    if (cmd.bloomFilterLength() != null) {
                        bloomFilterBytes += cmd.bloomFilterLength();
                    }
                }
                if (dict != null) {
                    dictionaryCount++;
                }
                compressedBytes += cmd.totalCompressedSize();
                uncompressedBytes += cmd.totalUncompressedSize();
                for (Encoding e : cmd.encodings()) {
                    encodingHistogram.merge(e, 1, Integer::sum);
                }
                codecHistogram.merge(cmd.codec(), 1, Integer::sum);
            }
        }
        long footerAndIndexBytes = maxDataEnd == 0 ? fileSize : Math.max(0, fileSize - maxDataEnd);
        return new Stats(minDataOffset, maxDataEnd, totalChunks,
                columnIndexCount, columnIndexBytes,
                offsetIndexCount, offsetIndexBytes,
                bloomFilterCount, bloomFilterBytes,
                dictionaryCount,
                compressedBytes, uncompressedBytes,
                footerAndIndexBytes,
                sortedByCount(encodingHistogram),
                sortedByCount(codecHistogram));
    }

    private static <K> Map<K, Integer> sortedByCount(Map<K, Integer> in) {
        List<Map.Entry<K, Integer>> entries = new ArrayList<>(in.entrySet());
        entries.sort((a, b) -> Integer.compare(b.getValue(), a.getValue()));
        Map<K, Integer> out = new LinkedHashMap<>();
        for (Map.Entry<K, Integer> e : entries) {
            out.put(e.getKey(), e.getValue());
        }
        return out;
    }

    private static String coverage(int count, int total) {
        if (total == 0) {
            return "0/0";
        }
        int pct = (int) Math.round(100.0 * count / total);
        return Fmt.fmt("%,d/%,d chunks  (%d%%)", count, total, pct);
    }

    private static String chunks(int count) {
        return Fmt.fmt("%,d", count) + " " + (count == 1 ? "chunk" : "chunks");
    }

    private record Stats(
            long minDataOffset, long maxDataEnd,
            int totalChunks,
            int columnIndexCount, long columnIndexBytes,
            int offsetIndexCount, long offsetIndexBytes,
            int bloomFilterCount, long bloomFilterBytes,
            int dictionaryCount,
            long compressedBytes, long uncompressedBytes,
            long footerAndIndexBytes,
            Map<Encoding, Integer> encodingHistogram,
            Map<CompressionCodec, Integer> codecHistogram) {
    }
}
