/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.aesh.command.Command;
import org.aesh.command.CommandDefinition;
import org.aesh.command.CommandResult;
import org.aesh.command.invocation.CommandInvocation;
import org.aesh.command.option.Mixin;
import org.aesh.command.option.Option;

import dev.hardwood.InputFile;
import dev.hardwood.cli.internal.BinaryValues;
import dev.hardwood.cli.internal.Fmt;
import dev.hardwood.cli.internal.OffsetIndexCheck;
import dev.hardwood.cli.internal.PageHeaderWalk;
import dev.hardwood.cli.internal.Sizes;
import dev.hardwood.cli.internal.Strings;
import dev.hardwood.cli.internal.ValueFormatter;
import dev.hardwood.cli.internal.table.RowTable;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.metadata.ColumnChunks;
import dev.hardwood.internal.metadata.DataPageHeader;
import dev.hardwood.internal.metadata.DataPageHeaderV2;
import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.thrift.ColumnIndexReader;
import dev.hardwood.internal.thrift.OffsetIndexReader;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.PageType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

@CommandDefinition(name = "pages", description = "List data and dictionary pages per column chunk.", generateHelp = true)
public class InspectPagesCommand implements Command<CommandInvocation> {

    @Mixin
    FileMixin fileMixin;

    @Mixin
    LogFileMixin logFileMixin;

    @Option(shortName = 'c', name = "column", description = "Restrict output to a single column.")
    String column;

    @Option(shortName = 'w', name = "max-width", defaultValue = "50", description = "Max width of a column.")
    int maxWidth;

    @Option(shortName = 't', name = "truncate", hasValue = false, negatable = true, defaultValue = "true", description = "Should values wider than the column cap be truncated.")
    Boolean truncate;

    @Option(name = "no-stats", hasValue = false, description = "Omit page-index derived columns (First Row, Min, Max, Nulls) even when available.")
    boolean noStats;

    @Override
    public CommandResult execute(CommandInvocation ci) {
        return logFileMixin.run(this::run);
    }

    private CommandResult run() {
        InputFile inputFile = fileMixin.toInputFile();
        if (inputFile == null) {
            return CommandResult.FAILURE;
        }
        // A column has to be at least one cell wide to render anything at all,
        // so a smaller value has no faithful rendering rather than an ugly one.
        if (maxWidth < 1) {
            System.err.println("--max-width must be greater than or equal to 1");
            return CommandResult.FAILURE;
        }

        FileMetaData metadata;
        FileSchema schema;
        try (ParquetFileReader reader = ParquetFileReader.open(inputFile)) {
            metadata = reader.getFileMetaData();
            schema = reader.getFileSchema();
        }
        catch (IOException | ParquetReadException e) {
            System.err.println("Error reading file: " + e.getMessage());
            return CommandResult.FAILURE;
        }

        int filterColumnIndex = -1;
        if (column != null) {
            try {
                filterColumnIndex = schema.getColumn(column).columnIndex();
            }
            catch (IllegalArgumentException e) {
                System.err.println("Unknown column: " + column);
                return CommandResult.FAILURE;
            }
        }

        InputFile pageInputFile = fileMixin.toInputFile();
        try {
            pageInputFile.open();
            printPages(metadata, schema, pageInputFile, filterColumnIndex);
        }
        catch (IOException | ParquetReadException e) {
            System.err.println("Error reading pages: " + e.getMessage());
            return CommandResult.FAILURE;
        }
        finally {
            try {
                pageInputFile.close();
            }
            catch (IOException e) {
                System.err.println("Error closing file: " + e.getMessage());
            }
        }

        return CommandResult.SUCCESS;
    }

    private static final String[] HEADERS_PLAIN = {"RG", "Page", "Type", "Encoding", "Compressed", "Values"};
    private static final String[] HEADERS_WITH_INDEX = {"RG", "Page", "Type", "Encoding", "First Row", "Compressed", "Values", "Min", "Max", "Nulls"};

    private void printPages(FileMetaData metadata, FileSchema schema, InputFile inputFile, int filterColumnIndex) throws IOException {
        List<RowGroup> rowGroups = metadata.rowGroups();
        List<ColumnSchema> columns = schema.getColumns();

        boolean firstColumn = true;
        for (ColumnSchema col : columns) {
            if (filterColumnIndex >= 0 && col.columnIndex() != filterColumnIndex) {
                continue;
            }
            if (!firstColumn) {
                System.out.println();
            }
            firstColumn = false;
            renderColumn(col, rowGroups, inputFile);
        }
    }

    private void renderColumn(ColumnSchema col, List<RowGroup> rowGroups, InputFile inputFile) throws IOException {
        List<RowGroupData> rgData = new ArrayList<>();
        boolean anyIndex = false;
        String columnLabel = col.name();
        boolean anyColumnIndex = false;
        boolean anyInline = false;
        boolean anyNoStats = false;

        for (int rgIdx = 0; rgIdx < rowGroups.size(); rgIdx++) {
            RowGroup rg = rowGroups.get(rgIdx);
            ColumnChunk chunk = rg.columns().get(col.columnIndex());
            columnLabel = Sizes.columnPath(chunk.metaData());

            ColumnIndex columnIndex = null;
            OffsetIndex offsetIndex = null;
            String offsetIndexViolation = null;
            if (!noStats) {
                columnIndex = loadColumnIndex(chunk, inputFile, rgIdx, col.fieldPath().toString());
                offsetIndex = loadOffsetIndex(chunk, inputFile, rgIdx, col.fieldPath().toString());
                if (offsetIndex != null) {
                    offsetIndexViolation = OffsetIndexCheck.violation(offsetIndex, chunk, rg.numRows());
                }
            }

            boolean trackRowIndex = chunk.metaData().numValues() == rg.numRows();
            List<PageInfo> pages = collectPageHeaders(chunk, inputFile, trackRowIndex,
                    rgIdx, col.fieldPath().toString());

            boolean rgHasIndex = columnIndex != null && offsetIndex != null;
            boolean rgHasInline = !noStats && hasInlineStats(pages);
            if (rgHasIndex || rgHasInline) {
                anyIndex = true;
            }
            if (rgHasIndex) {
                anyColumnIndex = true;
            }
            else if (rgHasInline) {
                anyInline = true;
            }
            else if (!noStats) {
                anyNoStats = true;
            }
            rgData.add(new RowGroupData(rgIdx, pages, columnIndex, offsetIndex, offsetIndexViolation));
        }

        if (!noStats) {
            String suffix = statsSourceSuffix(anyColumnIndex, anyInline, anyNoStats);
            if (!suffix.isEmpty()) {
                columnLabel = columnLabel + "  " + suffix;
            }
        }

        String[] headers = anyIndex ? HEADERS_WITH_INDEX : HEADERS_PLAIN;
        List<String[]> rows = new ArrayList<>();
        List<Integer> separatorsBefore = new ArrayList<>();
        long totalCompressed = 0;
        long totalDataValues = 0;
        long totalNulls = 0;
        boolean anyNullCount = false;

        for (int i = 0; i < rgData.size(); i++) {
            RowGroupData rd = rgData.get(i);
            if (i > 0 && !rd.pages().isEmpty()) {
                separatorsBefore.add(rows.size());
            }

            int dataPageCounter = 0;
            for (int j = 0; j < rd.pages().size(); j++) {
                PageInfo p = rd.pages().get(j);
                String rgCell = (j == 0) ? String.valueOf(rd.rgIdx()) : "";

                if (anyIndex) {
                    IndexCells idx = indexCellsFor(p, dataPageCounter, rd, col, cellBudget());
                    rows.add(new String[]{
                            rgCell,
                            p.label(),
                            p.type(),
                            p.encoding(),
                            idx.firstRow(),
                            Sizes.format(p.compressedSize()),
                            Fmt.fmt("%,d", p.numValues()),
                            idx.min(),
                            idx.max(),
                            idx.nulls()
                    });
                    if (idx.nullCount() >= 0) {
                        totalNulls += idx.nullCount();
                        anyNullCount = true;
                    }
                }
                else {
                    rows.add(new String[]{
                            rgCell,
                            p.label(),
                            p.type(),
                            p.encoding(),
                            Sizes.format(p.compressedSize()),
                            Fmt.fmt("%,d", p.numValues())
                    });
                }

                totalCompressed += p.compressedSize();
                if (!p.isDictionary()) {
                    totalDataValues += p.numValues();
                    dataPageCounter++;
                }
            }
        }

        int totalRowIdx = rows.size();
        if (anyIndex) {
            rows.add(new String[]{
                    "",
                    "Total",
                    "",
                    "",
                    "",
                    Sizes.format(totalCompressed),
                    Fmt.fmt("%,d", totalDataValues),
                    "",
                    "",
                    anyNullCount ? Fmt.fmt("%,d", totalNulls) : Strings.ABSENT_VALUE
            });
        }
        else {
            rows.add(new String[]{
                    "",
                    "Total",
                    "",
                    "",
                    Sizes.format(totalCompressed),
                    Fmt.fmt("%,d", totalDataValues)
            });
        }

        System.out.println(columnLabel);
        System.out.println(RowTable.renderTable(headers, rows, separatorsBefore, List.of(totalRowIdx)));
        // The pages are listed from their headers whatever the offset index says; an index its
        // chunk contradicts, which a read fails on, is flagged under them.
        for (RowGroupData rd : rgData) {
            if (rd.offsetIndexViolation() != null) {
                System.out.println("⚠ RG #" + rd.rgIdx() + "  " + rd.offsetIndexViolation());
            }
        }
    }

    /// Formats the column label suffix indicating where the Min / Max / Nulls
    /// cells' values came from for this column. Reports `ColumnIndex` (side-car
    /// Page Index), `inline` (`DataPageHeader.statistics`), `mixed` when row
    /// groups disagree, or `no page-level stats` when neither is present.
    private static String statsSourceSuffix(boolean anyColumnIndex, boolean anyInline, boolean anyNoStats) {
        int kinds = (anyColumnIndex ? 1 : 0) + (anyInline ? 1 : 0) + (anyNoStats ? 1 : 0);
        if (kinds == 0) {
            return "";
        }
        if (kinds > 1) {
            return "(stats: mixed)";
        }
        if (anyColumnIndex) {
            return "(stats: ColumnIndex)";
        }
        if (anyInline) {
            return "(stats: inline)";
        }
        return "(no page-level stats)";
    }

    private static boolean hasInlineStats(List<PageInfo> pages) {
        for (PageInfo p : pages) {
            if (!p.isDictionary() && p.inlineStats() != null) {
                return true;
            }
        }
        return false;
    }

    /// No cell can be wider than the column cap, so hexing a binary payload
    /// beyond it is waste. An untruncated table shows the value whole, and has
    /// no cap.
    private int cellBudget() {
        return truncate ? maxWidth : BinaryValues.NO_LIMIT;
    }

    /// Bounds a rendered bound to the column cap and marks the cut, so a value
    /// the table had to shorten does not read as complete.
    private static String statCell(byte[] bytes, ColumnSchema col, int budget) {
        String rendered = ValueFormatter.formatBytes(bytes, col, true, budget);
        return budget == BinaryValues.NO_LIMIT ? rendered : Strings.truncateRight(rendered, budget);
    }

    private static IndexCells indexCellsFor(PageInfo p, int dataPageCounter, RowGroupData rd, ColumnSchema col,
                                            int budget) {
        if (p.isDictionary()) {
            return IndexCells.DASHES;
        }
        ColumnIndex ci = rd.columnIndex();
        OffsetIndex oi = rd.offsetIndex();
        boolean hasColumnIndex = ci != null && oi != null
                && dataPageCounter < oi.pageLocations().size()
                && dataPageCounter < ci.minValues().size();
        if (hasColumnIndex) {
            return fromColumnIndex(p, dataPageCounter, ci, oi, col, budget);
        }
        return fromInlineStats(p, col, budget);
    }

    private static IndexCells fromColumnIndex(PageInfo p, int dataPageCounter,
            ColumnIndex ci, OffsetIndex oi, ColumnSchema col, int budget) {
        String firstRow = Fmt.fmt("%,d", oi.pageLocations().get(dataPageCounter).firstRowIndex());
        String min;
        String max;
        if (ci.nullPages()[dataPageCounter]) {
            min = "(null page)";
            max = "(null page)";
        }
        else {
            min = statCell(ci.minValues().get(dataPageCounter), col, budget);
            max = statCell(ci.maxValues().get(dataPageCounter), col, budget);
        }
        long nullCount = -1;
        String nulls = Strings.ABSENT_VALUE;
        if (ci.nullCounts() != null && dataPageCounter < ci.nullCounts().length) {
            nullCount = ci.nullCounts()[dataPageCounter];
            nulls = Fmt.fmt("%,d", nullCount);
        }
        return new IndexCells(firstRow, min, max, nulls, nullCount);
    }

    private static IndexCells fromInlineStats(PageInfo p, ColumnSchema col, int budget) {
        Statistics stats = p.inlineStats();
        String firstRow = p.firstRowIndex() != null ? Fmt.fmt("%,d", p.firstRowIndex()) : Strings.ABSENT_VALUE;
        if (stats == null) {
            return new IndexCells(firstRow, Strings.ABSENT_VALUE, Strings.ABSENT_VALUE, Strings.ABSENT_VALUE, -1);
        }
        String min;
        String max;
        if (stats.isMinMaxDeprecated()) {
            min = "(deprecated)";
            max = "(deprecated)";
        }
        else {
            min = stats.minValue() != null ? statCell(stats.minValue(), col, budget) : Strings.ABSENT_VALUE;
            max = stats.maxValue() != null ? statCell(stats.maxValue(), col, budget) : Strings.ABSENT_VALUE;
        }
        long nullCount = stats.nullCount() != null ? stats.nullCount() : -1;
        String nulls = nullCount >= 0 ? Fmt.fmt("%,d", nullCount) : Strings.ABSENT_VALUE;
        return new IndexCells(firstRow, min, max, nulls, nullCount);
    }

    /// The chunk's column index, or `null` when the file records none. A
    /// column index that cannot be read fails the command, placed at the
    /// chunk, rather than reading as an absent one.
    private static ColumnIndex loadColumnIndex(ColumnChunk chunk, InputFile inputFile,
            int rowGroupIndex, String columnPath) throws IOException {
        Long offset = chunk.columnIndexOffset();
        Integer length = chunk.columnIndexLength();
        if (offset == null || length == null || length <= 0) {
            return null;
        }
        try {
            return ColumnIndexReader.read(new ThriftCompactReader(inputFile.readRange(offset, length)));
        }
        catch (IOException e) {
            throw placed(e, inputFile, rowGroupIndex, columnPath);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.readFailureAt(inputFile.name(), rowGroupIndex, columnPath, e);
        }
    }

    /// The chunk's offset index as the file stores it, or `null` when the file
    /// records none. An offset index that cannot be parsed fails the command,
    /// placed at the chunk, rather than reading as an absent one.
    private static OffsetIndex loadOffsetIndex(ColumnChunk chunk, InputFile inputFile,
            int rowGroupIndex, String columnPath) throws IOException {
        Long offset = chunk.offsetIndexOffset();
        Integer length = chunk.offsetIndexLength();
        if (offset == null || length == null || length <= 0) {
            return null;
        }
        try {
            return OffsetIndexReader.read(new ThriftCompactReader(inputFile.readRange(offset, length)));
        }
        catch (IOException e) {
            throw placed(e, inputFile, rowGroupIndex, columnPath);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.readFailureAt(inputFile.name(), rowGroupIndex, columnPath, e);
        }
    }

    private static IOException placed(IOException e, InputFile inputFile, int rowGroupIndex, String columnPath) {
        return ExceptionContext.addReadContext(inputFile.name(), rowGroupIndex, columnPath,
                ExceptionContext.UNKNOWN_PAGE, e);
    }

    private record RowGroupData(int rgIdx, List<PageInfo> pages, ColumnIndex columnIndex, OffsetIndex offsetIndex,
            String offsetIndexViolation) {
    }

    private record IndexCells(String firstRow, String min, String max, String nulls, long nullCount) {
        static final IndexCells DASHES = new IndexCells(
                Strings.ABSENT_VALUE, Strings.ABSENT_VALUE, Strings.ABSENT_VALUE, Strings.ABSENT_VALUE, -1);
    }

    private record PageInfo(String label, String type, String encoding, long compressedSize, long numValues,
            boolean isDictionary, Long firstRowIndex, Statistics inlineStats) {
    }

    /// Walks a chunk's page headers, naming the file, row group and column on
    /// anything the parser raises. A read through `ColumnReader` gets that from
    /// the read pipeline; this command reaches the parser directly, so without
    /// it a corrupt header reports only "Unknown field type: 15".
    private List<PageInfo> collectPageHeaders(ColumnChunk chunk, InputFile inputFile,
            boolean trackRowIndex, int rowGroupIndex, String columnPath) throws IOException {
        try {
            return walkPageHeaders(chunk, inputFile, trackRowIndex);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.readFailureAt(inputFile.name(), rowGroupIndex, columnPath, e);
        }
    }

    private List<PageInfo> walkPageHeaders(ColumnChunk chunk, InputFile inputFile, boolean trackRowIndex) throws IOException {
        // Under the split-file layout the offsets below address a different file, so scanning
        // this one at them would print page headers decoded from unrelated bytes.
        ColumnChunks.requireSameFile(chunk);
        ColumnMetaData cmd = chunk.metaData();
        PageRows rows = new PageRows(trackRowIndex, cmd.numValues());
        PageHeaderWalk.walk(inputFile, chunk.chunkStartOffset(), cmd.totalCompressedSize(), PageHeaderWalk.WINDOW_BYTES,
                rows::add);
        return rows.rows;
    }

    /// Collects one row per page header, numbering data pages and, when asked, tracking the first
    /// row of each; stops the walk once the data pages hold every value the chunk declares.
    private static final class PageRows {

        private final boolean trackRowIndex;
        private final long chunkValues;
        private final List<PageInfo> rows = new ArrayList<>();
        private int pageIndex;
        private long valuesRead;

        PageRows(boolean trackRowIndex, long chunkValues) {
            this.trackRowIndex = trackRowIndex;
            this.chunkValues = chunkValues;
        }

        /// @return whether the walk goes on
        boolean add(PageHeader header) {
            boolean isDictionary = header.type() == PageType.DICTIONARY_PAGE;
            String label = isDictionary ? "dict" : String.valueOf(pageIndex);
            Long firstRowIndex = null;
            Statistics inlineStats = null;
            if (!isDictionary) {
                if (trackRowIndex) {
                    firstRowIndex = valuesRead;
                }
                inlineStats = inlineStatsOf(header);
            }

            rows.add(new PageInfo(
                    label,
                    shortType(header.type()),
                    pageEncoding(header),
                    header.compressedPageSize(),
                    numValues(header),
                    isDictionary,
                    firstRowIndex,
                    inlineStats
            ));

            if (header.type() == PageType.DATA_PAGE || header.type() == PageType.DATA_PAGE_V2) {
                valuesRead += numValues(header);
                pageIndex++;
                if (valuesRead >= chunkValues) {
                    return false;
                }
            }
            return true;
        }
    }

    private static Statistics inlineStatsOf(PageHeader header) {
        return switch (header.type()) {
            case DATA_PAGE -> {
                DataPageHeader dp = header.dataPageHeader();
                yield dp != null ? dp.statistics() : null;
            }
            case DATA_PAGE_V2 -> {
                DataPageHeaderV2 dp = header.dataPageHeaderV2();
                yield dp != null ? dp.statistics() : null;
            }
            // UNKNOWN cannot reach here (PageHeaderReader rejects it) but, like an index page,
            // carries no inline statistics either way.
            case DICTIONARY_PAGE, INDEX_PAGE, UNKNOWN -> null;
        };
    }

    private static String shortType(PageType type) {
        return switch (type) {
            case DATA_PAGE -> "DATA";
            case DATA_PAGE_V2 -> "DATA_V2";
            case DICTIONARY_PAGE -> "DICT";
            case INDEX_PAGE -> "INDEX";
            case UNKNOWN -> "UNKNOWN";
        };
    }

    private static String pageEncoding(PageHeader header) {
        return switch (header.type()) {
            case DATA_PAGE -> shortEncoding(header.dataPageHeader().encoding().name());
            case DATA_PAGE_V2 -> shortEncoding(header.dataPageHeaderV2().encoding().name());
            case DICTIONARY_PAGE -> shortEncoding(header.dictionaryPageHeader().encoding().name());
            // Not the absent-value marker: an index page has no data encoding
            // for a writer to have recorded, so there is nothing missing here.
            case INDEX_PAGE, UNKNOWN -> "N/A";
        };
    }

    private static String shortEncoding(String encoding) {
        return switch (encoding) {
            case "PLAIN_DICTIONARY" -> "PLAIN_DICT";
            case "RLE_DICTIONARY" -> "RLE_DICT";
            default -> encoding;
        };
    }

    private static int numValues(PageHeader header) {
        return switch (header.type()) {
            case DATA_PAGE -> header.dataPageHeader().numValues();
            case DATA_PAGE_V2 -> header.dataPageHeaderV2().numValues();
            case DICTIONARY_PAGE -> header.dictionaryPageHeader().numValues();
            case INDEX_PAGE, UNKNOWN -> 0;
        };
    }
}
