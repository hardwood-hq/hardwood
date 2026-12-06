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
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.aesh.command.Command;
import org.aesh.command.CommandDefinition;
import org.aesh.command.CommandResult;
import org.aesh.command.invocation.CommandInvocation;
import org.aesh.command.option.Mixin;
import org.aesh.command.option.Option;

import dev.hardwood.InputFile;
import dev.hardwood.cli.internal.Encodings;
import dev.hardwood.cli.internal.Fmt;
import dev.hardwood.cli.internal.LevelSummary;
import dev.hardwood.cli.internal.OffsetIndexCheck;
import dev.hardwood.cli.internal.Sizes;
import dev.hardwood.cli.internal.Strings;
import dev.hardwood.cli.internal.table.RowTable;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.internal.thrift.OffsetIndexReader;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

@CommandDefinition(name = "columns", description = "Rank columns by size, with each column's share of the file, its compression and its unencoded size.", generateHelp = true)
public class InspectColumnsCommand implements Command<CommandInvocation> {

    /// Fixed render width for the level blocks. The output is meant to be
    /// diffed and pasted, so it must not vary with the terminal it ran in.
    private static final int DETAIL_LEVEL_WIDTH = 60;

    @Mixin
    FileMixin fileMixin;

    @Mixin
    LogFileMixin logFileMixin;

    @Option(shortName = 'c', name = "column", description = "Print per-row-group detail and level histograms for a single column.")
    String column;

    @Option(name = "row-group", description = "Restrict --column output to a single row group.")
    Integer rowGroup;

    @Override
    public CommandResult execute(CommandInvocation ci) {
        return logFileMixin.run(this::run);
    }

    private CommandResult run() {
        if (rowGroup != null && column == null) {
            System.err.println("--row-group requires --column");
            return CommandResult.FAILURE;
        }
        InputFile inputFile = fileMixin.toInputFile();
        if (inputFile == null) {
            return CommandResult.FAILURE;
        }

        try (ParquetFileReader reader = ParquetFileReader.open(inputFile)) {
            FileMetaData metadata = reader.getFileMetaData();
            try {
                inputFile.open();
                if (column != null) {
                    return printColumnDetail(metadata, reader.getFileSchema(), inputFile);
                }
                List<String> violations = new ArrayList<>();
                List<ColumnSize> sizes = aggregateSizes(metadata, reader.getFileSchema(), inputFile, violations);
                sizes.sort(Comparator.comparingLong(ColumnSize::compressed).reversed());
                printRanked(sizes);
                // An offset index its chunk contradicts, which a read fails on, still has its pages
                // counted; it is flagged under the table.
                for (String violation : violations) {
                    System.out.println("⚠ " + violation);
                }
            }
            finally {
                inputFile.close();
            }
        }
        catch (IOException | ParquetReadException e) {
            System.err.println("Error reading file: " + e.getMessage());
            return CommandResult.FAILURE;
        }

        return CommandResult.SUCCESS;
    }

    /// Prints one row per row group for a single column, then the level
    /// histograms. Level histograms combine by addition, so the default block
    /// covers the whole file exactly; `--row-group` narrows both.
    private CommandResult printColumnDetail(FileMetaData metadata, FileSchema schema, InputFile inputFile)
            throws IOException {
        List<ColumnSchema> matches = findColumns(schema);
        SchemaPathResolver paths = SchemaPathResolver.of(schema);
        if (matches.isEmpty()) {
            System.err.println("No such column: " + column);
            return CommandResult.FAILURE;
        }
        if (matches.size() > 1) {
            System.err.println("Ambiguous column: " + column + " matches " + matches.size() + " columns");
            return CommandResult.FAILURE;
        }
        ColumnSchema columnSchema = matches.getFirst();
        if (rowGroup != null && (rowGroup < 0 || rowGroup >= metadata.rowGroups().size())) {
            System.err.println("No such row group: " + rowGroup
                    + Fmt.fmt(" (file has %,d)", metadata.rowGroups().size()));
            return CommandResult.FAILURE;
        }

        System.out.println(header(columnSchema));
        System.out.println();

        List<String[]> rows = new ArrayList<>();
        List<String> mismatches = new ArrayList<>();
        List<List<LevelSummary.LevelRow>> definitionLevels = new ArrayList<>();
        List<List<LevelSummary.LevelRow>> repetitionLevels = new ArrayList<>();
        for (int rg = 0; rg < metadata.rowGroups().size(); rg++) {
            if (rowGroup != null && rowGroup != rg) {
                continue;
            }
            ColumnChunk chunk = chunkOf(metadata.rowGroups().get(rg), columnSchema);
            if (chunk == null) {
                continue;
            }
            LevelSummary summary = LevelSummary.of(paths, columnSchema, chunk.metaData());
            rows.add(detailRow(rg, chunk, summary, inputFile));
            if (summary.mismatch() != null) {
                mismatches.add(Fmt.fmt("RG #%d  declared vs actual: %s", rg, summary.mismatch()));
            }
            definitionLevels.add(summary.definitionLevels());
            repetitionLevels.add(summary.repetitionLevels());
        }
        System.out.println(RowTable.renderTable(
                new String[]{"RG", "Values", "Nulls", "Records", "Present", "Fan-out",
                        "Codec", "Compressed", "Compression", "Encoding", "Unencoded"},
                rows));

        // The consistency check runs on both surfaces. `dive` paints it red;
        // here it is the ⚠ and the wording alone, under the rows it refers to.
        for (String mismatch : mismatches) {
            System.out.println("⚠ " + mismatch);
        }

        String scope = rowGroup != null ? "RG #" + rowGroup : "all row groups";
        printLevelBlock("Definition levels", scope, columnSchema.maxDefinitionLevel(),
                LevelSummary.combineLevels(definitionLevels));
        printLevelBlock("Repetition levels", scope, columnSchema.maxRepetitionLevel(),
                LevelSummary.combineLevels(repetitionLevels));
        return CommandResult.SUCCESS;
    }

    private static void printLevelBlock(String title, String scope, int maxLevel,
                                        List<LevelSummary.LevelRow> levels) {
        if (levels.isEmpty()) {
            return;
        }
        System.out.println();
        System.out.println(Fmt.fmt("%s (%s, max %d)", title, scope, maxLevel));
        // A fixed width rather than the terminal's: the output is meant to be
        // diffed and pasted, so it must not vary with the window it ran in.
        for (String line : LevelSummary.renderLevels(levels, DETAIL_LEVEL_WIDTH)) {
            System.out.println(line);
        }
    }

    private String[] detailRow(int rg, ColumnChunk chunk, LevelSummary summary, InputFile inputFile)
            throws IOException {
        ColumnMetaData cmd = chunk.metaData();
        long nulls = summary.nullCount(cmd.statistics());
        return new String[]{
                String.valueOf(rg),
                Fmt.fmt("%,d", cmd.numValues()),
                nulls >= 0 ? Fmt.fmt("%,d", nulls) : Strings.ABSENT_VALUE,
                // Printed wherever the value is known, including where it
                // follows from the column's shape rather than a histogram. The
                // column occupies its width either way, and a reader — or a
                // parser — should not have to know that a non-repeated column
                // has one value per record to reconstruct the number.
                summary.hasRecords() ? Fmt.fmt("%,d", summary.records()) : Strings.ABSENT_VALUE,
                summary.hasPresentValues() ? Fmt.fmt("%,d", summary.presentValues()) : Strings.ABSENT_VALUE,
                summary.hasAvgFanOut() ? Fmt.fmt("%.2f", summary.avgFanOut()) : Strings.ABSENT_VALUE,
                cmd.codec().name(),
                Sizes.format(cmd.totalCompressedSize()),
                Sizes.compression(cmd.totalCompressedSize(), cmd.totalUncompressedSize()),
                Encodings.label(Encodings.dataPages(cmd),
                        dictionaryEntries(chunk, inputFile, rg),
                        dictionaryDenominator(summary, cmd)),
                summary.hasUnencoded()
                        ? Sizes.format(summary.unencodedBytes())
                        : Strings.ABSENT_VALUE
        };
    }

    /// The chunk's dictionary cardinality. A dictionary page header that
    /// cannot be read fails the command, placed at the chunk.
    private static long dictionaryEntries(ColumnChunk chunk, InputFile inputFile, int rowGroupIndex)
            throws IOException {
        try {
            return Encodings.dictionaryEntries(chunk, inputFile);
        }
        catch (IOException e) {
            throw placed(e, chunk, inputFile, rowGroupIndex);
        }
        catch (RuntimeException e) {
            throw placed(e, chunk, inputFile, rowGroupIndex);
        }
    }

    /// The number of pages the chunk's offset index lists, or -1 when the file
    /// records no offset index. An offset index that cannot be parsed fails the
    /// command, placed at the chunk, rather than reading as an absent one; one
    /// its chunk contradicts is counted and its contradiction added to
    /// `violations`.
    private static int countPages(ColumnChunk chunk, long rowGroupRows, InputFile inputFile, int rowGroupIndex,
                                  List<String> violations) throws IOException {
        Long offset = chunk.offsetIndexOffset();
        Integer length = chunk.offsetIndexLength();
        if (offset == null || length == null || length <= 0) {
            return -1;
        }
        try {
            OffsetIndex oi = OffsetIndexReader.read(new ThriftCompactReader(inputFile.readRange(offset, length)));
            String violation = OffsetIndexCheck.violation(oi, chunk, rowGroupRows);
            if (violation != null) {
                violations.add(Fmt.fmt("RG #%d  column '%s'  %s", rowGroupIndex, Sizes.columnPath(chunk.metaData()),
                        violation));
            }
            return oi.pageLocations().size();
        }
        catch (IOException e) {
            throw placed(e, chunk, inputFile, rowGroupIndex);
        }
        catch (RuntimeException e) {
            throw placed(e, chunk, inputFile, rowGroupIndex);
        }
    }

    /// Names the file, row group and column on a failure of a read this
    /// command makes at the bytes directly, where no read pipeline would say
    /// which chunk the damaged structure belongs to.
    private static RuntimeException placed(RuntimeException e, ColumnChunk chunk, InputFile inputFile,
                                           int rowGroupIndex) {
        return ExceptionContext.readFailureAt(
                inputFile.name(), rowGroupIndex, Sizes.columnPath(chunk.metaData()), e);
    }

    private static IOException placed(IOException e, ColumnChunk chunk, InputFile inputFile,
                                      int rowGroupIndex) {
        return ExceptionContext.addReadContext(inputFile.name(), rowGroupIndex,
                Sizes.columnPath(chunk.metaData()), ExceptionContext.UNKNOWN_PAGE, e);
    }

    private String header(ColumnSchema columnSchema) {
        StringBuilder header = new StringBuilder(columnSchema.fieldPath().toString());
        header.append("  ").append(columnSchema.type().name());
        if (columnSchema.logicalType() != null) {
            header.append(" / ").append(columnSchema.logicalType());
        }
        header.append("  max def ").append(columnSchema.maxDefinitionLevel());
        header.append("  max rep ").append(columnSchema.maxRepetitionLevel());
        return header.toString();
    }

    private List<ColumnSchema> findColumns(FileSchema schema) {
        List<ColumnSchema> matches = new ArrayList<>();
        for (ColumnSchema candidate : schema.getColumns()) {
            if (candidate.fieldPath().matchesDottedName(column)) {
                matches.add(candidate);
            }
        }
        return matches;
    }

    private static ColumnChunk chunkOf(RowGroup rowGroup, ColumnSchema columnSchema) {
        for (ColumnChunk chunk : rowGroup.columns()) {
            if (chunk.metaData().pathInSchema().equals(columnSchema.fieldPath())) {
                return chunk;
            }
        }
        return null;
    }

    private static List<ColumnSize> aggregateSizes(FileMetaData metadata, FileSchema schema,
                                                   InputFile inputFile, List<String> violations) throws IOException {
        // Keyed by column index, the chunk's position in its row group: two sibling columns may
        // share a path
        ColumnSize[] byColumn = new ColumnSize[schema.getColumnCount()];
        SchemaPathResolver paths = SchemaPathResolver.of(schema);

        for (int rg = 0; rg < metadata.rowGroups().size(); rg++) {
            List<ColumnChunk> chunks = metadata.rowGroups().get(rg).columns();
            for (int column = 0; column < chunks.size(); column++) {
                ColumnChunk cc = chunks.get(column);
                ColumnSchema columnSchema = columnOf(schema, chunks, column, rg, inputFile);
                ColumnMetaData cmd = cc.metaData();
                String path = Sizes.columnPath(cmd);
                int pageCount = countPages(cc, metadata.rowGroups().get(rg).numRows(), inputFile, rg, violations);
                // One summary per chunk serves both the unencoded size and the
                // dictionary's denominator. A column is reported as a whole
                // only if every one of its chunks yields a figure: a partial
                // sum reads as a real total and understates it.
                LevelSummary summary = LevelSummary.of(paths, columnSchema, cmd);
                long unencoded = summary.hasUnencoded() ? summary.unencodedBytes() : -1;
                long entries = dictionaryEntries(cc, inputFile, rg);
                long denominator = dictionaryDenominator(summary, cmd);
                ColumnSize existing = byColumn[column];
                if (existing == null) {
                    byColumn[column] = new ColumnSize(path, cmd.type().name(), cmd.codec().name(),
                            cmd.totalCompressedSize(), cmd.totalUncompressedSize(), pageCount, pageCount >= 0,
                            Math.max(unencoded, 0), unencoded >= 0,
                            new TreeSet<>(Encodings.dataPages(cmd)),
                            Math.max(entries, 0), entries >= 0, denominator);
                }
                else {
                    int combinedPages = (existing.pageCountAvailable() && pageCount >= 0)
                            ? existing.pageCount() + pageCount
                            : -1;
                    // The union across row groups: a dictionary the writer
                    // abandoned in one of them is a property of the column as
                    // the file stores it, and this is the table a reader scans
                    // to decide which column to look at more closely.
                    existing.encodings().addAll(Encodings.dataPages(cmd));
                    byColumn[column] = new ColumnSize(path, existing.type(), existing.codec(),
                            existing.compressed() + cmd.totalCompressedSize(),
                            existing.uncompressed() + cmd.totalUncompressedSize(),
                            combinedPages,
                            existing.pageCountAvailable() && pageCount >= 0,
                            existing.unencoded() + Math.max(unencoded, 0),
                            existing.unencodedAvailable() && unencoded >= 0,
                            existing.encodings(),
                            // Each row group holds its own dictionary, so the
                            // file-wide reading is the entries all of them hold
                            // against all the values they cover — not an average
                            // of the per-chunk shares, which would weight a small
                            // row group like a large one.
                            existing.dictionaryEntries() + Math.max(entries, 0),
                            existing.dictionaryEntriesAvailable() && entries >= 0,
                            existing.dictionaryDenominator() + denominator);
                }
            }
        }

        // A file of no row groups has no chunk to report
        List<ColumnSize> sizes = new ArrayList<>(byColumn.length);
        for (ColumnSize size : byColumn) {
            if (size != null) {
                sizes.add(size);
            }
        }
        return sizes;
    }

    /// The schema column the chunk at `index` of a row group holds. The footer lists a row
    /// group's chunks in the order of the schema's leaves; a row group whose chunk count or chunk
    /// path disagrees with that has metadata no column can be summed from, and is reported rather
    /// than counted under another column. A chunk that omits its path leaves nothing to compare.
    ///
    /// @throws ParquetReadException if the row group's chunks do not line up with the schema
    private static ColumnSchema columnOf(FileSchema schema, List<ColumnChunk> chunks, int index, int rowGroup,
                                         InputFile inputFile) {
        if (chunks.size() != schema.getColumnCount()) {
            throw new ParquetReadException(ExceptionContext.filePrefix(inputFile.name())
                    + "Row group " + rowGroup + " lists " + chunks.size() + " column chunks, but the schema declares "
                    + schema.getColumnCount() + " columns");
        }
        ColumnSchema column = schema.getColumn(index);
        FieldPath chunkPath = chunks.get(index).metaData().pathInSchema();
        if (!chunkPath.isEmpty() && !chunkPath.equals(column.fieldPath())) {
            throw new ParquetReadException(ExceptionContext.filePrefix(inputFile.name())
                    + "Row group " + rowGroup + " lists column '" + chunkPath + "' where the schema declares '"
                    + column.fieldPath() + "'");
        }
        return column;
    }

    /// What the dictionary could hold an entry for. Nulls never reach a
    /// dictionary, so the present-value count is the honest denominator where
    /// it is known; a nullable column measured against `num_values` would
    /// understate its cardinality and hide a dictionary that is a verbatim
    /// copy of every value it holds.
    private static long dictionaryDenominator(LevelSummary summary, ColumnMetaData cmd) {
        return summary.hasPresentValues() ? summary.presentValues() : cmd.numValues();
    }

    /// The ranked table answers "which column is this file, and what is the
    /// lever". `Share` is that first question stated rather than left as
    /// arithmetic over the `Compressed` column, and `Compression` names what
    /// its percentage divides — `Uncompressed` is dropped because it was only
    /// present as that percentage's other operand and follows from the two.
    /// `Encoding` is here rather than only under `--column` because the reason
    /// to scan this table is to pick the column worth drilling into, and a
    /// dictionary the writer abandoned is one of the few things that decides it.
    private void printRanked(List<ColumnSize> sizes) {
        String[] headers = {"Rank", "Column", "Type", "Codec", "Compressed", "Share", "Compression",
                "Encoding", "Unencoded", "# Pages"};
        long totalCompressed = 0;
        for (ColumnSize s : sizes) {
            totalCompressed += s.compressed();
        }
        List<String[]> rows = new ArrayList<>();
        for (int i = 0; i < sizes.size(); i++) {
            ColumnSize s = sizes.get(i);
            rows.add(new String[]{
                    String.valueOf(i + 1),
                    s.path(),
                    s.type(),
                    s.codec(),
                    Sizes.format(s.compressed()),
                    totalCompressed > 0 ? Fmt.fmt("%.1f%%", 100.0 * s.compressed() / totalCompressed) : Strings.ABSENT_VALUE,
                    Sizes.compression(s.compressed(), s.uncompressed()),
                    Encodings.label(s.encodings(),
                            s.dictionaryEntriesAvailable() ? s.dictionaryEntries() : -1,
                            s.dictionaryDenominator()),
                    s.unencodedAvailable() ? Sizes.format(s.unencoded()) : Strings.ABSENT_VALUE,
                    s.pageCountAvailable() ? Fmt.fmt("%,d", s.pageCount()) : Strings.ABSENT_VALUE
            });
        }
        System.out.println(RowTable.renderTable(headers, rows));
    }

    private record ColumnSize(String path, String type, String codec, long compressed, long uncompressed,
                              int pageCount, boolean pageCountAvailable, long unencoded,
                              boolean unencodedAvailable, Set<Encoding> encodings,
                              long dictionaryEntries, boolean dictionaryEntriesAvailable,
                              long dictionaryDenominator) {
    }
}
