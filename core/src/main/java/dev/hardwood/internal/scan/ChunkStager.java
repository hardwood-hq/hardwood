/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.scan;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import dev.hardwood.InputFile;
import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.DictionaryParser;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.PageFormatProbe;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.PageType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

/// Stages the flat column chunks of a [ScanPlan] for a decoder outside the reader: reads each
/// chunk in one request, parses its dictionary page, and checks, decompresses and decodes the
/// levels of each data page as a read does ([PageDecoder#sections]), leaving the values in their
/// encoding. A chunk is staged as one task of the context's pool, so a row group's chunks are
/// staged in parallel up to the pool's size.
public final class ChunkStager {

    private ChunkStager() {
    }

    /// Stages every projected chunk of `unit`, one task of `context`'s pool per chunk, and waits
    /// for them. Called off the pool.
    ///
    /// @return the staged chunks, in projection order
    public static List<StagedChunk> stage(HardwoodContextImpl context, ScanPlan plan, ScanPlan.Unit unit)
            throws IOException {
        List<CompletableFuture<StagedChunk>> futures = new ArrayList<>(plan.columns().size());
        for (int i = 0; i < plan.columns().size(); i++) {
            ColumnSchema column = plan.columns().get(i);
            ColumnChunk chunk = unit.rowGroup().columns().get(unit.columnOrdinals()[i]);
            CompletableFuture<StagedChunk> future = new CompletableFuture<>();
            context.execute(buffers -> {
                try {
                    future.complete(stage(unit.file(), column, chunk, context, buffers));
                }
                catch (Throwable t) {
                    future.completeExceptionally(t);
                }
            });
            futures.add(future);
        }
        List<StagedChunk> chunks = new ArrayList<>(futures.size());
        for (CompletableFuture<StagedChunk> future : futures) {
            chunks.add(join(future));
        }
        return chunks;
    }

    /// Stages `chunk`, the chunk of `column` in `file`, on the calling thread with `buffers`.
    ///
    /// @throws ParquetReadException if a page is malformed or its pages do not add up to the
    ///         chunk's values
    public static StagedChunk stage(InputFile file, ColumnSchema column, ColumnChunk chunk,
                                    HardwoodContextImpl context, DecodeBuffers buffers) throws IOException {
        List<StagedPage> pages = new ArrayList<>();
        Dictionary dictionary = walk(file, column, chunk, context, buffers, (decoder, page, pageDictionary, row) -> {
            PageDecoder.PageSections sections = decoder.sections(page, pageDictionary, new PageDecoder.LevelScratch(),
                    buffers);
            pages.add(new StagedPage(row, sections.numValues(), sections.nonNull(), sections.definitionLevels(),
                    sections.encoding(), sections.values()));
            return sections.numValues();
        });
        return new StagedChunk(column, dictionary, pages, chunk.metaData().numValues());
    }

    /// Decodes column `columnIndex` of `unit` on the host as [#decode(InputFile, ColumnSchema,
    /// ColumnChunk, HardwoodContextImpl, DecodeBuffers)] does, as a task of `context`'s pool, and
    /// waits for it. Called off the pool.
    public static DecodedChunk decode(HardwoodContextImpl context, ScanPlan plan, ScanPlan.Unit unit, int columnIndex)
            throws IOException {
        ColumnSchema column = plan.columns().get(columnIndex);
        ColumnChunk chunk = unit.rowGroup().columns().get(unit.columnOrdinals()[columnIndex]);
        try {
            return context.decode(buffers -> {
                try {
                    return decode(unit.file(), column, chunk, context, buffers);
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    /// Decodes `chunk`, the chunk of a flat fixed-width or `BOOLEAN` column, on the host as a read
    /// does, in any encoding the format defines for the column's type: the chunk's values into one
    /// array of the column's batch form ([BatchValueForm#allocate]), a null as zero, and their
    /// validity.
    ///
    /// @throws ParquetReadException if a page is malformed or its pages do not add up to the
    ///         chunk's values
    /// @throws IllegalArgumentException if the column is binary
    public static DecodedChunk decode(InputFile file, ColumnSchema column, ColumnChunk chunk,
                                      HardwoodContextImpl context, DecodeBuffers buffers) throws IOException {
        BatchValueForm form = BatchValueForm.of(column);
        if (form.isBinary()) {
            throw new IllegalArgumentException("Column '" + column.fieldPath() + "' is binary: only fixed-width "
                    + "columns are decoded into one array");
        }
        int rows = Math.toIntExact(chunk.metaData().numValues());
        Object values = form.allocate(rows);
        long[] validity = new long[(rows + 63) >>> 6];
        boolean[] nulls = new boolean[1];
        walk(file, column, chunk, context, buffers, (decoder, page, pageDictionary, row) -> {
            PageDecoder.DecodedPage decoded = decoder.decode(page, pageDictionary, new PageDecoder.LevelScratch(),
                    buffers, false);
            int n = decoded.size();
            int first = Math.toIntExact(row);
            if (first + (long) n > rows) {
                throw new ParquetReadException("Data pages of column '" + column.fieldPath()
                        + "' hold more values than the " + rows + " of their column chunk");
            }
            decoded.numeric().copy(0, values, first, n);
            int[] levels = decoded.definitionLevels();
            for (int i = 0; i < n; i++) {
                if (levels == null || levels[i] == column.maxDefinitionLevel()) {
                    validity[(first + i) >>> 6] |= 1L << (first + i);
                }
                else {
                    nulls[0] = true;
                }
            }
            return n;
        });
        return new DecodedChunk(column, values, nulls[0] ? validity : null, rows);
    }

    /// What a walk does with each data page.
    @FunctionalInterface
    private interface PageVisitor {

        /// Visits a data page whose first value is chunk row `row`, and returns its values.
        int visit(PageDecoder decoder, DataPage page, Dictionary dictionary, long row);
    }

    /// Reads `chunk` in one request and walks its pages in order: parses its dictionary page and
    /// hands each data page to `visitor`, checking that the pages add up to the chunk's values.
    ///
    /// @return the chunk's dictionary, `null` for a chunk without one
    private static Dictionary walk(InputFile file, ColumnSchema column, ColumnChunk chunk,
                                   HardwoodContextImpl context, DecodeBuffers buffers, PageVisitor visitor)
            throws IOException {
        if (column.maxRepetitionLevel() > 0) {
            throw new IllegalArgumentException("Column '" + column.fieldPath() + "' is nested: only flat columns "
                    + "are staged");
        }
        ColumnMetaData metaData = chunk.metaData();
        int length = Math.toIntExact(metaData.totalCompressedSize());
        ByteBuffer bytes = file.readRange(chunk.chunkStartOffset(), length);
        WorkingSet.Column workingSet = WorkingSet.standalone(column);
        PageDecoder decoder = new PageDecoder(metaData, column, context.decompressorFactory(), false, workingSet);
        Dictionary dictionary = null;
        long row = 0;
        int position = 0;
        while (position < length) {
            PageFormatProbe.HeaderAt parsed = PageFormatProbe.readHeader(
                    (offset, l) -> bytes.slice(Math.toIntExact(offset), l), position, length - position,
                    PageFormatProbe.Extent.CHUNK, PageFormatProbe.INITIAL_PEEK_SIZE, "").get();
            PageHeader header = parsed.header();
            int headerSize = parsed.length();
            int pageSize = Math.addExact(headerSize, header.compressedPageSize());
            ByteBuffer page = bytes.slice(position, pageSize);
            if (header.type() == PageType.DICTIONARY_PAGE) {
                dictionary = DictionaryParser.parsePage(header, page.slice(headerSize, header.compressedPageSize()),
                        column, metaData, context, workingSet, buffers);
            }
            else if (header.type() == PageType.DATA_PAGE || header.type() == PageType.DATA_PAGE_V2) {
                row += visitor.visit(decoder, new DataPage(header, headerSize, page), dictionary, row);
            }
            position += pageSize;
        }
        if (row != metaData.numValues()) {
            throw new ParquetReadException("Data pages of column '" + column.fieldPath() + "' hold " + row
                    + " values, not the " + metaData.numValues() + " of their column chunk");
        }
        return dictionary;
    }

    private static StagedChunk join(CompletableFuture<StagedChunk> future) throws IOException {
        try {
            return future.join();
        }
        catch (CompletionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof IOException io) {
                throw io;
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw e;
        }
    }
}
