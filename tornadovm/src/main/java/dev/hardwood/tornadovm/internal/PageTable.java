/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;

import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.scan.StagedChunk;
import dev.hardwood.internal.scan.StagedPage;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;

import static dev.hardwood.tornadovm.internal.DeviceKernels.PAGE_INTS;
import static dev.hardwood.tornadovm.internal.DeviceKernels.RUN_INTS;

/// The staged chunks of one row group laid out for [DeviceKernels]: what each page and run takes
/// is worked out on the host first ([#of]), so the device buffers can be sized before anything
/// is written to them ([#write]).
public final class PageTable {

    /// Bytes past each id section, so the kernels' five-byte window never reads past it.
    private static final int ID_PADDING = 8;

    private static final ValueLayout.OfInt INT = ValueLayout.JAVA_INT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
    private static final ValueLayout.OfLong LONG = ValueLayout.JAVA_LONG_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
    private static final ValueLayout.OfFloat FLOAT = ValueLayout.JAVA_FLOAT_UNALIGNED.withOrder(ByteOrder.LITTLE_ENDIAN);
    private static final ValueLayout.OfDouble DOUBLE = ValueLayout.JAVA_DOUBLE_UNALIGNED
            .withOrder(ByteOrder.LITTLE_ENDIAN);

    private final List<ColumnLayout> columns;
    private final long dataBytes;
    private final int pageCount;
    private final int runInts;
    private final int vmapInts;
    private final int rows;

    private PageTable(List<ColumnLayout> columns, long dataBytes, int pageCount, int runInts, int vmapInts, int rows) {
        this.columns = columns;
        this.dataBytes = dataBytes;
        this.pageCount = pageCount;
        this.runInts = runInts;
        this.vmapInts = vmapInts;
        this.rows = rows;
    }

    /// Whether the device decodes `column`: a fixed-width flat column whose pages are all `PLAIN`
    /// or dictionary ids.
    public static boolean decodesOnDevice(StagedChunk chunk) {
        PhysicalType type = chunk.column().type();
        if (type != PhysicalType.INT32 && type != PhysicalType.INT64 && type != PhysicalType.FLOAT
                && type != PhysicalType.DOUBLE) {
            return false;
        }
        for (StagedPage page : chunk.pages()) {
            if (page.encoding() != Encoding.PLAIN && !isDictionary(page.encoding())) {
                return false;
            }
        }
        return true;
    }

    /// Lays out `chunks`, the staged chunks of one row group the device decodes.
    ///
    /// @throws ParquetReadException if a page's ids are malformed or name no dictionary entry
    public static PageTable of(List<StagedChunk> chunks) {
        List<ColumnLayout> columns = new ArrayList<>(chunks.size());
        long data = 0;
        int pages = 0;
        int runs = 0;
        int vmap = 0;
        int rows = -1;
        for (StagedChunk chunk : chunks) {
            if (!decodesOnDevice(chunk)) {
                throw new IllegalArgumentException("Column '" + chunk.column().fieldPath()
                        + "' is not decoded on the device");
            }
            int chunkRows = Math.toIntExact(chunk.rows());
            if (rows >= 0 && chunkRows != rows) {
                throw new ParquetReadException("Column '" + chunk.column().fieldPath() + "' has " + chunkRows
                        + " rows, not the " + rows + " of the row group's other columns");
            }
            rows = chunkRows;
            ColumnLayout column = ColumnLayout.of(chunk, data, pages, runs, vmap);
            columns.add(column);
            data = column.dataEnd;
            pages += column.pages.size();
            runs = column.runEnd;
            vmap = column.vmapEnd;
        }
        return new PageTable(columns, data, pages, runs, vmap, Math.max(rows, 0));
    }

    public long dataBytes() {
        return dataBytes;
    }

    public int pageCount() {
        return pageCount;
    }

    public int runInts() {
        return runInts;
    }

    public int vmapInts() {
        return vmapInts;
    }

    public int rows() {
        return rows;
    }

    /// The first page of column `index` in `pages`.
    public int firstPage(int index) {
        return columns.get(index).firstPage;
    }

    /// The pages of column `index`.
    public int pageCount(int index) {
        return columns.get(index).pages.size();
    }

    /// Whether column `index` holds a null in this row group.
    public boolean hasNulls(int index) {
        return columns.get(index).hasNulls;
    }

    /// Writes the layout into device buffers at least as large as it needs, one column per task of
    /// `executor`, and waits for them. The columns write disjoint ranges of each buffer.
    public void write(ByteArray data, IntArray pages, IntArray runs, IntArray vmap, Executor executor) {
        MemorySegment dataSegment = data.getSegment();
        MemorySegment pageSegment = pages.getSegment();
        MemorySegment runSegment = runs.getSegment();
        MemorySegment vmapSegment = vmap.getSegment();
        CompletableFuture<?>[] writes = new CompletableFuture<?>[columns.size()];
        for (int i = 0; i < writes.length; i++) {
            ColumnLayout column = columns.get(i);
            writes[i] = CompletableFuture.runAsync(() -> column.write(dataSegment, pageSegment, runSegment,
                    vmapSegment), executor);
        }
        try {
            CompletableFuture.allOf(writes).join();
        }
        catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw e;
        }
    }

    private static boolean isDictionary(Encoding encoding) {
        return encoding == Encoding.RLE_DICTIONARY || encoding == Encoding.PLAIN_DICTIONARY;
    }

    private static int width(PhysicalType type) {
        return type == PhysicalType.INT64 || type == PhysicalType.DOUBLE ? 8 : 4;
    }

    private static long align8(long n) {
        return (n + 7) & ~7L;
    }

    /// One page as it lands in the buffers.
    private record PageLayout(StagedPage page, int[] descriptor, int[] runs, int[] vmap, long valueBytesAt) {
    }

    /// One column's dictionary and pages as they land in the buffers.
    private static final class ColumnLayout {

        final StagedChunk chunk;
        final int firstPage;
        final long dictionaryAt;
        final List<PageLayout> pages = new ArrayList<>();
        boolean hasNulls;
        long dataEnd;
        int runEnd;
        int vmapEnd;

        private ColumnLayout(StagedChunk chunk, int firstPage, long dictionaryAt) {
            this.chunk = chunk;
            this.firstPage = firstPage;
            this.dictionaryAt = dictionaryAt;
        }

        static ColumnLayout of(StagedChunk chunk, long dataAt, int firstPage, int runAt, int vmapAt) {
            ColumnSchema column = chunk.column();
            int width = width(column.type());
            Dictionary dictionary = chunk.dictionary();
            int dictionarySize = dictionary == null ? 0 : dictionary.size();
            ColumnLayout layout = new ColumnLayout(chunk, firstPage, dataAt);
            long at = align8(dataAt + (long) dictionarySize * width);
            int runs = runAt;
            int vmap = vmapAt;
            for (StagedPage page : chunk.pages()) {
                int sectionBytes = page.values().limit();
                int[] descriptor = new int[PAGE_INTS];
                descriptor[DeviceKernels.P_FIRST_ROW] = Math.toIntExact(page.firstRow());
                descriptor[DeviceKernels.P_ROWS] = page.numValues();
                descriptor[DeviceKernels.P_DICTIONARY] = Math.toIntExact(dataAt);
                descriptor[DeviceKernels.P_DICTIONARY_SIZE] = dictionarySize;
                int[] pageRuns = new int[0];
                if (page.encoding() == Encoding.PLAIN) {
                    if ((long) page.nonNull() * width > sectionBytes) {
                        throw new ParquetReadException("PLAIN page of column '" + column.fieldPath() + "' holds "
                                + sectionBytes + " bytes, fewer than its " + page.nonNull() + " values take");
                    }
                    descriptor[DeviceKernels.P_ENCODING] = 0;
                    descriptor[DeviceKernels.P_VALUES] = Math.toIntExact(at);
                }
                else {
                    if (dictionary == null) {
                        throw new ParquetReadException("Dictionary-encoded page of column '" + column.fieldPath()
                                + "' has no dictionary page before it");
                    }
                    int bitWidth = page.nonNull() == 0 && sectionBytes == 0 ? 0 : page.values().get(0) & 0xFF;
                    pageRuns = IdRuns.parse(page.values(), bitWidth, page.nonNull(), dictionarySize,
                            column.fieldPath().toString());
                    descriptor[DeviceKernels.P_ENCODING] = 1;
                    descriptor[DeviceKernels.P_VALUES] = Math.toIntExact(at + 1);
                    descriptor[DeviceKernels.P_BIT_WIDTH] = bitWidth;
                    // a bit-packed run's slot holds its offset within the ids; make it absolute
                    for (int r = 0; r < pageRuns.length; r += RUN_INTS) {
                        if (pageRuns[r + 2] == 1) {
                            pageRuns[r + 3] = Math.toIntExact(at + 1 + pageRuns[r + 3]);
                        }
                    }
                }
                descriptor[DeviceKernels.P_RUN_START] = runs / RUN_INTS;
                descriptor[DeviceKernels.P_RUN_COUNT] = pageRuns.length / RUN_INTS;
                runs = Math.addExact(runs, pageRuns.length);
                int[] pageVmap = null;
                if (page.hasNulls()) {
                    pageVmap = valueMap(page, column.maxDefinitionLevel());
                    descriptor[DeviceKernels.P_VMAP] = vmap;
                    vmap = Math.addExact(vmap, pageVmap.length);
                    layout.hasNulls = true;
                }
                else {
                    descriptor[DeviceKernels.P_VMAP] = -1;
                }
                layout.pages.add(new PageLayout(page, descriptor, pageRuns, pageVmap, at));
                at = align8(at + sectionBytes + ID_PADDING);
            }
            layout.dataEnd = at;
            layout.runEnd = runs;
            layout.vmapEnd = vmap;
            return layout;
        }

        /// For each row of `page`, the index of its value, -1 for a null.
        private static int[] valueMap(StagedPage page, int maxDefinitionLevel) {
            int[] levels = page.definitionLevels();
            int[] map = new int[page.numValues()];
            int value = 0;
            for (int row = 0; row < map.length; row++) {
                map[row] = levels[row] == maxDefinitionLevel ? value++ : -1;
            }
            return map;
        }

        void write(MemorySegment data, MemorySegment pageSegment, MemorySegment runSegment,
                   MemorySegment vmapSegment) {
            writeDictionary(data);
            int pageIndex = firstPage;
            for (PageLayout page : pages) {
                ByteBuffer values = page.page().values();
                MemorySegment.copy(MemorySegment.ofBuffer(values.duplicate().position(0)), 0, data,
                        page.valueBytesAt(), values.limit());
                MemorySegment.copy(page.descriptor(), 0, pageSegment, ValueLayout.JAVA_INT,
                        (long) pageIndex * PAGE_INTS * Integer.BYTES, PAGE_INTS);
                int runStart = page.descriptor()[DeviceKernels.P_RUN_START];
                MemorySegment.copy(page.runs(), 0, runSegment, ValueLayout.JAVA_INT,
                        (long) runStart * RUN_INTS * Integer.BYTES, page.runs().length);
                if (page.vmap() != null) {
                    MemorySegment.copy(page.vmap(), 0, vmapSegment, ValueLayout.JAVA_INT,
                            (long) page.descriptor()[DeviceKernels.P_VMAP] * Integer.BYTES, page.vmap().length);
                }
                pageIndex++;
            }
        }

        private void writeDictionary(MemorySegment data) {
            Dictionary dictionary = chunk.dictionary();
            if (dictionary == null) {
                return;
            }
            switch (dictionary) {
                case Dictionary.IntDictionary ints ->
                        MemorySegment.copy(ints.values(), 0, data, INT, dictionaryAt, ints.values().length);
                case Dictionary.LongDictionary longs ->
                        MemorySegment.copy(longs.values(), 0, data, LONG, dictionaryAt, longs.values().length);
                case Dictionary.FloatDictionary floats ->
                        MemorySegment.copy(floats.values(), 0, data, FLOAT, dictionaryAt, floats.values().length);
                case Dictionary.DoubleDictionary doubles ->
                        MemorySegment.copy(doubles.values(), 0, data, DOUBLE, dictionaryAt, doubles.values().length);
                default -> throw new IllegalStateException("Column '" + chunk.column().fieldPath()
                        + "' has a dictionary of " + dictionary.getClass().getSimpleName()
                        + ", not one of fixed-width values");
            }
        }
    }

    @Override
    public String toString() {
        return "PageTable[rows=" + rows + ", columns=" + columns.size() + ", pages=" + pageCount + ", dataBytes="
                + dataBytes + ", runInts=" + runInts + ", vmapInts=" + vmapInts + "]";
    }
}
