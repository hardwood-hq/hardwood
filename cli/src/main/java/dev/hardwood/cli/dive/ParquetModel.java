/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.dive;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import dev.hardwood.InputFile;
import dev.hardwood.cli.internal.Encodings;
import dev.hardwood.cli.internal.OffsetIndexCheck;
import dev.hardwood.cli.internal.PageHeaderWalk;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.http.HttpFetcher;
import dev.hardwood.internal.io.RangeBackedInputFile;
import dev.hardwood.internal.metadata.ColumnChunks;
import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.DictionaryParser;
import dev.hardwood.internal.reader.fetch.ColumnIndexBuffers;
import dev.hardwood.internal.reader.fetch.RowGroupIndexBuffers;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.internal.thrift.ColumnIndexReader;
import dev.hardwood.internal.thrift.OffsetIndexReader;
import dev.hardwood.internal.thrift.ThriftCompactReader;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.s3.S3InputFile;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// Snapshot of a Parquet file exposed to the dive screens.
///
/// Opens the file eagerly at construction, reading the footer and schema so any I/O
/// error surfaces before the TUI enters raw mode. The underlying [ParquetFileReader]
/// is held open for the session and closed via [AutoCloseable]. Aggregate facts
/// (compressed/uncompressed totals, ratio) are computed once and cached in [Facts].
public final class ParquetModel implements AutoCloseable {

    private static final int TRAILER_SIZE = 8;

    private final String displayPath;
    private final long fileSizeBytes;
    private final int footerLength;
    private final InputFile inputFile;
    private final ParquetFileReader reader;
    private final FileMetaData metadata;
    private final FileSchema schema;
    /// Resolves the column paths the screens label levels by, indexing the schema once
    private final SchemaPathResolver paths;
    private final Facts facts;
    /// Cumulative row counts, one entry longer than the row-group list:
    /// `rowGroupFirstRows[i]` is the absolute index of row group `i`'s first
    /// row, and the last entry is the file's row count. Built once at
    /// construction — the metadata it sums is immutable for the session.
    private final long[] rowGroupFirstRows;
    /// Cached set of all group node paths in the schema; computed once on
    /// first call to [#allGroupPaths]. Schema is immutable per session, so
    /// the result is safe to memoise.
    private Set<String> allGroupPathsCache;
    private int dictionaryReadCapBytes = DEFAULT_DICTIONARY_READ_CAP_BYTES;
    private static final int DICTIONARY_CACHE_CAPACITY = 4;
    private static final int PAGE_HEADER_CACHE_CAPACITY = 8;
    /// Default maximum compressed dictionary-page size for a Dictionary load. Larger
    /// pages need the user to opt in via the Dictionary-screen confirm prompt (or via
    /// `--max-dict-bytes` to raise this default). 16 MiB covers typical
    /// numeric and short-string dictionaries without accidentally loading
    /// hundreds of MB of BYTE_ARRAY values.
    private static final int DEFAULT_DICTIONARY_READ_CAP_BYTES = 16 * 1024 * 1024;

    private final Map<ChunkKey, ColumnIndex> columnIndexCache = new HashMap<>();
    private final Map<ChunkKey, OffsetIndex> offsetIndexCache = new HashMap<>();
    private final Map<ChunkKey, Long> dictionaryEntriesCache = new HashMap<>();
    private final Map<ChunkKey, Long> dictionaryPageBytesCache = new HashMap<>();
    /// Bounded LRU: page headers are decoded once per chunk-visit and a wide
    /// table can have hundreds of chunks. Capping prevents the cache from
    /// growing unboundedly across a long dive session.
    private final LinkedHashMap<ChunkKey, List<PageHeader>> pageHeaderCache =
            new LinkedHashMap<>(PAGE_HEADER_CACHE_CAPACITY, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<ChunkKey, List<PageHeader>> eldest) {
                    return size() > PAGE_HEADER_CACHE_CAPACITY;
                }
            };
    // Per-row-group index-region prefetch. Populated lazily the first time any
    // chunk in that RG is asked for its index; subsequent column-index /
    // offset-index calls for chunks in the same RG hit this cache instead of
    // issuing their own readRange (one HTTP round-trip per RG on S3 instead of
    // one per chunk). See `_designs/FETCH_PLANNING.md#per-row-group`.
    private final Map<Integer, RowGroupIndexBuffers> indexBuffersCache = new HashMap<>();
    private final LinkedHashMap<ChunkKey, Dictionary> dictionaryCache =
            new LinkedHashMap<>(DICTIONARY_CACHE_CAPACITY, 0.75f, true) {
                @Override
                protected boolean removeEldestEntry(Map.Entry<ChunkKey, Dictionary> eldest) {
                    return size() > DICTIONARY_CACHE_CAPACITY;
                }
            };

    private ParquetModel(String displayPath, long fileSizeBytes, int footerLength, InputFile inputFile,
                         ParquetFileReader reader) {
        this.displayPath = displayPath;
        this.fileSizeBytes = fileSizeBytes;
        this.footerLength = footerLength;
        this.inputFile = inputFile;
        this.reader = reader;
        this.metadata = reader.getFileMetaData();
        this.schema = reader.getFileSchema();
        this.paths = SchemaPathResolver.of(this.schema);
        this.facts = computeFacts();
        this.rowGroupFirstRows = computeRowGroupFirstRows();
    }

    private long[] computeRowGroupFirstRows() {
        List<RowGroup> rowGroups = metadata.rowGroups();
        long[] firstRows = new long[rowGroups.size() + 1];
        long cumulative = 0;
        for (int i = 0; i < rowGroups.size(); i++) {
            firstRows[i] = cumulative;
            cumulative += rowGroups.get(i).numRows();
        }
        firstRows[rowGroups.size()] = cumulative;
        return firstRows;
    }

    public static ParquetModel open(InputFile inputFile, String displayPath) throws IOException {
        ParquetFileReader reader = ParquetFileReader.open(inputFile);
        try {
            long fileSize = inputFile.length();
            return new ParquetModel(displayPath, fileSize, readFooterLength(inputFile, fileSize),
                    inputFile, reader);
        }
        catch (IOException | RuntimeException e) {
            reader.close();
            throw e;
        }
    }

    /// Footer length from the trailer. The reader has already accepted the
    /// file, so the four bytes are present and the length is in range.
    private static int readFooterLength(InputFile inputFile, long fileSize) throws IOException {
        ByteBuffer trailer = inputFile.readRange(fileSize - TRAILER_SIZE, Integer.BYTES)
                .order(ByteOrder.LITTLE_ENDIAN);
        return trailer.getInt();
    }

    public String displayPath() {
        return displayPath;
    }

    public long fileSizeBytes() {
        return fileSizeBytes;
    }

    /// Byte offset of the serialized footer, the start of the footer thrift.
    public long footerOffset() {
        return fileSizeBytes - TRAILER_SIZE - footerLength;
    }

    /// Length of the serialized footer, excluding the eight-byte trailer.
    public int footerLength() {
        return footerLength;
    }

    public FileMetaData metadata() {
        return metadata;
    }

    public FileSchema schema() {
        return schema;
    }

    public SchemaPathResolver paths() {
        return paths;
    }

    /// Set of every group node's dotted path in the schema. Cached on first
    /// access — the schema is fixed for the session, but the SchemaScreen
    /// keybar consults this on every frame so a one-shot memoise saves a
    /// recursive walk per render.
    public Set<String> allGroupPaths() {
        if (allGroupPathsCache == null) {
            Set<String> out = new HashSet<>();
            SchemaNode.GroupNode root = schema.getRootNode();
            for (SchemaNode child : root.children()) {
                collectGroupPaths(child, "", out);
            }
            allGroupPathsCache = Set.copyOf(out);
        }
        return allGroupPathsCache;
    }

    private static void collectGroupPaths(SchemaNode node, String parentPath, Set<String> out) {
        if (node instanceof SchemaNode.GroupNode g) {
            String path = parentPath.isEmpty() ? g.name() : parentPath + "." + g.name();
            out.add(path);
            for (SchemaNode child : g.children()) {
                collectGroupPaths(child, path, out);
            }
        }
    }

    public Facts facts() {
        return facts;
    }

    public int rowGroupCount() {
        return metadata.rowGroups().size();
    }

    public int columnCount() {
        return schema.getColumnCount();
    }

    public RowGroup rowGroup(int index) {
        return metadata.rowGroups().get(index);
    }

    /// The absolute index of the first row of `rowGroupIndex`, counting from
    /// the start of the file.
    ///
    /// @throws IndexOutOfBoundsException if there is no such row group
    public long firstRowOf(int rowGroupIndex) {
        if (rowGroupIndex < 0 || rowGroupIndex >= rowGroupCount()) {
            throw new IndexOutOfBoundsException("Row group " + rowGroupIndex + " is out of range for "
                    + displayPath + ", which has " + rowGroupCount() + " row groups");
        }
        return rowGroupFirstRows[rowGroupIndex];
    }

    public ColumnChunk chunk(int rowGroupIndex, int columnIndex) {
        return rowGroup(rowGroupIndex).columns().get(columnIndex);
    }

    /// Reads the column index for a chunk, caching the result for the session.
    /// Returns `null` when the chunk has no column index.
    public ColumnIndex columnIndex(int rowGroupIndex, int columnIndex) {
        ChunkKey key = new ChunkKey(rowGroupIndex, columnIndex);
        if (columnIndexCache.containsKey(key)) {
            return columnIndexCache.get(key);
        }
        ColumnIndexBuffers buffers = indexBuffersFor(rowGroupIndex).forColumn(columnIndex);
        ColumnIndex result = null;
        if (buffers.columnIndex() != null) {
            try {
                result = ColumnIndexReader.read(new ThriftCompactReader(buffers.columnIndex()));
            }
            catch (RuntimeException e) {
                throw placed(e, rowGroupIndex, columnIndex);
            }
        }
        columnIndexCache.put(key, result);
        return result;
    }

    /// Reads the offset index for a chunk as the file stores it, caching the
    /// result for the session. Returns `null` when the chunk has no offset
    /// index. An index its chunk contradicts is returned as it is; see
    /// [#offsetIndexViolation].
    public OffsetIndex offsetIndex(int rowGroupIndex, int columnIndex) {
        ChunkKey key = new ChunkKey(rowGroupIndex, columnIndex);
        if (offsetIndexCache.containsKey(key)) {
            return offsetIndexCache.get(key);
        }
        ColumnIndexBuffers buffers = indexBuffersFor(rowGroupIndex).forColumn(columnIndex);
        OffsetIndex result = null;
        if (buffers.offsetIndex() != null) {
            try {
                result = OffsetIndexReader.read(new ThriftCompactReader(buffers.offsetIndex()));
            }
            catch (RuntimeException e) {
                throw placed(e, rowGroupIndex, columnIndex);
            }
        }
        offsetIndexCache.put(key, result);
        return result;
    }

    /// The message a read fails with on the chunk's offset index, which its
    /// chunk or row group contradicts, or `null` when the chunk has no offset
    /// index or a read accepts it.
    public String offsetIndexViolation(int rowGroupIndex, int columnIndex) {
        OffsetIndex offsetIndex = offsetIndex(rowGroupIndex, columnIndex);
        if (offsetIndex == null) {
            return null;
        }
        return OffsetIndexCheck.violation(offsetIndex, chunk(rowGroupIndex, columnIndex),
                rowGroup(rowGroupIndex).numRows());
    }

    /// Lazy per-RG fetch of every column's offset and column index. A row group's
    /// entries of each structure are stored contiguously, so this is one `readRange`
    /// per structure instead of N per chunk, and on remote storage two round trips
    /// are much cheaper than N small ones.
    private RowGroupIndexBuffers indexBuffersFor(int rowGroupIndex) {
        return indexBuffersCache.computeIfAbsent(rowGroupIndex, rg -> {
            try {
                return RowGroupIndexBuffers.fetch(inputFile, rowGroup(rg));
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });
    }

    /// How many distinct values a chunk's dictionary holds, or -1 when it has
    /// none. Cached for the session: the facts pane re-renders on every
    /// keystroke, and the figure costs a read the footer cannot serve. A
    /// dictionary page header that cannot be read fails the call, placed at
    /// the chunk, rather than reading as a chunk without a dictionary.
    ///
    /// Only the column chunk detail screen asks. The list screens deliberately
    /// do not — one short read per visible row would turn a screen that is
    /// currently pure footer arithmetic into N round trips on remote storage,
    /// paid again for every row that scrolls into view.
    public long dictionaryEntries(int rowGroupIndex, int columnIndex) {
        return dictionaryEntriesCache.computeIfAbsent(new ChunkKey(rowGroupIndex, columnIndex),
                key -> readDictionaryEntries(key.rowGroupIndex(), key.columnIndex()));
    }

    private long readDictionaryEntries(int rowGroupIndex, int columnIndex) {
        try {
            return Encodings.dictionaryEntries(chunk(rowGroupIndex, columnIndex), inputFile);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (RuntimeException e) {
            throw placed(e, rowGroupIndex, columnIndex);
        }
    }

    /// Walks a column chunk's byte range and returns its page headers (dictionary
    /// header first if present, then data pages). Cached after the first call.
    public List<PageHeader> pageHeaders(int rowGroupIndex, int columnIndex) {
        ChunkKey key = new ChunkKey(rowGroupIndex, columnIndex);
        List<PageHeader> cached = pageHeaderCache.get(key);
        if (cached != null) {
            return cached;
        }
        ColumnChunk cc = chunk(rowGroupIndex, columnIndex);
        ColumnMetaData cmd = cc.metaData();
        List<PageHeader> result;
        try {
            // The offsets address the file named by file_path, not this one; the pages this
            // would walk are whatever happens to sit there.
            ColumnChunks.requireSameFile(cc);
            List<PageHeader> headers = new ArrayList<>();
            PageHeaderWalk.walk(inputFile, cc.chunkStartOffset(), cmd.totalCompressedSize(), PageHeaderWalk.WINDOW_BYTES,
                    headers::add);
            result = List.copyOf(headers);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (RuntimeException e) {
            throw placed(e, rowGroupIndex, columnIndex);
        }
        pageHeaderCache.put(key, result);
        return result;
    }

    /// Loads the dictionary for a column chunk when its dictionary page is within the
    /// `dictionaryReadCapBytes` size limit. Returns `null` if the chunk is not
    /// dictionary-encoded **or** if the page's compressed size would exceed the cap; in
    /// the latter case, call [#dictionaryForced] to bypass and load anyway.
    public Dictionary dictionary(int rowGroupIndex, int columnIndex) {
        if (dictionaryPageBytes(rowGroupIndex, columnIndex) > dictionaryReadCapBytes) {
            return null;
        }
        return loadDictionary(rowGroupIndex, columnIndex);
    }

    /// Bypasses the size cap. Used by the Dictionary screen's confirm-load
    /// path after the user explicitly opts into reading an oversize chunk.
    public Dictionary dictionaryForced(int rowGroupIndex, int columnIndex) {
        return loadDictionary(rowGroupIndex, columnIndex);
    }

    /// The compressed size of a column chunk's dictionary page, as its header states it, or `0`
    /// when the chunk has none — used by the Dictionary screen to decide whether to show a
    /// confirm-load prompt before calling [#dictionaryForced].
    ///
    /// Cached for the session: the screen asks on every render, and the figure costs a short
    /// read of the page header that the footer cannot serve. A header that cannot be read fails
    /// the call, placed at the chunk.
    public long dictionaryPageBytes(int rowGroupIndex, int columnIndex) {
        return dictionaryPageBytesCache.computeIfAbsent(new ChunkKey(rowGroupIndex, columnIndex),
                key -> readDictionaryPageBytes(key.rowGroupIndex(), key.columnIndex()));
    }

    private long readDictionaryPageBytes(int rowGroupIndex, int columnIndex) {
        ColumnChunk cc = chunk(rowGroupIndex, columnIndex);
        try {
            ColumnChunks.requireSameFile(cc);
            PageHeader header = DictionaryParser.readPageHeader(inputFile, cc, "");
            return header != null ? header.compressedPageSize() : 0;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (RuntimeException e) {
            throw placed(e, rowGroupIndex, columnIndex);
        }
    }

    public int dictionaryReadCapBytes() {
        return dictionaryReadCapBytes;
    }

    public void setDictionaryReadCapBytes(int capBytes) {
        if (capBytes <= 0) {
            throw new IllegalArgumentException("dictionary read cap must be positive: " + capBytes);
        }
        this.dictionaryReadCapBytes = capBytes;
    }

    private Dictionary loadDictionary(int rowGroupIndex, int columnIndex) {
        ChunkKey key = new ChunkKey(rowGroupIndex, columnIndex);
        Dictionary cached = dictionaryCache.get(key);
        if (cached != null) {
            return cached;
        }
        ColumnChunk cc = chunk(rowGroupIndex, columnIndex);
        try (HardwoodContextImpl context = HardwoodContextImpl.create(1)) {
            ColumnChunks.requireSameFile(cc);
            DataPage page = DictionaryParser.readPage(inputFile, cc, "");
            if (page == null) {
                return null;
            }
            Dictionary dict = DictionaryParser.parse(page, schema.getColumn(columnIndex), cc.metaData(), context);
            if (dict != null) {
                dictionaryCache.put(key, dict);
            }
            return dict;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        catch (RuntimeException e) {
            throw placed(e, rowGroupIndex, columnIndex);
        }
    }

    /// Names the file, row group and column on a failure raised while parsing
    /// what a screen asked for. The reader pipeline places its own failures;
    /// these reads bypass it and go at the bytes directly, so nothing else
    /// would say which chunk the screen was looking at.
    private RuntimeException placed(RuntimeException e, int rowGroupIndex, int columnIndex) {
        return ExceptionContext.readFailureAt(displayPath, rowGroupIndex,
                schema.getColumn(columnIndex).fieldPath().toString(), e);
    }

    /// Network usage of the underlying [InputFile] for this session.
    /// Returns `null` for local files; for [S3InputFile] and a file read over
    /// HTTP(S) ([HttpFetcher], behind the range cache) returns a live snapshot
    /// of request count and bytes fetched since `open()`.
    public NetStats netStats() {
        if (inputFile instanceof S3InputFile s3) {
            return new NetStats(s3.networkRequestCount(), s3.networkBytesFetched());
        }
        InputFile fetched = inputFile instanceof RangeBackedInputFile cached ? cached.delegate() : inputFile;
        if (fetched instanceof HttpFetcher http) {
            return new NetStats(http.networkRequestCount(), http.networkBytesFetched());
        }
        return null;
    }

    public record NetStats(long requestCount, long bytesFetched) {
    }

    /// Reads a page of rows starting at `firstRow`. The `consumer` is
    /// called once per row with a [RowReader] already positioned on that
    /// row.
    ///
    /// Each call builds a *fresh* cursor bounded by `head(pageSize)` and
    /// closes it before returning. The bound matters: without it, the
    /// per-column workers in the v2 pipeline race many row groups ahead
    /// of what the consumer asks for (#370), so the bytes they queue
    /// eventually get fetched — surfacing as "phantom" S3 fetches long
    /// after the user moved on. `head(pageSize)` caps the workers to
    /// exactly the rows we need; the eager close releases the
    /// iterator's metadata cache and any retained chunk-handle bytes
    /// before the next call (the dive viewport window absorbs all
    /// within-buffer navigation, so cursor reuse across calls would buy
    /// nothing).
    public void readPreviewPage(long firstRow, int pageSize, Consumer<RowReader> consumer)
            throws IOException {
        try (RowReader cursor = reader.buildRowReader()
                .skip(firstRow)
                .head(pageSize)
                .build()) {
            int read = 0;
            while (read < pageSize && cursor.hasNext()) {
                cursor.next();
                consumer.accept(cursor);
                read++;
            }
        }
    }

    @Override
    public void close() throws IOException {
        reader.close();
    }

    private record ChunkKey(int rowGroupIndex, int columnIndex) {
    }

    private Facts computeFacts() {
        long compressed = 0;
        long uncompressed = 0;
        for (RowGroup rg : metadata.rowGroups()) {
            for (ColumnChunk cc : rg.columns()) {
                ColumnMetaData cmd = cc.metaData();
                compressed += cmd.totalCompressedSize();
                uncompressed += cmd.totalUncompressedSize();
            }
        }
        Map<String, String> kv = metadata.keyValueMetadata();
        List<Map.Entry<String, String>> kvList = kv == null ? List.of() : new ArrayList<>(kv.entrySet());
        return new Facts(
                metadata.version(),
                metadata.createdBy(),
                metadata.numRows(),
                metadata.rowGroups().size(),
                schema.getColumnCount(),
                compressed,
                uncompressed,
                List.copyOf(kvList));
    }

    /// Pre-aggregated file-level facts. Everything here is cheap to display; derived
    /// from the metadata at model construction time so screens don't recompute.
    public record Facts(
            int formatVersion,
            String createdBy,
            long totalRows,
            int rowGroupCount,
            int columnCount,
            long compressedBytes,
            long uncompressedBytes,
            List<Map.Entry<String, String>> keyValueMetadata) {
    }
}
