/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.UnaryOperator;

import dev.hardwood.Experimental;
import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.MetadataSource;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.io.InputFileCloser;
import dev.hardwood.internal.io.ReadRanges;
import dev.hardwood.internal.predicate.FilterPredicateResolver;
import dev.hardwood.internal.predicate.PageFilterEvaluator;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.reader.footer.FileFooter;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader.FooterRead;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.internal.reader.plan.BatchSizing;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.reader.row.FlatRowReader;
import dev.hardwood.internal.reader.row.NestedRowReader;
import dev.hardwood.internal.schema.ColumnRequests;
import dev.hardwood.internal.schema.ContainerGroups;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.jfr.FileOpenedEvent;
import dev.hardwood.jfr.RowGroupByteRangeFilterEvent;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// Reader for one or more Parquet files.
///
/// A reader opened over a list of files exposes the schema of the first file
/// and reads rows / column batches across all files in order, prefetching
/// across files.
///
/// ```java
/// // Single file
/// try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
///     RowReader rows = reader.rowReader();
///     // ...
/// }
///
/// // Multiple files (use Hardwood for a shared thread pool)
/// try (Hardwood hardwood = Hardwood.create();
///      ParquetFileReader reader = hardwood.openAll(files)) {
///     try (ColumnReaders cols = reader.columnReaders(
///                 ColumnProjection.columns("a", "b"))) {
///         // ...
///     }
/// }
/// ```
///
/// **After close:** the metadata accessors split on whether they can read from
/// disk. [#getFileMetaData(int)] may have to load a footer, so it throws
/// [IllegalStateException] once the reader is closed, as do
/// [#getRowGroupIndexes(int, int)] and the requests of a [RowGroupIndexes] handle. [#getFileCount()],
/// [#getFileMetaData()] and [#getFileSchema()] are served from state already in
/// memory and stay usable. Building a row or column reader throws
/// [IllegalStateException] once the reader is closed, and so does a build that
/// is under way on another thread when [#close()] is called; [#close()] waits for
/// such a build and closes the reader it made.
///
/// **Ownership:** `open` and `openAll` take ownership of every input file. The
/// files are closed when the reader is closed, or before the exception
/// propagates when opening fails, including files the reader has not opened
/// yet. A context the call creates is closed with them; a context passed in
/// stays the caller's.
///
/// **Limitation:** A column chunk read without an OffsetIndex must be at most
/// 2 GB ([Integer#MAX_VALUE] bytes) of compressed data. Files larger than 2 GB
/// are read locally and from S3, except by the in-memory backend and by an S3
/// file with `RangeBacking.SPARSE_TEMPFILE`, which are limited to 2 GB per file.
public class ParquetFileReader implements Closeable {

    /// Sentinel used by the column-reader builders to mean "no explicit batch
    /// size set": the size is then resolved at build time from the projected column
    /// widths and the rows the read can produce, via
    /// [BatchSizing#computeOptimalBatchSize(dev.hardwood.internal.schema.ProjectedSchema,double[],long)].
    /// Never reaches the pipeline — [#resolveBatchSize] turns it into a concrete
    /// positive count.
    private static final int AUTO_BATCH_SIZE = 0;

    /// Internal system property replacing the auto batch size, see [#resolveBatchSize].
    private static final String BATCH_SIZE_OVERRIDE_PROPERTY = "hardwood.internal.batchSize";

    /// Internal system property disabling the fixed-size-list read fast path, see
    /// [#resolveFixedListFastPath].
    private static final String FIXED_LIST_FAST_PATH_PROPERTY = "hardwood.internal.fixedListFastPath";

    private final List<InputFile> inputFiles;
    private final FileMetaData firstFileMetaData;
    private final FileMetadataCache fileMetadataCache;
    private final FileSchema schema;
    /// The layers of each of [#schema]'s columns, which every read of the reader shares; computed
    /// by the first read, so that an open for the metadata alone does not.
    private final Lazy<NestedLevelComputer.Layers[]> layers;
    /// The MAP, VARIANT and FILE groups of [#schema] a row read completes, found on the first
    /// row read rather than by each.
    private final Lazy<ContainerGroups> containerGroups;
    private final HardwoodContextImpl context;
    private final boolean fixedListFastPathEnabled;
    private final boolean metadataFilteringEnabled;
    private final boolean ownsContext;
    private final boolean ownsInputFiles;
    /// Child readers that have not been closed yet, keyed by the read each reads through,
    /// so [#close()] can close a child the caller never closed. A read is tracked from the
    /// start of its engine, with the engine as the value until the child around it is
    /// built; a read whose build fails before it starts holds nothing and is never
    /// tracked. Each engine drops its read's entry once it is closed, so a long-lived
    /// reader does not accumulate the work lists of finished children. Concurrent
    /// because a child reader may be closed from another thread.
    private final Map<PreparedRead, Closeable> openChildren = new ConcurrentHashMap<>();
    /// Tracks each read's engine in [#openChildren] from its start until it closes.
    private final PreparedRead.Tracking tracking = new PreparedRead.Tracking() {
        @Override
        public void started(PreparedRead read, ReadEngine engine) {
            openChildren.put(read, engine);
        }

        @Override
        public void closed(PreparedRead read) {
            openChildren.remove(read);
        }
    };
    /// Held shared for the whole of each child build and exclusively by [#close()], so a
    /// close waits for the builds under way before it closes anything, and a build that
    /// finishes after a close began sees `closed` set. See [#buildChild].
    private final ReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    private volatile boolean closed;
    /// Whether a close has run the teardown, so a later close does not run it again. Guarded
    /// by the write lock of [#lifecycleLock].
    private boolean tornDown;

    private ParquetFileReader(List<InputFile> inputFiles, InputFile firstFile, FileFooter firstFileFooter,
                              HardwoodContextImpl context, boolean fixedListFastPathEnabled,
                              boolean metadataFilteringEnabled, boolean ownsContext, boolean ownsInputFiles) {
        this.inputFiles = inputFiles;
        this.firstFileMetaData = firstFileFooter.metaData();
        this.fileMetadataCache = new FileMetadataCache(inputFiles, firstFile, firstFileFooter, context);
        this.schema = firstFileFooter.schema();
        this.layers = Lazy.of(() -> NestedLevelComputer.computeLayers(schema));
        this.containerGroups = Lazy.of(() -> ContainerGroups.of(schema));
        this.context = context;
        this.fixedListFastPathEnabled = fixedListFastPathEnabled;
        this.metadataFilteringEnabled = metadataFilteringEnabled;
        this.ownsContext = ownsContext;
        this.ownsInputFiles = ownsInputFiles;
    }

    /// Reader option key: set to `"false"` to disable metadata-based filtering
    /// (enabled by default). With it disabled, no metadata-derived shortcut is
    /// taken for a filtered read — no row-group pruning from statistics, bloom
    /// filters or dictionaries, no page-index or inline-page-statistics
    /// skipping, no always-match fast path — and the predicate is evaluated
    /// against every decoded row, so results depend only on the data pages. The
    /// escape hatch for files whose metadata is wrong (#797).
    private static final String METADATA_FILTERING_OPTION = "hardwood.metadata-filtering";

    /// The [ReaderConfig] option keys the reader recognises. Unknown keys are
    /// ignored (so a flag can be retired without breaking callers) but logged at
    /// `WARNING`, so a typo in a live key surfaces instead of taking the default.
    private static final Set<String> KNOWN_READER_OPTIONS = Set.of(METADATA_FILTERING_OPTION);

    private static final Lazy<System.Logger> LOG = Lazy.of(() -> System.getLogger(ParquetFileReader.class.getName()));

    /// Whether the fixed-size-list read fast path may engage: always, unless
    /// [#FIXED_LIST_FAST_PATH_PROPERTY] is `"false"`, which tests and benchmarks set to
    /// compare against the regular reconstruction path. Any value other than `"true"` or
    /// `"false"` is rejected rather than taken as either.
    private static boolean resolveFixedListFastPath() {
        String value = System.getProperty(FIXED_LIST_FAST_PATH_PROPERTY);
        if (value == null || value.equalsIgnoreCase("true")) {
            return true;
        }
        if (value.equalsIgnoreCase("false")) {
            return false;
        }
        throw new IllegalArgumentException(
                FIXED_LIST_FAST_PATH_PROPERTY + " must be true or false, but was: " + value);
    }

    /// Resolves the metadata-filtering flag from a [ReaderConfig]. Filtering
    /// from metadata is **opt-out**: it stays enabled unless the option is
    /// explicitly `"false"`, so trusting metadata remains the default and a
    /// caller must fall back to full-scan evaluation deliberately.
    private static boolean resolveMetadataFiltering(ReaderConfig readerConfig) {
        return !"false".equalsIgnoreCase(
                readerConfig.options().getOrDefault(METADATA_FILTERING_OPTION, "true"));
    }

    /// Logs a `WARNING` for each [ReaderConfig] option key the reader does not
    /// recognise. Unknown keys are still ignored — the string-keyed design lets a
    /// flag be retired without breaking old callers — but a typo in a live key
    /// (e.g. a dropped hyphen) would otherwise silently fall back to the default,
    /// which the fail-early convention forbids.
    private static void warnUnknownReaderOptions(ReaderConfig readerConfig) {
        for (String key : readerConfig.options().keySet()) {
            if (!KNOWN_READER_OPTIONS.contains(key)) {
                LOG.get().log(System.Logger.Level.WARNING,
                        "Ignoring unknown reader option ''{0}'' (recognised options: {1})",
                        key, KNOWN_READER_OPTIONS);
            }
        }
    }

    /// Open a single Parquet file with a dedicated context.
    ///
    /// Calls [InputFile#open()] and takes ownership of the file (see
    /// **Ownership** above).
    public static ParquetFileReader open(InputFile inputFile) throws IOException {
        return openAll(List.of(inputFile));
    }

    /// Open a single Parquet file with a shared context.
    ///
    /// Calls [InputFile#open()] and takes ownership of the file (see
    /// **Ownership** above). The caller retains ownership of the context.
    public static ParquetFileReader open(InputFile inputFile, HardwoodContext context) throws IOException {
        return openAll(List.of(inputFile), context);
    }

    /// Open a single Parquet file with a shared context and an explicit
    /// [ReaderConfig]. The context (shared runtime resources) and the config
    /// (per-read behaviour) are independent, so one context can back reads with
    /// different configs. Takes ownership of the file (see **Ownership** above);
    /// the caller retains ownership of the context.
    public static ParquetFileReader open(InputFile inputFile, HardwoodContext context,
                                         ReaderConfig readerConfig) throws IOException {
        return openAll(List.of(inputFile), context, readerConfig);
    }

    /// Open multiple Parquet files with a dedicated context. The schema
    /// is read from the first file and is assumed to be common across all
    /// files. Files are opened on demand as the read reaches them; the first file is
    /// opened eagerly so any I/O or metadata error surfaces immediately.
    ///
    /// A later file is opened when a read arrives at it, so its I/O errors and any
    /// disagreement with the reference schema are raised from the reading loop rather
    /// than from the call that built the reader — always before any row of that file is
    /// returned.
    ///
    /// Takes ownership of all files (see **Ownership** above).
    public static ParquetFileReader openAll(List<? extends InputFile> inputFiles) throws IOException {
        return openInternal(inputFiles, HardwoodContextImpl.create(), ReaderConfig.defaults(), true);
    }

    /// Open multiple Parquet files with a shared context. Takes ownership of
    /// all files (see **Ownership** above); the caller retains ownership of the
    /// context.
    public static ParquetFileReader openAll(List<? extends InputFile> inputFiles, HardwoodContext context) throws IOException {
        return openInternal(inputFiles, (HardwoodContextImpl) context, ReaderConfig.defaults(), false);
    }

    /// Open multiple Parquet files with a shared context and an explicit
    /// [ReaderConfig]. Takes ownership of all files (see **Ownership** above);
    /// the caller retains ownership of the context.
    public static ParquetFileReader openAll(List<? extends InputFile> inputFiles, HardwoodContext context,
                                            ReaderConfig readerConfig) throws IOException {
        return openInternal(inputFiles, (HardwoodContextImpl) context, readerConfig, false);
    }

    /// Opens the reader, or closes every input file and an owned context before
    /// the failure propagates. Visible for testing.
    static ParquetFileReader openInternal(List<? extends InputFile> inputFiles, HardwoodContextImpl context,
                                          ReaderConfig readerConfig, boolean ownsContext) throws IOException {
        try {
            return openFirstFile(inputFiles, context, readerConfig, ownsContext);
        }
        catch (Exception e) {
            closeAfterOpenFailure(inputFiles, context, ownsContext, e);
            throw e;
        }
    }

    private static ParquetFileReader openFirstFile(List<? extends InputFile> inputFiles, HardwoodContextImpl context,
                                                   ReaderConfig readerConfig, boolean ownsContext) throws IOException {
        if (inputFiles == null || inputFiles.isEmpty()) {
            throw new IllegalArgumentException("At least one file must be provided");
        }
        warnUnknownReaderOptions(readerConfig);
        boolean fixedListFastPathEnabled = resolveFixedListFastPath();
        boolean metadataFilteringEnabled = resolveMetadataFiltering(readerConfig);
        List<InputFile> files = List.copyOf(inputFiles);
        InputFile first = files.get(0);
        FileOpenedEvent fileOpenedEvent = new FileOpenedEvent();
        fileOpenedEvent.begin();
        ParquetMetadataReader.open(first, context.metadataSource());
        FooterRead firstFooterRead = ParquetMetadataReader.readFooter(first, context.metadataSource());
        FileFooter firstFileFooter = firstFooterRead.parse();

        fileOpenedEvent.file = first.name();
        fileOpenedEvent.fileSize = first.length();
        fileOpenedEvent.rowGroupCount = firstFileFooter.metaData().rowGroups().size();
        fileOpenedEvent.columnCount = firstFileFooter.schema().getColumnCount();
        fileOpenedEvent.commit();

        return new ParquetFileReader(files, firstFooterRead.inputFile(), firstFileFooter, context,
                fixedListFastPathEnabled, metadataFilteringEnabled, ownsContext, true);
    }

    /// Closes every input file the failed open took ownership of, and the context
    /// when the open created it, attaching each close failure to `failure`.
    private static void closeAfterOpenFailure(List<? extends InputFile> inputFiles, HardwoodContextImpl context,
                                              boolean ownsContext, Exception failure) {
        if (inputFiles != null) {
            InputFileCloser.closeAll(inputFiles, failure);
        }
        if (ownsContext) {
            try {
                context.close();
            }
            catch (RuntimeException closeException) {
                failure.addSuppressed(closeException);
            }
        }
    }

    /// File metadata of the first input file.
    public FileMetaData getFileMetaData() {
        return firstFileMetaData;
    }

    /// Number of physical input files represented by this reader.
    ///
    /// This method performs no I/O.
    public int getFileCount() {
        return inputFiles.size();
    }

    /// Returns the metadata of one physical input file.
    ///
    /// Files are indexed in the order supplied to [#openAll(List)]. Metadata
    /// for the first file is read when the reader is opened; for a later file,
    /// this call may read the file's footer.
    ///
    /// This method returns the physical file's footer without performing
    /// projection- or filter-specific cross-file schema validation. That
    /// validation occurs when a row or column reader is planned.
    ///
    /// Input files must not be modified while this reader is open.
    ///
    /// @param fileIndex zero-based physical input file index
    /// @return metadata parsed from that file's footer
    /// @throws IndexOutOfBoundsException if `fileIndex` is outside
    ///         `[0, getFileCount())`
    /// @throws IllegalStateException if this reader is closed
    /// @throws IOException if the file cannot be opened or its footer cannot be read
    public FileMetaData getFileMetaData(int fileIndex) throws IOException {
        return preparedFile(fileIndex).metaData();
    }

    public FileSchema getFileSchema() {
        return schema;
    }

    /// `true` when this reader was opened over more than one input file.
    public boolean isMultiFile() {
        return inputFiles.size() > 1;
    }

    // ============================================================
    // Row-group indexes
    // ============================================================

    /// Returns a handle on the indexes of a row group of the first file, the one
    /// [#getRowGroupIndexes(int, int)] returns for file `0`.
    ///
    /// @param rowGroupIndex the row group's index in [FileMetaData#rowGroups()] of
    ///        [#getFileMetaData()]
    /// @return a handle on the row group's indexes
    /// @throws IndexOutOfBoundsException if `rowGroupIndex` is out of range
    /// @throws IllegalStateException if this reader is closed
    /// @throws IOException if the file cannot be opened or its footer cannot be read
    @Experimental
    public RowGroupIndexes getRowGroupIndexes(int rowGroupIndex) throws IOException {
        return getRowGroupIndexes(0, rowGroupIndex);
    }

    /// Returns a handle on the indexes a file stores for the column chunks of one of its row
    /// groups: each chunk's [ColumnIndex] and [OffsetIndex].
    ///
    /// Files are numbered as [#getFileMetaData(int)] numbers them, and the row group is the one at
    /// `rowGroupIndex` of that file's [FileMetaData#rowGroups()]. The call may read the file's
    /// footer, as [#getFileMetaData(int)] does, but reads no index; the handle reads each index
    /// when it is first asked for. See [RowGroupIndexes] for how its columns are numbered.
    ///
    /// The call may be made while row and column readers of this reader are open, on any thread,
    /// that of a read included.
    ///
    /// @param fileIndex zero-based physical input file index, in `[0, getFileCount())`
    /// @param rowGroupIndex the row group's index in that file's [FileMetaData#rowGroups()]
    /// @return a handle on the row group's indexes
    /// @throws IndexOutOfBoundsException if either index is out of range
    /// @throws IllegalStateException if this reader is closed
    /// @throws IOException if the file cannot be opened or its footer cannot be read
    @Experimental
    public RowGroupIndexes getRowGroupIndexes(int fileIndex, int rowGroupIndex) throws IOException {
        FileMetadataCache.PreparedFile file = preparedFile(fileIndex);
        InputFile input = file.inputFile();
        RowGroup rowGroup = file.rowGroups().get(checkIndex(input.name(), "file", "row group", rowGroupIndex,
                file.rowGroups().size()));
        return new RowGroupIndexes(this, input, rowGroupIndex, rowGroup);
    }

    /// One of a chunk's two page-index structures, of type `T`: the name a failure gives it, where
    /// the chunk's footer entry locates it, and how its bytes parse.
    static final class PageIndexStructure<T> {

        static final PageIndexStructure<ColumnIndex> COLUMN_INDEX = new PageIndexStructure<>("column index", false,
                (bytes, chunk, rowGroup) -> PageFilterEvaluator.parseColumnIndex(bytes));
        static final PageIndexStructure<OffsetIndex> OFFSET_INDEX = new PageIndexStructure<>("offset index", true,
                (bytes, chunk, rowGroup) -> PageFilterEvaluator.parseOffsetIndex(bytes, chunk, rowGroup.numRows(),
                        true));

        private final String label;
        private final boolean offsetIndex;
        private final Parser<T> parser;

        private PageIndexStructure(String label, boolean offsetIndex, Parser<T> parser) {
            this.label = label;
            this.offsetIndex = offsetIndex;
            this.parser = parser;
        }

        boolean presentIn(ColumnChunk chunk) {
            return (offsetIndex ? chunk.offsetIndexOffset() : chunk.columnIndexOffset()) != null;
        }

        long offset(ColumnChunk chunk) {
            return offsetIndex ? chunk.offsetIndexOffset() : chunk.columnIndexOffset();
        }

        int length(ColumnChunk chunk) {
            return offsetIndex ? chunk.offsetIndexLength() : chunk.columnIndexLength();
        }

        /// Parses the bytes of one such structure of `chunk`, a chunk of `rowGroup`.
        @FunctionalInterface
        interface Parser<T> {
            T parse(ByteBuffer bytes, ColumnChunk chunk, RowGroup rowGroup);
        }
    }

    /// Reads one page-index structure of `chunk`, of row group `rowGroupIndex` of `input`, and
    /// parses it; `null` where the chunk's footer entry locates no such structure.
    ///
    /// Runs under the shared side of [#lifecycleLock], as a child build does, so a [#close()]
    /// waits for the read before closing the file. A failure of the file is placed at the chunk's
    /// row group and column, and says that the footer came from the context's
    /// [MetadataSource] where it did.
    ///
    /// @throws IllegalStateException if this reader is closed
    <T> T readPageIndex(InputFile input, int rowGroupIndex, RowGroup rowGroup, ColumnChunk chunk,
                        PageIndexStructure<T> structure) throws IOException {
        if (!structure.presentIn(chunk)) {
            return null;
        }
        return buildChild(() -> {
            String column = chunk.metaData().pathInSchema().toString();
            ByteBuffer bytes;
            try (FetchReason.Scope ignored = FetchReason.set("rg=" + rowGroupIndex + " indexes")) {
                long offset = structure.offset(chunk);
                int length = structure.length(chunk);
                ReadRanges.requireInFile(input.name(), rowGroupIndex, column, structure.label, offset,
                        offset + length, input.length());
                bytes = ReadRanges.read(input, offset, length);
            }
            catch (InterruptedIOException e) {
                // an interrupt says nothing about the file, and leaves as raised
                throw e;
            }
            catch (IOException e) {
                throw ExceptionContext.addReadContext(input.name(), rowGroupIndex, column,
                        ExceptionContext.UNKNOWN_PAGE, e);
            }
            catch (ParquetReadException e) {
                throw withFooterHint(e);
            }
            catch (RuntimeException e) {
                throw withFooterHint(ExceptionContext.readFailureAt(input.name(), rowGroupIndex, column, e));
            }
            try {
                return structure.parser.parse(bytes, chunk, rowGroup);
            }
            catch (RuntimeException e) {
                throw withFooterHint(ExceptionContext.readFailureAt(input.name(), rowGroupIndex, column, e));
            }
        });
    }

    /// The prepared file `fileIndex`, from the per-file cache, which may load its footer. Resolved
    /// outside [#lifecycleLock]: the load may be one a read claimed, which a close abandons only
    /// once it holds the lock.
    ///
    /// @throws IndexOutOfBoundsException if `fileIndex` is outside `[0, getFileCount())`
    /// @throws IllegalStateException if this reader is closed, also while the footer is resolved
    private FileMetadataCache.PreparedFile preparedFile(int fileIndex) throws IOException {
        ensureOpen();
        checkIndex(null, "reader", "file", fileIndex, inputFiles.size());
        try {
            return fileMetadataCache.getFile(fileIndex);
        }
        catch (IllegalStateException e) {
            ensureOpen();
            throw e;
        }
    }

    /// @throws IllegalStateException if this reader is closed
    void ensureOpen() {
        if (closed) {
            throw closedFailure();
        }
    }

    /// `index`, checked to lie in `[0, size)`, where `size` is the number of files of the reader,
    /// row groups of a file or columns of a row group.
    ///
    /// @param fileName the file the items belong to, for the message; `null` for the reader's files
    /// @param container what holds the `size` items, for the message: `reader`, `file` or `row group`
    /// @param item what the items are, for the message: `file`, `row group` or `column`
    /// @throws IndexOutOfBoundsException if `index` lies outside `[0, size)`
    static int checkIndex(String fileName, String container, String item, int index, int size) {
        if (index < 0 || index >= size) {
            throw new IndexOutOfBoundsException(ExceptionContext.filePrefix(fileName) + "No " + item + " "
                    + index + ": the " + container + " has " + size + " " + item + (size == 1 ? "" : "s"));
        }
        return index;
    }

    /// `e`, saying that the footer came from the context's [MetadataSource] where it did,
    /// so a caller knows evicting it may help.
    private RuntimeException withFooterHint(RuntimeException e) {
        return fileMetadataCache.footersSupplied() ? ExceptionContext.addSuppliedFooterHint(e) : e;
    }

    // ============================================================
    // RowReader
    // ============================================================

    /// Shortcut for [#buildRowReader()].build() — read every row of every
    /// column with no filter.
    public RowReader rowReader() throws IOException {
        return buildRowReader().build();
    }

    /// Begin configuring a [RowReader] with optional projection, filter,
    /// and head/tail limit.
    public RowReaderBuilder buildRowReader() {
        return new RowReaderBuilder(this);
    }

    // ============================================================
    // ColumnReader (single column, single-file)
    // ============================================================

    /// Shortcut for [#buildColumnReader(String)].build() — read every row
    /// group of the named column with no filter. Single-file only.
    public ColumnReader columnReader(String columnName) throws IOException {
        return buildColumnReader(columnName).build();
    }

    /// Shortcut for [#buildColumnReader(int)].build() — read every row
    /// group of the column at the given index with no filter. Single-file
    /// only.
    public ColumnReader columnReader(int columnIndex) throws IOException {
        return buildColumnReader(columnIndex).build();
    }

    /// Begin configuring a single-column [ColumnReader]. Single-file only.
    public ColumnReaderBuilder buildColumnReader(String columnName) {
        return new ColumnReaderBuilder(this, columnName);
    }

    /// Begin configuring a single-column [ColumnReader] by column index.
    /// Single-file only.
    public ColumnReaderBuilder buildColumnReader(int columnIndex) {
        return new ColumnReaderBuilder(this, columnIndex);
    }

    // ============================================================
    // ColumnReaders (projection)
    // ============================================================

    /// Shortcut for [#buildColumnReaders(ColumnProjection)].build() —
    /// every row group, no filter. Works for single- and multi-file.
    public ColumnReaders columnReaders(ColumnProjection projection) throws IOException {
        return buildColumnReaders(projection).build();
    }

    /// Begin configuring a [ColumnReaders] collection for batch-oriented
    /// access to a column projection. Works for single- and multi-file.
    public ColumnReadersBuilder buildColumnReaders(ColumnProjection projection) {
        return new ColumnReadersBuilder(this, projection);
    }

    // ============================================================
    // Internal builder bridges
    // ============================================================

    RowReader buildRowReader(ColumnProjection projection, FilterPredicate filter, long maxRows)
            throws IOException {
        return buildRowReader(projection, filter, null, maxRows, 0L);
    }

    RowReader buildRowReader(ColumnProjection projection, FilterPredicate filter,
                             RowGroupPredicate rowGroupFilter, long maxRows, long skip) throws IOException {
        return buildChild(() -> buildRowReaderUnderLock(projection, filter, rowGroupFilter, maxRows, skip));
    }

    private RowReader buildRowReaderUnderLock(ColumnProjection projection, FilterPredicate filter,
                                              RowGroupPredicate rowGroupFilter, long maxRows, long skip)
            throws IOException {
        // Apply the row-group predicate (e.g. byte-range) up front so `skip` indexes
        // into the kept sequence — a caller doing split-aware reading can seek inside *its*
        // split. Stats-based row-group dropping (via FilterPredicate) stays inside the
        // ReadEngine.
        List<RowGroup> filteredRowGroups = filterRowGroups(rowGroupFilter);

        if (skip == 0L) {
            return buildRowReader(projection, filter, maxRows, filteredRowGroups);
        }

        if (filter != null) {
            // Logical OFFSET over the matched relation (SQL OFFSET), symmetric with
            // head() being LIMIT (#538). Row-group statistics bound values, not match
            // counts, so we cannot seek by physical row position: build over the full
            // (row-group-filtered) relation, cap the underlying reader at `skip + head`
            // matched rows, then discard the first `skip` matches. A `skip` past the end
            // of the matched relation simply yields an exhausted (empty) reader.
            long matchedCap = BatchPlan.raiseCap(maxRows, skip);
            RowReader reader = buildRowReader(projection, filter, matchedCap, filteredRowGroups);
            return discardLeadingRows(reader, skip);
        }

        // No filter: `skip` is a physical row offset over the concatenated relation.
        // buildRowReader seeks to the row group the offset lands in (dropping earlier
        // groups across files without fetching their data) and discards the within-group
        // residue.
        return buildRowReader(projection, filter, maxRows, filteredRowGroups, skip);
    }

    /// Advances `reader` past its first `count` rows via `next()` and returns it,
    /// positioned at the first row the caller should see. Used to apply both the
    /// physical within-row-group residue (no-filter `skip`) and the logical `OFFSET`
    /// (filtered `skip`). Stops early if the reader is exhausted before `count`. If
    /// iteration fails, the partially built reader is closed before the error
    /// propagates, so its pipeline never leaks.
    private static RowReader discardLeadingRows(RowReader reader, long count)
            throws IOException {
        try {
            for (long i = 0; i < count; i++) {
                if (!reader.hasNext()) {
                    break;
                }
                reader.next();
            }
            return reader;
        }
        catch (RuntimeException | IOException | Error e) {
            try {
                reader.close();
            }
            catch (RuntimeException | IOException | Error closeException) {
                Failures.addSuppressed(e, closeException);
            }
            throw e;
        }
    }

    RowReader buildTailRowReader(ColumnProjection projection, long tailRows)
            throws IOException {
        return buildChild(() -> buildTailRowReaderUnderLock(projection, tailRows));
    }

    private RowReader buildTailRowReaderUnderLock(ColumnProjection projection, long tailRows)
            throws IOException {
        if (isMultiFile()) {
            throw new UnsupportedOperationException(
                    "Tail reading is not yet supported for multi-file readers");
        }
        List<RowGroup> subset = tailRowGroups(firstFileMetaData.rowGroups(), tailRows);
        long rowsInSubset = 0;
        for (RowGroup rg : subset) {
            rowsInSubset += rg.numRows();
        }
        long skip = Math.max(0, rowsInSubset - tailRows);

        ProjectedSchema projectedSchema = ProjectedSchema.create(schema, ColumnRequests.of(projection),
                containerGroups.get());
        PreparedRead read = prepare(subset, ReadProjection.of(projectedSchema), null, true, 0, skip);
        RowReader reader = createRowReader(read, schema, ReadProjection.of(projectedSchema), null, 0, subset);
        return discardLeadingRows(reader, read.leadingRows());
    }

    /// Resolves a user-facing predicate against the reference schema, or returns `null`
    /// when the read is unfiltered.
    ///
    /// Resolution reads the schema of the columns the predicate tests — a `DECIMAL`
    /// literal, for instance, is converted to the on-disk encoding the column declares —
    /// so a schema that cannot state that encoding fails here, before the read is
    /// planned. The file name is added the same way the decode paths add it, so both
    /// report the same file for the same malformed column.
    private ResolvedPredicate resolveFilter(FilterPredicate filter) throws IOException {
        if (filter == null) {
            return null;
        }
        try {
            ResolvedPredicate resolved = FilterPredicateResolver.resolve(filter, schema);
            FilterPredicateResolver.requireDistinctlyNamedPaths(resolved, schema);
            return resolved;
        }
        catch (ParquetReadException e) {
            throw ExceptionContext.addFileContext(inputFiles.get(0).name(), e);
        }
    }

    private RowReader buildRowReader(ColumnProjection projection, FilterPredicate filter,
                                     long maxRows, List<RowGroup> firstFileRowGroups) throws IOException {
        return buildRowReader(projection, filter, maxRows, firstFileRowGroups, 0L);
    }

    private RowReader buildRowReader(ColumnProjection projection, FilterPredicate filter,
                                     long maxRows, List<RowGroup> firstFileRowGroups,
                                     long physicalSkip) throws IOException {
        ResolvedPredicate resolved = resolveFilter(filter);

        // The predicate's columns are decoded whether or not the caller projected them, so a
        // filter reaches a column the read does not expose. See
        // `_designs/RECORD_FILTERING.md`.
        ReadProjection readProjection = resolved == null
                ? ReadProjection.of(ProjectedSchema.create(schema, ColumnRequests.of(projection),
                        containerGroups.get()))
                : ReadProjection.withPredicateColumns(schema, ColumnRequests.of(projection),
                        SelectionEngine.predicateColumns(resolved), containerGroups.get());

        PreparedRead read = prepare(firstFileRowGroups, readProjection, resolved, metadataFilteringEnabled, maxRows,
                physicalSkip);
        // The rows before the skip's end in the row group it lands in, where the read cannot mask
        // them out: the read returns them, counted against its limit, and the reader drops them.
        // None for a read without a skip or with a filter, whose skip counts matching rows.
        RowReader reader = createRowReader(read, schema, readProjection, resolved, maxRows, firstFileRowGroups);
        return discardLeadingRows(reader, read.leadingRows());
    }

    /// Creates a [RowReader] over `read`.
    ///
    /// Selects [FlatRowReader] when [#isFlatProjection] holds for the decoded columns and the filter,
    /// and [NestedRowReader] otherwise. Columns the predicate adds and the caller did
    /// not project count toward that choice. Either reader evaluates a filter per batch
    /// by the batch matchers or per record in the reader, by the predicate's shape.
    ///
    /// @param read the prepared read
    /// @param schema file schema
    /// @param projection the exposed and decoded columns
    /// @param filter resolved predicate, or `null` for no filtering
    /// @param maxRows maximum rows (0 = unlimited)
    /// @param rowGroups first-file row groups, from which [#resolveBatchSize] derives the list
    ///        fan-out and the bound on the rows the read can produce
    private RowReader createRowReader(PreparedRead read, FileSchema schema, ReadProjection projection,
                                      ResolvedPredicate filter, long maxRows, List<RowGroup> rowGroups)
            throws IOException {
        // Both readers size their batches through the one funnel the column readers use, so a
        // projection sizes the same whichever reader reads it.
        int batchSize = resolveBatchSize(AUTO_BATCH_SIZE, projection.decoded(), rowGroups);
        long budgetRows = readAheadBudgetRows(projection.decoded(), rowGroups);
        RowReader reader = isFlatProjection(schema, projection.decoded(), filter)
                ? FlatRowReader.create(read, schema, projection, context, filter, maxRows, batchSize, budgetRows)
                : NestedRowReader.create(read, schema, layers.get(), projection, context, fixedListFastPathEnabled,
                        filter, maxRows, batchSize, budgetRows);
        return trackedChild(read, reader);
    }

    /// Whether [FlatRowReader] can read `decoded` under `filter`.
    ///
    /// No decoded column repeats, and every decoded top-level field is a
    /// [SchemaNode.PrimitiveNode] or a plain struct whose projected fields are primitives and
    /// plain structs in turn. Every leaf then holds one value per row, which is what the flat
    /// reader addresses. An unannotated repeated primitive is a top-level primitive that still
    /// repeats, so the first clause is needed beside the second. A variant or a `FILE` group
    /// repeats nothing either, and stays on [NestedRowReader], which assembles their values.
    ///
    /// The test covers filter-only columns. [FlatRowReader] builds a flat column pipeline for
    /// every decoded column, and its predicate view reads flat batches, so a payload filtered
    /// on a list stays on [NestedRowReader]. So does a read whose filter tests a group for null:
    /// the predicate view serves the leaves below a struct, but not the struct.
    ///
    /// [FileSchema#isFlatSchema] remains the test of the whole file.
    private static boolean isFlatProjection(FileSchema schema, ProjectedSchema decoded, ResolvedPredicate filter) {
        for (ColumnSchema column : decoded.getProjectedColumns()) {
            if (column.maxRepetitionLevel() != 0) {
                return false;
            }
        }
        List<SchemaNode> rootChildren = schema.getRootNode().children();
        for (int fieldIndex : decoded.getProjectedFieldIndices()) {
            if (!isRowAligned(rootChildren.get(fieldIndex), decoded)) {
                return false;
            }
        }
        return filter == null || !ResolvedPredicate.testsGroupForNull(filter);
    }

    /// Whether `node` is a primitive, or a plain struct whose projected fields are each a
    /// primitive or such a struct.
    private static boolean isRowAligned(SchemaNode node, ProjectedSchema decoded) {
        return switch (node) {
            case SchemaNode.PrimitiveNode ignored -> true;
            case SchemaNode.GroupNode group -> {
                if (!group.isStruct() || group.isFile()) {
                    yield false;
                }
                for (SchemaNode child : decoded.projectedChildren(group)) {
                    if (!isRowAligned(child, decoded)) {
                        yield false;
                    }
                }
                yield true;
            }
        };
    }

    ColumnReader buildColumnReader(String columnName, FilterPredicate filter) throws IOException {
        return buildColumnReader(columnName, filter, null, AUTO_BATCH_SIZE, RowBounds.NONE);
    }

    ColumnReader buildColumnReader(
            String columnName, FilterPredicate filter, RowGroupPredicate rowGroupFilter, int batchSize,
            RowBounds bounds) throws IOException {
        ensureSingleFile("columnReader(String)");
        // Rejects a name that is not a leaf column's path, such as a group's, which the
        // projection below would otherwise expand to every leaf under it.
        schema.getColumn(columnName);
        return buildSingleColumnReader(ColumnRequests.of(ColumnProjection.columns(columnName)), filter,
                rowGroupFilter, batchSize, bounds);
    }

    ColumnReader buildColumnReader(int columnIndex, FilterPredicate filter) throws IOException {
        return buildColumnReader(columnIndex, filter, null, AUTO_BATCH_SIZE, RowBounds.NONE);
    }

    ColumnReader buildColumnReader(
            int columnIndex, FilterPredicate filter, RowGroupPredicate rowGroupFilter, int batchSize,
            RowBounds bounds) throws IOException {
        ensureSingleFile("columnReader(int)");
        return buildSingleColumnReader(ColumnRequests.ofColumns(columnIndex), filter, rowGroupFilter, batchSize,
                bounds);
    }

    /// A single-column read is the one view of a one-column scan, and advances that scan itself.
    private ColumnReader buildSingleColumnReader(
            ColumnRequests requests, FilterPredicate filter, RowGroupPredicate rowGroupFilter, int batchSize,
            RowBounds bounds) throws IOException {
        ColumnRead read = openColumnRead(requests, filter, rowGroupFilter, batchSize, bounds);
        int payloadIndex = read.payload().requestedColumn(0);
        ColumnSchema column = schema.getColumn(read.payload().toOriginalIndex(payloadIndex));
        return new ColumnReader(read.scan(), payloadIndex, read.layers()[column.columnIndex()], column, false);
    }

    ColumnReaders buildColumnReaders(ColumnProjection projection, FilterPredicate filter) throws IOException {
        return buildColumnReaders(projection, filter, null, AUTO_BATCH_SIZE, RowBounds.NONE);
    }

    ColumnReaders buildColumnReaders(
            ColumnProjection projection,
            FilterPredicate filter,
            RowGroupPredicate rowGroupFilter,
            int batchSize,
            RowBounds bounds) throws IOException {
        ColumnRead read = openColumnRead(ColumnRequests.of(projection), filter, rowGroupFilter, batchSize, bounds);
        return new ColumnReaders(read.scan(), schema, read.payload(), read.layers());
    }

    /// The rows a column read returns of those its filters keep: `head` and `skip` as
    /// [RowReaderBuilder] takes them, `0` for none, or, where `ranged`, the physical rows
    /// `[rangeStart, rangeEnd)`, which exclude both.
    record RowBounds(long head, long skip, boolean ranged, long rangeStart, long rangeEnd) {

        static final RowBounds NONE = new RowBounds(0, 0, false, 0, 0);

        /// The bounds a column builder's controls give, checked against each other.
        ///
        /// @throws IllegalArgumentException if a row range is combined with `head` or `skip`
        static RowBounds of(long head, long skip, boolean ranged, long rangeStart, long rangeEnd) {
            if (ranged && skip > 0) {
                throw new IllegalArgumentException("rowRange and skip are mutually exclusive: "
                        + "the row range fixes the first row itself");
            }
            if (ranged && head > 0) {
                throw new IllegalArgumentException("rowRange and head are mutually exclusive: "
                        + "the row range fixes the row count itself");
            }
            return new RowBounds(head, skip, ranged, rangeStart, rangeEnd);
        }
    }

    /// The row-selection controls of a column builder as its setters take them, each checked on
    /// its own; [#bounds()] checks them against each other.
    private static final class RowBoundsBuilder {

        private long head;
        private long skip;
        private boolean ranged;
        private long rangeStart;
        private long rangeEnd;

        void head(long maxRows) {
            head = checkHead(maxRows);
        }

        void skip(long rows) {
            skip = checkSkip(rows);
        }

        void rowRange(long start, long end) {
            checkRowRange(start, end);
            ranged = true;
            rangeStart = start;
            rangeEnd = end;
        }

        /// @throws IllegalArgumentException if a row range is combined with `head` or `skip`
        RowBounds bounds() {
            return RowBounds.of(head, skip, ranged, rangeStart, rangeEnd);
        }
    }

    /// A column-reader scan, the payload columns its views expose, and the layers of every
    /// column of the schema, indexed by column index.
    private record ColumnRead(ColumnScan scan, ProjectedSchema payload, NestedLevelComputer.Layers[] layers) {
    }

    private ColumnRead openColumnRead(
            ColumnRequests requests,
            FilterPredicate filter,
            RowGroupPredicate rowGroupFilter,
            int batchSize,
            RowBounds bounds) throws IOException {
        return buildChild(() -> openColumnReadUnderLock(requests, filter, rowGroupFilter, batchSize, bounds));
    }

    private ColumnRead openColumnReadUnderLock(
            ColumnRequests requests,
            FilterPredicate filter,
            RowGroupPredicate rowGroupFilter,
            int batchSize,
            RowBounds bounds) throws IOException {
        ResolvedPredicate resolved = resolveFilter(filter);
        List<RowGroup> rowGroups = filterRowGroups(rowGroupFilter);

        if (resolved == null) {
            return openRead(ReadProjection.of(ProjectedSchema.create(schema, requests, false)), null,
                    rowGroups, batchSize, bounds);
        }

        // Exact filtering (#624): decode the payload columns *and* the predicate
        // columns through one shared read (single read ⇒ all columns stay
        // row-aligned regardless of per-column page-skip capability), then
        // compact each exposed column to the matching records per batch.
        // The columnar paths read individual leaves, so the projection stays literal.
        ReadProjection readProjection = ReadProjection.withPredicateColumns(schema, requests,
                SelectionEngine.predicateColumns(resolved), ContainerGroups.NONE);
        return openRead(readProjection, resolved, rowGroups, batchSize, bounds);
    }

    /// A column read of `projection` driven by the [ReadEngine], filtered by `resolved` unless it
    /// is `null`, returning the rows `bounds` leave. The batches are sized against the decoded
    /// columns: the predicate columns allocate per-batch arrays too, so they count toward the byte
    /// budget. Where pruning drops every row group, the columns publish their end and the scan's
    /// first batch finds it.
    ///
    /// The bounds reach the read as a row read's do: a row range is the read's physical window,
    /// with or without a filter; `head` and `skip` are a row limit and a physical skip without a
    /// filter, and with one a cap of `skip + head` matching rows, the scan dropping the first
    /// `skip` of them. Rows before a physical skip that the read cannot mask out are published,
    /// and the scan drops them.
    private ColumnRead openRead(ReadProjection projection, ResolvedPredicate resolved,
                                      List<RowGroup> rowGroups, int batchSize, RowBounds bounds)
            throws IOException {
        long limit = 0;
        long skip = 0;
        long windowEnd = Long.MAX_VALUE;
        long offset = 0;
        long scanLimit = Long.MAX_VALUE;
        if (bounds.ranged()) {
            skip = bounds.rangeStart();
            windowEnd = bounds.rangeEnd();
        }
        else if (resolved == null) {
            limit = bounds.head();
            skip = bounds.skip();
        }
        else {
            limit = BatchPlan.raiseCap(bounds.head(), bounds.skip());
            offset = bounds.skip();
            scanLimit = bounds.head() == 0 ? Long.MAX_VALUE : bounds.head();
        }
        PreparedRead read = prepare(rowGroups, projection, resolved, resolved == null || metadataFilteringEnabled,
                limit, skip, windowEnd);
        ProjectedSchema decoded = projection.decoded();
        NestedLevelComputer.Layers[] layers = this.layers.get();
        ColumnScan scan = trackedChild(read, ColumnScan.open(read, fixedListFastPathEnabled, schema, layers,
                projection, resolved, resolveBatchSize(batchSize, decoded, rowGroups),
                readAheadBudgetRows(decoded, rowGroups), offset, scanLimit));
        return new ColumnRead(scan, projection.payload(), layers);
    }

    /// Reads still tracked for teardown by [#close()]. Visible for testing.
    int trackedEngineCount() {
        return openChildren.size();
    }

    /// Replaces each tracked child with what `wrapper` makes of it. Visible for testing.
    void wrapTrackedChildren(UnaryOperator<Closeable> wrapper) {
        openChildren.replaceAll((read, child) -> wrapper.apply(child));
    }

    /// Prepares a read over this reader's files without a physical window end; see
    /// [#prepare(List, ReadProjection, ResolvedPredicate, boolean, long, long, long)].
    private PreparedRead prepare(List<RowGroup> rowGroups, ReadProjection projection, ResolvedPredicate filter,
                                 boolean metadataFiltering, long limit, long skip) throws IOException {
        return prepare(rowGroups, projection, filter, metadataFiltering, limit, skip, Long.MAX_VALUE);
    }

    /// Prepares a read over this reader's files, whose engine is tracked from its start until it
    /// closes. See [#openChildren] and [PreparedRead#prepare] for the parameters.
    private PreparedRead prepare(List<RowGroup> rowGroups, ReadProjection projection, ResolvedPredicate filter,
                                 boolean metadataFiltering, long limit, long skip, long windowEnd)
            throws IOException {
        return PreparedRead.prepare(fileMetadataCache, context, tracking, schema, rowGroups, projection, filter,
                metadataFiltering, limit, skip, windowEnd);
    }

    /// Records `child` as what [#close()] closes in place of the engine of `read`, whose reader it
    /// is. A child already closed has dropped its read's entry and is not recorded again.
    /// When a close began while the child was being built, closes the child and fails.
    ///
    /// @throws IllegalStateException if this reader is closed
    private <C extends Closeable> C trackedChild(PreparedRead read, C child) throws IOException {
        if (closed) {
            IllegalStateException failure = closedFailure();
            try {
                child.close();
            }
            catch (IOException | RuntimeException | Error e) {
                failure.addSuppressed(e);
            }
            throw failure;
        }
        openChildren.replace(read, child);
        return child;
    }

    /// Runs one child build, or a row group's index read ([#readPageIndex]), under the shared side of
    /// [#lifecycleLock], so [#close()] waits for it before closing anything.
    ///
    /// @throws IllegalStateException if this reader is closed
    private <C> C buildChild(ChildBuild<C> build) throws IOException {
        Lock lock = lifecycleLock.readLock();
        lock.lock();
        try {
            ensureOpen();
            return build.run();
        }
        finally {
            lock.unlock();
        }
    }

    private static IllegalStateException closedFailure() {
        return new IllegalStateException("ParquetFileReader is closed");
    }

    /// A child reader's build, which may read the files.
    @FunctionalInterface
    private interface ChildBuild<C> {
        C run() throws IOException;
    }

    /// Resolves a requested batch size to a concrete record count. A positive
    /// `requested` (set explicitly via the builders' `batchSize(int)`) is used
    /// verbatim; the [#AUTO_BATCH_SIZE] sentinel is turned into a byte-budgeted
    /// size derived from the projected column widths scaled by their list fan-out
    /// (from `rowGroups` metadata), the same logic the `RowReader` path uses, so
    /// both regimes agree. The internal system property `hardwood.internal.batchSize`,
    /// read on every call, replaces the auto size; the test suites use it to run at
    /// small batch capacities.
    private int resolveBatchSize(int requested, ProjectedSchema projected, List<RowGroup> rowGroups) {
        if (requested > 0) {
            return requested;
        }
        String override = System.getProperty(BATCH_SIZE_OVERRIDE_PROPERTY);
        if (override != null) {
            return parseBatchSizeOverride(override);
        }
        return BatchSizing.computeOptimalBatchSize(projected,
                BatchSizing.valuesPerRow(projected, rowGroups), availableRows(rowGroups));
    }

    /// The rows of the read's batch byte budget, which bound its read-ahead
    /// ([BatchSizing#readAheadBudgetRows]), from the same metadata [#resolveBatchSize] sizes
    /// batches by.
    private static long readAheadBudgetRows(ProjectedSchema projected, List<RowGroup> rowGroups) {
        return BatchSizing.readAheadBudgetRows(projected, rowGroups);
    }

    /// Parses the value of [#BATCH_SIZE_OVERRIDE_PROPERTY], rejecting one that is not a
    /// positive record count rather than falling back to the auto size, which would run a
    /// suite at the default capacity while it claims to run at a small one.
    private static int parseBatchSizeOverride(String override) {
        int size;
        try {
            size = Integer.parseInt(override);
        }
        catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    BATCH_SIZE_OVERRIDE_PROPERTY + " must be a positive record count, but was: " + override, e);
        }
        if (size <= 0) {
            throw new IllegalArgumentException(
                    BATCH_SIZE_OVERRIDE_PROPERTY + " must be a positive record count, but was: " + override);
        }
        return size;
    }

    /// An upper bound on the rows a read over `firstFileRowGroups` produces, or
    /// [BatchSizing#ROWS_UNKNOWN] where later files can add rows this reader has not planned.
    /// Row-group pruning, a row limit and a skip only ever remove rows, so a single file's own
    /// row count bounds any read of it.
    private long availableRows(List<RowGroup> firstFileRowGroups) {
        return inputFiles.size() == 1
                ? BatchSizing.totalRows(firstFileRowGroups)
                : BatchSizing.ROWS_UNKNOWN;
    }

    private void ensureSingleFile(String op) {
        if (isMultiFile()) {
            throw new UnsupportedOperationException(
                    op + " is single-file only; use columnReaders(projection) for multi-file readers");
        }
    }

    private static List<RowGroup> tailRowGroups(List<RowGroup> rowGroups, long tailRows) {
        int startIndex = rowGroups.size();
        long accumulated = 0;
        for (int i = rowGroups.size() - 1; i >= 0; i--) {
            accumulated += rowGroups.get(i).numRows();
            startIndex = i;
            if (accumulated >= tailRows) {
                break;
            }
        }
        return rowGroups.subList(startIndex, rowGroups.size());
    }

    /// Pre-filter row groups by an optional byte-range [RowGroupPredicate]. Statistics- and
    /// bloom-based dropping (via a [FilterPredicate]) is not applied here — it stays inside the
    /// [ReadEngine], which applies it per file. Returns all row groups unchanged when no
    /// `rowGroupFilter` is given.
    ///
    /// Doing the byte-range check here, before the engine's statistics/bloom evaluation,
    /// preserves the cheap-first ordering: the byte-range predicate is both cheaper (a midpoint
    /// compare) and more selective (one shard out of N) in split-aware reads, so the rejected
    /// majority of row groups never reach the more expensive statistics/bloom check downstream.
    private List<RowGroup> filterRowGroups(RowGroupPredicate rowGroupFilter) {
        List<RowGroup> all = firstFileMetaData.rowGroups();
        if (rowGroupFilter == null) {
            return all;
        }
        if (isMultiFile()) {
            throw new UnsupportedOperationException("filter(RowGroupPredicate) is single-file only: "
                    + "a byte range names positions in one file");
        }
        String fileName = inputFiles.get(0).name();
        List<RowGroup> kept = new ArrayList<>(all.size());
        for (int i = 0; i < all.size(); i++) {
            if (matches(all.get(i), i, fileName, rowGroupFilter)) {
                kept.add(all.get(i));
            }
        }

        RowGroupByteRangeFilterEvent event = new RowGroupByteRangeFilterEvent();
        event.file = fileName;
        event.totalRowGroups = all.size();
        event.rowGroupsKept = kept.size();
        event.rowGroupsSkipped = all.size() - kept.size();
        event.commit();

        return kept;
    }

    /// Evaluate a [RowGroupPredicate] against row group `index` of `fileName`.
    private static boolean matches(RowGroup rg, int index, String fileName, RowGroupPredicate p) {
        return switch (p) {
            case RowGroupPredicate.ByteRange b -> {
                long mid = rowGroupMidpoint(rg, index, fileName);
                yield mid >= b.startInclusive() && mid < b.endExclusive();
            }
            case RowGroupPredicate.And a -> {
                for (RowGroupPredicate child : a.children()) {
                    if (!matches(rg, index, fileName, child)) {
                        yield false;
                    }
                }
                yield true;
            }
        };
    }

    /// The midpoint of the row group's chunks in the file, by which a byte range places it. Every
    /// chunk's extent counts, so a chunk stored in another file, whose offsets address that file,
    /// leaves the row group without a position in this one.
    ///
    /// @throws UnsupportedOperationException if a chunk of the row group names another file
    private static long rowGroupMidpoint(RowGroup rg, int index, String fileName) {
        List<ColumnChunk> columns = rg.columns();
        long start = columns.get(0).chunkStartOffset();
        long compressed = 0;
        for (ColumnChunk chunk : columns) {
            try {
                chunk.requireSameFile();
            }
            catch (UnsupportedOperationException e) {
                throw new UnsupportedOperationException(ExceptionContext.filePrefix(fileName)
                        + "Cannot place row group " + index + " in a byte range: " + e.getMessage(), e);
            }
            compressed += chunk.metaData().totalCompressedSize();
        }
        return start + compressed / 2;
    }

    // ============================================================
    // Nested builders
    // ============================================================

    /// `maxRows` as a builder's `head` takes it.
    ///
    /// @throws IllegalArgumentException if `maxRows` is not positive
    private static long checkHead(long maxRows) {
        if (maxRows <= 0) {
            throw new IllegalArgumentException("head row count must be positive: " + maxRows);
        }
        return maxRows;
    }

    /// `skip` as a builder's `skip` takes it.
    ///
    /// @throws IllegalArgumentException if `skip` is negative
    private static long checkSkip(long skip) {
        if (skip < 0) {
            throw new IllegalArgumentException("skip must be non-negative: " + skip);
        }
        return skip;
    }

    /// Checks the rows `[start, end)` a column builder's `rowRange` takes.
    ///
    /// @throws IllegalArgumentException if `start` is negative or `end` is below it
    private static void checkRowRange(long start, long end) {
        if (start < 0) {
            throw new IllegalArgumentException("rowRange start must be non-negative: " + start);
        }
        if (end < start) {
            throw new IllegalArgumentException("rowRange end must not be below its start: [" + start + ", " + end + ")");
        }
    }

    /// Builds a [RowReader] with optional projection, filter, and head/tail
    /// row limit.
    ///
    /// Obtained from [ParquetFileReader#buildRowReader()]. Each setter returns
    /// the builder for chaining; [#build()] consumes the configuration and
    /// creates the reader. The builder is not reusable after `build()`.
    ///
    /// ```java
    /// RowReader reader = file.buildRowReader()
    ///         .projection(ColumnProjection.columns("id", "name"))
    ///         .filter(FilterPredicate.eq("status", "active"))
    ///         .head(1000)
    ///         .build();
    /// ```
    public static final class RowReaderBuilder {

        private final ParquetFileReader fileReader;
        private ColumnProjection projection = ColumnProjection.all();
        private FilterPredicate filter;
        private RowGroupPredicate rowGroupFilter;
        /// Positive: return at most `headRows` rows from the start.
        /// Zero (default): no limit.
        private long headRows;
        /// Positive: return at most `tailRows` rows from the end.
        /// Zero (default): no limit. Mutually exclusive with `headRows`.
        private long tailRows;
        /// Zero (default): start from row 0. Positive: SQL `OFFSET` — a physical
        /// absolute row index without a filter, or a logical offset over matched
        /// rows with one. Mutually exclusive with `tailRows`.
        private long skip;

        private RowReaderBuilder(ParquetFileReader fileReader) {
            this.fileReader = fileReader;
        }

        /// Restrict reading to the given columns. Default: all columns.
        public RowReaderBuilder projection(ColumnProjection projection) {
            if (projection == null) {
                throw new IllegalArgumentException("projection must not be null");
            }
            this.projection = projection;
            return this;
        }

        /// Apply a column-statistics / record-level filter predicate. Default: no filter.
        public RowReaderBuilder filter(FilterPredicate filter) {
            this.filter = filter;
            return this;
        }

        /// Apply a row-group selection predicate (e.g. byte-range, for split-aware reading).
        /// Default: read every row group. Combines with [#filter(FilterPredicate)] via
        /// intersection: a row group is read if and only if it passes both.
        /// Single-file only: on a reader over several files, `build()` throws
        /// [UnsupportedOperationException], since a byte range names positions in one file.
        ///
        /// Composes with [#head(long)] and [#skip(long)] over the *filtered* row-group
        /// sequence — `skip(N)` skips `N` rows of the kept set, `head(N)` caps at `N`
        /// rows of the kept set. Mutually exclusive with [#tail(long)] (tail mode requires
        /// a known total row count, which row-group filtering invalidates).
        public RowReaderBuilder filter(RowGroupPredicate rowGroupFilter) {
            this.rowGroupFilter = rowGroupFilter;
            return this;
        }

        /// Limit to the first `maxRows` rows. When combined with [#filter(FilterPredicate)],
        /// the cap is on the number of *matching* rows, not the number scanned — the
        /// reader keeps scanning until `maxRows` rows satisfy the predicate or the input
        /// is exhausted (SQL `LIMIT` over the filtered relation). Mutually exclusive with
        /// [#tail].
        public RowReaderBuilder head(long maxRows) {
            this.headRows = checkHead(maxRows);
            return this;
        }

        /// Limit to the last `tailRows` rows. Row groups that do not overlap
        /// the tail are skipped entirely, so pages for earlier row groups are
        /// never fetched or decoded — useful on remote backends. Mutually
        /// exclusive with [#head], [#filter(FilterPredicate)],
        /// [#filter(RowGroupPredicate)], and [#skip]. Single-file only.
        public RowReaderBuilder tail(long tailRows) {
            if (tailRows <= 0) {
                throw new IllegalArgumentException("tail row count must be positive: " + tailRows);
            }
            this.tailRows = tailRows;
            return this;
        }

        /// Skip leading rows before reading — SQL `OFFSET`. Its meaning depends on
        /// whether a [#filter(FilterPredicate)] is present:
        ///
        /// - **Without a filter:** a physical absolute row index over the concatenated
        ///   input relation. Earlier row groups are not opened — an O(1 row-group)
        ///   seek on remote backends (the leading residue within the target row group
        ///   is still decoded). For a multi-file reader, footers of skipped files are
        ///   read until the target file is found, but skipped files' data pages are
        ///   not fetched or decoded. `skip >= totalRows` yields an empty reader.
        /// - **With a filter:** a *logical* offset over the matched rows — discards the
        ///   first `n` rows matching the predicate, symmetric with [#head] as `LIMIT`.
        ///   The O(1) seek does not apply: the reader decodes earlier groups to count
        ///   matches (groups proven non-matching by statistics are still pruned). A
        ///   `skip` past the match count yields an empty reader, counting across *all*
        ///   files in order.
        ///
        /// `skip == 0` is the no-op default. Mutually exclusive with [#tail]; composes
        /// with [#head] (`skip(n).head(k)` is `OFFSET n LIMIT k`) and with
        /// [#filter(RowGroupPredicate)] over the kept row-group sequence.
        public RowReaderBuilder skip(long skip) {
            this.skip = checkSkip(skip);
            return this;
        }

        public RowReader build() throws IOException {
            if (headRows > 0 && tailRows > 0) {
                throw new IllegalArgumentException("head and tail are mutually exclusive");
            }
            if (tailRows > 0 && filter != null) {
                throw new IllegalArgumentException("tail cannot be combined with a filter: "
                        + "the set of matching rows is not known from row-group statistics alone");
            }
            if (tailRows > 0 && rowGroupFilter != null) {
                throw new IllegalArgumentException(
                        "tail cannot be combined with a row-group filter: "
                                + "tail mode requires a known total row count, which row-group "
                                + "filtering invalidates");
            }
            if (tailRows > 0 && skip > 0) {
                throw new IllegalArgumentException("tail and skip are mutually exclusive");
            }
            if (tailRows > 0) {
                return fileReader.buildTailRowReader(projection, tailRows);
            }
            return fileReader.buildRowReader(
                    projection, filter, rowGroupFilter, headRows, skip);
        }
    }

    /// Builds a single-column [ColumnReader] with an optional filter.
    ///
    /// Obtained from [ParquetFileReader#buildColumnReader(String)] or
    /// [ParquetFileReader#buildColumnReader(int)]. Single-file only —
    /// multi-file readers must use [ParquetFileReader#buildColumnReaders]
    /// with a projection.
    ///
    /// ```java
    /// ColumnReader col = file.buildColumnReader("id")
    ///         .filter(FilterPredicate.lt("id", 1000L))
    ///         .build();
    /// ```
    public static final class ColumnReaderBuilder {

        private final ParquetFileReader fileReader;
        private final String columnName;
        private final int columnIndex;
        private final boolean byName;
        private FilterPredicate filter;
        private RowGroupPredicate rowGroupFilter;
        private int batchSize = AUTO_BATCH_SIZE;
        private final RowBoundsBuilder bounds = new RowBoundsBuilder();

        private ColumnReaderBuilder(ParquetFileReader fileReader, String columnName) {
            this.fileReader = fileReader;
            this.columnName = columnName;
            this.columnIndex = -1;
            this.byName = true;
        }

        private ColumnReaderBuilder(ParquetFileReader fileReader, int columnIndex) {
            this.fileReader = fileReader;
            this.columnName = null;
            this.columnIndex = columnIndex;
            this.byName = false;
        }

        /// Apply a filter predicate. The built reader returns **only** the rows
        /// matching `filter` — exact, with no client-side residual: a direct
        /// aggregate over the output is correct. Row groups and pages proven
        /// non-matching by statistics are skipped; the surviving rows are then
        /// filtered exactly. The predicate may reference this column, another
        /// column, or a column that is not otherwise read. Default: no filter.
        public ColumnReaderBuilder filter(FilterPredicate filter) {
            this.filter = filter;
            return this;
        }

        /// Apply a row-group selection predicate (e.g. byte-range, for split-aware reading).
        /// Default: read every row group. Combines with [#filter(FilterPredicate)] via
        /// intersection: a row group is read if and only if it passes both.
        public ColumnReaderBuilder filter(RowGroupPredicate rowGroupFilter) {
            this.rowGroupFilter = rowGroupFilter;
            return this;
        }

        /// Set the maximum number of records to return in each batch.
        ///
        /// When unset, the batch size is chosen adaptively from the column's
        /// physical width so the per-batch arrays stay within a fixed memory
        /// budget — the same sizing the [RowReader] path uses — rather than a
        /// fixed record count. It is at most 131,066 records, 65,533 for an
        /// `INT64` or `DOUBLE` column, and for a list column at most that
        /// divided by the column's average list length. Set this explicitly to
        /// override.
        public ColumnReaderBuilder batchSize(int batchSize) {
            if (batchSize <= 0) {
                throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
            }
            this.batchSize = batchSize;
            return this;
        }

        /// Limit to the first `maxRows` rows, as [RowReaderBuilder#head(long)]: with a
        /// [#filter(FilterPredicate)], the first `maxRows` matching rows. Mutually exclusive with
        /// [#rowRange(long, long)].
        public ColumnReaderBuilder head(long maxRows) {
            bounds.head(maxRows);
            return this;
        }

        /// Skip leading rows before reading, as [RowReaderBuilder#skip(long)]: without a
        /// [#filter(FilterPredicate)], `skip` is a physical row index; with one, the number of
        /// matching rows to discard. Composes with [#head(long)] (`skip(n).head(k)` is
        /// `OFFSET n LIMIT k`) and with [#filter(RowGroupPredicate)] over the kept row groups.
        /// Mutually exclusive with [#rowRange(long, long)].
        public ColumnReaderBuilder skip(long skip) {
            bounds.skip(skip);
            return this;
        }

        /// Read only the rows at physical positions `[start, end)`. With a
        /// [#filter(FilterPredicate)], the reader returns the rows in that range that match it.
        /// Positions count the rows of the file's row groups in file order; with a
        /// [#filter(RowGroupPredicate)], only the row groups it keeps. A row is a record: on a
        /// repeated column, a record and all its leaf values are kept or dropped together. Row groups outside the
        /// range are not read. Where the file has an OffsetIndex, the pages after the range's
        /// end are not fetched, nor those before its start unless a nested column of the read
        /// has no OffsetIndex; such pages are read and their rows discarded.
        ///
        /// A range past the last row is cut at it, and `start == end` reads no row. Mutually
        /// exclusive with [#head(long)] and [#skip(long)]: `build()` throws
        /// [IllegalArgumentException].
        ///
        /// @throws IllegalArgumentException if `start` is negative or `end` is below `start`
        public ColumnReaderBuilder rowRange(long start, long end) {
            bounds.rowRange(start, end);
            return this;
        }

        public ColumnReader build() throws IOException {
            RowBounds rows = bounds.bounds();
            if (byName) {
                return fileReader.buildColumnReader(columnName, filter, rowGroupFilter, batchSize, rows);
            }
            return fileReader.buildColumnReader(columnIndex, filter, rowGroupFilter, batchSize, rows);
        }
    }

    /// Builds a [ColumnReaders] collection for batch-oriented access to a
    /// projection of columns.
    ///
    /// Obtained from [ParquetFileReader#buildColumnReaders(ColumnProjection)].
    /// Works for both single- and multi-file readers, prefetching across files.
    ///
    /// ```java
    /// try (ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("a", "b"))
    ///         .filter(FilterPredicate.eq("a", 7))
    ///         .build()) {
    ///     ColumnReader a = cols.getColumnReader("a");
    ///     // ...
    /// }
    /// ```
    public static final class ColumnReadersBuilder {

        private final ParquetFileReader fileReader;
        private final ColumnProjection projection;
        private FilterPredicate filter;
        private RowGroupPredicate rowGroupFilter;
        private int batchSize = AUTO_BATCH_SIZE;
        private final RowBoundsBuilder bounds = new RowBoundsBuilder();

        private ColumnReadersBuilder(ParquetFileReader fileReader, ColumnProjection projection) {
            if (projection == null) {
                throw new IllegalArgumentException("projection must not be null");
            }
            this.fileReader = fileReader;
            this.projection = projection;
        }

        /// Apply a filter predicate. Every column in the projection returns
        /// **only** the rows matching `filter` — exact, row-aligned across
        /// columns, with no client-side residual. Row groups and pages proven
        /// non-matching by statistics are skipped; the surviving rows are then
        /// filtered exactly. The predicate may reference a projected column or a
        /// column that is not part of the projection. Default: no filter.
        public ColumnReadersBuilder filter(FilterPredicate filter) {
            this.filter = filter;
            return this;
        }

        /// Apply a row-group selection predicate (e.g. byte-range, for split-aware reading).
        /// Default: read every row group. Combines with [#filter(FilterPredicate)] via
        /// intersection: a row group is read if and only if it passes both.
        /// Single-file only: on a reader over several files, `build()` throws
        /// [UnsupportedOperationException], since a byte range names positions in one file.
        public ColumnReadersBuilder filter(RowGroupPredicate rowGroupFilter) {
            this.rowGroupFilter = rowGroupFilter;
            return this;
        }

        /// Set the maximum number of records to return in each batch for all columns.
        ///
        /// When unset, the batch size is chosen adaptively from the projected
        /// columns' physical widths so the per-batch arrays stay within a fixed
        /// memory budget — the same sizing the [RowReader] path uses — rather
        /// than a fixed record count. It is at most 131,066 records, 65,533 for
        /// a projection with an `INT64` or `DOUBLE` column, and for a projection
        /// with a list column at most that column's bound divided by its average
        /// list length. Set this explicitly to override.
        public ColumnReadersBuilder batchSize(int batchSize) {
            if (batchSize <= 0) {
                throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
            }
            this.batchSize = batchSize;
            return this;
        }

        /// Limit every column to the first `maxRows` rows, as [RowReaderBuilder#head(long)]: with
        /// a [#filter(FilterPredicate)], the first `maxRows` matching rows. Mutually exclusive
        /// with [#rowRange(long, long)].
        public ColumnReadersBuilder head(long maxRows) {
            bounds.head(maxRows);
            return this;
        }

        /// Skip leading rows before reading, as [RowReaderBuilder#skip(long)]: without a
        /// [#filter(FilterPredicate)], `skip` is a physical row index over the input files in
        /// order; with one, the number of matching rows to discard. Composes with [#head(long)]
        /// (`skip(n).head(k)` is `OFFSET n LIMIT k`) and with [#filter(RowGroupPredicate)] over
        /// the kept row groups. Mutually exclusive with [#rowRange(long, long)].
        public ColumnReadersBuilder skip(long skip) {
            bounds.skip(skip);
            return this;
        }

        /// Read only the rows at physical positions `[start, end)`. With a
        /// [#filter(FilterPredicate)], every column returns the rows in that range that match it.
        /// Positions count the rows of every input file's row groups, in file order; with a
        /// [#filter(RowGroupPredicate)], only the row groups it keeps. A row is a record: on a
        /// repeated column, a record and all its leaf values are kept or dropped together. Row groups outside the
        /// range are not read. Where a file has an OffsetIndex, the pages after the range's end
        /// are not fetched, nor those before its start where that start lies in the first file
        /// and every nested column of the read has an OffsetIndex; otherwise the pages before it
        /// are read and their rows discarded.
        ///
        /// A range past the last row is cut at it, and `start == end` reads no row. Mutually
        /// exclusive with [#head(long)] and [#skip(long)]: `build()` throws
        /// [IllegalArgumentException].
        ///
        /// @throws IllegalArgumentException if `start` is negative or `end` is below `start`
        public ColumnReadersBuilder rowRange(long start, long end) {
            bounds.rowRange(start, end);
            return this;
        }

        public ColumnReaders build() throws IOException {
            return fileReader.buildColumnReaders(projection, filter, rowGroupFilter, batchSize,
                    bounds.bounds());
        }
    }

    /// Waits for the child builds under way, which fail and close what they built, then
    /// closes every child reader still open, which stops its columns and waits for the
    /// prefetches its read started, then this reader's metadata, an owned context and
    /// owned input files. A failure to close a child does not stop the rest from being
    /// closed; the first failure is thrown, later ones suppressed beneath it. A later or
    /// concurrent close waits until the first has completed and returns without closing
    /// anything again.
    @Override
    public void close() throws IOException {
        // Set before the lock is taken, so a build under way closes its own child and fails.
        closed = true;
        Lock lock = lifecycleLock.writeLock();
        lock.lock();
        try {
            if (tornDown) {
                return;
            }
            tornDown = true;
            closeOwned();
        }
        finally {
            lock.unlock();
        }
    }

    private void closeOwned() throws IOException {
        Throwable failure = closeChildren();

        try {
            fileMetadataCache.close();
        }
        catch (Error e) {
            failure = withSuppressed(failure, e);
        }

        if (ownsContext) {
            context.close();
        }

        if (ownsInputFiles) {
            failure = InputFileCloser.closeAll(inputFiles, failure);
        }
        InputFileCloser.rethrow(failure);
    }

    /// Closes each child reader still open, returning the first failure, an [IOException], a
    /// [RuntimeException] or an [Error] (one a child's speculative work raised), with later ones
    /// suppressed beneath it.
    private Throwable closeChildren() {
        Throwable failure = InputFileCloser.closeAll(openChildren.values(), null);
        openChildren.clear();
        return failure;
    }

    /// Returns `first` with `next` suppressed beneath it, or `next` when there is no `first`.
    private static Throwable withSuppressed(Throwable first, Throwable next) {
        return Failures.combine(first, next);
    }
}
