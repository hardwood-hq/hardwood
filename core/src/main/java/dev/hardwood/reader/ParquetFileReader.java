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
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;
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
import dev.hardwood.internal.reader.plan.RowGroupSplits;
import dev.hardwood.internal.reader.plan.RowOptions;
import dev.hardwood.internal.reader.row.BatchCursor;
import dev.hardwood.internal.reader.row.PredicateView;
import dev.hardwood.internal.reader.row.RowReaderImpl;
import dev.hardwood.internal.schema.ColumnRequests;
import dev.hardwood.internal.schema.ContainerGroups;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.internal.schema.SchemaPathResolver;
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
/// **Limitation:** Files larger than 2 GB ([Integer#MAX_VALUE] bytes) are read
/// locally and from S3, except by the in-memory backend and by an S3 file with
/// `RangeBacking.SPARSE_TEMPFILE`, which are limited to 2 GB per file.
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
    /// Resolves the names and column paths of every read against [#schema], indexing it on the
    /// first lookup rather than once per read.
    private final SchemaPathResolver paths;
    private final HardwoodContextImpl context;
    private final boolean fixedListFastPathEnabled;
    private final boolean metadataFilteringEnabled;
    private final boolean ownsContext;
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
                              boolean metadataFilteringEnabled, boolean ownsContext) {
        this.inputFiles = inputFiles;
        this.firstFileMetaData = firstFileFooter.metaData();
        this.fileMetadataCache = new FileMetadataCache(inputFiles, firstFile, firstFileFooter, context);
        this.schema = firstFileFooter.schema();
        this.layers = Lazy.of(() -> NestedLevelComputer.computeLayers(schema));
        this.containerGroups = Lazy.of(() -> ContainerGroups.of(schema));
        this.paths = SchemaPathResolver.of(schema);
        this.context = context;
        this.fixedListFastPathEnabled = fixedListFastPathEnabled;
        this.metadataFilteringEnabled = metadataFilteringEnabled;
        this.ownsContext = ownsContext;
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

    /// Open a single Parquet file with a dedicated context and an explicit [ReaderConfig].
    ///
    /// Calls [InputFile#open()] and takes ownership of the file (see
    /// **Ownership** above).
    public static ParquetFileReader open(InputFile inputFile, ReaderConfig readerConfig) throws IOException {
        return openAll(List.of(inputFile), readerConfig);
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
        return openAll(inputFiles, ReaderConfig.defaults());
    }

    /// Open multiple Parquet files with a dedicated context and an explicit
    /// [ReaderConfig]. Files are opened as [#openAll(List)] opens them. Takes ownership of
    /// all files (see **Ownership** above).
    public static ParquetFileReader openAll(List<? extends InputFile> inputFiles, ReaderConfig readerConfig)
            throws IOException {
        return openInternal(inputFiles, HardwoodContextImpl::create, readerConfig, true);
    }

    /// Open multiple Parquet files with a shared context. Takes ownership of
    /// all files (see **Ownership** above); the caller retains ownership of the
    /// context.
    public static ParquetFileReader openAll(List<? extends InputFile> inputFiles, HardwoodContext context) throws IOException {
        return openInternal(inputFiles, () -> HardwoodContextImpl.of(context), ReaderConfig.defaults(), false);
    }

    /// Open multiple Parquet files with a shared context and an explicit
    /// [ReaderConfig]. Takes ownership of all files (see **Ownership** above);
    /// the caller retains ownership of the context.
    public static ParquetFileReader openAll(List<? extends InputFile> inputFiles, HardwoodContext context,
                                            ReaderConfig readerConfig) throws IOException {
        return openInternal(inputFiles, () -> HardwoodContextImpl.of(context), readerConfig, false);
    }

    /// Opens the reader, or closes every input file and an owned context before
    /// the failure propagates. Visible for testing.
    ///
    /// @param contextSource creates the context, or checks the caller's; a failure of it closes
    ///        the input files as any other does
    static ParquetFileReader openInternal(List<? extends InputFile> inputFiles,
                                          Supplier<HardwoodContextImpl> contextSource,
                                          ReaderConfig readerConfig, boolean ownsContext) throws IOException {
        HardwoodContextImpl context = null;
        try {
            context = contextSource.get();
            Objects.requireNonNull(readerConfig, "readerConfig must not be null");
            return openFirstFile(inputFiles, context, readerConfig, ownsContext);
        }
        catch (Throwable t) {
            closeOwned(ownsContext ? context : null, inputFiles, t);
            throw t;
        }
    }

    private static ParquetFileReader openFirstFile(List<? extends InputFile> inputFiles, HardwoodContextImpl context,
                                                   ReaderConfig readerConfig, boolean ownsContext) throws IOException {
        Objects.requireNonNull(inputFiles, "inputFiles must not be null");
        if (inputFiles.isEmpty()) {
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
                fixedListFastPathEnabled, metadataFilteringEnabled, ownsContext);
    }

    /// Closes what a reader, or an open that failed, owns: the context, then every input file,
    /// each whatever closing the ones before it threw.
    ///
    /// @param ownedContext the context, `null` where it is the caller's or was never made
    /// @param inputFiles the files, `null` where the caller passed none
    /// @return `failure` with each close failure suppressed beneath it, or the first close
    ///         failure where `failure` is `null`
    private static Throwable closeOwned(HardwoodContextImpl ownedContext, List<? extends InputFile> inputFiles,
                                        Throwable failure) {
        Throwable first = failure;
        if (ownedContext != null) {
            try {
                ownedContext.close();
            }
            catch (RuntimeException | Error e) {
                first = Failures.combine(first, e);
            }
        }
        return inputFiles != null ? InputFileCloser.closeAll(inputFiles, first) : first;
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
    /// outside [#lifecycleLock]: a close waits for a running load in the cache's own close.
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
    /// @throws NullPointerException if `columnName` is `null`
    @Experimental
    public ColumnReader columnReader(String columnName) throws IOException {
        return buildColumnReader(columnName).build();
    }

    /// Shortcut for [#buildColumnReader(int)].build() — read every row
    /// group of the column at the given index with no filter. Single-file
    /// only.
    @Experimental
    public ColumnReader columnReader(int columnIndex) throws IOException {
        return buildColumnReader(columnIndex).build();
    }

    /// Begin configuring a single-column [ColumnReader]. Single-file only.
    /// @throws NullPointerException if `columnName` is `null`
    @Experimental
    public ColumnReaderBuilder buildColumnReader(String columnName) {
        Objects.requireNonNull(columnName, "columnName must not be null");
        return new ColumnReaderBuilder(this, columnName);
    }

    /// Begin configuring a single-column [ColumnReader] by column index.
    /// Single-file only.
    @Experimental
    public ColumnReaderBuilder buildColumnReader(int columnIndex) {
        return new ColumnReaderBuilder(this, columnIndex);
    }

    // ============================================================
    // ColumnReaders (projection)
    // ============================================================

    /// Shortcut for [#buildColumnReaders(ColumnProjection)].build() —
    /// every row group, no filter. Works for single- and multi-file.
    /// @throws NullPointerException if `projection` is `null`
    @Experimental
    public ColumnReaders columnReaders(ColumnProjection projection) throws IOException {
        return buildColumnReaders(projection).build();
    }

    /// Begin configuring a [ColumnReaders] collection for batch-oriented
    /// access to a column projection. Works for single- and multi-file.
    /// @throws NullPointerException if `projection` is `null`
    @Experimental
    public ColumnReadersBuilder buildColumnReaders(ColumnProjection projection) {
        return new ColumnReadersBuilder(this, projection);
    }

    // ============================================================
    // Internal builder bridges
    // ============================================================

    RowReader buildRowReader(ColumnProjection projection, FilterPredicate filter,
                             RowGroupPredicate rowGroupFilter, long maxRows, long skip,
                             RowOptions rowOptions) throws IOException {
        return buildChild(() -> buildRowReaderUnderLock(projection, filter, rowGroupFilter, maxRows, skip,
                rowOptions));
    }

    private RowReader buildRowReaderUnderLock(ColumnProjection projection, FilterPredicate filter,
                                              RowGroupPredicate rowGroupFilter, long maxRows, long skip,
                                              RowOptions rowOptions)
            throws IOException {
        // Apply the row-group predicate (e.g. byte-range) up front so `skip` indexes
        // into the kept sequence — a caller doing split-aware reading can seek inside *its*
        // split. Stats-based row-group dropping (via FilterPredicate) stays inside the
        // ReadEngine.
        List<RowGroup> filteredRowGroups = filterRowGroups(rowGroupFilter);
        ResolvedPredicate resolved = resolveFilter(filter);
        RowBounds bounds = RowBounds.of(maxRows, skip, resolved != null);

        // The predicate's columns are decoded whether or not the caller projected them, so a
        // filter reaches a column the read does not expose. See
        // `_designs/RECORD_FILTERING.md`.
        ReadProjection readProjection = resolved == null
                ? ReadProjection.of(ProjectedSchema.create(paths, ColumnRequests.of(projection),
                        containerGroups.get()))
                : ReadProjection.withPredicateColumns(paths, ColumnRequests.of(projection),
                        PredicateView.predicateColumns(resolved), containerGroups.get());

        PreparedRead read = prepare(filteredRowGroups, readProjection, resolved, metadataFilteringEnabled,
                bounds.limit(), bounds.skip(), rowOptions);
        // The reader's cursor drops the rows before a physical skip that the read cannot mask out,
        // which the read returns and counts against its limit, and the leading matches a filtered
        // read's offset covers.
        return createRowReader(read, schema, readProjection, resolved, read.leadingRows() + bounds.offset(),
                bounds.consumerLimit());
    }

    /// What a read does with the indexes of its rows.
    ///
    /// @param excluded the rows it leaves out, `null` for none
    /// @param bounded whether it has a `head`, `skip` or `tail`, which count rows before the
    ///        excluded ones are known
    private RowOptions rowOptions(boolean reported, RowIndexSet excluded, boolean bounded) {
        if (excluded != null && bounded) {
            throw new UnsupportedOperationException("excludeRows is not yet supported with head, skip or tail");
        }
        if (excluded != null && isMultiFile()) {
            throw new UnsupportedOperationException("excludeRows is single-file only: "
                    + "a row index names a row of one file");
        }
        return new RowOptions(reported, excluded);
    }

    /// How a read takes `head` and `skip`, as [RowReaderBuilder] and the column builders take them.
    /// Without a filter they are a row limit and a physical skip. With one they count matching rows
    /// (SQL `LIMIT` and `OFFSET`): row-group statistics bound values, not match counts, so there is
    /// no seek; the read is capped at `skip + head` matching rows, and its cursor drops the first
    /// `skip` of them.
    ///
    /// @param limit the read's row limit, `0` for none; under a filter it counts matching rows
    /// @param skip the read's physical skip, `0` for none
    /// @param offset the matching rows the cursor drops before the first it returns
    /// @param consumerLimit the rows after the offset the cursor returns at most,
    ///        `Long.MAX_VALUE` for no limit
    private record RowBounds(long limit, long skip, long offset, long consumerLimit) {

        static RowBounds of(long head, long skip, boolean filtered) {
            if (!filtered) {
                return new RowBounds(head, skip, 0, Long.MAX_VALUE);
            }
            return new RowBounds(BatchPlan.raiseCap(head, skip), 0, skip, head == 0 ? Long.MAX_VALUE : head);
        }
    }

    RowReader buildTailRowReader(ColumnProjection projection, long tailRows, RowOptions rowOptions)
            throws IOException {
        return buildChild(() -> buildTailRowReaderUnderLock(projection, tailRows, rowOptions));
    }

    private RowReader buildTailRowReaderUnderLock(ColumnProjection projection, long tailRows, RowOptions rowOptions)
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

        ProjectedSchema projectedSchema = ProjectedSchema.create(paths, ColumnRequests.of(projection),
                containerGroups.get());
        PreparedRead read = prepare(subset, ReadProjection.of(projectedSchema), null, true, 0, skip, rowOptions);
        return createRowReader(read, schema, ReadProjection.of(projectedSchema), null, read.leadingRows(),
                Long.MAX_VALUE);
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
            ResolvedPredicate resolved = FilterPredicateResolver.resolve(filter, paths);
            FilterPredicateResolver.requireDistinctlyNamedPaths(resolved, paths);
            return resolved;
        }
        catch (ParquetReadException e) {
            throw ExceptionContext.addFileContext(inputFiles.get(0).name(), e);
        }
    }

    /// Creates a [RowReader] over `read`.
    ///
    /// The reader decodes each column as its own repetition asks, and evaluates a filter per batch
    /// by the batch matchers or per record, by the predicate's shape.
    ///
    /// @param read the prepared read
    /// @param schema file schema
    /// @param projection the exposed and decoded columns
    /// @param filter resolved predicate, or `null` for no filtering
    /// @param drop the rows after the filter the reader drops before the first it returns
    /// @param limit the rows after the drop the reader returns at most, `Long.MAX_VALUE` for no
    ///        limit
    private RowReader createRowReader(PreparedRead read, FileSchema schema, ReadProjection projection,
                                      ResolvedPredicate filter, long drop, long limit)
            throws IOException {
        // The row reader sizes its batches through the one funnel the column readers use, so a
        // projection sizes the same whichever API reads it.
        int batchSize = resolveBatchSize(AUTO_BATCH_SIZE, projection.decoded(), read.sizingGroups());
        long budgetRows = readAheadBudgetRows(projection.decoded(), read.sizingGroups());
        RowReader reader = RowReaderImpl.create(read, schema, layers.get(), projection, fixedListFastPathEnabled,
                filter, drop, limit, batchSize, budgetRows);
        return trackedChild(read, reader);
    }

    ColumnReader buildColumnReader(
            String columnName, FilterPredicate filter, RowGroupPredicate rowGroupFilter, int batchSize,
            long head, long skip, BatchCursor.Reader mode, RowOptions rowOptions) throws IOException {
        ensureSingleFile("columnReader(String)");
        // Rejects a name that is not a leaf column's path, such as a group's, which the
        // projection below would otherwise expand to every leaf under it.
        schema.getColumn(columnName);
        return buildSingleColumnReader(ColumnRequests.of(ColumnProjection.columns(columnName)), filter,
                rowGroupFilter, batchSize, head, skip, mode, rowOptions);
    }

    ColumnReader buildColumnReader(
            int columnIndex, FilterPredicate filter, RowGroupPredicate rowGroupFilter, int batchSize,
            long head, long skip, BatchCursor.Reader mode, RowOptions rowOptions) throws IOException {
        ensureSingleFile("columnReader(int)");
        return buildSingleColumnReader(ColumnRequests.ofColumns(columnIndex), filter, rowGroupFilter, batchSize,
                head, skip, mode, rowOptions);
    }

    /// A single-column read is the one view of a one-column cursor, and advances that cursor itself.
    private ColumnReader buildSingleColumnReader(
            ColumnRequests requests, FilterPredicate filter, RowGroupPredicate rowGroupFilter, int batchSize,
            long head, long skip, BatchCursor.Reader mode, RowOptions rowOptions) throws IOException {
        ColumnRead read = openColumnRead(requests, filter, rowGroupFilter, batchSize, head, skip, mode,
                rowOptions);
        int payloadIndex = read.payload().requestedColumn(0);
        ColumnSchema column = schema.getColumn(read.payload().toOriginalIndex(payloadIndex));
        return new ColumnReader(read.cursor(), payloadIndex, read.layers()[column.columnIndex()], column, false);
    }

    ColumnReaders buildColumnReaders(
            ColumnProjection projection,
            FilterPredicate filter,
            RowGroupPredicate rowGroupFilter,
            int batchSize,
            long head,
            long skip, BatchCursor.Reader mode, RowOptions rowOptions) throws IOException {
        ColumnRead read = openColumnRead(ColumnRequests.of(projection), filter, rowGroupFilter, batchSize, head,
                skip, mode, rowOptions);
        return new ColumnReaders(read.cursor(), schema, read.payload(), read.layers());
    }

    /// A column-reader cursor, the payload columns its views expose, and the layers of every
    /// column of the schema, indexed by column index.
    private record ColumnRead(BatchCursor cursor, ProjectedSchema payload, NestedLevelComputer.Layers[] layers) {
    }

    private ColumnRead openColumnRead(
            ColumnRequests requests,
            FilterPredicate filter,
            RowGroupPredicate rowGroupFilter,
            int batchSize,
            long head,
            long skip, BatchCursor.Reader mode, RowOptions rowOptions) throws IOException {
        return buildChild(() -> openColumnReadUnderLock(requests, filter, rowGroupFilter, batchSize, head, skip, mode,
                rowOptions));
    }

    private ColumnRead openColumnReadUnderLock(
            ColumnRequests requests,
            FilterPredicate filter,
            RowGroupPredicate rowGroupFilter,
            int batchSize,
            long head,
            long skip, BatchCursor.Reader mode, RowOptions rowOptions) throws IOException {
        ResolvedPredicate resolved = resolveFilter(filter);
        List<RowGroup> rowGroups = filterRowGroups(rowGroupFilter);
        RowBounds bounds = RowBounds.of(head, skip, resolved != null);

        if (resolved == null) {
            return openRead(ReadProjection.of(ProjectedSchema.create(paths, requests, ContainerGroups.NONE)), null,
                    rowGroups, batchSize, bounds, mode, rowOptions);
        }

        // Exact filtering (#624): decode the payload columns *and* the predicate
        // columns through one shared read (single read ⇒ all columns stay
        // row-aligned regardless of per-column page-skip capability), then
        // compact each exposed column to the matching records per batch.
        // The columnar paths read individual leaves, so the projection stays literal.
        ReadProjection readProjection = ReadProjection.withPredicateColumns(paths, requests,
                PredicateView.predicateColumns(resolved), ContainerGroups.NONE);
        return openRead(readProjection, resolved, rowGroups, batchSize, bounds, mode, rowOptions);
    }

    /// A column read of `projection` driven by the [ReadEngine], filtered by `resolved` unless it
    /// is `null`, returning the rows `bounds` leave. The batches are sized against the decoded
    /// columns: the predicate columns allocate per-batch arrays too, so they count toward the byte
    /// budget. Where pruning drops every row group, the columns publish their end and the cursor's
    /// first batch finds it. The cursor drops the rows before a physical skip that the read cannot
    /// mask out, and the matching rows a filtered read's offset covers.
    private ColumnRead openRead(ReadProjection projection, ResolvedPredicate resolved,
                                      List<RowGroup> rowGroups, int batchSize, RowBounds bounds, BatchCursor.Reader mode,
                                      RowOptions rowOptions)
            throws IOException {
        PreparedRead read = prepare(rowGroups, projection, resolved, resolved == null || metadataFilteringEnabled,
                bounds.limit(), bounds.skip(), rowOptions);
        ProjectedSchema decoded = projection.decoded();
        NestedLevelComputer.Layers[] layers = this.layers.get();
        BatchCursor cursor = trackedChild(read, BatchCursor.open(read, mode,
                fixedListFastPathEnabled, schema, layers, projection, BatchCursor.layersOfColumnRead(schema, decoded),
                null, resolved, resolveBatchSize(batchSize, decoded, read.sizingGroups()),
                readAheadBudgetRows(decoded, read.sizingGroups()),
                read.leadingRows() + bounds.offset(), bounds.consumerLimit()));
        return new ColumnRead(cursor, projection.payload(), layers);
    }

    /// Reads still tracked for teardown by [#close()]. Visible for testing.
    int trackedEngineCount() {
        return openChildren.size();
    }

    /// Replaces each tracked child with what `wrapper` makes of it. Visible for testing.
    void wrapTrackedChildren(UnaryOperator<Closeable> wrapper) {
        openChildren.replaceAll((read, child) -> wrapper.apply(child));
    }

    /// Prepares a read over this reader's files, whose engine is tracked from its start until it
    /// closes. See [#openChildren] and [PreparedRead#prepare] for the parameters.
    private PreparedRead prepare(List<RowGroup> rowGroups, ReadProjection projection, ResolvedPredicate filter,
                                 boolean metadataFiltering, long limit, long skip,
                                 RowOptions rowOptions) throws IOException {
        return PreparedRead.prepare(fileMetadataCache, context, tracking, schema, rowGroups, projection, filter,
                metadataFiltering, limit, skip, rowOptions);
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

    /// Parses the value of [#BATCH_SIZE_OVERRIDE_PROPERTY], rejecting one that is not a record
    /// count from 1 to [BatchSizing#MAX_BATCH] rather than falling back to the auto size, which
    /// would run a suite at the default capacity while it claims to run at a small one. The row
    /// readers share validity words sized for `MAX_BATCH` rows, so no larger batch can be read.
    private static int parseBatchSizeOverride(String override) {
        int size;
        try {
            size = Integer.parseInt(override);
        }
        catch (NumberFormatException e) {
            throw new IllegalArgumentException(batchSizeOverrideMessage(override), e);
        }
        if (size <= 0 || size > BatchSizing.MAX_BATCH) {
            throw new IllegalArgumentException(batchSizeOverrideMessage(override));
        }
        return size;
    }

    private static String batchSizeOverrideMessage(String override) {
        return BATCH_SIZE_OVERRIDE_PROPERTY + " must be a record count from 1 to " + BatchSizing.MAX_BATCH
                + ", but was: " + override;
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
            if (RowGroupSplits.contains(rowGroupFilter, all.get(i), i, fileName)) {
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

    // ============================================================
    // Nested builders
    // ============================================================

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
        private boolean rowIndexes;
        private RowIndexSet excluded;

        private RowReaderBuilder(ParquetFileReader fileReader) {
            this.fileReader = fileReader;
        }

        /// Restrict reading to the given columns. Default: all columns.
        /// @throws NullPointerException if `projection` is `null`
        public RowReaderBuilder projection(ColumnProjection projection) {
            if (projection == null) {
                throw new NullPointerException("projection must not be null");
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

        /// Report the index of every row in its file, through [RowReader#getRowIndex()].
        /// Default: off, and that accessor throws.
        @Experimental
        public RowReaderBuilder rowIndexes() {
            this.rowIndexes = true;
            return this;
        }

        /// Leave out the rows whose index in the file `excluded` holds, such as the deleted rows a
        /// table format keeps beside the file. The rows left are those the other options select
        /// without them. Default: none are left out. On a repeated column, a row goes with all its
        /// values.
        ///
        /// `build()` throws [UnsupportedOperationException] when this is combined with
        /// [#head(long)], [#skip(long)] or [#tail(long)], on a reader over several files, and where a repeated column
        /// it reads has no offset index.
        /// @throws NullPointerException if `excluded` is `null`
        @Experimental
        public RowReaderBuilder excludeRows(RowIndexSet excluded) {
            this.excluded = checkExcluded(excluded);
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
            RowOptions rowOptions = fileReader.rowOptions(rowIndexes, excluded,
                    headRows > 0 || tailRows > 0 || skip > 0);
            if (tailRows > 0) {
                return fileReader.buildTailRowReader(projection, tailRows, rowOptions);
            }
            return fileReader.buildRowReader(
                    projection, filter, rowGroupFilter, headRows, skip, rowOptions);
        }
    }

    /// @throws IllegalArgumentException if `maxRows` is not positive
    private static long checkHead(long maxRows) {
        if (maxRows <= 0) {
            throw new IllegalArgumentException("head row count must be positive: " + maxRows);
        }
        return maxRows;
    }

    private static RowIndexSet checkExcluded(RowIndexSet excluded) {
        if (excluded == null) {
            throw new NullPointerException("excluded must not be null");
        }
        return excluded;
    }

    /// @throws IllegalArgumentException if `skip` is negative
    private static long checkSkip(long skip) {
        if (skip < 0) {
            throw new IllegalArgumentException("skip must be non-negative: " + skip);
        }
        return skip;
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
    ///
    /// **This API is [Experimental]:** the shape may change in future releases.
    @Experimental
    public static final class ColumnReaderBuilder {

        private final ParquetFileReader fileReader;
        private final String columnName;
        private final int columnIndex;
        private final boolean byName;
        private FilterPredicate filter;
        private RowGroupPredicate rowGroupFilter;
        private int batchSize = AUTO_BATCH_SIZE;
        private long head;
        private long skip;
        private BatchCursor.Reader mode = BatchCursor.Reader.COLUMNS;
        private boolean rowIndexes;
        private RowIndexSet excluded;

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
        /// [#filter(FilterPredicate)], the first `maxRows` matching rows. A row is a record: on a
        /// repeated column, a record and all its leaf values are kept or dropped together.
        public ColumnReaderBuilder head(long maxRows) {
            this.head = checkHead(maxRows);
            return this;
        }

        /// Skip leading rows before reading, as [RowReaderBuilder#skip(long)]: without a
        /// [#filter(FilterPredicate)], `skip` is a physical row index; with one, the number of
        /// matching rows to discard. Composes with [#head(long)] (`skip(n).head(k)` is
        /// `OFFSET n LIMIT k`) and with [#filter(RowGroupPredicate)] over the kept row groups.
        /// A row is a record, as for [#head(long)].
        public ColumnReaderBuilder skip(long skip) {
            this.skip = checkSkip(skip);
            return this;
        }

        /// An advanced option for scans that profiling shows to be limited by allocating batch
        /// arrays: allows the reader to reuse the arrays of earlier batches. Leave it off
        /// otherwise. By default each batch has arrays of its own, which the caller may keep.
        ///
        /// **Do not keep a batch's arrays after advancing.** With this option, the value arrays,
        /// validity, dictionary ids, and [BinaryValues] with its buffers are valid only until the
        /// next [ColumnReader#nextBatch()] or close. The reader can then overwrite them with values
        /// of later batches, from other threads and at any time. Code that still reads them can get
        /// wrong values, **without an exception**. Copy what you need before advancing. A
        /// [BinaryDictionary] and the row indexes are never overwritten and may be kept. Look up a
        /// batch's ids in the dictionary of the same batch, as a later batch can have a different one.
        public ColumnReaderBuilder reuseArrays() {
            mode = BatchCursor.Reader.REUSING_COLUMNS;
            return this;
        }

        /// Report the index of every row in its file, through [ColumnReader#getRowIndexes()].
        /// Default: off, and that accessor throws.
        public ColumnReaderBuilder rowIndexes() {
            this.rowIndexes = true;
            return this;
        }

        /// Leave out the rows whose index in the file `excluded` holds, such as the deleted rows a
        /// table format keeps beside the file. The rows left are those the other options select
        /// without them. Default: none are left out. On a repeated column, a row goes with all its
        /// values.
        ///
        /// `build()` throws [UnsupportedOperationException] when this is combined with
        /// [#head(long)] or [#skip(long)], on a reader over several files, and where a repeated column
        /// it reads has no offset index.
        /// @throws NullPointerException if `excluded` is `null`
        public ColumnReaderBuilder excludeRows(RowIndexSet excluded) {
            this.excluded = checkExcluded(excluded);
            return this;
        }

        public ColumnReader build() throws IOException {
            RowOptions rowOptions = fileReader.rowOptions(rowIndexes, excluded, head > 0 || skip > 0);
            if (byName) {
                return fileReader.buildColumnReader(columnName, filter, rowGroupFilter, batchSize, head, skip, mode,
                        rowOptions);
            }
            return fileReader.buildColumnReader(columnIndex, filter, rowGroupFilter, batchSize, head, skip, mode,
                    rowOptions);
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
    ///
    /// **This API is [Experimental]:** the shape may change in future releases.
    @Experimental
    public static final class ColumnReadersBuilder {

        private final ParquetFileReader fileReader;
        private final ColumnProjection projection;
        private FilterPredicate filter;
        private RowGroupPredicate rowGroupFilter;
        private int batchSize = AUTO_BATCH_SIZE;
        private long head;
        private long skip;
        private BatchCursor.Reader mode = BatchCursor.Reader.COLUMNS;
        private boolean rowIndexes;
        private RowIndexSet excluded;

        private ColumnReadersBuilder(ParquetFileReader fileReader, ColumnProjection projection) {
            if (projection == null) {
                throw new NullPointerException("projection must not be null");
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
        /// a [#filter(FilterPredicate)], the first `maxRows` matching rows. A row is a record: on a
        /// repeated column, a record and all its leaf values are kept or dropped together.
        public ColumnReadersBuilder head(long maxRows) {
            this.head = checkHead(maxRows);
            return this;
        }

        /// Skip leading rows before reading, as [RowReaderBuilder#skip(long)]: without a
        /// [#filter(FilterPredicate)], `skip` is a physical row index over the input files in
        /// order; with one, the number of matching rows to discard. Composes with [#head(long)]
        /// (`skip(n).head(k)` is `OFFSET n LIMIT k`) and with [#filter(RowGroupPredicate)] over
        /// the kept row groups. A row is a record, as for [#head(long)].
        public ColumnReadersBuilder skip(long skip) {
            this.skip = checkSkip(skip);
            return this;
        }

        /// An advanced option for scans that profiling shows to be limited by allocating batch
        /// arrays: allows the reader to reuse the arrays of earlier batches. Leave it off
        /// otherwise. By default each batch has arrays of its own, which the caller may keep.
        ///
        /// **Do not keep a batch's arrays after advancing.** With this option, the value arrays,
        /// validity, dictionary ids, and [BinaryValues] with its buffers are valid only until the
        /// next [ColumnReaders#nextBatch()] or close. The reader can then overwrite them with values
        /// of later batches, from other threads and at any time. Code that still reads them can get
        /// wrong values, **without an exception**. Copy what you need before advancing. A
        /// [BinaryDictionary] and the row indexes are never overwritten and may be kept. Look up a
        /// batch's ids in the dictionary of the same batch, as a later batch can have a different one.
        public ColumnReadersBuilder reuseArrays() {
            mode = BatchCursor.Reader.REUSING_COLUMNS;
            return this;
        }

        /// Report the index of every row in its file, through [ColumnReaders#getRowIndexes()].
        /// Default: off, and that accessor throws.
        public ColumnReadersBuilder rowIndexes() {
            this.rowIndexes = true;
            return this;
        }

        /// Leave out the rows whose index in the file `excluded` holds, such as the deleted rows a
        /// table format keeps beside the file. The rows left are those the other options select
        /// without them. Default: none are left out. On a repeated column, a row goes with all its
        /// values.
        ///
        /// `build()` throws [UnsupportedOperationException] when this is combined with
        /// [#head(long)] or [#skip(long)], on a reader over several files, and where a repeated column
        /// it reads has no offset index.
        /// @throws NullPointerException if `excluded` is `null`
        public ColumnReadersBuilder excludeRows(RowIndexSet excluded) {
            this.excluded = checkExcluded(excluded);
            return this;
        }

        public ColumnReaders build() throws IOException {
            RowOptions rowOptions = fileReader.rowOptions(rowIndexes, excluded, head > 0 || skip > 0);
            return fileReader.buildColumnReaders(projection, filter, rowGroupFilter, batchSize, head, skip, mode,
                    rowOptions);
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
            tearDown();
        }
        finally {
            lock.unlock();
        }
    }

    private void tearDown() throws IOException {
        Throwable failure = closeChildren();

        try {
            fileMetadataCache.close();
        }
        catch (RuntimeException | Error e) {
            failure = Failures.combine(failure, e);
        }

        InputFileCloser.rethrow(closeOwned(ownsContext ? context : null, inputFiles, failure));
    }

    /// Closes each child reader still open, returning the first failure, an [IOException], a
    /// [RuntimeException] or an [Error] (one a child's speculative work raised), with later ones
    /// suppressed beneath it.
    private Throwable closeChildren() {
        Throwable failure = InputFileCloser.closeAll(openChildren.values(), null);
        openChildren.clear();
        return failure;
    }
}
