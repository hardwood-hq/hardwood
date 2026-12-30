/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

import dev.hardwood.Experimental;
import dev.hardwood.HardwoodContext;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.BuildInfo;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.compression.CompressorFactory;
import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.internal.metadata.SortingColumnIndex;
import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.FiniteVectors;
import dev.hardwood.internal.schema.LogicalTypeValidator;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.internal.thrift.BloomFilterHeaderWriter;
import dev.hardwood.internal.thrift.ColumnIndexWriter;
import dev.hardwood.internal.thrift.FileMetaDataWriter;
import dev.hardwood.internal.thrift.OffsetIndexWriter;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.internal.writer.ColumnSource;
import dev.hardwood.internal.writer.LogicalTypeValueRange;
import dev.hardwood.internal.writer.ParallelAppend;
import dev.hardwood.internal.writer.RecordShredder;
import dev.hardwood.internal.writer.RowGroupBuffer;
import dev.hardwood.internal.writer.SortOrderCheck;
import dev.hardwood.internal.writer.WriterSchemaShape;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.ColumnOrder;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.SortingColumn;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Writes a Parquet file through a columnar or a row-oriented API: [#columnWriter()] takes an
/// aligned slice of typed arrays, [#rowWriter()] takes one record at a time, and one file is
/// written through one of the two, not both.
///
/// Every primitive physical type is written — `BOOLEAN`, `INT32`, `INT64`, `FLOAT`,
/// `DOUBLE`, `BYTE_ARRAY`, and `FIXED_LEN_BYTE_ARRAY` — flat `REQUIRED` / `OPTIONAL`, nested
/// inside `REQUIRED` / `OPTIONAL` `struct` groups, and inside `LIST`s and `MAP`s (including lists
/// of lists, lists of structs, and maps of any in-scope value). Data is supplied as
/// [ColumnBatch] slices; the writer packs each column into size-bounded data pages — a
/// levelled column's pages carrying an RLE definition-level stream ahead of the values — and
/// flushes a row group once it reaches one of the configured targets, or where the caller ends
/// it through [#endRowGroup()]. Each
/// row group is buffered, written and forgotten, so what the writer holds follows the target
/// rather than the size of the file, apart from the page index it keeps for the end of the file
/// (a location and two bounds per data page) and the Bloom filters of the columns
/// [WriterConfig] names — and the target counts what is held, so it is that number
/// and not a multiple of it, give or take the slack the value stores carry from growing
/// geometrically. Each column chunk is encoded one way throughout:
/// by default the writer weighs a dictionary against `PLAIN` once the row group is buffered and
/// takes the smaller, or a [ColumnEncoding] set per column names the encoding outright. Each page
/// body is compressed with the configured codec (`ZSTD` by default). All of these are
/// configurable through [WriterConfig]. The row groups and footer are finalized on [#close()].
///
/// A batch's values are copied into the row group's column chunks in parallel, and at each flush
/// the chunks are encoded and compressed in parallel, on the thread pool of a [HardwoodContext]
/// and on the calling thread, and written in schema order; the file is the same as from one
/// thread. A writer opened without a context creates one when it first needs pool threads, and
/// closes it with the writer.
///
/// The file is produced front to back and is valid only after `close()` returns. A writer whose
/// write has thrown accepts no more data, and `close()` discards its output rather than
/// publishing the rows written before the failure. [#abort()] discards the output on a failure
/// the writer does not see, such as one in the code producing the data.
public final class ParquetFileWriter implements Closeable {

    private static final byte[] MAGIC = "PAR1".getBytes(StandardCharsets.UTF_8);
    private static final int FORMAT_VERSION = 1;

    /// Default `created_by` identifier written into the file footer, in the
    /// `<app> version <version> (build <hash>)` convention Parquet readers parse — for
    /// example `hardwood version 1.1.0 (build a093aab)`. The hash carries a `-dirty` suffix
    /// when the working tree was not clean at build time, and a build that cannot identify
    /// itself reports `unknown` in place of the version or the hash.
    ///
    /// A reader that cannot parse this field cannot tell which writer produced the file, and
    /// applies its writer-specific correctness workarounds to it by default.
    public static final String DEFAULT_CREATED_BY = defaultCreatedBy();



    private final OutputFile out;
    private final FileSchema schema;
    private final WriterConfig config;
    private final RecordShredder shredder;
    /// The range each column's annotation declares, resolved once and handed to every batch.
    private final LogicalTypeValueRange[] ranges;
    /// Resolves the group paths of every batch, indexing the schema on the first batch that
    /// addresses a group rather than on each.
    private final SchemaPathResolver paths;
    /// The length each column declares as the element of a `FINITE_VECTOR`, which every batch's
    /// values are checked against.
    private final int[] vectorLengths;
    /// The row groups written so far, each with its chunks' page index and Bloom filters, which
    /// are written after the last of them.
    private final List<RowGroupBuffer.FlushedRowGroup> rowGroups = new ArrayList<>();

    /// The footer's two file-scope fields, held until [#close()] serializes them. Insertion
    /// ordered so the entries reach the file in the order they were given.
    private final Map<String, String> keyValueMetadata = new LinkedHashMap<>();
    private String createdBy = DEFAULT_CREATED_BY;

    private final RowGroupBuffer current;
    /// The order every row group's rows are declared sorted in, as the footer records it.
    private final List<SortingColumnIndex> sortingColumns;
    private long numRows;

    /// The pool that appends and encodes column chunks beside the caller. Created on first use
    /// where the caller passed none, an uncompressed one-column schema never needing it, and then
    /// closed with the writer.
    private HardwoodContextImpl context;
    private final boolean ownsContext;
    /// The workers that append each slice of a batch beside the caller, started on first use.
    private ParallelAppend parallelAppend;
    /// Whether a batch's columns are appended beside the caller at all: not for a one-column
    /// schema, and not with a single available processor, where a slice is too short for a worker
    /// to gain anything on the processor the caller needs.
    private final boolean appendsInParallel;
    /// Whether a flush's workers compress page bodies of chunks still being encoded: only
    /// under a codec that compresses, and not with a single available processor, where a pool
    /// thread would compete with the chunk's own thread for it.
    private final boolean handsOffPages;

    /// Where the writer is in its lifecycle. A writer fails only while open: a flush that throws
    /// inside [#close()] leaves it closed, so its output is discarded once.
    private enum State { OPEN, FAILED, CLOSED }

    private State state = State.OPEN;
    /// The footer [#close()] published, `null` until it has.
    private FileMetaData writtenMetaData;

    /// Which of the two write APIs this file is being written through. A file is written
    /// through one or the other: rows and batches would otherwise interleave two independent
    /// staging states into one row group.
    private enum Mode { UNSET, BATCH, ROW }

    private Mode mode = Mode.UNSET;
    /// Callers' fillers running on this writer, counted rather than flagged since a filler may
    /// start another write that the writer then rejects.
    private int activeFillers;
    private ColumnWriter columnWriter;
    private RowWriter rowWriter;

    private ParquetFileWriter(OutputFile out, FileSchema schema, WriterConfig config, HardwoodContextImpl context,
            Compressor compressor, ColumnEncoding[] encodings, double[] bloomFilterFpps,
            List<SortingColumnIndex> sortingColumns) {
        this.out = out;
        this.context = context;
        this.ownsContext = context == null;
        this.schema = schema;
        this.config = config;
        this.shredder = new RecordShredder(schema);
        boolean multiprocessor = Runtime.getRuntime().availableProcessors() > 1;
        this.appendsInParallel = schema.getColumnCount() > 1 && multiprocessor;
        this.handsOffPages = config.compression().codec() != CompressionCodec.UNCOMPRESSED && multiprocessor;
        this.ranges = LogicalTypeValueRange.forSchema(schema);
        this.paths = SchemaPathResolver.of(schema);
        this.vectorLengths = FiniteVectors.declaredLengths(schema);
        // One buffer serves every row group: flushing it resets it in place, so the writer's
        // largest allocation is made once per file rather than once per row group.
        this.current = new RowGroupBuffer(schema, config.pageTargetBytes(), config.pageTargetRows(),
                config.rowGroupBufferTargetBytes(), config.rowGroupTargetRows(), encodings,
                config.statisticsTruncationLength(), compressor, config.compression().codec(),
                config.dataPageVersion(), bloomFilterFpps,
                sortingColumns.isEmpty() ? null : new SortOrderCheck(schema, config.sortingColumns(), sortingColumns));
        this.sortingColumns = sortingColumns;
    }

    /// The bytes the open row group retains. Exposed to the tests that hold this number against a
    /// measurement of the heap, which is the only check that it means what it says.
    long retainedBytes() {
        return current.retainedBytes();
    }

    /// The most this writer has held for one row group over the file so far.
    ///
    /// A row group is cut on what it holds, so what a caller has actually been charged is the
    /// high-water mark across the file's row groups rather than whatever the open one holds now —
    /// and the peak of a batch that spans several row groups falls inside a single `writeBatch`,
    /// where nothing outside the writer can observe it.
    long peakRetainedBytes() {
        return current.peakRetainedBytes();
    }

    /// Opens a writer with the default [WriterConfig].
    ///
    /// @param out the destination
    /// @param schema the schema to write
    /// @return an open writer
    /// @throws IOException if the destination cannot be opened
    /// @throws IllegalArgumentException if the schema has a shape the format does not allow, such
    ///         as a `MAP` whose key is not `REQUIRED`, or a column the writer cannot write: a `FIXED_LEN_BYTE_ARRAY` without a positive length, or an annotation
    ///         its physical type cannot carry or no value can be written for
    /// @throws UnsupportedOperationException if the schema declares no columns, or has a column
    ///         of an unsupported physical type or a shape the writer cannot produce
    public static ParquetFileWriter create(OutputFile out, FileSchema schema) throws IOException {
        return create(out, schema, WriterConfig.defaults());
    }

    /// Opens a writer, writing the leading magic bytes.
    ///
    /// @param out the destination
    /// @param schema the schema to write
    /// @param config the writer configuration
    /// @return an open writer
    /// @throws IOException if the destination cannot be opened
    /// @throws UnsupportedOperationException if the schema declares no columns, or has a column
    ///         of an unsupported physical type or a shape the writer cannot produce, or the
    ///         configured codec's library is missing
    /// @throws IllegalArgumentException if the schema has a shape the format does not allow, such
    ///         as a `MAP` whose key is not `REQUIRED`, or a column the writer cannot write: a `FIXED_LEN_BYTE_ARRAY` without a positive length, or an annotation
    ///         its physical type cannot carry or no value can be written for; or an encoding
    ///         policy names a column the schema does not have, or one its physical type cannot carry;
    ///         or a Bloom filter names a column the schema does not have, or a `BOOLEAN` column
    public static ParquetFileWriter create(OutputFile out, FileSchema schema, WriterConfig config)
            throws IOException {
        return create(out, schema, config, null, () -> new CompressorFactory().getCompressor(config.compression().codec(), config.compression().level()));
    }

    /// Opens a writer with the default [WriterConfig] that appends and encodes column chunks on
    /// the thread pool of `context`, writing the leading magic bytes.
    ///
    /// The caller keeps ownership of `context` and closes it after the writer. Several writers,
    /// and readers, may share one context.
    ///
    /// @param out the destination
    /// @param schema the schema to write
    /// @param context the context whose threads append and encode column chunks
    /// @return an open writer
    /// @throws IOException if the destination cannot be opened
    /// @throws UnsupportedOperationException if the schema declares no columns, or has a column
    ///         of an unsupported physical type or a shape the writer cannot produce
    /// @throws IllegalArgumentException if the schema has a shape the format does not allow, such
    ///         as a `MAP` whose key is not `REQUIRED`, or a column the writer cannot write: a `FIXED_LEN_BYTE_ARRAY` without a positive length, or an annotation
    ///         its physical type cannot carry or no value can be written for
    /// @throws NullPointerException if `context` is `null`
    /// @throws IllegalArgumentException if `context` is not one [HardwoodContext#create()],
    ///         [HardwoodContext#create(int)] or [HardwoodContext#builder()] made
    public static ParquetFileWriter create(OutputFile out, FileSchema schema, HardwoodContext context)
            throws IOException {
        return create(out, schema, context, WriterConfig.defaults());
    }

    /// Opens a writer that appends and encodes column chunks on the thread pool of `context`,
    /// writing the leading magic bytes.
    ///
    /// The caller keeps ownership of `context` and closes it after the writer. Several writers,
    /// and readers, may share one context.
    ///
    /// @param out the destination
    /// @param schema the schema to write
    /// @param context the context whose threads append and encode column chunks
    /// @param config the writer configuration
    /// @return an open writer
    /// @throws IOException if the destination cannot be opened
    /// @throws UnsupportedOperationException if the schema declares no columns, or has a column
    ///         of an unsupported physical type or a shape the writer cannot produce, or the
    ///         configured codec's library is missing
    /// @throws IllegalArgumentException if the schema has a shape the format does not allow, such
    ///         as a `MAP` whose key is not `REQUIRED`, or a column the writer cannot write: a `FIXED_LEN_BYTE_ARRAY` without a positive length, or an annotation
    ///         its physical type cannot carry or no value can be written for; or an encoding
    ///         policy names a column the schema does not have, or one its physical type cannot carry;
    ///         or a Bloom filter names a column the schema does not have, or a `BOOLEAN` column
    /// @throws NullPointerException if `context` is `null`
    /// @throws IllegalArgumentException if `context` is not one [HardwoodContext#create()],
    ///         [HardwoodContext#create(int)] or [HardwoodContext#builder()] made
    public static ParquetFileWriter create(OutputFile out, FileSchema schema, HardwoodContext context,
            WriterConfig config) throws IOException {
        HardwoodContextImpl impl = HardwoodContextImpl.of(context);
        return create(out, schema, config, impl, () -> new CompressorFactory().getCompressor(config.compression().codec(), config.compression().level()));
    }

    /// Opens a writer over a caller-supplied compressor.
    ///
    /// Package-private, and the only reason it exists is that a codec failure is otherwise
    /// unreachable: every [Compressor] this writer can be configured with succeeds on an
    /// in-memory buffer, so the tests that assert a failed compression is reported as the
    /// [IOException] `writeBatch`, `writeRow` and `close` declare need to supply one that does
    /// not. Not a configuration a caller has any use for.
    static ParquetFileWriter create(OutputFile out, FileSchema schema, WriterConfig config,
            Compressor compressor) throws IOException {
        return create(out, schema, config, null, () -> compressor);
    }

    /// Opens a writer over a caller-supplied compressor and `context`, for the tests of a codec
    /// failing on a pool thread.
    static ParquetFileWriter create(OutputFile out, FileSchema schema, HardwoodContext context,
            WriterConfig config, Compressor compressor) throws IOException {
        return create(out, schema, config, HardwoodContextImpl.of(context), () -> compressor);
    }

    /// Resolves the compressor through a supplier rather than taking one, so the codec and its
    /// library are still checked at the point in the order below where they always were —
    /// after the schema and the encoding policies, so a file that fails on two counts reports
    /// the same one it always did.
    ///
    /// @param context the caller's context, or `null` for the writer to create its own
    private static ParquetFileWriter create(OutputFile out, FileSchema schema, WriterConfig config,
            HardwoodContextImpl context, Supplier<Compressor> compressors) throws IOException {
        // Everything this schema and configuration decide is settled before the output is
        // touched, so a file the writer cannot honour is never begun: the columns' physical
        // types, the schema's shape, the encoding policies, Bloom filters and sorting columns
        // against the schema's columns, then the codec and its library.
        for (int c = 0; c < schema.getColumnCount(); c++) {
            ColumnSchema column = schema.getColumn(c);
            if (!isSupportedType(column.type())) {
                throw new UnsupportedOperationException(
                        "Writer does not support " + column.type() + " columns yet; column "
                                + column.name() + " is " + column.type());
            }
            // A schema from FileSchema.Builder has passed this where each leaf was declared; one
            // from fromSchemaElements has not.
            LogicalTypeValidator.validateLeaf(column.name(), column.type(), column.repetitionType(),
                    column.typeLength(), column.logicalType());
        }
        // Settled here rather than by whichever view meets it first, so one unproducible shape
        // is one rejection, at one moment, with one wording.
        WriterSchemaShape.validate(schema);
        ColumnEncoding[] encodings = resolveEncodings(schema, config);
        double[] bloomFilterFpps = resolveBloomFilters(schema, config);
        List<SortingColumnIndex> sortingColumns = resolveSortingColumns(schema, config);
        Compressor compressor = compressors.get();
        out.create();
        try {
            out.write(ByteBuffer.wrap(MAGIC));
            return new ParquetFileWriter(out, schema, config, context, compressor, encodings, bloomFilterFpps,
                    sortingColumns);
        }
        catch (Throwable t) {
            // The destination is open and holds no valid file. Discard it rather than leaving
            // the temporary artefact a local OutputFile streams into orphaned at the target.
            discardAfter(t, out);
            throw t;
        }
    }

    /// Discards `out` after `failure`, which the caller rethrows. Whatever the discard throws is
    /// added to it as suppressed.
    private static void discardAfter(Throwable failure, OutputFile out) {
        try {
            out.discard();
        }
        catch (Throwable t) {
            Failures.addSuppressed(failure, t);
        }
    }

    /// Resolves each leaf column's encoding policy, rejecting a configuration this schema cannot
    /// carry.
    ///
    /// Two things are rejected, and neither could be reported later: a path naming no leaf column
    /// is a typo whose only other effect would be to write the file in an encoding the caller did
    /// not ask for, and a policy illegal for a column's physical type has no honest resolution —
    /// quietly writing that column some other way is the silent divergence this check exists to
    /// prevent. The file-wide default is held to the same rule as an override, so a default no
    /// column of the schema can carry fails rather than applying to none of them.
    private static ColumnEncoding[] resolveEncodings(FileSchema schema, WriterConfig config) {
        Map<String, ColumnEncoding> overrides = config.columnEncodings();
        requireLeafColumns(schema, "Encoding", overrides.keySet());

        ColumnEncoding[] encodings = new ColumnEncoding[schema.getColumnCount()];
        for (int c = 0; c < schema.getColumnCount(); c++) {
            ColumnSchema column = schema.getColumn(c);
            // Keyed on the dotted path rather than the leaf name: a schema may repeat a name at
            // several depths, and only the path identifies one leaf.
            String path = column.fieldPath().toString();
            ColumnEncoding encoding = config.encodingFor(path);
            if (!encoding.supports(column.type())) {
                throw new IllegalArgumentException("Encoding " + encoding + " cannot be written for column '"
                        + path + "', which is " + column.type()
                        + (overrides.containsKey(path)
                                ? ". Choose an encoding that column's type can carry."
                                : ". It is the file-wide default; set a per-column encoding instead."));
            }
            encodings[c] = encoding;
        }
        return encodings;
    }

    /// Resolves each leaf column's Bloom filter false-positive probability, `0` for a column
    /// without one, rejecting a configuration this schema cannot carry: a path naming no leaf
    /// column, and a `BOOLEAN` column, whose two values its statistics already tell apart.
    private static double[] resolveBloomFilters(FileSchema schema, WriterConfig config) {
        Map<String, Double> bloomFilters = config.bloomFilters();
        requireLeafColumns(schema, "Bloom filter", bloomFilters.keySet());
        double[] fpps = new double[schema.getColumnCount()];
        for (int c = 0; c < schema.getColumnCount(); c++) {
            ColumnSchema column = schema.getColumn(c);
            Double fpp = bloomFilters.get(column.fieldPath().toString());
            if (fpp == null) {
                continue;
            }
            if (column.type() == PhysicalType.BOOLEAN) {
                throw new IllegalArgumentException("Bloom filter configured for column '" + column.fieldPath()
                        + "', which is BOOLEAN. A Bloom filter can be written for any other type.");
            }
            fpps[c] = fpp;
        }
        return fpps;
    }

    /// Resolves the declared sorting columns to the leaf columns they name, rejecting a column
    /// that cannot carry a sort order: one naming no leaf column, one that repeats, having no
    /// single value per row to sort by, and one whose type defines no order of its values.
    private static List<SortingColumnIndex> resolveSortingColumns(FileSchema schema, WriterConfig config) {
        List<SortingColumn> declared = config.sortingColumns();
        Set<String> paths = new LinkedHashSet<>();
        for (SortingColumn column : declared) {
            paths.add(column.columnPath());
        }
        requireLeafColumns(schema, "Sorting column", paths);
        List<SortingColumnIndex> resolved = new ArrayList<>(declared.size());
        for (SortingColumn sortingColumn : declared) {
            ColumnSchema column = schema.getColumn(sortingColumn.columnPath());
            if (column.maxRepetitionLevel() > 0) {
                throw new IllegalArgumentException("Sorting column '" + sortingColumn.columnPath()
                        + "' is repeated or inside a list or map; a sorting column holds one value per row.");
            }
            if (!AnnotationKind.namesAnOrder(column.logicalType())) {
                throw new IllegalArgumentException("Sorting column '" + sortingColumn.columnPath() + "' is "
                        + column.logicalType() + ", whose values have no defined order.");
            }
            resolved.add(new SortingColumnIndex(column.columnIndex(), sortingColumn.descending(),
                    sortingColumn.nullsFirst()));
        }
        return List.copyOf(resolved);
    }

    /// Rejects a configured path that names no leaf column of `schema`: a typo whose only other
    /// effect would be to write the file without what the caller asked for. Also rejects a path
    /// that is the path of more than one field, which a field name containing a dot allows.
    ///
    /// @param setting what was configured for the paths, which opens the message
    private static void requireLeafColumns(FileSchema schema, String setting, Set<String> paths) {
        if (paths.isEmpty()) {
            return;
        }
        Set<String> leafPaths = new LinkedHashSet<>();
        for (int c = 0; c < schema.getColumnCount(); c++) {
            leafPaths.add(schema.getColumn(c).fieldPath().toString());
        }
        for (String path : paths) {
            if (!leafPaths.contains(path)) {
                throw new IllegalArgumentException(setting + " configured for column '" + path
                        + "', which the schema does not have. Its leaf columns are: " + leafPaths);
            }
            // Throws for a path the fields of several columns, or a column and a group, join to.
            schema.getColumn(path);
        }
    }

    /// Stamps one application-defined key-value pair onto the file footer, replacing any value
    /// already held for that key.
    ///
    /// The footer's `key_value_metadata` is where the ecosystem records what a schema alone
    /// does not carry — `ARROW:schema`, `pandas`, Spark's
    /// `org.apache.spark.sql.parquet.row.metadata`, and the table-format stamps. Parquet itself
    /// does not interpret these entries, and nothing here validates them beyond requiring a key.
    ///
    /// Callable until [#close()], so a value the caller knows only once the data is written — a
    /// row count, a digest over what was produced — can still be stated.
    ///
    /// @param key the entry's key
    /// @param value the entry's value, or `null` to write a key carrying no value, which the
    ///        format allows and which is how a key read from such a file is written back
    /// @throws NullPointerException if `key` is `null`
    /// @throws IllegalStateException if the writer is closed
    public void keyValueMetadata(String key, String value) {
        ensureOpen();
        if (key == null) {
            throw new NullPointerException("Metadata key must not be null");
        }
        keyValueMetadata.put(key, value);
    }

    /// Stamps every entry of `metadata` onto the file footer, replacing any value already held
    /// for a key it names and leaving the rest in place.
    ///
    /// Passing the map a reader returns from `FileMetaData.keyValueMetadata()` reproduces that
    /// file's application metadata, entries carrying no value included.
    ///
    /// @param metadata the entries to add
    /// @throws NullPointerException if `metadata` is `null` or holds a `null` key
    /// @throws IllegalStateException if the writer is closed
    /// @see #keyValueMetadata(String, String)
    public void keyValueMetadata(Map<String, String> metadata) {
        ensureOpen();
        if (metadata == null) {
            throw new NullPointerException("Metadata must not be null");
        }
        for (Map.Entry<String, String> entry : metadata.entrySet()) {
            if (entry.getKey() == null) {
                throw new NullPointerException("Metadata key must not be null");
            }
        }
        keyValueMetadata.putAll(metadata);
    }

    /// Replaces the footer's `created_by` identifier, which defaults to [#DEFAULT_CREATED_BY].
    ///
    /// Readers that key compatibility workarounds off this field expect the
    /// `<app> version <version> (build <hash>)` shape; a bare application name is rejected by
    /// some of them.
    ///
    /// @param createdBy the identifier to write
    /// @throws NullPointerException if `createdBy` is `null`
    /// @throws IllegalStateException if the writer is closed
    public void createdBy(String createdBy) {
        ensureOpen();
        if (createdBy == null) {
            throw new NullPointerException("createdBy must not be null");
        }
        this.createdBy = createdBy;
    }

    /// Returns the column-oriented view over this file: a batch-shaped API for callers that
    /// hold columns rather than records. It takes an aligned slice of typed arrays through
    /// [ColumnBatch], shreds it, and pages it into the file.
    ///
    /// The file writer keeps ownership: the returned view is not closeable, and the row group
    /// it has buffered is written by [#close()]. The same instance is returned on every call.
    ///
    /// **This API is [Experimental]:** the shape may change in future releases.
    ///
    /// @return the column-oriented view over this file
    /// @throws IllegalStateException if the writer is closed, or [#rowWriter()] has already
    ///         been used on this file
    @Experimental
    public ColumnWriter columnWriter() {
        ensureOpen();
        latch(Mode.BATCH);
        if (columnWriter == null) {
            columnWriter = new ColumnWriter(this);
        }
        return columnWriter;
    }

    /// Returns the row-oriented view over this file: a record-shaped API for callers that
    /// hold records rather than columns. It stages records into batches and submits them
    /// through [ColumnWriter#writeBatch], so the file it produces is the one the columnar API
    /// produces for the same data.
    ///
    /// The file writer keeps ownership: the returned view is not closeable, and its pending
    /// records are written by [#close()]. The same instance is returned on every call.
    ///
    /// @return the row-oriented view over this file
    /// @throws IllegalStateException if the writer is closed, or [#columnWriter()] has already
    ///         been used on this file
    /// @throws UnsupportedOperationException if the schema has a shape the writer cannot
    ///         produce record by record
    public RowWriter rowWriter() {
        ensureOpen();
        latch(Mode.ROW);
        if (rowWriter == null) {
            rowWriter = new RowWriter(this, schema, config);
        }
        return rowWriter;
    }

    /// Latches the file to one of the two write APIs, rejecting the other from then on.
    private void latch(Mode wanted) {
        if (mode == Mode.UNSET) {
            mode = wanted;
        }
        else if (mode != wanted) {
            throw new IllegalStateException("This file is already being written through "
                    + (mode == Mode.BATCH ? "columnWriter()" : "rowWriter()")
                    + "; a file is written through one of the two, not both");
        }
    }

    /// Closes the open row group and starts a new one, so the records written next go into a row
    /// group of their own.
    ///
    /// The row-group targets in [WriterConfig] still cut row groups on their own; this is an
    /// additional cut, for a boundary only the caller can see — a change of sort key or partition
    /// value, or the end of an upstream batch. A row group closed this way is written exactly as
    /// one a target closes after the same records.
    ///
    /// With nothing written since the last row group was closed, the call does nothing, so it can
    /// be made at every boundary without tracking whether a record fell between two of them. Every
    /// row group adds a column chunk per column to the footer, so a file of row groups much smaller
    /// than the targets carries a larger footer, and a reader opens more column chunks for the same
    /// records.
    ///
    /// Records staged by [#rowWriter()] are submitted first, so they belong to the row group this
    /// call closes. The call is rejected from inside a batch or record filler, where the batch or
    /// record being filled is not yet written. Any exception fails the writer, as it does from a
    /// write.
    ///
    /// @throws IOException if writing the row group fails
    /// @throws IllegalStateException if the writer is closed, a previous write has failed, or a
    ///         batch or record filler is running
    public void endRowGroup() throws IOException {
        ensureWritable();
        requireNoActiveFiller("endRowGroup()");
        try {
            closeRowGroup();
        }
        catch (Throwable t) {
            markFailed();
            throw t;
        }
    }

    /// Submits the row layer's staged records and writes the buffered row group out.
    private void closeRowGroup() throws IOException {
        if (rowWriter != null) {
            rowWriter.flushPending();
        }
        flushRowGroup();
    }

    /// Writes one batch without latching the write mode, so both views can submit through it:
    /// [ColumnWriter] the batch its caller filled, [RowWriter] the batches it stages. Any
    /// exception fails the writer, so a caller that lets it propagate out of a
    /// try-with-resources block never publishes the batches written before it.
    void writeStagedBatch(Consumer<ColumnBatch> filler) throws IOException {
        try {
            ColumnBatch batch = new ColumnBatch(paths, ranges, vectorLengths);
            runFiller(filler, batch);
            ColumnSource[] sources = batch.completedSources();
            shredder.bind(sources, batch.validities(), batch.structValidities(),
                    batch.listValidities(), batch.listOffsets(), batch.denseVectors());
            batch.markConsumed();
            current.append(shredder, sources, parallelAppend(), this::flushRowGroup);
        }
        catch (Throwable t) {
            markFailed();
            throw t;
        }
    }

    /// Runs a caller's filler, during which [#endRowGroup()], [#close()] and [#abort()] are
    /// rejected: the write goes on once the filler returns, with a record or batch that the first
    /// two would have cut off from its rows, and on a writer the last two would have closed.
    <T> void runFiller(Consumer<T> filler, T target) {
        activeFillers++;
        try {
            filler.accept(target);
        }
        finally {
            activeFillers--;
        }
    }

    private void requireNoActiveFiller(String call) {
        if (activeFillers != 0) {
            throw new IllegalStateException(call + " was called while a batch or record is being filled; "
                    + "call it between writes");
        }
    }

    /// Fails the writer on an exception out of a write call. A writer fails only while open.
    void markFailed() {
        if (state == State.OPEN) {
            state = State.FAILED;
        }
    }

    /// Finishes the file: writes the row group still buffered and the footer, and publishes the
    /// file at the destination.
    ///
    /// If a write has thrown, the output is discarded instead, leaving nothing at the
    /// destination. A failure while finishing or publishing the file discards the output as
    /// well, and a failure to discard it is attached to the thrown exception as suppressed.
    /// The same holds for a write that fails at the destination, which discards the output at once.
    /// Does nothing if the writer is already closed or aborted.
    ///
    /// @throws IOException if the file cannot be finished or published, or a discarded output
    ///         cannot be released
    /// @throws IllegalStateException if called from inside a batch or record filler
    @Override
    public void close() throws IOException {
        requireNoActiveFiller("close()");
        if (state == State.FAILED) {
            abort();
            return;
        }
        if (state == State.CLOSED) {
            return;
        }
        state = State.CLOSED;
        try {
            FileMetaData metaData;
            try {
                closeRowGroup();
                metaData = writeFooter();
            }
            catch (Throwable t) {
                // The footer is incomplete, so the file is not valid. Discard it rather than
                // letting out.close() publish a truncated file.
                discardAfter(t, out);
                throw t;
            }
            out.close();
            writtenMetaData = metaData;
        }
        finally {
            releaseContext();
        }
    }

    /// Returns the metadata [#close()] wrote to the file's footer: the row count, the row groups
    /// with their column chunks' sizes, offsets and statistics, the schema and the key-value
    /// metadata, as [ParquetFileReader#getFileMetaData()] returns them when the file is read.
    ///
    /// @return the written footer
    /// @throws IllegalStateException if `close()` has not published the file: before it was
    ///         called, and after a failed write, a failed `close()` or [#abort()]
    public FileMetaData getFileMetaData() {
        if (writtenMetaData == null) {
            throw new IllegalStateException("The file metadata is available once close() has published the file");
        }
        return writtenMetaData;
    }

    /// Discards the output without publishing a file, leaving nothing at the destination, and
    /// closes the writer.
    ///
    /// For a failure the writer does not see, such as one in the code producing the data:
    ///
    /// ```java
    /// try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
    ///     try {
    ///         produce(writer);
    ///     }
    ///     catch (Exception e) {
    ///         try {
    ///             writer.abort();
    ///         }
    ///         catch (IOException discardFailure) {
    ///             e.addSuppressed(discardFailure);
    ///         }
    ///         throw e;
    ///     }
    /// }
    /// ```
    ///
    /// A failure of a write needs no call: `close()` discards the output of a writer whose write
    /// has thrown. Does nothing if the writer is already closed or aborted, so a file `close()`
    /// has published stays published.
    ///
    /// From inside a batch or record filler the call is rejected and fails the writer, so that
    /// [#close()] discards the output. To abandon the file from a filler, throw from it.
    ///
    /// @throws IOException if the discarded output cannot be released, for example an upload
    ///         that cannot be cancelled
    /// @throws IllegalStateException if called from inside a batch or record filler
    public void abort() throws IOException {
        if (state == State.CLOSED) {
            return;
        }
        // Before the check: a filler may swallow the rejection, and the file is given up all the same.
        markFailed();
        requireNoActiveFiller("abort()");
        state = State.CLOSED;
        try {
            out.discard();
        }
        finally {
            releaseContext();
        }
    }

    /// Sends the append workers away and closes the context the writer created for itself, if it
    /// did.
    private void releaseContext() {
        if (parallelAppend != null) {
            parallelAppend.retire();
        }
        if (ownsContext && context != null) {
            context.close();
        }
    }

    /// Writes the buffered row group out.
    private void flushRowGroup() throws IOException {
        if (current.isEmpty()) {
            return;
        }
        if (parallelAppend != null) {
            // The flush's encoding tasks need the pool threads append workers wait on.
            parallelAppend.retire();
        }
        requireOpenContext();
        // The calling thread encodes too, so a pool thread per column beyond the first is the most
        // that can be busy with chunks; compressing the pages of the chunks still being encoded, the
        // whole pool can be. A context without a pool leaves it to the caller.
        int chunkWorkers = schema.getColumnCount() - 1;
        HardwoodContextImpl pool = chunkWorkers == 0 && !handsOffPages ? null : encodingContext();
        RowGroupBuffer.FlushedRowGroup rowGroup;
        if (pool == null || !pool.hasPool()) {
            rowGroup = current.flushTo(out, null, 0, null);
        }
        else {
            rowGroup = handsOffPages
                    ? current.flushTo(out, pool.executor(), pool.threads(), pool::queuedTasks)
                    : current.flushTo(out, pool.executor(), Math.min(pool.threads(), chunkWorkers), null);
        }
        rowGroups.add(rowGroup);
        numRows += rowGroup.rowGroup().numRows();
        current.reset();
    }

    /// The workers that append each slice of a batch beside the caller, or `null` where the caller
    /// appends alone ([#appendsInParallel]), as it does on a context without a pool.
    private ParallelAppend parallelAppend() {
        if (!appendsInParallel) {
            return null;
        }
        requireOpenContext();
        if (parallelAppend == null) {
            HardwoodContextImpl pool = encodingContext();
            if (!pool.hasPool()) {
                return null;
            }
            // The calling thread appends a column too, so a pool thread per column beyond the
            // first is the most that can be busy.
            parallelAppend = new ParallelAppend(schema.getColumnCount(), pool.executor(),
                    Math.min(pool.threads(), schema.getColumnCount() - 1));
        }
        return parallelAppend;
    }

    private void requireOpenContext() {
        if (context != null && context.isClosed()) {
            throw new IllegalStateException(
                    "The HardwoodContext this writer encodes on is closed; close the writer before its context");
        }
    }

    /// The context whose pool appends and encodes column chunks, created on first use where the
    /// caller gave none.
    private HardwoodContextImpl encodingContext() {
        if (context == null) {
            context = HardwoodContextImpl.create();
        }
        return context;
    }

    /// One `ColumnOrder` per leaf column, in schema order. The format requires the list wherever
    /// `Statistics` bounds are written, without which their meaning is undefined.
    ///
    /// Every column declares the type-defined order — the one every statistics collector
    /// computes in, floats included: their NaN exclusion and signed-zero normalization are the
    /// type-defined convention. The IEEE 754 total order requires exact zero bounds and the
    /// smallest and largest `NaN` as the bounds of an all-`NaN` chunk, neither of which the
    /// collectors record.
    private List<ColumnOrder> columnOrders() {
        return Collections.nCopies(schema.getColumnCount(), ColumnOrder.TYPE_DEFINED_ORDER);
    }

    /// Writes every column chunk's Bloom filter after the last row group, row group by row group
    /// in schema order, and returns where each one starts and how long it is, header included,
    /// with a length of `0` for a chunk without one. Kept together, a reader fetches the filters
    /// of many row groups in one range.
    private BloomFilterLocations writeBloomFilters() throws IOException {
        long[][] offsets = new long[rowGroups.size()][schema.getColumnCount()];
        int[][] lengths = new int[rowGroups.size()][schema.getColumnCount()];
        for (int r = 0; r < rowGroups.size(); r++) {
            List<byte[]> filters = rowGroups.get(r).bloomFilters();
            for (int c = 0; c < filters.size(); c++) {
                byte[] bitset = filters.get(c);
                if (bitset != null) {
                    ThriftCompactWriter header = new ThriftCompactWriter();
                    BloomFilterHeaderWriter.write(header, bitset.length);
                    offsets[r][c] = out.position();
                    int headerLength = writeIndex(header);
                    out.write(ByteBuffer.wrap(bitset));
                    lengths[r][c] = Math.addExact(headerLength, bitset.length);
                }
            }
        }
        return new BloomFilterLocations(offsets, lengths);
    }

    /// Where each column chunk's Bloom filter was written, indexed by row group and column; a
    /// length of `0` marks a chunk without one.
    private record BloomFilterLocations(long[][] offsets, int[][] lengths) {
    }

    /// Writes every column chunk's page index after the Bloom filters, every `ColumnIndex` first
    /// and every `OffsetIndex` after them, and returns the row groups with their chunks pointing
    /// at it and at their Bloom filters. Kept together, a reader fetches the index of many row
    /// groups in one range.
    ///
    /// @param bloomFilters where each chunk's Bloom filter was written
    private List<RowGroup> writePageIndex(BloomFilterLocations bloomFilters) throws IOException {
        int columns = schema.getColumnCount();
        long[][] columnIndexOffsets = new long[rowGroups.size()][columns];
        int[][] columnIndexLengths = new int[rowGroups.size()][columns];
        for (int r = 0; r < rowGroups.size(); r++) {
            List<ColumnIndex> indexes = rowGroups.get(r).columnIndexes();
            for (int c = 0; c < columns; c++) {
                ColumnIndex index = indexes.get(c);
                if (index != null) {
                    ThriftCompactWriter writer = new ThriftCompactWriter();
                    ColumnIndexWriter.write(writer, index);
                    columnIndexOffsets[r][c] = out.position();
                    columnIndexLengths[r][c] = writeIndex(writer);
                }
            }
        }
        List<RowGroup> written = new ArrayList<>(rowGroups.size());
        for (int r = 0; r < rowGroups.size(); r++) {
            RowGroupBuffer.FlushedRowGroup rowGroup = rowGroups.get(r);
            List<ColumnChunk> chunks = new ArrayList<>(columns);
            for (int c = 0; c < columns; c++) {
                ThriftCompactWriter writer = new ThriftCompactWriter();
                OffsetIndexWriter.write(writer, rowGroup.offsetIndexes().get(c));
                long offsetIndexOffset = out.position();
                int offsetIndexLength = writeIndex(writer);
                ColumnChunk chunk = rowGroup.rowGroup().columns().get(c);
                boolean hasColumnIndex = rowGroup.columnIndexes().get(c) != null;
                ColumnMetaData metaData = withBloomFilter(chunk.metaData(), bloomFilters.offsets()[r][c],
                        bloomFilters.lengths()[r][c]);
                chunks.add(new ColumnChunk(metaData, offsetIndexOffset, offsetIndexLength,
                        hasColumnIndex ? columnIndexOffsets[r][c] : null,
                        hasColumnIndex ? columnIndexLengths[r][c] : null, chunk.filePath()));
            }
            written.add(new RowGroup(chunks, rowGroup.rowGroup().totalByteSize(), rowGroup.rowGroup().numRows()));
        }
        return written;
    }

    /// `metaData` pointing at the chunk's Bloom filter, or unchanged where `length` is `0`, the
    /// chunk having none.
    private static ColumnMetaData withBloomFilter(ColumnMetaData metaData, long offset, int length) {
        if (length == 0) {
            return metaData;
        }
        return new ColumnMetaData(metaData.type(), metaData.encodings(), metaData.pathInSchema(), metaData.codec(),
                metaData.numValues(), metaData.totalUncompressedSize(), metaData.totalCompressedSize(),
                metaData.keyValueMetadata(), metaData.dataPageOffset(), metaData.dictionaryPageOffset(),
                metaData.statistics(), metaData.geospatialStatistics(), offset, length,
                metaData.encodingStats(), metaData.sizeStatistics());
    }

    private int writeIndex(ThriftCompactWriter writer) throws IOException {
        byte[] bytes = writer.toByteArray();
        out.write(ByteBuffer.wrap(bytes));
        return bytes.length;
    }

    private FileMetaData writeFooter() throws IOException {
        List<RowGroup> written = writePageIndex(writeBloomFilters());
        FileMetaData metaData = new FileMetaData(
                FORMAT_VERSION,
                SchemaElements.fromSchema(schema),
                numRows,
                List.copyOf(written),
                Collections.unmodifiableMap(new LinkedHashMap<>(keyValueMetadata)),
                createdBy,
                columnOrders());

        ThriftCompactWriter footer = new ThriftCompactWriter();
        FileMetaDataWriter.write(footer, metaData, sortingColumns);
        byte[] footerBytes = footer.toByteArray();

        out.write(ByteBuffer.wrap(footerBytes));
        out.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(footerBytes.length).flip());
        out.write(ByteBuffer.wrap(MAGIC));
        return metaData;
    }

    /// Assembles this build's `created_by` identifier from [BuildInfo].
    private static String defaultCreatedBy() {
        return "hardwood version " + BuildInfo.version() + " (build " + BuildInfo.revisionWithDirtyMark() + ")";
    }

    /// Whether the writer supports producing a column of this physical type.
    private static boolean isSupportedType(PhysicalType type) {
        return switch (type) {
            case BOOLEAN, INT32, INT64, FLOAT, DOUBLE, BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> true;
            case INT96 -> false;
        };
    }

    void ensureOpen() {
        if (state == State.CLOSED) {
            throw new IllegalStateException("Writer is closed");
        }
    }

    /// Rejects a write on a closed writer, or on one whose write has thrown. The metadata setters
    /// check only [#ensureOpen()]: a footer value set after a failure changes nothing, since no
    /// footer is written.
    void ensureWritable() {
        ensureOpen();
        if (state == State.FAILED) {
            throw new IllegalStateException("A previous write failed; the writer accepts no more data");
        }
    }
}
