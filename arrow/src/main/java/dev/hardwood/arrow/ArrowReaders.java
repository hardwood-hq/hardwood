/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.arrow;

import java.io.IOException;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.types.pojo.Schema;

import dev.hardwood.Experimental;
import dev.hardwood.arrow.internal.ArrowPlan;
import dev.hardwood.arrow.internal.ArrowSchemaConverter;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.schema.ColumnProjection;

/// Factory for converting Parquet schemas to Arrow and creating [ArrowBatchReader] instances from
/// a [ParquetFileReader].
///
/// [#schema(ParquetFileReader)] and [#schema(ParquetFileReader, ColumnProjection)] convert the
/// schema without starting column workers or requiring a [BufferAllocator];
/// [#batchReader(ParquetFileReader, BufferAllocator)] reads every column;
/// [#buildBatchReader(ParquetFileReader, BufferAllocator)] returns a builder for projection,
/// filtering, row selection (`head`/`skip`), and batch size.
///
/// **This API is [Experimental]:** it may change in future releases without prior deprecation.
@Experimental
public final class ArrowReaders {

    private ArrowReaders() {
    }

    /// Convert every column of `reader`'s schema to an Arrow [Schema] without starting column
    /// workers or allocating buffers.
    ///
    /// @throws IllegalArgumentException if `reader` is `null`
    /// @throws dev.hardwood.reader.ParquetReadException if a projected column or group is
    ///         malformed (e.g. a `FIXED_LEN_BYTE_ARRAY` without a type length, a `LIST` without an
    ///         element, or a `MAP` with a non-`REQUIRED` key)
    /// @throws UnsupportedOperationException if a projected column or group has no Arrow mapping
    public static Schema schema(ParquetFileReader reader) {
        return schema(reader, ColumnProjection.all());
    }

    /// Convert the projected columns of `reader`'s schema to an Arrow [Schema] without starting
    /// column workers or allocating buffers.
    ///
    /// @throws IllegalArgumentException if `reader` or `projection` is `null`, or if a projected
    ///         column name is not found in the schema
    /// @throws dev.hardwood.reader.ParquetReadException if a projected column or group is
    ///         malformed
    /// @throws UnsupportedOperationException if a projected column or group has no Arrow mapping
    ///         (including a partial `MAP` projection)
    public static Schema schema(ParquetFileReader reader, ColumnProjection projection) {
        if (reader == null) {
            throw new IllegalArgumentException("reader must not be null");
        }
        if (projection == null) {
            throw new IllegalArgumentException("projection must not be null");
        }
        return ArrowSchemaConverter.plan(reader.getFileSchema(), reader.getFileMetaData().keyValueMetadata(),
                projection).schema();
    }

    /// Create an [ArrowBatchReader] over every column of the file.
    public static ArrowBatchReader batchReader(ParquetFileReader reader, BufferAllocator allocator)
            throws IOException {
        return buildBatchReader(reader, allocator).build();
    }

    /// Begin configuring an [ArrowBatchReader] with optional projection, filters, row limits, and
    /// batch size.
    public static BatchReaderBuilder buildBatchReader(ParquetFileReader reader, BufferAllocator allocator) {
        return new BatchReaderBuilder(reader, allocator);
    }

    /// Builds an [ArrowBatchReader], mirroring [ParquetFileReader.ColumnReadersBuilder].
    ///
    /// **This API is [Experimental]:** it may change in future releases without prior deprecation.
    @Experimental
    public static final class BatchReaderBuilder {

        private final ParquetFileReader fileReader;
        private final BufferAllocator allocator;
        private ColumnProjection projection = ColumnProjection.all();
        private FilterPredicate filter;
        private RowGroupPredicate rowGroupFilter;
        private int batchSize;
        private long head;
        private long skip;

        private BatchReaderBuilder(ParquetFileReader fileReader, BufferAllocator allocator) {
            if (fileReader == null) {
                throw new IllegalArgumentException("reader must not be null");
            }
            if (allocator == null) {
                throw new IllegalArgumentException("allocator must not be null");
            }
            this.fileReader = fileReader;
            this.allocator = allocator;
        }

        /// Restrict reading to the given columns, in the order they are first named.
        public BatchReaderBuilder projection(ColumnProjection projection) {
            if (projection == null) {
                throw new IllegalArgumentException("projection must not be null");
            }
            this.projection = projection;
            return this;
        }

        /// Apply a row-group / record-level filter predicate.
        public BatchReaderBuilder filter(FilterPredicate filter) {
            this.filter = filter;
            return this;
        }

        /// Apply a row-group selection predicate (e.g. byte-range, for split-aware reading).
        /// Single-file only.
        public BatchReaderBuilder filter(RowGroupPredicate rowGroupFilter) {
            this.rowGroupFilter = rowGroupFilter;
            return this;
        }

        /// Set the maximum number of rows per batch.
        public BatchReaderBuilder batchSize(int batchSize) {
            if (batchSize <= 0) {
                throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
            }
            this.batchSize = batchSize;
            return this;
        }

        /// Limit reading to the first `maxRows` rows, as
        /// [ParquetFileReader.ColumnReadersBuilder#head(long)].
        public BatchReaderBuilder head(long maxRows) {
            if (maxRows <= 0) {
                throw new IllegalArgumentException("head row count must be positive: " + maxRows);
            }
            this.head = maxRows;
            return this;
        }

        /// Skip leading rows before reading, as
        /// [ParquetFileReader.ColumnReadersBuilder#skip(long)].
        public BatchReaderBuilder skip(long skip) {
            if (skip < 0) {
                throw new IllegalArgumentException("skip must be non-negative: " + skip);
            }
            this.skip = skip;
            return this;
        }

        /// Build the configured [ArrowBatchReader], converting and validating the schema before
        /// starting column workers.
        ///
        /// @throws IOException if the underlying column readers could not be opened
        /// @throws IllegalArgumentException if a projected column name is not found in the schema
        /// @throws dev.hardwood.reader.ParquetReadException if a projected column or group is
        ///         malformed (including a malformed `VARIANT` group)
        /// @throws UnsupportedOperationException if a projected column or group has no Arrow mapping
        ///         or is refused by core (e.g. a bare repeated `VARIANT` group or unsupported
        ///         `VARIANT` spec version)
        public ArrowBatchReader build() throws IOException {
            ArrowPlan plan = ArrowSchemaConverter.plan(fileReader.getFileSchema(),
                    fileReader.getFileMetaData().keyValueMetadata(), projection);
            ParquetFileReader.ColumnReadersBuilder underlying = fileReader.buildColumnReaders(projection);
            if (filter != null) {
                underlying.filter(filter);
            }
            if (rowGroupFilter != null) {
                underlying.filter(rowGroupFilter);
            }
            if (batchSize > 0) {
                underlying.batchSize(batchSize);
            }
            if (head > 0) {
                underlying.head(head);
            }
            if (skip > 0) {
                underlying.skip(skip);
            }
            return new ArrowBatchReader(allocator, underlying.build(), plan);
        }
    }
}
