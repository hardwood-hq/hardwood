/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.source.reader.SourceReaderOptions;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.CheckpointedPosition;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.Experimental;
import dev.hardwood.flink.internal.FieldReader;
import dev.hardwood.flink.internal.Filter;
import dev.hardwood.flink.internal.SplitReader;
import dev.hardwood.reader.FilterPredicate;

/// A Flink [BulkFormat] reading Parquet files into [RowData] with Hardwood.
///
/// The row type selects the file's top-level fields by name; a field the file does not have
/// reads as null. A split of a file reads the row groups whose midpoint lies in the split's
/// byte range.
///
/// ```java
/// RowType rowType = RowType.of(new LogicalType[]{ new BigIntType(), new VarCharType() }, new String[]{ "id", "name" });
/// HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).build();
/// FileSource<RowData> source = FileSource.forBulkFileFormat(format, new Path("/data/events.parquet")).build();
/// ```
@Experimental
public final class HardwoodParquetInputFormat implements BulkFormat<RowData, FileSourceSplit> {

    private static final long serialVersionUID = 1L;

    private final RowType rowType;
    private final TypeInformation<RowData> producedType;
    private final int batchSize;
    private final boolean utcTimezone;
    private final List<Filter> filters;
    private final FilterPredicate filter;

    private HardwoodParquetInputFormat(Builder builder) {
        this.rowType = builder.rowType;
        this.producedType = builder.producedType;
        this.batchSize = builder.batchSize;
        this.utcTimezone = builder.utcTimezone;
        this.filters = builder.filters;
        this.filter = builder.filter;
    }

    /// Starts building a format producing rows of `rowType`, described to Flink by `producedType`.
    ///
    /// @throws UnsupportedOperationException if `rowType` has a field of a type the format does not read
    public static Builder builder(RowType rowType, TypeInformation<RowData> producedType) {
        Objects.requireNonNull(rowType, "rowType");
        Objects.requireNonNull(producedType, "producedType");
        for (RowType.RowField field : rowType.getFields()) {
            FieldReader.checkSupported(field.getType());
        }
        return new Builder(rowType, producedType);
    }

    @Override
    public Reader<RowData> createReader(Configuration config, FileSourceSplit split) throws IOException {
        return SplitReader.open(split, rowType, filters, filter, batchSize, utcTimezone, poolSize(config), 0);
    }

    @Override
    public Reader<RowData> restoreReader(Configuration config, FileSourceSplit split) throws IOException {
        CheckpointedPosition position = split.getReaderPosition()
                .orElseThrow(() -> new IllegalArgumentException("Split " + split.splitId() + " has no reader position"));
        if (position.getOffset() != CheckpointedPosition.NO_OFFSET) {
            throw new IllegalArgumentException("Split " + split.splitId() + " has a reader position with an offset: " + position);
        }
        return SplitReader.open(split, rowType, filters, filter, batchSize, utcTimezone, poolSize(config),
                position.getRecordsAfterOffset());
    }

    private static int poolSize(Configuration config) {
        return config.get(SourceReaderOptions.ELEMENT_QUEUE_CAPACITY);
    }

    @Override
    public boolean isSplittable() {
        return true;
    }

    @Override
    public TypeInformation<RowData> getProducedType() {
        return producedType;
    }

    /// Builder for a [HardwoodParquetInputFormat].
    public static final class Builder {

        private final RowType rowType;
        private final TypeInformation<RowData> producedType;
        private int batchSize = 2048;
        private boolean utcTimezone;
        private List<Filter> filters = List.of();
        private FilterPredicate filter;

        private Builder(RowType rowType, TypeInformation<RowData> producedType) {
            this.rowType = rowType;
            this.producedType = producedType;
        }

        /// Sets the number of rows per batch the reader emits. Defaults to 2048.
        ///
        /// @throws IllegalArgumentException if `batchSize` is not positive
        public Builder batchSize(int batchSize) {
            if (batchSize <= 0) {
                throw new IllegalArgumentException("batchSize must be positive: " + batchSize);
            }
            this.batchSize = batchSize;
            return this;
        }

        /// Sets whether timestamps convert between epoch time and `LocalDateTime` in UTC (`true`)
        /// or in the JVM's time zone (`false`, the default).
        public Builder utcTimezone(boolean utcTimezone) {
            this.utcTimezone = utcTimezone;
            return this;
        }

        /// Sets the filter of the rows to read: the source returns exactly the rows a Hardwood reader
        /// returns under `filter`. Replaces a filter set before. By default, every row is returned.
        ///
        /// Column names and literals are those of the file, whatever the row type and
        /// [#utcTimezone(boolean)]; a column need not be in the row type. Reading a file without one
        /// of the columns fails.
        ///
        /// @throws NullPointerException if `filter` is `null`
        public Builder filter(FilterPredicate filter) {
            this.filter = Objects.requireNonNull(filter, "filter");
            return this;
        }

        /// Sets the filters the read may skip rows by, which the table factory receives from
        /// Flink. A row they do not match may still be returned.
        Builder filters(List<Filter> filters) {
            this.filters = List.copyOf(filters);
            return this;
        }

        /// Builds the format.
        public HardwoodParquetInputFormat build() {
            return new HardwoodParquetInputFormat(this);
        }
    }
}
