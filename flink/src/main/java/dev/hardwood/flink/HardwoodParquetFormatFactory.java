/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.util.List;
import java.util.Set;
import java.util.TimeZone;

import org.apache.flink.configuration.ConfigOption;
import org.apache.flink.configuration.ConfigOptions;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.table.factories.BulkReaderFormatFactory;
import org.apache.flink.connector.file.table.format.BulkDecodingFormat;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.Projection;
import org.apache.flink.table.connector.format.FileBasedStatisticsReportableInputFormat;
import org.apache.flink.table.connector.format.ProjectableDecodingFormat;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.factories.DynamicTableFactory;
import org.apache.flink.table.plan.stats.TableStats;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.Experimental;
import dev.hardwood.flink.internal.Filter;
import dev.hardwood.flink.internal.FilterExpressions;
import dev.hardwood.flink.internal.TableStatistics;

/// The Flink table format `hardwood-parquet`: reads Parquet files with Hardwood in the
/// filesystem connector.
///
/// ```sql
/// CREATE TABLE events (id BIGINT, name STRING) WITH (
///   'connector' = 'filesystem',
///   'path' = 'file:///data/events',
///   'format' = 'hardwood-parquet'
/// );
/// ```
@Experimental
public final class HardwoodParquetFormatFactory implements BulkReaderFormatFactory {

    /// The format identifier.
    public static final String IDENTIFIER = "hardwood-parquet";

    /// The number of rows per batch the reader emits.
    public static final ConfigOption<Integer> BATCH_SIZE = ConfigOptions.key("batch-size")
            .intType()
            .defaultValue(2048)
            .withDescription("The number of rows per batch the reader emits.");

    /// Whether timestamps convert between epoch time and `LocalDateTime` in UTC.
    public static final ConfigOption<Boolean> UTC_TIMEZONE = ConfigOptions.key("utc-timezone")
            .booleanType()
            .defaultValue(false)
            .withDescription("Use UTC instead of the JVM's time zone to convert between epoch time and LocalDateTime.");

    @Override
    public String factoryIdentifier() {
        return IDENTIFIER;
    }

    @Override
    public Set<ConfigOption<?>> requiredOptions() {
        return Set.of();
    }

    @Override
    public Set<ConfigOption<?>> optionalOptions() {
        return Set.of(BATCH_SIZE, UTC_TIMEZONE);
    }

    @Override
    public BulkDecodingFormat<RowData> createDecodingFormat(DynamicTableFactory.Context context, ReadableConfig formatOptions) {
        return new DecodingFormat(formatOptions.get(BATCH_SIZE), formatOptions.get(UTC_TIMEZONE));
    }

    /// The decoding format of a table. Flink shares one instance between the scans of a query,
    /// creating one decoder per scan, and hands it a scan's filters right before it creates that
    /// scan's decoder, or nothing if the scan has none. The filters therefore serve one decoder.
    private static final class DecodingFormat
            implements BulkDecodingFormat<RowData>, ProjectableDecodingFormat<BulkFormat<RowData, FileSourceSplit>>,
            FileBasedStatisticsReportableInputFormat {

        private final int batchSize;
        private final boolean utcTimezone;
        private List<Filter> filters = List.of();

        DecodingFormat(int batchSize, boolean utcTimezone) {
            this.batchSize = batchSize;
            this.utcTimezone = utcTimezone;
        }

        @Override
        public void applyFilters(List<ResolvedExpression> filters) {
            this.filters = FilterExpressions.convert(filters);
        }

        @Override
        public BulkFormat<RowData, FileSourceSplit> createRuntimeDecoder(DynamicTableSource.Context context,
                                                                         DataType physicalDataType, int[][] projections) {
            List<Filter> scanFilters = filters;
            filters = List.of();
            DataType projected = Projection.of(projections).project(physicalDataType);
            return HardwoodParquetInputFormat.builder((RowType) projected.getLogicalType(), context.createTypeInformation(projected))
                    .batchSize(batchSize)
                    .utcTimezone(utcTimezone)
                    .filters(scanFilters)
                    .build();
        }

        @Override
        public TableStats reportStatistics(List<Path> files, DataType producedDataType) {
            return TableStatistics.of(files, (RowType) producedDataType.getLogicalType(),
                    utcTimezone ? TimeZone.getTimeZone("UTC") : TimeZone.getDefault());
        }

        @Override
        public ChangelogMode getChangelogMode() {
            return ChangelogMode.insertOnly();
        }
    }
}
