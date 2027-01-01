/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics;

import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.function.UnaryOperator;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.metrics.MetricsReporter;

import dev.hardwood.Experimental;
import dev.hardwood.iceberg.generics.internal.ScanRecords;
import dev.hardwood.iceberg.generics.internal.SqlFilter;

/// Scans an Iceberg table as `IcebergGenerics` does, with Hardwood reading the Parquet data files.
///
/// ```java
/// try (CloseableIterable<Record> records = HardwoodGenerics.read(table)
///         .where(Expressions.greaterThan("fare", 100.0))
///         .select("id", "fare")
///         .build()) {
///     for (Record record : records) {
///         double fare = (Double) record.getField("fare");
///     }
/// }
/// ```
///
/// A record converts a value when it is asked for, and keeps the values of the rows read along with
/// it in memory for as long as it is referenced. Its structs, lists and maps cannot be changed.
/// `record.copy()` returns a record that holds its own values only, and whose structs, lists and maps
/// can be changed.
@Experimental
public final class HardwoodGenerics {

    private HardwoodGenerics() {
    }

    /// Configures a scan of `table`.
    public static ScanBuilder read(Table table) {
        return new ScanBuilder(Objects.requireNonNull(table, "table must not be null").newScan());
    }

    /// Configures a scan. Each setter has the meaning of the method of the same name on Iceberg's
    /// `IcebergGenerics.ScanBuilder`, except for null and `NaN` in [#where(Expression)].
    public static final class ScanBuilder {

        private TableScan scan;
        private Expression filter = Expressions.alwaysTrue();
        /// Applied last: until then, the scan has the schema the names of the filter refer to.
        private UnaryOperator<TableScan> projection = UnaryOperator.identity();

        private ScanBuilder(TableScan scan) {
            this.scan = scan;
        }

        /// Returns the rows `filter` matches only. Several calls are combined with "and".
        ///
        /// Nulls follow SQL: where a column is null, no predicate on it matches but `isNull`, and
        /// neither does a negated one. `NaN` is larger than every other value. `IcebergGenerics` also
        /// returns rows with a null for `notEqual` and `notIn`, and some of them for `lessThan` and
        /// `lessThanOrEqual`; for `greaterThan` and `greaterThanOrEqual` it may leave out rows with a
        /// `NaN`. A `uuid` column can be compared for equality only.
        public ScanBuilder where(Expression filter) {
            this.filter = Expressions.and(this.filter, filter);
            return this;
        }

        /// Matches column names ignoring case.
        public ScanBuilder caseInsensitive() {
            scan = scan.caseSensitive(false);
            return this;
        }

        /// Reads the named columns only, and those the filter names.
        public ScanBuilder select(String... columns) {
            return select(List.of(columns));
        }

        /// Reads the named columns only, and those the filter names.
        public ScanBuilder select(Collection<String> columns) {
            List<String> selected = List.copyOf(columns);
            return project(unprojected -> unprojected.select(selected));
        }

        /// Reads the columns of `schema`, matched by field id.
        public ScanBuilder project(Schema schema) {
            return project(unprojected -> unprojected.project(schema));
        }

        private ScanBuilder project(UnaryOperator<TableScan> next) {
            UnaryOperator<TableScan> previous = projection;
            projection = unprojected -> next.apply(previous.apply(unprojected));
            return this;
        }

        /// Reads the snapshot with the id `snapshotId`.
        public ScanBuilder useSnapshot(long snapshotId) {
            scan = scan.useSnapshot(snapshotId);
            return this;
        }

        /// Reads the snapshot that was current at `timestampMillis`.
        public ScanBuilder asOfTime(long timestampMillis) {
            scan = scan.asOfTime(timestampMillis);
            return this;
        }

        /// Reads the rows appended after `fromSnapshotId`, up to and including `toSnapshotId`.
        public ScanBuilder appendsBetween(long fromSnapshotId, long toSnapshotId) {
            scan = scan.appendsBetween(fromSnapshotId, toSnapshotId);
            return this;
        }

        /// Reads the rows appended after `fromSnapshotId`.
        public ScanBuilder appendsAfter(long fromSnapshotId) {
            scan = scan.appendsAfter(fromSnapshotId);
            return this;
        }

        /// Reports the metrics of the scan's planning to `reporter`.
        public ScanBuilder metricsReporter(MetricsReporter reporter) {
            scan = scan.metricsReporter(reporter);
            return this;
        }

        /// Plans the scan. The caller closes the returned records.
        ///
        /// @throws UnsupportedOperationException if the filter compares a `uuid` column by order
        public CloseableIterable<Record> build() {
            return new ScanRecords(projection.apply(scan),
                    SqlFilter.of(filter, scan.schema(), scan.isCaseSensitive()));
        }
    }
}
