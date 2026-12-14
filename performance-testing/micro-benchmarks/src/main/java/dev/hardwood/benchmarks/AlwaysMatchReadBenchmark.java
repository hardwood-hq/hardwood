/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import dev.hardwood.InputFile;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;

/// End-to-end filtered reads over a sorted file, measuring what the always-match
/// statistics decision (#795) saves: when row-group min/max prove every row of a
/// group matches, per-row predicate evaluation is skipped for that group, and when
/// every surviving group fully matches the filter is dropped wholesale.
///
/// Fixture: `sorted_filter_with_status.parquet` (10M rows, 10 tight-statistics row groups) —
/// run `python performance-testing/generate_filter_pushdown_data.py` first.
///
/// The `selectivity` parameter positions one `>=` cutoff against the row-group
/// statistics:
///
/// - `noFilter` — unfiltered scan, the floor the always-match path converges to
/// - `full` — cutoff below the file minimum: every group fully matches, the
///   filter is discarded before any worker starts (wholesale path)
/// - `mixed` — cutoff strictly inside a row group: dropped groups, one partially
///   matching group (evaluated per row), and fully matching groups (skipped) in
///   one read, so the per-batch flush and mask-skip are what is measured
///
/// `mixed` deliberately offsets the cutoff off the group boundary: an aligned
/// cutoff satisfies the boundary group's min as well, which would leave every
/// surviving group fully matching and collapse the scenario back onto `full`.
///
/// Each selectivity runs on four read paths, one per way a filter reaches the
/// rows: `rowReaderLong` filters on `id`, which the batch compiler accepts, so
/// the row reader iterates the batch-matcher survivor bitmap; `rowReaderString`
/// filters on the string column through a shape the batch compiler rejects — two
/// conjunctions over `label` and `id` — so the row reader falls back to the
/// record-matcher path (where per-row evaluation is most expensive);
/// `columnReaderLong` filters on `id` while draining `value`, through
/// `SelectionEngine`; `columnReaderIn` drains `value` the same way under an `IN`
/// list over `status`, which keeps the same rows as the cutoff and proves a row
/// group by holding every code within its bounds.
///
/// Run:
/// ```shell
/// ./mvnw -pl core install -DskipTests
/// ./mvnw -pl performance-testing/micro-benchmarks package -Pperformance-test
/// java -jar performance-testing/micro-benchmarks/target/benchmarks.jar AlwaysMatchReadBenchmark -p dataDir=performance-testing/test-data-setup/target/benchmark-data
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 1, jvmArgsAppend = { "-Xms1g", "-Xmx1g", "--add-modules", "jdk.incubator.vector" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class AlwaysMatchReadBenchmark {

    private static final int LABEL_WIDTH = 12;

    /// The columns the row readers decode: all but `status`, which only `columnReaderIn` filters on.
    private static final ColumnProjection ROW_COLUMNS = ColumnProjection.columns("id", "label", "value");

    @Param({})
    private String dataDir;

    @Param({ "sorted_filter_with_status.parquet" })
    private String fileName;

    @Param({ "noFilter", "full", "mixed" })
    private String selectivity;

    private Path path;
    private FilterPredicate longFilter;
    private FilterPredicate stringFilter;
    private FilterPredicate inFilter;

    @Setup
    public void setup() throws IOException {
        path = Path.of(dataDir).resolve(fileName).toAbsolutePath().normalize();
        if (!path.toFile().exists()) {
            throw new IllegalStateException("Parquet file not found: " + path
                    + ". Run 'python performance-testing/generate_filter_pushdown_data.py' first.");
        }
        long numRows;
        long rowGroupRows;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
            numRows = reader.getFileMetaData().numRows();
            rowGroupRows = reader.getFileMetaData().rowGroups().getFirst().numRows();
        }
        long cutoff = switch (selectivity) {
            case "noFilter" -> -1;
            case "full" -> 0;
            // Half a row group past the midpoint, landing strictly inside a group.
            case "mixed" -> numRows / 2 + rowGroupRows / 2;
            default -> throw new IllegalStateException("Unknown selectivity: " + selectivity);
        };
        if (cutoff >= 0) {
            longFilter = FilterPredicate.gtEq("id", cutoff);
            // `label >= cutoff`, spelled as two conjunctions over `label` and `id` so the batch
            // compiler rejects it and the reader takes the record-matcher path. `id` is never
            // negative, so the second conjunction matches nothing.
            FilterPredicate label = FilterPredicate.gtEq("label", String.format("%0" + LABEL_WIDTH + "d", cutoff));
            stringFilter = FilterPredicate.or(
                    FilterPredicate.and(label, FilterPredicate.gtEq("id", 0L)),
                    FilterPredicate.and(label, FilterPredicate.lt("id", 0L)));
            // Codes 1 to 3 are the rows below the `mixed` cutoff, 4 to 6 the others.
            inFilter = cutoff == 0
                    ? FilterPredicate.in("status", 1, 2, 3, 4, 5, 6)
                    : FilterPredicate.in("status", 4, 5, 6);
        }
    }

    /// The batch-matcher path: `id` is a long compared with `>=`, which the batch
    /// filter compiler accepts, so the workers mark matches per batch and the
    /// reader walks the merged bitmap.
    @Benchmark
    public void rowReaderLong(Blackhole blackhole) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
            ParquetFileReader.RowReaderBuilder builder = reader.buildRowReader().projection(ROW_COLUMNS);
            if (longFilter != null) {
                builder.filter(longFilter);
            }
            try (RowReader rows = builder.build()) {
                long idSum = 0;
                int labelLengthSum = 0;
                while (rows.hasNext()) {
                    rows.next();
                    idSum += rows.getLong("id");
                    labelLengthSum += rows.getString("label").length();
                }
                blackhole.consume(idSum);
                blackhole.consume(labelLengthSum);
            }
        }
    }

    /// The record-matcher path: a string comparison in a shape the batch filter
    /// compiler rejects, so the reader evaluates the predicate a record at a time.
    @Benchmark
    public void rowReaderString(Blackhole blackhole) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
            ParquetFileReader.RowReaderBuilder builder = reader.buildRowReader().projection(ROW_COLUMNS);
            if (stringFilter != null) {
                builder.filter(stringFilter);
            }
            try (RowReader rows = builder.build()) {
                long idSum = 0;
                int labelLengthSum = 0;
                while (rows.hasNext()) {
                    rows.next();
                    idSum += rows.getLong("id");
                    labelLengthSum += rows.getString("label").length();
                }
                blackhole.consume(idSum);
                blackhole.consume(labelLengthSum);
            }
        }
    }

    @Benchmark
    public void columnReaderLong(Blackhole blackhole) throws IOException {
        drainValue(longFilter, blackhole);
    }

    @Benchmark
    public void columnReaderIn(Blackhole blackhole) throws IOException {
        drainValue(inFilter, blackhole);
    }

    private void drainValue(FilterPredicate filter, Blackhole blackhole) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
            ParquetFileReader.ColumnReaderBuilder builder = reader.buildColumnReader("value");
            if (filter != null) {
                builder.filter(filter);
            }
            try (ColumnReader values = builder.build()) {
                long sum = 0;
                while (values.nextBatch()) {
                    long[] batch = values.getLongs();
                    int count = values.getRecordCount();
                    for (int i = 0; i < count; i++) {
                        sum += batch[i];
                    }
                }
                blackhole.consume(sum);
            }
        }
    }
}
