/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.scan.ScanPlan;
import dev.hardwood.internal.scan.ScanPlanner;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.tornadovm.internal.Accumulator;
import dev.hardwood.tornadovm.internal.HostAggregates;
import dev.hardwood.tornadovm.internal.NativeQuery;
import dev.hardwood.tornadovm.internal.QueryExtension;
import dev.hardwood.tornadovm.internal.QueryPlan;

/// A [GpuAggregation] compiled once against a schema and run over any files of that schema. The
/// device code, and with [GpuScanOptions.Decoder#CUDF] the device buffers, are kept between runs,
/// so a query run over many files or partitions pays for them once. One thread runs it at a time.
///
/// ```java
/// try (PreparedAggregation q6 = GpuAggregation.prepare(context, reader.getFileSchema(), filter, aggregates,
///         GpuScanOptions.defaults())) {
///     for (List<InputFile> partition : partitions) {
///         AggregateResult result = q6.run(partition);
///     }
/// }
/// ```
public final class PreparedAggregation implements AutoCloseable {

    private final HardwoodContextImpl context;
    private final FilterPredicate filter;
    private final List<Aggregate> aggregates;
    private final GpuScanOptions options;
    /// The schema the query is compiled for, the first run's first file's when none was given
    private FileSchema schema;
    private QueryPlan query;
    private NativeQuery cudf;
    private QueryExtension cudfExtension;
    private boolean closed;

    /// @param schema the schema to compile for, `null` to compile for the first run's first file
    PreparedAggregation(HardwoodContext context, FileSchema schema, FilterPredicate filter, List<Aggregate> aggregates,
                        GpuScanOptions options) {
        this.context = (HardwoodContextImpl) Objects.requireNonNull(context, "context");
        this.filter = filter;
        this.aggregates = List.copyOf(aggregates);
        this.options = Objects.requireNonNull(options, "options");
        if (schema != null) {
            compile(schema);
        }
    }

    private void compile(FileSchema fileSchema) {
        this.query = QueryPlan.compile(fileSchema, filter, aggregates);
        this.schema = fileSchema;
    }

    /// Computes the aggregates over the rows of `files` that the filter selects, and closes the
    /// files.
    ///
    /// @throws IllegalArgumentException if a file's columns of the query differ from the schema
    ///         the query was prepared for, or [GpuScanOptions.Decoder#CUDF] is asked for files cuDF
    ///         does not read
    public AggregateResult run(List<? extends InputFile> files) throws IOException {
        if (closed) {
            throw new IllegalStateException("The prepared aggregation is closed");
        }
        List<InputFile> inputs = List.copyOf(files);
        FileMetadataCache metadata = new FileMetadataCache(inputs, context);
        ScanPlan plan;
        boolean useCudf;
        try {
            FileSchema first = metadata.getFile(0).schema();
            if (query == null) {
                compile(first);
            }
            requirePreparedColumns(first);
            plan = ScanPlanner.plan(context, metadata, query.columns(), filter);
            useCudf = usesCudf(plan, inputs);
        }
        catch (IOException | RuntimeException e) {
            GpuScan.closeAfterFailure(metadata, inputs, e);
            throw e;
        }
        Accumulator accumulator = new Accumulator(query.aggregates());
        if (useCudf) {
            int rowGroups;
            try {
                rowGroups = cudfFor(plan, accumulator).run(plan, NativeQuery.paths(inputs));
            }
            catch (RuntimeException e) {
                GpuScan.closeAfterFailure(metadata, inputs, e);
                throw e;
            }
            GpuScan.close(metadata, inputs);
            return result(accumulator, rowGroups, 0, GpuScanOptions.Decoder.CUDF);
        }
        int device = 0;
        int host = 0;
        try (GpuScan scan = GpuScan.withQuery(context, inputs, metadata, plan, options,
                new QueryExtension(query, accumulator))) {
            while (scan.next()) {
                DeviceTable table = scan.table();
                if (table.columns().get(0).decodedOnDevice()) {
                    device++;
                }
                else {
                    HostAggregates.aggregate(query, table.columns(), table.rows(), accumulator);
                    host++;
                }
            }
        }
        return result(accumulator, device, host, options.decoder() == GpuScanOptions.Decoder.HOST
                ? GpuScanOptions.Decoder.HOST
                : GpuScanOptions.Decoder.KERNELS);
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (cudf != null) {
            cudf.close();
            cudf = null;
        }
    }

    /// The cuDF read for `plan`, kept from an earlier run where it takes `plan`, merging into
    /// `accumulator`.
    private NativeQuery cudfFor(ScanPlan plan, Accumulator accumulator) {
        if (cudf == null || !cudf.fits(plan)) {
            if (cudf != null) {
                cudf.close();
            }
            cudfExtension = new QueryExtension(query, accumulator);
            cudf = NativeQuery.of(plan, cudfExtension, options.device());
        }
        cudfExtension.accumulateInto(accumulator);
        return cudf;
    }

    private boolean usesCudf(ScanPlan plan, List<InputFile> files) {
        return switch (options.decoder()) {
            case AUTO -> NativeQuery.reads(plan, files);
            case CUDF -> {
                if (!NativeQuery.reads(plan, files)) {
                    throw new IllegalArgumentException("cuDF does not read these files: it reads local files of a "
                            + "flat schema whose columns are INT32, INT64, FLOAT, DOUBLE, DATE or DECIMAL, through "
                            + "TornadoVM's cuDF library");
                }
                yield true;
            }
            default -> false;
        };
    }

    /// Refuses files whose columns of the query differ from the prepared schema's: the query's
    /// device code was compiled for those types.
    private void requirePreparedColumns(FileSchema fileSchema) {
        for (String name : query.columns()) {
            ColumnSchema prepared = schema.getColumn(name);
            ColumnSchema actual = fileSchema.getColumn(name);
            if (actual.type() != prepared.type() || actual.maxDefinitionLevel() != prepared.maxDefinitionLevel()
                    || actual.maxRepetitionLevel() != prepared.maxRepetitionLevel()
                    || !Objects.equals(actual.logicalType(), prepared.logicalType())) {
                throw new IllegalArgumentException("Column '" + name + "' is " + actual.type() + " "
                        + actual.logicalType() + " (max definition level " + actual.maxDefinitionLevel()
                        + "), not the " + prepared.type() + " " + prepared.logicalType() + " (max definition level "
                        + prepared.maxDefinitionLevel() + ") the aggregation was prepared for");
            }
        }
    }

    private AggregateResult result(Accumulator accumulator, int device, int host, GpuScanOptions.Decoder decoder) {
        int n = aggregates.size();
        long[] longs = new long[n];
        double[] doubles = new double[n];
        boolean[] floating = new boolean[n];
        long[] counts = new long[n];
        for (int i = 0; i < n; i++) {
            floating[i] = query.aggregates().get(i).floating();
            counts[i] = accumulator.count(i);
            if (floating[i]) {
                doubles[i] = accumulator.doubleValue(i);
            }
            else {
                longs[i] = accumulator.longValue(i);
            }
        }
        return new AggregateResult(aggregates, longs, doubles, floating, counts, device, host, decoder);
    }
}
