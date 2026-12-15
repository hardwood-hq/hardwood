/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.scan.ChunkStager;
import dev.hardwood.internal.scan.DecodedChunk;
import dev.hardwood.internal.scan.ScanPlan;
import dev.hardwood.internal.scan.ScanPlanner;
import dev.hardwood.internal.scan.StagedChunk;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.tornadovm.internal.DecodeGraph;
import dev.hardwood.tornadovm.internal.PageTable;

/// A scan of flat fixed-width columns of Parquet files that decodes each row group on a TornadoVM
/// device. Hardwood plans the scan, drops the row groups the filter's statistics rule out, reads
/// the column chunks, decompresses their pages and decodes their levels on the context's pool;
/// the device decodes the values. A column the device does not decode (an encoding other than
/// `PLAIN` or dictionary, or [GpuScanOptions.Decoder#HOST]) is decoded on the host.
///
/// The rows of a row group the scan keeps are not filtered: a filter only drops row groups.
///
/// ```java
/// try (HardwoodContext context = HardwoodContext.create();
///      GpuScan scan = GpuScan.open(context, List.of(InputFile.of(path)), List.of("fare", "tip"), null,
///              GpuScanOptions.defaults())) {
///     while (scan.next()) {
///         DeviceTable table = scan.table();
///         double[] fares = table.column("fare").doubles();
///     }
/// }
/// ```
public final class GpuScan implements AutoCloseable {

    private final HardwoodContextImpl context;
    private final List<InputFile> files;
    private final FileMetadataCache metadata;
    private final ScanPlan plan;
    private final GpuScanOptions options;
    private final DecodeGraph graph;
    private final ExecutorService staging = Executors.newVirtualThreadPerTaskExecutor();
    private CompletableFuture<Staged> ahead;
    private int next;
    private DeviceTable table;
    private boolean closed;

    private GpuScan(HardwoodContextImpl context, List<InputFile> files, FileMetadataCache metadata, ScanPlan plan,
                    GpuScanOptions options) {
        this.context = context;
        this.files = files;
        this.metadata = metadata;
        this.plan = plan;
        this.options = options;
        List<ColumnSchema> deviceColumns = deviceColumns(plan);
        this.graph = deviceColumns.isEmpty() ? null : new DecodeGraph(deviceColumns, options.device());
    }

    /// Opens a scan of `columns` over `files`, which it closes when it is closed.
    ///
    /// @param filter drops the row groups whose statistics rule it out, `null` for none
    /// @throws IllegalArgumentException if a column is missing, nested, or projected twice
    public static GpuScan open(HardwoodContext context, List<? extends InputFile> files, List<String> columns,
                               FilterPredicate filter, GpuScanOptions options) throws IOException {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(options, "options");
        HardwoodContextImpl impl = (HardwoodContextImpl) context;
        List<InputFile> inputs = List.copyOf(files);
        FileMetadataCache metadata = new FileMetadataCache(inputs, impl);
        try {
            ScanPlan plan = ScanPlanner.plan(impl, metadata, columns, filter);
            return new GpuScan(impl, inputs, metadata, plan, options);
        }
        catch (IOException | RuntimeException e) {
            closeQuietly(metadata, inputs, e);
            throw e;
        }
    }

    /// The row groups the scan reads.
    public int rowGroups() {
        return plan.units().size();
    }

    /// The rows the scan reads.
    public long rows() {
        return plan.rows();
    }

    /// Moves to the next row group and decodes it.
    ///
    /// @return `false` once every row group has been read
    public boolean next() {
        requireOpen();
        if (next >= plan.units().size()) {
            table = null;
            return false;
        }
        Staged staged = ahead != null ? join(ahead) : stage(plan.units().get(next));
        next++;
        ahead = next < plan.units().size() ? CompletableFuture.supplyAsync(() -> stage(plan.units().get(next)), staging)
                : null;
        table = decode(staged);
        return true;
    }

    /// The row group [#next()] moved to.
    ///
    /// @throws IllegalStateException before the first [#next()] or after the last
    public DeviceTable table() {
        if (table == null) {
            throw new IllegalStateException("No row group: call next() first");
        }
        return table;
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        staging.shutdownNow();
        if (graph != null) {
            graph.close();
        }
        closeQuietly(metadata, files, null);
    }

    /// A row group whose device columns are staged and whose host columns are decoded.
    private record Staged(ScanPlan.Unit unit, List<StagedChunk> device, DecodedChunk[] host) {
    }

    private Staged stage(ScanPlan.Unit unit) {
        List<StagedChunk> chunks = options.decoder() == GpuScanOptions.Decoder.HOST
                ? List.of()
                : ChunkStager.stage(context, plan, unit);
        DecodedChunk[] host = new DecodedChunk[plan.columns().size()];
        List<StagedChunk> device = new ArrayList<>();
        for (int i = 0; i < plan.columns().size(); i++) {
            if (onDevice(plan.columns().get(i)) && PageTable.decodesOnDevice(chunks.get(i))) {
                device.add(chunks.get(i));
            }
            else {
                host[i] = ChunkStager.decode(context, plan, unit, i);
            }
        }
        return new Staged(unit, device, host);
    }

    private DeviceTable decode(Staged staged) {
        int rows = Math.toIntExact(staged.unit().rowGroup().numRows());
        List<ColumnSchema> deviceColumns = deviceColumns(plan);
        // a column the device decodes in one row group may need the host in another (its
        // encoding changes); its slot in the graph is then filled with no pages
        PageTable table = !deviceColumns.isEmpty() && staged.device().size() == deviceColumns.size()
                ? PageTable.of(staged.device())
                : null;
        if (table != null) {
            graph.decode(table);
        }
        List<DeviceColumn> columns = new ArrayList<>(plan.columns().size());
        int deviceIndex = 0;
        for (int i = 0; i < plan.columns().size(); i++) {
            ColumnSchema column = plan.columns().get(i);
            DecodedChunk host = staged.host()[i];
            if (host == null && table != null) {
                columns.add(new DeviceColumn(column, rows, graph, deviceIndex, table.hasNulls(deviceIndex)));
            }
            else {
                if (host == null) {
                    host = ChunkStager.decode(context, plan, staged.unit(), i);
                }
                columns.add(new DeviceColumn(column, rows, host.values(), host.validity()));
            }
            if (onDevice(column)) {
                deviceIndex++;
            }
        }
        return new DeviceTable(staged.unit().fileIndex(), staged.unit().rowGroupIndex(), rows,
                staged.unit().alwaysMatches(), columns);
    }

    private boolean onDevice(ColumnSchema column) {
        return options.decoder() == GpuScanOptions.Decoder.AUTO && DeviceTypes.decodable(column);
    }

    private List<ColumnSchema> deviceColumns(ScanPlan scanPlan) {
        List<ColumnSchema> columns = new ArrayList<>();
        for (ColumnSchema column : scanPlan.columns()) {
            if (onDevice(column)) {
                columns.add(column);
            }
        }
        return columns;
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("The scan is closed");
        }
    }

    private static Staged join(CompletableFuture<Staged> future) {
        try {
            return future.join();
        }
        catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (e.getCause() instanceof Error error) {
                throw error;
            }
            throw e;
        }
    }

    private static void closeQuietly(FileMetadataCache metadata, List<InputFile> files, Throwable primary)
            throws IOException {
        IOException failure = null;
        metadata.close();
        for (InputFile file : files) {
            try {
                file.close();
            }
            catch (IOException e) {
                if (primary != null) {
                    primary.addSuppressed(e);
                }
                else if (failure == null) {
                    failure = e;
                }
                else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
