/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.bench;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import dev.hardwood.Hardwood;
import dev.hardwood.HardwoodContext;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.investigation.data.SchemaFactory;
import dev.hardwood.investigation.io.ChannelInputFile;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

/// Concurrency and threading JMH benchmark suite covering {@code _designs/THREADING.md}:
///
/// 1. Multi-caller contention on a shared {@link HardwoodContext} ({@code 1, 2, 4, 8} concurrent
///    readers sharing one context, for both ZSTD and GZIP/{@code LibdeflatePool}).
/// 2. Full thread-count scaling curve ({@code threads = 0, 1, 2, 4, 8, 16}) on both reads
///    and wide-200 writes (stressing {@code DecodeExecutor}, {@code PageCompression},
///    {@code BufferPool}, and {@code ChunkSink.SlabPool}).
/// 3. Engine-style parallel shard reading: 8 caller threads × {@code create(0)} vs 8 caller
///    threads × shared {@code create(8)} vs 1 caller thread × {@code openAll} on {@code create(8)}.
/// 4. Non-in-memory {@link ChannelInputFile} exercising {@code hardwood-io} virtual threads,
///    {@code RangeFetcher}, {@code ReadAheadBuffer}, and coalescing (0 us and 500 us simulated RTT)
///    vs memory-mapped {@link InputFile#of(Path)}.
/// 5. Virtual-thread callers ({@link Executors#newVirtualThreadPerTaskExecutor()}) concurrently
///    reading (ZSTD & GZIP) and writing on a shared {@link HardwoodContext}.
/// 6. Cross-thread detached {@link ColumnReader} batch hand-off via bounded queue vs inline.
/// 7. Steady-state per-file {@link HardwoodContext} creation vs shared context vs {@code create(0)}.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
public class ConcurrencyBenchmarks {

    private static Path resolveDataDir(String dataDir) {
        if (dataDir == null || dataDir.isBlank()) {
            return DatasetGenerator.defaultDataDir();
        }
        return Path.of(dataDir);
    }

    private static void requireExists(Path p) {
        if (!Files.isRegularFile(p)) {
            throw new IllegalStateException("Missing dataset file: " + p.toAbsolutePath());
        }
    }

    // ==================== 1. Multi-Caller Shared Context Contention ====================

    @State(Scope.Benchmark)
    public static class MultiCallerReadState {

        @Param({""})
        public String dataDir;

        @Param({"zstd", "gzip"})
        public String codec;

        @Param({"1", "2", "4", "8"})
        public int callers;

        Path filePath;
        HardwoodContext sharedContext;
        ExecutorService callerPool;

        @Setup(Level.Trial)
        public void setup() {
            Path root = resolveDataDir(dataDir);
            String name = "gzip".equals(codec)
                    ? "narrow_flat_gzip_rg16m.parquet"
                    : "narrow_flat_zstd_rg16m.parquet";
            filePath = root.resolve("medium").resolve(name);
            requireExists(filePath);
            sharedContext = HardwoodContext.create();
            callerPool = Executors.newFixedThreadPool(callers);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (callerPool != null) {
                callerPool.shutdownNow();
            }
            if (sharedContext != null) {
                sharedContext.close();
            }
        }
    }

    @Benchmark
    public void multiCallerSharedContextRead(MultiCallerReadState state, Blackhole bh) throws Exception {
        List<Callable<Long>> tasks = new ArrayList<>(state.callers);
        for (int i = 0; i < state.callers; i++) {
            tasks.add(() -> scanColumnarZeroCopy(InputFile.of(state.filePath), state.sharedContext));
        }
        long sum = runAll(state.callerPool, tasks);
        bh.consume(sum);
    }

    // ==================== 2. Thread-Count Scaling Curve (Read & Wide-200 Write) ====================

    @State(Scope.Benchmark)
    public static class ThreadScalingReadState {

        @Param({""})
        public String dataDir;

        @Param({"0", "1", "2", "4", "8", "16"})
        public int threads;

        Path filePath;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() {
            filePath = resolveDataDir(dataDir).resolve("medium").resolve("mixed_rich_zstd_rg16m.parquet");
            requireExists(filePath);
            context = HardwoodContext.create(threads);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void readThreadScalingMixedRich(ThreadScalingReadState state, Blackhole bh) throws IOException {
        bh.consume(scanColumnarZeroCopy(InputFile.of(state.filePath), state.context));
    }

    @State(Scope.Benchmark)
    public static class ThreadScalingWideWriteState {

        @Param({"0", "1", "2", "4", "8", "16"})
        public int threads;

        static final int WIDE_ROWS = 15_000;

        FileSchema schema;
        WriterConfig config;
        HardwoodContext context;
        long[] i64;
        double[] f64;
        int[] i32;
        byte[][] strs;

        @Setup(Level.Trial)
        public void setup() {
            schema = SchemaFactory.wide200();
            config = WriterConfig.builder()
                    .compression(Compression.lz4Raw())
                    .rowGroupBufferTargetBytes(DatasetSpec.ROW_GROUP_16_MIB)
                    .build();
            context = HardwoodContext.create(threads);
            i64 = new long[WIDE_ROWS];
            f64 = new double[WIDE_ROWS];
            i32 = new int[WIDE_ROWS];
            strs = new byte[WIDE_ROWS][];
            byte[][] pool = new byte[64][];
            for (int i = 0; i < pool.length; i++) {
                pool[i] = ("wstr_" + i).getBytes(StandardCharsets.UTF_8);
            }
            for (int i = 0; i < WIDE_ROWS; i++) {
                i64[i] = i;
                f64[i] = i * 0.25;
                i32[i] = i & 0x3FF;
                strs[i] = pool[i & 63];
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void writeThreadScalingWide200(ThreadScalingWideWriteState state, Blackhole bh) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, state.schema, state.config, state.context)) {
            ColumnWriter cols = writer.columnWriter();
            cols.writeBatch(b -> {
                int c = 0;
                for (int i = 0; i < SchemaFactory.WIDE_INT64_COUNT; i++, c++) {
                    b.longs(c, state.i64);
                }
                for (int i = 0; i < SchemaFactory.WIDE_DOUBLE_COUNT; i++, c++) {
                    b.doubles(c, state.f64);
                }
                for (int i = 0; i < SchemaFactory.WIDE_INT32_COUNT; i++, c++) {
                    b.ints(c, state.i32, Validity.NO_NULLS);
                }
                for (int i = 0; i < SchemaFactory.WIDE_STRING_COUNT; i++, c++) {
                    b.bytes(c, state.strs, Validity.NO_NULLS);
                }
            });
        }
        bh.consume(out.buffer().remaining());
    }

    // ==================== 3. Engine-Style Parallel Shard Reading ====================

    @State(Scope.Benchmark)
    public static class ParallelShardState {

        @Param({""})
        public String dataDir;

        @Param({"engine_8callers_create0", "engine_8callers_shared8", "single_caller_openAll_shared8"})
        public String strategy;

        List<Path> shards;
        HardwoodContext context;
        ExecutorService callerPool;

        @Setup(Level.Trial)
        public void setup() {
            shards = DatasetSpec.mediumShardPaths(resolveDataDir(dataDir));
            for (Path p : shards) {
                requireExists(p);
            }
            if ("engine_8callers_create0".equals(strategy)) {
                context = HardwoodContext.create(0);
                callerPool = Executors.newFixedThreadPool(shards.size());
            }
            else if ("engine_8callers_shared8".equals(strategy)) {
                context = HardwoodContext.create();
                callerPool = Executors.newFixedThreadPool(shards.size());
            }
            else {
                context = HardwoodContext.create();
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (callerPool != null) {
                callerPool.shutdownNow();
            }
            if (context != null) {
                context.close();
            }
        }
    }

    @Benchmark
    public void parallelShardsStrategy(ParallelShardState state, Blackhole bh) throws Exception {
        if ("single_caller_openAll_shared8".equals(state.strategy)) {
            try (ParquetFileReader reader = ParquetFileReader.openAll(InputFile.ofPaths(state.shards), state.context);
                 ColumnReaders cols = reader.columnReaders(ColumnProjection.all())) {
                bh.consume(consumeColumnsZeroCopy(cols));
            }
            return;
        }
        List<Callable<Long>> tasks = new ArrayList<>(state.shards.size());
        for (Path shard : state.shards) {
            tasks.add(() -> scanColumnarZeroCopy(InputFile.of(shard), state.context));
        }
        bh.consume(runAll(state.callerPool, tasks));
    }

    // ==================== 4. Non-In-Memory ChannelInputFile (hardwood-io Virtual Threads) ====================

    @State(Scope.Benchmark)
    public static class ChannelIoState {

        @Param({""})
        public String dataDir;

        @Param({"mmap", "channel_0us", "channel_500us"})
        public String backend;

        @Param({"0", "8"})
        public int decodeThreads;

        Path filePath;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() {
            filePath = resolveDataDir(dataDir).resolve("medium").resolve("narrow_flat_zstd_rg16m.parquet");
            requireExists(filePath);
            context = HardwoodContext.create(decodeThreads);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }

        InputFile openInput() {
            return switch (backend) {
                case "mmap" -> InputFile.of(filePath);
                case "channel_0us" -> new ChannelInputFile(filePath, 0L);
                case "channel_500us" -> new ChannelInputFile(filePath, 500L);
                default -> throw new IllegalArgumentException("Unknown backend: " + backend);
            };
        }
    }

    @Benchmark
    public void nonInMemoryChannelIoPipeline(ChannelIoState state, Blackhole bh) throws IOException {
        InputFile input = state.openInput();
        long acc = scanColumnarZeroCopy(input, state.context);
        if (input instanceof ChannelInputFile cif && cif.getReadRangeCalls() == 0L) {
            throw new IllegalStateException("ChannelInputFile was never invoked");
        }
        bh.consume(acc);
    }

    // ==================== 5. Virtual-Thread Callers (Read & Write) ====================

    @State(Scope.Benchmark)
    public static class VirtualThreadState {

        @Param({""})
        public String dataDir;

        @Param({"zstd", "gzip"})
        public String codec;

        static final int VT_CALLERS = 8;
        static final int VT_WRITE_CALLERS = 4;
        static final int VT_WRITE_ROWS = 40_000;

        Path readFile;
        HardwoodContext sharedContext;
        FileSchema narrowSchema;
        WriterConfig writeConfig;
        long[] ids;
        long[] ts;
        int[] cats;
        double[] amts;
        byte[][] regs;
        byte[][] tags;

        @Setup(Level.Trial)
        public void setup() {
            Path root = resolveDataDir(dataDir);
            readFile = root.resolve("small").resolve(
                    "gzip".equals(codec) ? "narrow_flat_gzip.parquet" : "mixed_rich_zstd.parquet");
            requireExists(readFile);
            sharedContext = HardwoodContext.create();

            narrowSchema = SchemaFactory.narrowFlat();
            writeConfig = WriterConfig.builder()
                    .compression("gzip".equals(codec) ? Compression.gzip() : Compression.zstd())
                    .build();
            ids = new long[VT_WRITE_ROWS];
            ts = new long[VT_WRITE_ROWS];
            cats = new int[VT_WRITE_ROWS];
            amts = new double[VT_WRITE_ROWS];
            regs = new byte[VT_WRITE_ROWS][];
            tags = new byte[VT_WRITE_ROWS][];
            byte[] reg = "us-east-1".getBytes(StandardCharsets.UTF_8);
            byte[] tag = "tag-01".getBytes(StandardCharsets.UTF_8);
            SplittableRandom rng = new SplittableRandom(DatasetSpec.MASTER_SEED + 999L);
            for (int i = 0; i < VT_WRITE_ROWS; i++) {
                ids[i] = i;
                ts[i] = 1_700_000_000_000_000L + i;
                cats[i] = (int) (rng.nextLong() & 63L);
                amts[i] = (i % 10_000) * 0.25;
                regs[i] = reg;
                tags[i] = tag;
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (sharedContext != null) {
                sharedContext.close();
            }
        }
    }

    @Benchmark
    public void virtualThreadCallersRead(VirtualThreadState state, Blackhole bh) throws Exception {
        try (ExecutorService vt = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Long>> tasks = new ArrayList<>(VirtualThreadState.VT_CALLERS);
            for (int i = 0; i < VirtualThreadState.VT_CALLERS; i++) {
                tasks.add(() -> scanColumnarZeroCopy(InputFile.of(state.readFile), state.sharedContext));
            }
            bh.consume(runAll(vt, tasks));
        }
    }

    @Benchmark
    public void virtualThreadCallersWrite(VirtualThreadState state, Blackhole bh) throws Exception {
        try (ExecutorService vt = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Callable<Long>> tasks = new ArrayList<>(VirtualThreadState.VT_WRITE_CALLERS);
            for (int i = 0; i < VirtualThreadState.VT_WRITE_CALLERS; i++) {
                tasks.add(() -> {
                    InMemoryOutputFile out = OutputFile.inMemory();
                    try (ParquetFileWriter writer = ParquetFileWriter.create(
                            out, state.narrowSchema, state.writeConfig, state.sharedContext)) {
                        writer.columnWriter().writeBatch(b -> b
                                .longs("id", state.ids)
                                .longs("event_ts", state.ts)
                                .ints("category_id", state.cats, Validity.NO_NULLS)
                                .doubles("amount", state.amts)
                                .bytes("region", state.regs)
                                .bytes("tag", state.tags, Validity.NO_NULLS));
                    }
                    return (long) out.buffer().remaining();
                });
            }
            bh.consume(runAll(vt, tasks));
        }
    }

    // ==================== 6. Cross-Thread Detached Batch Hand-Off ====================

    @State(Scope.Benchmark)
    public static class HandoffState {

        @Param({""})
        public String dataDir;

        Path filePath;
        HardwoodContext context;
        ExecutorService consumerExec;

        @Setup(Level.Trial)
        public void setup() {
            filePath = resolveDataDir(dataDir).resolve("medium").resolve("narrow_flat_zstd_rg16m.parquet");
            requireExists(filePath);
            context = HardwoodContext.create();
            consumerExec = Executors.newSingleThreadExecutor();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (consumerExec != null) {
                consumerExec.shutdownNow();
            }
            if (context != null) {
                context.close();
            }
        }
    }

    private record DetachedNarrowBatch(int count, long[] ids, double[] amounts, BinaryValues regions) {
        static final DetachedNarrowBatch POISON = new DetachedNarrowBatch(-1, null, null, null);
    }

    @Benchmark
    public void detachedBatchCrossThreadHandoff(HandoffState state, Blackhole bh) throws Exception {
        BlockingQueue<DetachedNarrowBatch> queue = new ArrayBlockingQueue<>(4);
        Future<Long> consumer = state.consumerExec.submit(() -> {
            long acc = 0L;
            while (true) {
                DetachedNarrowBatch batch = queue.take();
                if (batch == DetachedNarrowBatch.POISON) {
                    return acc;
                }
                for (int i = 0; i < batch.count; i++) {
                    acc += batch.ids[i] + Double.doubleToRawLongBits(batch.amounts[i]) + batch.regions.length(i);
                }
            }
        });

        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.columns("id", "amount", "region"))) {
            ColumnReader idCol = cols.getColumnReader("id");
            ColumnReader amtCol = cols.getColumnReader("amount");
            ColumnReader regCol = cols.getColumnReader("region");
            while (cols.nextBatch()) {
                // Detached arrays remain safe after cols.nextBatch() advances!
                queue.put(new DetachedNarrowBatch(
                        cols.getRecordCount(),
                        idCol.getLongs(),
                        amtCol.getDoubles(),
                        regCol.getBinaryValues()));
            }
        }
        finally {
            queue.put(DetachedNarrowBatch.POISON);
        }
        bh.consume(consumer.get());
    }

    @Benchmark
    public void inlineSingleThreadBatchConsume(HandoffState state, Blackhole bh) throws IOException {
        long acc = 0L;
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.columns("id", "amount", "region"))) {
            ColumnReader idCol = cols.getColumnReader("id");
            ColumnReader amtCol = cols.getColumnReader("amount");
            ColumnReader regCol = cols.getColumnReader("region");
            while (cols.nextBatch()) {
                int n = cols.getRecordCount();
                long[] ids = idCol.getLongs();
                double[] amts = amtCol.getDoubles();
                BinaryValues regs = regCol.getBinaryValues();
                for (int i = 0; i < n; i++) {
                    acc += ids[i] + Double.doubleToRawLongBits(amts[i]) + regs.length(i);
                }
            }
        }
        bh.consume(acc);
    }

    // ==================== 7. Per-File Context Lifecycle vs Shared Context ====================

    @State(Scope.Benchmark)
    public static class ContextLifecycleState {

        @Param({""})
        public String dataDir;

        Path smallFile;
        HardwoodContext sharedContext;
        HardwoodContext zeroContext;

        @Setup(Level.Trial)
        public void setup() {
            smallFile = resolveDataDir(dataDir).resolve("small").resolve("narrow_flat_zstd.parquet");
            requireExists(smallFile);
            sharedContext = HardwoodContext.create();
            zeroContext = HardwoodContext.create(0);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (sharedContext != null) {
                sharedContext.close();
            }
            if (zeroContext != null) {
                zeroContext.close();
            }
        }
    }

    @Benchmark
    public void contextLifecyclePerFileOwnContext(ContextLifecycleState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.smallFile));
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            bh.consume(consumeColumnsZeroCopy(cols));
        }
    }

    @Benchmark
    public void contextLifecycleSharedDefaultContext(ContextLifecycleState state, Blackhole bh) throws IOException {
        bh.consume(scanColumnarZeroCopy(InputFile.of(state.smallFile), state.sharedContext));
    }

    @Benchmark
    public void contextLifecycleSharedZeroContext(ContextLifecycleState state, Blackhole bh) throws IOException {
        bh.consume(scanColumnarZeroCopy(InputFile.of(state.smallFile), state.zeroContext));
    }

    // ==================== Helpers ====================

    private static long runAll(ExecutorService exec, List<Callable<Long>> tasks) throws Exception {
        List<Future<Long>> futures = exec.invokeAll(tasks);
        long total = 0L;
        for (Future<Long> f : futures) {
            try {
                total += f.get();
            }
            catch (ExecutionException e) {
                if (e.getCause() instanceof Exception ex) {
                    throw ex;
                }
                throw new RuntimeException(e.getCause());
            }
        }
        return total;
    }

    private static long scanColumnarZeroCopy(InputFile input, HardwoodContext context) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(input, context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            return consumeColumnsZeroCopy(cols);
        }
    }

    private static long consumeColumnsZeroCopy(ColumnReaders cols) throws IOException {
        int colCount = cols.getColumnCount();
        ColumnReader[] readers = new ColumnReader[colCount];
        PhysicalType[] types = new PhysicalType[colCount];
        for (int c = 0; c < colCount; c++) {
            readers[c] = cols.getColumnReader(c);
            types[c] = readers[c].getColumnSchema().type();
        }
        long acc = 0L;
        while (cols.nextBatch()) {
            for (int c = 0; c < colCount; c++) {
                ColumnReader r = readers[c];
                int n = r.getValueCount();
                Validity v = r.getLeafValidity();
                boolean hasNulls = v.hasNulls();
                switch (types[c]) {
                    case INT64 -> {
                        long[] a = r.getLongs();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += a[i];
                            }
                        }
                    }
                    case INT32 -> {
                        int[] a = r.getInts();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += a[i];
                            }
                        }
                    }
                    case DOUBLE -> {
                        double[] a = r.getDoubles();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += Double.doubleToRawLongBits(a[i]);
                            }
                        }
                    }
                    case FLOAT -> {
                        float[] a = r.getFloats();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += Float.floatToRawIntBits(a[i]);
                            }
                        }
                    }
                    case BOOLEAN -> {
                        boolean[] a = r.getBooleans();
                        for (int i = 0; i < n; i++) {
                            if ((!hasNulls || !v.isNull(i)) && a[i]) {
                                acc++;
                            }
                        }
                    }
                    case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> {
                        BinaryValues bv = r.getBinaryValues();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || !v.isNull(i)) {
                                acc += bv.length(i);
                            }
                        }
                    }
                }
            }
        }
        return acc;
    }
}
