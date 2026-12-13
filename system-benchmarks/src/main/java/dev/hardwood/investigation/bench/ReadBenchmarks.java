/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.bench;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.avro.generic.GenericRecord;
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
import dev.hardwood.InputFile;
import dev.hardwood.Validity;
import dev.hardwood.avro.AvroReaders;
import dev.hardwood.avro.AvroRowReader;
import dev.hardwood.investigation.data.DatasetGenerator;
import dev.hardwood.investigation.data.DatasetSpec;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupIndexes;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqDoubleList;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Steady-state and cold-shot JMH read benchmarks covering Hardwood's public read APIs,
/// projections, filter pushdown, row slicing, codecs, encodings, schemas, concurrency,
/// `InputFile` backends, multi-file `Hardwood.openAll`, and metadata-only inspection.
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
public class ReadBenchmarks {

    private static Path resolveDataDir(String dataDir) {
        if (dataDir == null || dataDir.isBlank()) {
            return DatasetGenerator.defaultDataDir();
        }
        return Path.of(dataDir);
    }

    private static String suffixForTier(String tier) {
        return "medium".equals(tier) ? "_rg16m.parquet" : ".parquet";
    }

    private static Path tierFile(Path root, String tier, String baseName) {
        return root.resolve(tier).resolve(baseName + suffixForTier(tier));
    }

    private static void requireExists(Path path) {
        if (!Files.isRegularFile(path)) {
            throw new IllegalStateException("Missing dataset file: " + path.toAbsolutePath()
                    + " (generate datasets first via DatasetGenerator or run-benchmarks.sh)");
        }
    }

    // ==================== Benchmark States ====================

    @State(Scope.Benchmark)
    public static class ApiScanState {

        @Param({""})
        public String dataDir;

        @Param({"small", "medium"})
        public String tier;

        @Param({"narrow_flat", "mixed_rich"})
        public String schema;

        Path filePath;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() {
            Path root = resolveDataDir(dataDir);
            filePath = tierFile(root, tier, schema + "_zstd");
            requireExists(filePath);
            context = HardwoodContext.create();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @State(Scope.Benchmark)
    public static class CodecVariantState {

        @Param({""})
        public String dataDir;

        @Param({"small", "medium"})
        public String tier;

        @Param({"uncompressed", "snappy", "lz4_raw", "zstd", "gzip", "plain_zstd", "delta_zstd", "v2_zstd"})
        public String variant;

        Path filePath;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() {
            Path root = resolveDataDir(dataDir);
            filePath = tierFile(root, tier, "narrow_flat_" + variant);
            requireExists(filePath);
            context = HardwoodContext.create();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @State(Scope.Benchmark)
    public static class ConcurrencyAndInputState {

        @Param({""})
        public String dataDir;

        @Param({"small", "medium"})
        public String tier;

        @Param({"default", "zero"})
        public String threads;

        @Param({"path", "bytebuffer"})
        public String inputKind;

        Path filePath;
        ByteBuffer backingBuffer;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            Path root = resolveDataDir(dataDir);
            filePath = tierFile(root, tier, "narrow_flat_zstd");
            requireExists(filePath);
            if ("bytebuffer".equals(inputKind)) {
                byte[] bytes = Files.readAllBytes(filePath);
                backingBuffer = ByteBuffer.wrap(bytes);
            }
            context = "zero".equals(threads) ? HardwoodContext.create(0) : HardwoodContext.create();
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }

        InputFile openInput() {
            if ("bytebuffer".equals(inputKind)) {
                return InputFile.of(backingBuffer.duplicate());
            }
            return InputFile.of(filePath);
        }
    }

    @State(Scope.Benchmark)
    public static class FeatureState {

        @Param({""})
        public String dataDir;

        @Param({"small", "medium"})
        public String tier;

        Path narrowFile;
        Path mixedFile;
        Path nestedFile;
        Path wideFile;
        List<Path> mediumShards;
        long totalRowsNarrow;
        long halfFileByteSplit;
        HardwoodContext context;

        @Setup(Level.Trial)
        public void setup() throws IOException {
            Path root = resolveDataDir(dataDir);
            narrowFile = tierFile(root, tier, "narrow_flat_zstd");
            mixedFile = tierFile(root, tier, "mixed_rich_zstd");
            nestedFile = tierFile(root, tier, "nested_complex_zstd");
            wideFile = tierFile(root, tier, "wide_200_zstd");
            requireExists(narrowFile);
            requireExists(mixedFile);
            requireExists(nestedFile);
            requireExists(wideFile);
            mediumShards = DatasetSpec.mediumShardPaths(root);
            for (Path shard : mediumShards) {
                requireExists(shard);
            }
            halfFileByteSplit = Files.size(narrowFile) / 2L;
            context = HardwoodContext.create();
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(narrowFile), context)) {
                totalRowsNarrow = reader.getFileMetaData().numRows();
            }
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            if (context != null) {
                context.close();
            }
        }
    }

    @State(Scope.Benchmark)
    public static class ColdState {

        @Param({""})
        public String dataDir;

        Path smallNarrowFile;
        Path smallWideFile;

        @Setup(Level.Trial)
        public void setup() {
            Path root = resolveDataDir(dataDir);
            smallNarrowFile = root.resolve("small").resolve("narrow_flat_zstd.parquet");
            smallWideFile = root.resolve("small").resolve("wide_200_zstd.parquet");
            requireExists(smallNarrowFile);
            requireExists(smallWideFile);
        }
    }

    // ==================== 1. API Comparison Full Scans ====================

    @Benchmark
    public void rowReaderByName(ApiScanState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             RowReader rows = file.rowReader()) {
            if ("narrow_flat".equals(state.schema)) {
                consumeNarrowRowsByName(rows, bh);
            }
            else {
                consumeMixedRowsByName(rows, bh);
            }
        }
    }

    @Benchmark
    public void rowReaderByIndex(ApiScanState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             RowReader rows = file.rowReader()) {
            if ("narrow_flat".equals(state.schema)) {
                consumeNarrowRowsByIndex(rows, bh);
            }
            else {
                consumeMixedRowsByIndex(rows, bh);
            }
        }
    }

    @Benchmark
    public void columnReadersAllZeroCopyBinary(ApiScanState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void columnReadersAllMaterializeStrings(ApiScanState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeColumnBatches(cols, true, bh);
        }
    }

    @Benchmark
    public void columnReaderSingleColumn(ApiScanState state, Blackhole bh) throws IOException {
        String colName = "narrow_flat".equals(state.schema) ? "amount" : "metric64";
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             ColumnReader col = file.columnReader(colName)) {
            long acc = 0L;
            while (col.nextBatch()) {
                double[] vals = col.getDoubles();
                int n = col.getRecordCount();
                for (int i = 0; i < n; i++) {
                    acc += Double.doubleToRawLongBits(vals[i]);
                }
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void avroRowReaderFullScan(ApiScanState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             AvroRowReader avro = AvroReaders.rowReader(file)) {
            int fieldCount = avro.getSchema().getFields().size();
            long count = 0L;
            while (avro.hasNext()) {
                GenericRecord record = avro.next();
                for (int i = 0; i < fieldCount; i++) {
                    bh.consume(record.get(i));
                }
                count++;
            }
            bh.consume(count);
        }
    }

    // ==================== 2. Codec, Encoding & Page Version Matrix ====================

    @Benchmark
    public void narrowFlatCodecAndEncodingColumnar(CodecVariantState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void narrowFlatCodecAndEncodingRowReader(CodecVariantState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.filePath), state.context);
             RowReader rows = file.rowReader()) {
            consumeNarrowRowsByIndex(rows, bh);
        }
    }

    // ==================== 3. Concurrency & InputFile Backend ====================

    @Benchmark
    public void concurrencyAndInputColumnReaders(ConcurrencyAndInputState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(state.openInput(), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void concurrencyAndInputRowReader(ConcurrencyAndInputState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(state.openInput(), state.context);
             RowReader rows = file.rowReader()) {
            consumeNarrowRowsByIndex(rows, bh);
        }
    }

    // ==================== 4. Projections, Nested, Wide-200 ====================

    @Benchmark
    public void mixedRichColumnReadersProjected2(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.mixedFile), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.columns("row_id", "metric64"))) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void mixedRichRowReaderProjected2(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.mixedFile), state.context);
             RowReader rows = file.buildRowReader()
                     .projection(ColumnProjection.columns("row_id", "metric64"))
                     .build()) {
            long acc = 0L;
            while (rows.hasNext()) {
                rows.next();
                acc += rows.getLong(0);
                acc += Double.doubleToRawLongBits(rows.getDouble(1));
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void wide200ColumnReadersFull(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.wideFile), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void wide200ColumnReadersProjected2(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.wideFile), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.columns("col_i64_000", "col_str_199"))) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void wide200RowReaderFull(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.wideFile), state.context);
             RowReader rows = file.rowReader()) {
            int count = rows.getFieldCount();
            long acc = 0L;
            while (rows.hasNext()) {
                rows.next();
                for (int i = 0; i < count; i++) {
                    bh.consume(rows.getRawValue(i));
                }
                acc++;
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void wide200RowReaderProjected2(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.wideFile), state.context);
             RowReader rows = file.buildRowReader()
                     .projection(ColumnProjection.columns("col_i64_000", "col_str_199"))
                     .build()) {
            long acc = 0L;
            while (rows.hasNext()) {
                rows.next();
                acc += rows.getLong(0);
                bh.consume(rows.getString(1));
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void nestedComplexRowReader(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.nestedFile), state.context);
             RowReader rows = file.rowReader()) {
            long acc = 0L;
            while (rows.hasNext()) {
                rows.next();
                acc += rows.getLong(0);
                PqStruct meta = rows.getStruct(1);
                if (meta != null) {
                    bh.consume(meta.getString(0));
                    if (!meta.isNull(1)) {
                        acc += meta.getInt(1);
                    }
                    acc += Double.doubleToRawLongBits(meta.getDouble(2));
                }
                PqList tags = rows.getList(2);
                if (tags != null) {
                    for (String s : tags.strings()) {
                        bh.consume(s);
                    }
                }
                PqList readings = rows.getList(3);
                PqDoubleList dl = readings.doubles();
                for (int i = 0; i < dl.size(); i++) {
                    acc += Double.doubleToRawLongBits(dl.get(i));
                }
                PqMap attrs = rows.getMap(4);
                if (attrs != null) {
                    for (PqMap.Entry e : attrs.getEntries()) {
                        bh.consume(e.getStringKey());
                        if (!e.isValueNull()) {
                            acc += e.getLongValue();
                        }
                    }
                }
            }
            bh.consume(acc);
        }
    }

    @Benchmark
    public void nestedComplexColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.nestedFile), state.context);
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    // ==================== 5. Filter Pushdown & Slicing ====================

    @Benchmark
    public void filterEqSortedColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        long target = state.totalRowsNarrow / 2L;
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.all())
                     .filter(FilterPredicate.eq("id", target))
                     .build()) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void filterEqSortedRowReader(FeatureState state, Blackhole bh) throws IOException {
        long target = state.totalRowsNarrow / 2L;
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             RowReader rows = file.buildRowReader()
                     .filter(FilterPredicate.eq("id", target))
                     .build()) {
            consumeNarrowRowsByIndex(rows, bh);
        }
    }

    @Benchmark
    public void filterEqDictionaryColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "region", "amount"))
                     .filter(FilterPredicate.eq("region", "eu-central-1"))
                     .build()) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void filterRange10PctColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        long lo = state.totalRowsNarrow / 10L;
        long hi = lo + (state.totalRowsNarrow / 10L);
        FilterPredicate pred = FilterPredicate.and(
                FilterPredicate.gtEq("id", lo),
                FilterPredicate.lt("id", hi));
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.all())
                     .filter(pred)
                     .build()) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void filterRange1PctColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        long lo = state.totalRowsNarrow / 4L;
        long hi = lo + Math.max(1L, state.totalRowsNarrow / 100L);
        FilterPredicate pred = FilterPredicate.and(
                FilterPredicate.gtEq("id", lo),
                FilterPredicate.lt("id", hi));
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.all())
                     .filter(pred)
                     .build()) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void filterIsNullColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "tag"))
                     .filter(FilterPredicate.isNull("tag"))
                     .build()) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void filterIsNotNullColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.columns("id", "tag"))
                     .filter(FilterPredicate.isNotNull("tag"))
                     .build()) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void rowGroupByteRangeHalfSplit(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             ColumnReaders cols = file.buildColumnReaders(ColumnProjection.all())
                     .filter(RowGroupPredicate.byteRange(0L, state.halfFileByteSplit))
                     .build()) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void sliceHead1000RowReader(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             RowReader rows = file.buildRowReader().head(1000L).build()) {
            consumeNarrowRowsByIndex(rows, bh);
        }
    }

    @Benchmark
    public void sliceSkipMidHead1000RowReader(FeatureState state, Blackhole bh) throws IOException {
        long skip = Math.max(0L, state.totalRowsNarrow / 2L);
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             RowReader rows = file.buildRowReader().skip(skip).head(1000L).build()) {
            consumeNarrowRowsByIndex(rows, bh);
        }
    }

    @Benchmark
    public void sliceTail1000RowReader(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context);
             RowReader rows = file.buildRowReader().tail(1000L).build()) {
            consumeNarrowRowsByIndex(rows, bh);
        }
    }

    // ==================== 6. Multi-File & Metadata-Only ====================

    @Benchmark
    public void multiFileOpenAll8ShardColumnReaders(FeatureState state, Blackhole bh) throws IOException {
        try (Hardwood hw = Hardwood.create(state.context);
             ParquetFileReader file = hw.openAll(InputFile.ofPaths(state.mediumShards));
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            consumeColumnBatches(cols, false, bh);
        }
    }

    @Benchmark
    public void multiFileOpenAll8ShardRowReader(FeatureState state, Blackhole bh) throws IOException {
        try (Hardwood hw = Hardwood.create(state.context);
             ParquetFileReader file = hw.openAll(InputFile.ofPaths(state.mediumShards));
             RowReader rows = file.rowReader()) {
            consumeMixedRowsByIndex(rows, bh);
        }
    }

    @Benchmark
    public void metadataOnlyWide200(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.wideFile), state.context)) {
            FileMetaData md = file.getFileMetaData();
            FileSchema schema = file.getFileSchema();
            RowGroupIndexes indexes = file.getRowGroupIndexes(0);
            bh.consume(md);
            bh.consume(schema);
            bh.consume(indexes.getColumnIndex(0));
            bh.consume(indexes.getOffsetIndex(0));
        }
    }

    @Benchmark
    public void metadataOnlyMultiRowGroup(FeatureState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.narrowFile), state.context)) {
            FileMetaData md = file.getFileMetaData();
            FileSchema schema = file.getFileSchema();
            RowGroupIndexes indexes = file.getRowGroupIndexes(0);
            bh.consume(md);
            bh.consume(schema);
            bh.consume(indexes.getColumnIndex(0));
            bh.consume(indexes.getOffsetIndex(0));
        }
    }

    // ==================== 7. Cold SingleShotTime Benchmarks ====================

    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @Warmup(iterations = 0)
    @Measurement(iterations = 1)
    @Fork(10)
    public void coldOpenMetadataSmall(ColdState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.smallNarrowFile))) {
            bh.consume(file.getFileMetaData());
            bh.consume(file.getFileSchema());
        }
    }

    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @Warmup(iterations = 0)
    @Measurement(iterations = 1)
    @Fork(10)
    public void coldOpenMetadataWide200(ColdState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.smallWideFile))) {
            bh.consume(file.getFileMetaData());
            bh.consume(file.getFileSchema());
        }
    }

    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @Warmup(iterations = 0)
    @Measurement(iterations = 1)
    @Fork(10)
    public void coldFirstRowZstd(ColdState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.smallNarrowFile));
             RowReader rows = file.rowReader()) {
            if (rows.hasNext()) {
                rows.next();
                bh.consume(rows.getLong(0));
                bh.consume(rows.getString(4));
            }
        }
    }

    @Benchmark
    @BenchmarkMode(Mode.SingleShotTime)
    @Warmup(iterations = 0)
    @Measurement(iterations = 1)
    @Fork(10)
    public void coldFirstBatchColumnar(ColdState state, Blackhole bh) throws IOException {
        try (ParquetFileReader file = ParquetFileReader.open(InputFile.of(state.smallNarrowFile));
             ColumnReaders cols = file.columnReaders(ColumnProjection.all())) {
            if (cols.nextBatch()) {
                bh.consume(cols.getColumnReader(0).getLongs());
            }
        }
    }

    // ==================== Consumption Helpers ====================

    private static void consumeNarrowRowsByName(RowReader rows, Blackhole bh) throws IOException {
        long acc = 0L;
        while (rows.hasNext()) {
            rows.next();
            acc += rows.getLong("id");
            bh.consume(rows.getTimestamp("event_ts"));
            if (!rows.isNull("category_id")) {
                acc += rows.getInt("category_id");
            }
            acc += Double.doubleToRawLongBits(rows.getDouble("amount"));
            bh.consume(rows.getString("region"));
            bh.consume(rows.getString("tag"));
        }
        bh.consume(acc);
    }

    private static void consumeNarrowRowsByIndex(RowReader rows, Blackhole bh) throws IOException {
        long acc = 0L;
        while (rows.hasNext()) {
            rows.next();
            acc += rows.getLong(0);
            bh.consume(rows.getTimestamp(1));
            if (!rows.isNull(2)) {
                acc += rows.getInt(2);
            }
            acc += Double.doubleToRawLongBits(rows.getDouble(3));
            bh.consume(rows.getString(4));
            bh.consume(rows.getString(5));
        }
        bh.consume(acc);
    }

    private static void consumeMixedRowsByName(RowReader rows, Blackhole bh) throws IOException {
        long acc = 0L;
        while (rows.hasNext()) {
            rows.next();
            acc += rows.getLong("row_id");
            if (rows.getBoolean("active")) {
                acc++;
            }
            if (!rows.isNull("count32")) {
                acc += rows.getInt("count32");
            }
            acc += Double.doubleToRawLongBits(rows.getDouble("metric64"));
            if (!rows.isNull("score32")) {
                acc += Float.floatToRawIntBits(rows.getFloat("score32"));
            }
            bh.consume(rows.getDate("event_date"));
            bh.consume(rows.getTimestamp("created_ts"));
            bh.consume(rows.getDecimal("price_dec"));
            bh.consume(rows.getUuid("record_uuid"));
            bh.consume(rows.getString("dict_code"));
            bh.consume(rows.getString("nullable_note"));
            bh.consume(rows.getBinary("payload"));
        }
        bh.consume(acc);
    }

    private static void consumeMixedRowsByIndex(RowReader rows, Blackhole bh) throws IOException {
        long acc = 0L;
        while (rows.hasNext()) {
            rows.next();
            acc += rows.getLong(0);
            if (rows.getBoolean(1)) {
                acc++;
            }
            if (!rows.isNull(2)) {
                acc += rows.getInt(2);
            }
            acc += Double.doubleToRawLongBits(rows.getDouble(3));
            if (!rows.isNull(4)) {
                acc += Float.floatToRawIntBits(rows.getFloat(4));
            }
            bh.consume(rows.getDate(5));
            bh.consume(rows.getTimestamp(6));
            bh.consume(rows.getDecimal(7));
            bh.consume(rows.getUuid(8));
            bh.consume(rows.getString(9));
            bh.consume(rows.getString(10));
            bh.consume(rows.getBinary(11));
        }
        bh.consume(acc);
    }

    public static void consumeColumnBatches(ColumnReaders cols, boolean materializeStrings, Blackhole bh)
            throws IOException {
        int colCount = cols.getColumnCount();
        ColumnReader[] readers = new ColumnReader[colCount];
        PhysicalType[] types = new PhysicalType[colCount];
        boolean[] isText = new boolean[colCount];
        for (int c = 0; c < colCount; c++) {
            readers[c] = cols.getColumnReader(c);
            ColumnSchema schema = readers[c].getColumnSchema();
            types[c] = schema.type();
            isText[c] = schema.logicalType() instanceof dev.hardwood.metadata.LogicalType.StringType;
        }
        long acc = 0L;
        while (cols.nextBatch()) {
            for (int c = 0; c < colCount; c++) {
                ColumnReader r = readers[c];
                int n = r.getValueCount();
                Validity val = r.getLeafValidity();
                boolean hasNulls = val.hasNulls();
                switch (types[c]) {
                    case INT32 -> {
                        int[] arr = r.getInts();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || val.isNotNull(i)) {
                                acc += arr[i];
                            }
                        }
                    }
                    case INT64 -> {
                        long[] arr = r.getLongs();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || val.isNotNull(i)) {
                                acc += arr[i];
                            }
                        }
                    }
                    case FLOAT -> {
                        float[] arr = r.getFloats();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || val.isNotNull(i)) {
                                acc += Float.floatToRawIntBits(arr[i]);
                            }
                        }
                    }
                    case DOUBLE -> {
                        double[] arr = r.getDoubles();
                        for (int i = 0; i < n; i++) {
                            if (!hasNulls || val.isNotNull(i)) {
                                acc += Double.doubleToRawLongBits(arr[i]);
                            }
                        }
                    }
                    case BOOLEAN -> {
                        boolean[] arr = r.getBooleans();
                        for (int i = 0; i < n; i++) {
                            if ((!hasNulls || val.isNotNull(i)) && arr[i]) {
                                acc++;
                            }
                        }
                    }
                    case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> {
                        if (materializeStrings) {
                            if (isText[c]) {
                                String[] strs = r.getStrings();
                                for (int i = 0; i < strs.length; i++) {
                                    if (strs[i] != null) {
                                        acc += strs[i].length();
                                    }
                                }
                                bh.consume(strs);
                            }
                            else {
                                byte[][] bins = r.getBinaries();
                                for (int i = 0; i < bins.length; i++) {
                                    if (bins[i] != null) {
                                        acc += bins[i].length;
                                    }
                                }
                                bh.consume(bins);
                            }
                        }
                        else {
                            BinaryValues bv = r.getBinaryValues();
                            for (int i = 0; i < n; i++) {
                                if (!hasNulls || val.isNotNull(i)) {
                                    int start = bv.start(i);
                                    int end = bv.end(i);
                                    acc += end - start;
                                    if (end > start) {
                                        acc += bv.buffer(i)[start];
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        bh.consume(acc);
    }
}
