/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.data;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.stream.Stream;

import dev.hardwood.HardwoodContext;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnWriter;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

/// Deterministic, idempotent Parquet dataset generator using Hardwood's public streaming
/// {@link ColumnWriter#writeBatch} API with reused primitive/binary batch buffers.
public final class DatasetGenerator {

    private static final String COMPLETE_MARKER = ".complete";
    private static final String GENERATOR_VERSION = "1";

    private static final byte[][] REGIONS = bytesArray(
            "us-east-1", "us-west-2", "eu-central-1", "eu-west-1",
            "ap-northeast-1", "ap-southeast-1", "sa-east-1", "ca-central-1");

    private static final byte[][] TAGS = buildDictionaryPool("tag-", 50);
    private static final byte[][] DICT_CODES = buildDictionaryPool("code-", 32);
    private static final byte[][] META_SOURCES = buildDictionaryPool("svc-", 16);
    private static final byte[][] MAP_KEYS = buildDictionaryPool("k_", 24);
    private static final byte[][] WIDE_STRINGS = buildDictionaryPool("wval_", 64);
    private static final byte[] EMPTY_BYTES = new byte[0];

    private DatasetGenerator() {
    }

    public static void main(String[] args) throws Exception {
        String tierArg = null;
        Path outputDir = defaultDataDir();
        boolean force = false;
        boolean cleanLarge = false;
        boolean cleanAll = false;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--tier" -> tierArg = requireArg(args, ++i, "--tier");
                case "--output-dir" -> outputDir = Path.of(requireArg(args, ++i, "--output-dir"));
                case "--force" -> force = true;
                case "--clean-large" -> cleanLarge = true;
                case "--clean-all" -> cleanAll = true;
                case "--help", "-h" -> {
                    printUsage();
                    return;
                }
                default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
            }
        }

        if (cleanAll) {
            cleanAll(outputDir);
            System.out.println("Cleaned all generated datasets under " + outputDir.toAbsolutePath());
        }
        else if (cleanLarge) {
            cleanLarge(outputDir);
            System.out.println("Cleaned large-in-ram and large-beyond-ram datasets under " + outputDir.toAbsolutePath());
        }

        if (tierArg == null) {
            if (!cleanAll && !cleanLarge) {
                printUsage();
                throw new IllegalArgumentException("Missing --tier argument");
            }
            return;
        }

        List<DatasetSpec.Tier> tiers;
        if ("all".equalsIgnoreCase(tierArg)) {
            tiers = List.of(DatasetSpec.Tier.values());
        }
        else {
            tiers = List.of(DatasetSpec.Tier.fromCliName(tierArg));
        }

        try (HardwoodContext context = HardwoodContext.create()) {
            for (DatasetSpec.Tier tier : tiers) {
                generateTier(tier, outputDir, force, context);
            }
        }
    }

    public static Path defaultDataDir() {
        if (Files.isDirectory(Path.of("system-benchmarks"))) {
            return Path.of("system-benchmarks", "data");
        }
        return Path.of("data");
    }

    public static void cleanLarge(Path outputDir) throws IOException {
        deleteDirectoryIfExists(outputDir.resolve(DatasetSpec.Tier.LARGE_IN_RAM.cliName()));
        deleteDirectoryIfExists(outputDir.resolve(DatasetSpec.Tier.LARGE_BEYOND_RAM.cliName()));
    }

    public static void cleanAll(Path outputDir) throws IOException {
        for (DatasetSpec.Tier tier : DatasetSpec.Tier.values()) {
            deleteDirectoryIfExists(outputDir.resolve(tier.cliName()));
        }
    }

    public static void generateTier(DatasetSpec.Tier tier, Path outputDir, boolean force) throws IOException {
        try (HardwoodContext context = HardwoodContext.create()) {
            generateTier(tier, outputDir, force, context);
        }
    }

    public static void generateTier(DatasetSpec.Tier tier, Path outputDir, boolean force, HardwoodContext context)
            throws IOException {
        List<DatasetSpec.FileSpec> specs = DatasetSpec.filesForTier(tier);
        Path tierDir = outputDir.resolve(tier.cliName());
        Path marker = tierDir.resolve(COMPLETE_MARKER);

        if (!force && isTierComplete(tier, specs, outputDir, marker)) {
            System.out.println("Skipping tier '" + tier.cliName() + "' (already complete at " + tierDir + ")");
            return;
        }

        Files.createDirectories(tierDir);
        Files.deleteIfExists(marker);

        long tierStartNanos = System.nanoTime();
        long totalBytes = 0L;
        List<String> manifestLines = new ArrayList<>();
        manifestLines.add("# Hardwood benchmark dataset manifest");
        manifestLines.add("tier=" + tier.cliName());
        manifestLines.add("seed=0x" + Long.toHexString(DatasetSpec.MASTER_SEED));
        manifestLines.add("generatorVersion=" + GENERATOR_VERSION);
        manifestLines.add("generatedAt=" + Instant.now());
        manifestLines.add("fileCount=" + specs.size());

        for (DatasetSpec.FileSpec spec : specs) {
            Path target = spec.resolve(outputDir);
            Files.createDirectories(target.getParent());

            long startNanos = System.nanoTime();
            generateFile(spec, target, context);
            long elapsedMs = Math.max(1L, (System.nanoTime() - startNanos) / 1_000_000L);
            long sizeBytes = Files.size(target);

            if (tier.requiresOver2GiB() && sizeBytes <= Integer.MAX_VALUE) {
                throw new IllegalStateException(
                        "Generated large file " + target + " has size " + sizeBytes
                                + " bytes, which does not exceed Integer.MAX_VALUE (" + Integer.MAX_VALUE + ")");
            }

            totalBytes += sizeBytes;
            double mb = sizeBytes / (1024.0 * 1024.0);
            double mbPerSec = mb / (elapsedMs / 1000.0);
            System.out.printf(Locale.ROOT,
                    "[%s] wrote %s (%,d rows, %.2f MiB in %,d ms, %.1f MiB/s)%n",
                    tier.cliName(), spec.relativePath(), spec.rowCount(), mb, elapsedMs, mbPerSec);

            manifestLines.add("file=" + spec.relativePath() + "|" + spec.schemaKind().cliName()
                    + "|" + spec.rowCount() + "|" + sizeBytes + "|" + spec.compression().codec());
        }

        if (tier == DatasetSpec.Tier.LARGE_BEYOND_RAM && totalBytes <= (32L << 30)) {
            throw new IllegalStateException(
                    "large-beyond-ram total size " + totalBytes + " bytes does not exceed 32 GiB (> 31 GiB physical RAM)");
        }

        manifestLines.add("totalBytes=" + totalBytes);
        Files.write(marker, manifestLines);

        long totalMs = Math.max(1L, (System.nanoTime() - tierStartNanos) / 1_000_000L);
        System.out.printf(Locale.ROOT,
                "Completed tier '%s': %d file(s), %.2f GiB total in %.2f s%n",
                tier.cliName(), specs.size(), totalBytes / (double) (1L << 30), totalMs / 1000.0);
    }

    public static void generateFile(DatasetSpec.FileSpec spec, Path target, HardwoodContext context)
            throws IOException {
        FileSchema schema = SchemaFactory.schemaFor(spec.schemaKind());
        WriterConfig config = spec.toWriterConfig(schema);
        switch (spec.schemaKind()) {
            case NARROW_FLAT -> writeNarrowFlat(target, schema, config, spec.rowCount(), spec.seed(), context);
            case MIXED_RICH -> writeMixedRich(target, schema, config, spec.rowCount(), spec.seed(), context);
            case NESTED_COMPLEX -> writeNestedComplex(target, schema, config, spec.rowCount(), spec.seed(), context);
            case WIDE_200 -> writeWide200(target, schema, config, spec.rowCount(), spec.seed(), context);
        }
    }

    private static boolean isTierComplete(
            DatasetSpec.Tier tier,
            List<DatasetSpec.FileSpec> specs,
            Path outputDir,
            Path marker) throws IOException {
        if (!Files.isRegularFile(marker)) {
            return false;
        }
        List<String> lines = Files.readAllLines(marker);
        String expectedSeed = "seed=0x" + Long.toHexString(DatasetSpec.MASTER_SEED);
        String expectedCount = "fileCount=" + specs.size();
        if (!lines.contains(expectedSeed) || !lines.contains(expectedCount)) {
            return false;
        }
        for (DatasetSpec.FileSpec spec : specs) {
            Path p = spec.resolve(outputDir);
            if (!Files.isRegularFile(p)) {
                return false;
            }
            long size = Files.size(p);
            if (size <= 0L) {
                return false;
            }
            if (tier.requiresOver2GiB() && size <= Integer.MAX_VALUE) {
                return false;
            }
        }
        return true;
    }

    private static void writeNarrowFlat(
            Path target,
            FileSchema schema,
            WriterConfig config,
            long totalRows,
            long seed,
            HardwoodContext context) throws IOException {
        int maxBatch = (int) Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, totalRows);
        long[] ids = new long[maxBatch];
        long[] eventTs = new long[maxBatch];
        int[] categoryId = new int[maxBatch];
        boolean[] categoryNulls = new boolean[maxBatch];
        double[] amount = new double[maxBatch];
        byte[][] region = new byte[maxBatch][];
        byte[][] tag = new byte[maxBatch][];
        boolean[] tagNulls = new boolean[maxBatch];

        SplittableRandom rng = new SplittableRandom(seed);
        long baseMicros = 1_700_000_000_000_000L;

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), schema, config, context)) {
            ColumnWriter columns = writer.columnWriter();
            long written = 0L;
            while (written < totalRows) {
                int n = (int) Math.min(maxBatch, totalRows - written);
                long[] bIds = n == maxBatch ? ids : new long[n];
                long[] bTs = n == maxBatch ? eventTs : new long[n];
                int[] bCat = n == maxBatch ? categoryId : new int[n];
                boolean[] bCatNulls = n == maxBatch ? categoryNulls : new boolean[n];
                double[] bAmt = n == maxBatch ? amount : new double[n];
                byte[][] bReg = n == maxBatch ? region : new byte[n][];
                byte[][] bTag = n == maxBatch ? tag : new byte[n][];
                boolean[] bTagNulls = n == maxBatch ? tagNulls : new boolean[n];

                for (int i = 0; i < n; i++) {
                    long rowIdx = written + i;
                    long r1 = rng.nextLong();
                    bIds[i] = rowIdx;
                    bTs[i] = baseMicros + rowIdx * 100L + (r1 & 0x3FL);
                    boolean catNull = (r1 & 0x1FL) == 0L; // ~3.1% / 5% range
                    bCatNulls[i] = catNull || ((rowIdx % 20L) == 0L && (r1 & 1L) == 0L);
                    bCat[i] = 1 + (int) (Math.floorMod(r1 >>> 8, 100));
                    bAmt[i] = ((r1 >>> 16) & 0xFFFFFL) / 100.0;
                    bReg[i] = REGIONS[(int) ((r1 >>> 36) & 7L)];
                    boolean tagNull = Math.floorMod(r1 >>> 40, 10) == 0; // 10% nulls
                    bTagNulls[i] = tagNull;
                    bTag[i] = tagNull ? EMPTY_BYTES : TAGS[(int) Math.floorMod(r1 >>> 44, TAGS.length)];
                }

                columns.writeBatch(batch -> batch
                        .longs(0, bIds)
                        .longs(1, bTs)
                        .ints(2, bCat, bCatNulls)
                        .doubles(3, bAmt)
                        .bytes(4, bReg)
                        .bytes(5, bTag, bTagNulls));
                written += n;
            }
        }
    }

    private static void writeMixedRich(
            Path target,
            FileSchema schema,
            WriterConfig config,
            long totalRows,
            long seed,
            HardwoodContext context) throws IOException {
        int maxBatch = (int) Math.min(DatasetSpec.DEFAULT_BATCH_SIZE, totalRows);
        long[] rowIds = new long[maxBatch];
        boolean[] active = new boolean[maxBatch];
        int[] count32 = new int[maxBatch];
        boolean[] count32Nulls = new boolean[maxBatch];
        double[] metric64 = new double[maxBatch];
        float[] score32 = new float[maxBatch];
        boolean[] score32Nulls = new boolean[maxBatch];
        int[] eventDate = new int[maxBatch];
        long[] createdTs = new long[maxBatch];
        long[] priceDec = new long[maxBatch];

        byte[][] recordUuid = new byte[maxBatch][16];
        byte[][] dictCode = new byte[maxBatch][];
        byte[][] nullableNote = new byte[maxBatch][];
        boolean[] nullableNoteNulls = new boolean[maxBatch];
        byte[][] payload = new byte[maxBatch][];

        for (int i = 0; i < maxBatch; i++) {
            nullableNote[i] = new byte[12 + ((i * 7) % 37)]; // 12..48 chars
            payload[i] = new byte[160 + ((i * 13) % 65)];     // 160..224 bytes
        }

        SplittableRandom rng = new SplittableRandom(seed);
        long baseMicros = 1_700_000_000_000_000L;
        int baseDate = 19_000;

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), schema, config, context)) {
            ColumnWriter columns = writer.columnWriter();
            long written = 0L;
            while (written < totalRows) {
                int n = (int) Math.min(maxBatch, totalRows - written);
                long[] bRowIds = n == maxBatch ? rowIds : new long[n];
                boolean[] bActive = n == maxBatch ? active : new boolean[n];
                int[] bCount32 = n == maxBatch ? count32 : new int[n];
                boolean[] bCount32Nulls = n == maxBatch ? count32Nulls : new boolean[n];
                double[] bMetric64 = n == maxBatch ? metric64 : new double[n];
                float[] bScore32 = n == maxBatch ? score32 : new float[n];
                boolean[] bScore32Nulls = n == maxBatch ? score32Nulls : new boolean[n];
                int[] bEventDate = n == maxBatch ? eventDate : new int[n];
                long[] bCreatedTs = n == maxBatch ? createdTs : new long[n];
                long[] bPriceDec = n == maxBatch ? priceDec : new long[n];
                byte[][] bUuid = n == maxBatch ? recordUuid : Arrays.copyOf(recordUuid, n);
                byte[][] bDict = n == maxBatch ? dictCode : new byte[n][];
                byte[][] bNote = n == maxBatch ? nullableNote : Arrays.copyOf(nullableNote, n);
                boolean[] bNoteNulls = n == maxBatch ? nullableNoteNulls : new boolean[n];
                byte[][] bPayload = n == maxBatch ? payload : Arrays.copyOf(payload, n);

                for (int i = 0; i < n; i++) {
                    long rowIdx = written + i;
                    long r1 = rng.nextLong();
                    long r2 = rng.nextLong();

                    bRowIds[i] = rowIdx;
                    bActive[i] = (r1 & 1L) == 0L;

                    boolean cNull = Math.floorMod(r1 >>> 1, 10) == 0; // ~10% nulls
                    bCount32Nulls[i] = cNull;
                    bCount32[i] = (int) (r1 >>> 8);

                    bMetric64[i] = ((r1 >>> 16) & 0xFFFFFFFFL) / 1000.0;

                    boolean sNull = Math.floorMod(r2, 10) == 0; // ~10% nulls
                    bScore32Nulls[i] = sNull;
                    bScore32[i] = ((r2 >>> 8) & 0xFFFFL) / 100.0f;

                    bEventDate[i] = baseDate + (int) Math.floorMod(rowIdx, 2000);
                    bCreatedTs[i] = baseMicros + rowIdx * 250L;
                    bPriceDec[i] = Math.floorMod(r2 >>> 16, 10_000_000_000L); // fits DECIMAL(12, 2)

                    writeUuidBytes(bUuid[i], r1 ^ rowIdx, r2);
                    bDict[i] = DICT_CODES[(int) ((r1 >>> 48) & 31L)];

                    boolean noteNull = Math.floorMod(r2 >>> 24, 5) == 0; // ~20% nulls
                    bNoteNulls[i] = noteNull;
                    if (!noteNull) {
                        fillAsciiInPlace(bNote[i], r1 ^ r2);
                    }

                    fillHighEntropyInPlace(bPayload[i], r1, r2 ^ rowIdx);
                }

                columns.writeBatch(batch -> batch
                        .longs(0, bRowIds)
                        .booleans(1, bActive)
                        .ints(2, bCount32, bCount32Nulls)
                        .doubles(3, bMetric64)
                        .floats(4, bScore32, bScore32Nulls)
                        .ints(5, bEventDate)
                        .longs(6, bCreatedTs)
                        .longs(7, bPriceDec)
                        .fixed(8, bUuid)
                        .bytes(9, bDict)
                        .bytes(10, bNote, bNoteNulls)
                        .bytes(11, bPayload));
                written += n;
            }
        }
    }

    private static void writeNestedComplex(
            Path target,
            FileSchema schema,
            WriterConfig config,
            long totalRows,
            long seed,
            HardwoodContext context) throws IOException {
        int maxBatch = (int) Math.min(8_192, totalRows);
        SplittableRandom rng = new SplittableRandom(seed);

        long[] ids = new long[maxBatch];
        boolean[] metaNulls = new boolean[maxBatch];
        byte[][] metaSource = new byte[maxBatch][];
        int[] metaPriority = new int[maxBatch];
        boolean[] metaPriorityNulls = new boolean[maxBatch];
        double[] metaLatency = new double[maxBatch];

        int[] tagsOffsets = new int[maxBatch + 1];
        boolean[] tagsListNulls = new boolean[maxBatch];
        int[] readingsOffsets = new int[maxBatch + 1];
        int[] attrsOffsets = new int[maxBatch + 1];
        boolean[] attrsMapNulls = new boolean[maxBatch];

        // Over-provision element arrays to max possible per batch (8, 16, 5) to reuse cleanly
        byte[][] tagElementsBuf = new byte[maxBatch * 8][];
        double[] readingElementsBuf = new double[maxBatch * 16];
        byte[][] attrKeysBuf = new byte[maxBatch * 5][];
        long[] attrValsBuf = new long[maxBatch * 5];
        boolean[] attrValNullsBuf = new boolean[maxBatch * 5];

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), schema, config, context)) {
            ColumnWriter columns = writer.columnWriter();
            long written = 0L;
            while (written < totalRows) {
                int n = (int) Math.min(maxBatch, totalRows - written);
                long[] bIds = n == maxBatch ? ids : new long[n];
                boolean[] bMetaNulls = n == maxBatch ? metaNulls : new boolean[n];
                byte[][] bMetaSource = n == maxBatch ? metaSource : new byte[n][];
                int[] bMetaPriority = n == maxBatch ? metaPriority : new int[n];
                boolean[] bMetaPriorityNulls = n == maxBatch ? metaPriorityNulls : new boolean[n];
                double[] bMetaLatency = n == maxBatch ? metaLatency : new double[n];

                int[] bTagsOffsets = n == maxBatch ? tagsOffsets : new int[n + 1];
                boolean[] bTagsNulls = n == maxBatch ? tagsListNulls : new boolean[n];
                int[] bReadingsOffsets = n == maxBatch ? readingsOffsets : new int[n + 1];
                int[] bAttrsOffsets = n == maxBatch ? attrsOffsets : new int[n + 1];
                boolean[] bAttrsNulls = n == maxBatch ? attrsMapNulls : new boolean[n];

                int tagCount = 0;
                int readingCount = 0;
                int attrCount = 0;
                bTagsOffsets[0] = 0;
                bReadingsOffsets[0] = 0;
                bAttrsOffsets[0] = 0;

                for (int i = 0; i < n; i++) {
                    long rowIdx = written + i;
                    long r1 = rng.nextLong();
                    long r2 = rng.nextLong();

                    bIds[i] = rowIdx;

                    boolean mNull = Math.floorMod(r1, 20) == 0; // 5% null struct
                    bMetaNulls[i] = mNull;
                    bMetaSource[i] = META_SOURCES[(int) ((r1 >>> 8) & 15L)];
                    boolean pNull = mNull || Math.floorMod(r1 >>> 12, 5) == 0;
                    bMetaPriorityNulls[i] = pNull;
                    bMetaPriority[i] = (int) ((r1 >>> 16) & 0xFFL);
                    bMetaLatency[i] = ((r1 >>> 24) & 0xFFFFL) / 10.0;

                    boolean tNull = Math.floorMod(r2, 20) == 0; // ~5% null lists
                    bTagsNulls[i] = tNull;
                    int tLen = tNull ? 0 : (int) ((r2 >>> 5) % 9L); // 0..8
                    for (int k = 0; k < tLen; k++) {
                        tagElementsBuf[tagCount++] = TAGS[(int) ((r2 + k * 7L) & 31L) % TAGS.length];
                    }
                    bTagsOffsets[i + 1] = tagCount;

                    int rLen = 4 + (int) Math.floorMod(r2 >>> 10, 13); // 4..16
                    for (int k = 0; k < rLen; k++) {
                        readingElementsBuf[readingCount++] = ((r1 + k * 131L) & 0xFFFFL) / 100.0;
                    }
                    bReadingsOffsets[i + 1] = readingCount;

                    boolean aNull = Math.floorMod(r2 >>> 20, 10) == 0; // 10% null maps
                    bAttrsNulls[i] = aNull;
                    int aLen = aNull ? 0 : (int) Math.floorMod(r2 >>> 24, 6); // 0..5
                    for (int k = 0; k < aLen; k++) {
                        attrKeysBuf[attrCount] = MAP_KEYS[(k * 3 + (int) (rowIdx & 7L)) % MAP_KEYS.length];
                        boolean vNull = ((r1 + k) & 7L) == 0L;
                        attrValNullsBuf[attrCount] = vNull;
                        attrValsBuf[attrCount] = r1 + k * 17L;
                        attrCount++;
                    }
                    bAttrsOffsets[i + 1] = attrCount;
                }

                byte[][] bTagElems = Arrays.copyOf(tagElementsBuf, tagCount);
                double[] bReadingElems = Arrays.copyOf(readingElementsBuf, readingCount);
                byte[][] bAttrKeys = Arrays.copyOf(attrKeysBuf, attrCount);
                long[] bAttrVals = Arrays.copyOf(attrValsBuf, attrCount);
                boolean[] bAttrValNulls = Arrays.copyOf(attrValNullsBuf, attrCount);

                Validity metaValidity = Validity.ofNulls(bMetaNulls);
                Validity tagsValidity = Validity.ofNulls(bTagsNulls);
                Validity attrsValidity = Validity.ofNulls(bAttrsNulls);

                columns.writeBatch(batch -> batch
                        .longs("id", bIds)
                        .struct("meta", metaValidity)
                        .bytes("meta.source", bMetaSource)
                        .ints("meta.priority", bMetaPriority, bMetaPriorityNulls)
                        .doubles("meta.latency_ms", bMetaLatency)
                        .list("tags", bTagsOffsets, tagsValidity)
                        .bytes("tags.list.element", bTagElems)
                        .list("readings", bReadingsOffsets)
                        .doubles("readings.list.element", bReadingElems)
                        .map("attrs", bAttrsOffsets, attrsValidity)
                        .bytes("attrs.key_value.key", bAttrKeys)
                        .longs("attrs.key_value.value", bAttrVals, bAttrValNulls));
                written += n;
            }
        }
    }

    private static void writeWide200(
            Path target,
            FileSchema schema,
            WriterConfig config,
            long totalRows,
            long seed,
            HardwoodContext context) throws IOException {
        int maxBatch = (int) Math.min(4_096, totalRows);
        SplittableRandom rng = new SplittableRandom(seed);

        long[][] i64Cols = new long[SchemaFactory.WIDE_INT64_COUNT][maxBatch];
        double[][] f64Cols = new double[SchemaFactory.WIDE_DOUBLE_COUNT][maxBatch];
        int[][] i32Cols = new int[SchemaFactory.WIDE_INT32_COUNT][maxBatch];
        boolean[][] i32Nulls = new boolean[SchemaFactory.WIDE_INT32_COUNT][maxBatch];
        byte[][][] strCols = new byte[SchemaFactory.WIDE_STRING_COUNT][maxBatch][];
        boolean[][] strNulls = new boolean[SchemaFactory.WIDE_STRING_COUNT][maxBatch];

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(target), schema, config, context)) {
            ColumnWriter columns = writer.columnWriter();
            long written = 0L;
            while (written < totalRows) {
                int n = (int) Math.min(maxBatch, totalRows - written);
                boolean full = n == maxBatch;

                for (int r = 0; r < n; r++) {
                    long rowIdx = written + r;
                    long base = rng.nextLong();
                    for (int c = 0; c < SchemaFactory.WIDE_INT64_COUNT; c++) {
                        i64Cols[c][r] = rowIdx * 31L + c + (base & 0xFFL);
                    }
                    for (int c = 0; c < SchemaFactory.WIDE_DOUBLE_COUNT; c++) {
                        f64Cols[c][r] = ((base >>> (c & 15)) & 0xFFFFL) * 0.25 + c;
                    }
                    for (int c = 0; c < SchemaFactory.WIDE_INT32_COUNT; c++) {
                        boolean isNull = ((base + c) % 10L) == 0L;
                        i32Nulls[c][r] = isNull;
                        i32Cols[c][r] = (int) (rowIdx + c * 7L);
                    }
                    for (int c = 0; c < SchemaFactory.WIDE_STRING_COUNT; c++) {
                        boolean isNull = ((base + c * 3L) % 10L) == 0L;
                        strNulls[c][r] = isNull;
                        strCols[c][r] = isNull ? EMPTY_BYTES : WIDE_STRINGS[(int) Math.floorMod(base + c, WIDE_STRINGS.length)];
                    }
                }

                columns.writeBatch(batch -> {
                    int colIdx = 0;
                    for (int c = 0; c < SchemaFactory.WIDE_INT64_COUNT; c++, colIdx++) {
                        batch.longs(colIdx, full ? i64Cols[c] : Arrays.copyOf(i64Cols[c], n));
                    }
                    for (int c = 0; c < SchemaFactory.WIDE_DOUBLE_COUNT; c++, colIdx++) {
                        batch.doubles(colIdx, full ? f64Cols[c] : Arrays.copyOf(f64Cols[c], n));
                    }
                    for (int c = 0; c < SchemaFactory.WIDE_INT32_COUNT; c++, colIdx++) {
                        batch.ints(colIdx,
                                full ? i32Cols[c] : Arrays.copyOf(i32Cols[c], n),
                                full ? i32Nulls[c] : Arrays.copyOf(i32Nulls[c], n));
                    }
                    for (int c = 0; c < SchemaFactory.WIDE_STRING_COUNT; c++, colIdx++) {
                        batch.bytes(colIdx,
                                full ? strCols[c] : Arrays.copyOf(strCols[c], n),
                                full ? strNulls[c] : Arrays.copyOf(strNulls[c], n));
                    }
                });
                written += n;
            }
        }
    }

    private static void writeUuidBytes(byte[] dest, long hi, long lo) {
        ByteBuffer bb = ByteBuffer.wrap(dest).order(ByteOrder.BIG_ENDIAN);
        bb.putLong(0, (hi & ~0xF000L) | 0x4000L);
        bb.putLong(8, (lo & 0x3FFFFFFFFFFFFFFFL) | 0x8000000000000000L);
    }

    private static void fillAsciiInPlace(byte[] buf, long seed) {
        long x = seed ^ 0x9E3779B97F4A7C15L;
        for (int i = 0; i < buf.length; i++) {
            x ^= (x << 13);
            x ^= (x >>> 7);
            x ^= (x << 17);
            buf[i] = (byte) ('a' + (int) (Math.floorMod(x, 26)));
        }
    }

    private static void fillHighEntropyInPlace(byte[] buf, long s1, long s2) {
        long x = s1 ^ 0xBF58476D1CE4E5B9L;
        long y = s2 ^ 0x94D049BB133111EBL;
        int i = 0;
        int limit = buf.length & ~7;
        while (i < limit) {
            x ^= (x << 13);
            x ^= (x >>> 7);
            x ^= (x << 17);
            y = y * 0x2545F4914F6CDD1DL + 0x9E3779B97F4A7C15L;
            long v = x ^ y;
            buf[i] = (byte) v;
            buf[i + 1] = (byte) (v >>> 8);
            buf[i + 2] = (byte) (v >>> 16);
            buf[i + 3] = (byte) (v >>> 24);
            buf[i + 4] = (byte) (v >>> 32);
            buf[i + 5] = (byte) (v >>> 40);
            buf[i + 6] = (byte) (v >>> 48);
            buf[i + 7] = (byte) (v >>> 56);
            i += 8;
        }
        while (i < buf.length) {
            x ^= (x << 13);
            x ^= (x >>> 7);
            x ^= (x << 17);
            buf[i++] = (byte) x;
        }
    }

    private static byte[][] bytesArray(String... values) {
        byte[][] out = new byte[values.length][];
        for (int i = 0; i < values.length; i++) {
            out[i] = values[i].getBytes(StandardCharsets.UTF_8);
        }
        return out;
    }

    private static byte[][] buildDictionaryPool(String prefix, int count) {
        byte[][] out = new byte[count][];
        for (int i = 0; i < count; i++) {
            out[i] = (prefix + String.format(Locale.ROOT, "%03d", i)).getBytes(StandardCharsets.UTF_8);
        }
        return out;
    }

    private static void deleteDirectoryIfExists(Path dir) throws IOException {
        if (!Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            List<Path> paths = walk.sorted(Comparator.reverseOrder()).toList();
            for (Path p : paths) {
                Files.deleteIfExists(p);
            }
        }
    }

    private static String requireArg(String[] args, int idx, String flag) {
        if (idx >= args.length) {
            throw new IllegalArgumentException("Missing value for " + flag);
        }
        return args[idx];
    }

    private static void printUsage() {
        System.out.println("""
                Usage: DatasetGenerator [options]
                  --tier small|medium|large-in-ram|large-beyond-ram|all
                  --output-dir <path>   Base output directory (default: system-benchmarks/data or data)
                  --force               Regenerate even if .complete manifest exists
                  --clean-large         Delete large-in-ram and large-beyond-ram datasets
                  --clean-all           Delete all generated tier directories
                """);
    }
}
