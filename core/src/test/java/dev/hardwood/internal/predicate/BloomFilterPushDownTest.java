/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

import org.apache.parquet.column.values.bloomfilter.BlockSplitBloomFilter;
import org.apache.parquet.format.BloomFilterAlgorithm;
import org.apache.parquet.format.BloomFilterCompression;
import org.apache.parquet.format.BloomFilterHash;
import org.apache.parquet.format.BloomFilterHeader;
import org.apache.parquet.format.SplitBlockAlgorithm;
import org.apache.parquet.format.Uncompressed;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.XxHash;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.bloomfilter.BloomFilter;
import dev.hardwood.internal.bloomfilter.SplitBlockBloomFilter;
import dev.hardwood.internal.bloomfilter.SplitBlockBloomFilterBuilder;
import dev.hardwood.internal.bloomfilter.XxHash64;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.reader.step.ByteSource;
import dev.hardwood.internal.thrift.BloomFilterHeaderWriter;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/// Bloom-filter row-group pruning against `bloom_filter_test.parquet` (one row group, 64 rows;
/// bloom filters on `id` INT64 `0..63`, `code` INT32 `0,3,…,189`, `name` STRING `""`…`"x"*63`,
/// `price` FLOAT `0,2,…,126`, `ratio` DOUBLE `0,0.5,…,31.5`, `dec` DECIMAL(38,0)/FLBA `0,2,…,126`,
/// `ts` TIMESTAMP(us,UTC) at even-second offsets from `2024-01-01`, `sparse` INT64 `0,1000,…,63000`;
/// `value` INT64 `0,10,…,630` carries none).
///
/// The discriminating cases use values that fall *inside* the column's statistics min/max range —
/// so statistics alone keep the row group — but were never written, so only the bloom filter can
/// prove their absence. [SignedZero] runs the signed-zero and NaN cases against a separate fixture.
class BloomFilterPushDownTest {

    /// A position with nothing to point at: these cases assert decisions, not diagnostics.
    private static final LogContext UNNAMED =
            new LogContext(null, ExceptionContext.UNKNOWN_ROW_GROUP);


    private static final Path FIXTURE = Paths.get("src/test/resources/bloom_filter_test.parquet");

    // Column order in the schema / row group: id(0), value(1), name(2), code(3).
    private static final int VALUE_COLUMN = 1;
    private static final int NAME_COLUMN = 2;
    private static final int CODE_COLUMN = 3;

    private static ParquetFileReader reader;
    private static InputFile inputFile;
    private static RowGroup rowGroup;
    private static FileSchema schema;

    @BeforeAll
    static void open() throws Exception {
        inputFile = InputFile.of(FIXTURE);
        reader = ParquetFileReader.open(inputFile);
        rowGroup = reader.getFileMetaData().rowGroups().getFirst();
        schema = FileSchema.fromSchemaElements(reader.getFileMetaData().schema());
    }

    @AfterAll
    static void close() throws Exception {
        reader.close();
    }

    @Test
    void int32EqualityInsideRangeButAbsentIsDroppedOnlyByBloom() throws IOException {
        // `code` holds multiples of 3; 1 is in [0, 189] (statistics keep) but never written.
        FilterPredicate absent = FilterPredicate.eq("code", 1);
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        // A stored value is kept by both.
        FilterPredicate present = FilterPredicate.eq("code", 3);
        assertThat(statisticsDrop(present)).isFalse();
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void stringEqualityInsideRangeButAbsentIsDroppedByBloom() throws IOException {
        // "w" sorts within ["", "x"*63] (statistics keep) but is not one of the stored names.
        FilterPredicate absent = FilterPredicate.eq("name", "w");
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        FilterPredicate present = FilterPredicate.eq("name", "xx");
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void floatEqualityInsideRangeButAbsentIsDroppedOnlyByBloom() throws IOException {
        // `price` holds even multiples of 2; 1.0 is in [0.0, 126.0] (statistics keep) but never
        // written, so only the bloom filter proves its absence.
        FilterPredicate absent = FilterPredicate.eq("price", 1.0f);
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        // A stored value is kept by both.
        FilterPredicate present = FilterPredicate.eq("price", 2.0f);
        assertThat(statisticsDrop(present)).isFalse();
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void doubleEqualityInsideRangeButAbsentIsDroppedOnlyByBloom() throws IOException {
        // `ratio` holds multiples of 0.5; 0.25 is in [0.0, 31.5] (statistics keep) but never written.
        FilterPredicate absent = FilterPredicate.eq("ratio", 0.25);
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        FilterPredicate present = FilterPredicate.eq("ratio", 0.5);
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void oppositeSignedZerosArePrunedByBloom() throws IOException {
        // The fixture stores +0.0. Matchers and bloom hashes both distinguish its sign from -0.0.
        FilterPredicate negativeFloatZero = FilterPredicate.eq("price", -0.0f);
        assertThat(statisticsDrop(negativeFloatZero)).isFalse();
        assertThat(bloomDrop(negativeFloatZero)).isTrue();

        FilterPredicate negativeDoubleZero = FilterPredicate.eq("ratio", -0.0);
        assertThat(statisticsDrop(negativeDoubleZero)).isFalse();
        assertThat(bloomDrop(negativeDoubleZero)).isTrue();
    }

    @Test
    void fixedLenByteArrayDecimalEqualityInsideRangeButAbsentIsDroppedByBloom() throws IOException {
        // `dec` is DECIMAL(38,0) stored as FIXED_LEN_BYTE_ARRAY(16) and holds even values; 1 is in
        // [0, 126] (statistics keep) but never written. Exercises the FLBA equality path with real
        // fixed-length bytes and cross-checks that the FLBA decimal encoding matches the writer's.
        FilterPredicate absent = FilterPredicate.eq("dec", new BigDecimal(1));
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        FilterPredicate present = FilterPredicate.eq("dec", new BigDecimal(2));
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void timestampLogicalTypeEqualityUsesBloomOnThePhysicalLong() throws IOException {
        // `ts` is TIMESTAMP(us, UTC) — physically INT64 — at even-second offsets from 2024-01-01.
        // An Instant predicate resolves to the physical long (epoch micros), so an odd-second
        // instant lands in range but was never written: only the bloom filter, keyed on that
        // INT64, can prove it absent. Confirms logical predicate types prune via their physical value.
        FilterPredicate absent = FilterPredicate.eq("ts", Instant.parse("2024-01-01T00:00:01Z"));
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        FilterPredicate present = FilterPredicate.eq("ts", Instant.parse("2024-01-01T00:00:02Z"));
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void columnWithoutBloomFilterFallsBackToStatistics() throws IOException {
        // `value` holds multiples of 10 and carries no bloom filter; an absent in-range value
        // cannot be dropped, so the row group is kept.
        FilterPredicate absentInRange = FilterPredicate.eq("value", 5L);
        assertThat(bloomDrop(absentInRange)).isFalse();

        // Out of range is still dropped by statistics alone.
        assertThat(bloomDrop(FilterPredicate.eq("value", 10_000L))).isTrue();
    }

    @Test
    void inListIsDroppedOnlyWhenEveryValueIsAbsent() throws IOException {
        assertThat(bloomDrop(FilterPredicate.in("code", 1, 2))).isTrue();
        assertThat(bloomDrop(FilterPredicate.in("code", 1, 3))).isFalse();
    }

    @Test
    void int64EqualityInsideRangeButAbsentIsDroppedOnlyByBloom() throws IOException {
        // `sparse` holds multiples of 1000; 1 is in [0, 63000] (statistics keep) but never written,
        // so only the bloom filter proves its absence. (`id` is contiguous 0..63 — no in-range gap.)
        FilterPredicate absent = FilterPredicate.eq("sparse", 1L);
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        FilterPredicate present = FilterPredicate.eq("sparse", 1000L);
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void int64InListIsDroppedOnlyWhenEveryValueIsAbsent() throws IOException {
        assertThat(bloomDrop(FilterPredicate.in("sparse", 1L, 2L))).isTrue();
        assertThat(bloomDrop(FilterPredicate.in("sparse", 1L, 1000L))).isFalse();
    }

    @Test
    void binaryInListIsDroppedOnlyWhenEveryValueIsAbsent() throws IOException {
        // `name` holds only runs of 'x' ("" … "x"*63). "w"/"v" are not stored, yet sort inside the
        // min/max range ["", "x"*63] ('v','w' < 'x'), so statistics keep but the bloom filter drops.
        assertThat(bloomDrop(FilterPredicate.in("name", "w", "v"))).isTrue();
        assertThat(bloomDrop(FilterPredicate.in("name", "w", "xx"))).isFalse();
    }

    @Test
    void doubleInListIsDroppedOnlyWhenEveryValueIsAbsent() throws IOException {
        // `ratio` holds multiples of 0.5; 0.25 and 0.75 are in [0.0, 31.5] but absent.
        FilterPredicate absent = FilterPredicate.in("ratio", 0.25, 0.75);
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        FilterPredicate present = FilterPredicate.in("ratio", 0.25, 0.5);
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void floatInListIsDroppedOnlyWhenEveryValueIsAbsent() throws IOException {
        // `price` holds even multiples of 2; 1.0 and 3.0 are in [0.0, 126.0] but absent.
        FilterPredicate absent = FilterPredicate.in("price", 1.0f, 3.0f);
        assertThat(statisticsDrop(absent)).isFalse();
        assertThat(bloomDrop(absent)).isTrue();

        FilterPredicate present = FilterPredicate.in("price", 1.0f, 2.0f);
        assertThat(bloomDrop(present)).isFalse();
    }

    @Test
    void nanInListDisablesBloomPruning() throws IOException {
        // One NaN in the IN list disables bloom filtering for the whole predicate
        FilterPredicate nanDouble = FilterPredicate.in("ratio", 0.25, Double.NaN);
        assertThat(bloomDrop(nanDouble)).isFalse();

        FilterPredicate nanFloat = FilterPredicate.in("price", 1.0f, Float.NaN);
        assertThat(bloomDrop(nanFloat)).isFalse();
    }

    @Test
    void andDropsWhenAnyBloomEligibleLeafIsAbsent() throws IOException {
        // code=1 is absent -> the conjunction matches nothing.
        FilterPredicate and = FilterPredicate.and(
                FilterPredicate.eq("code", 1), FilterPredicate.eq("id", 5L));
        assertThat(bloomDrop(and)).isTrue();
    }

    @Test
    void orDropsOnlyWhenEveryBranchIsAbsent() throws IOException {
        FilterPredicate bothAbsent = FilterPredicate.or(
                FilterPredicate.eq("code", 1), FilterPredicate.eq("code", 2));
        assertThat(bloomDrop(bothAbsent)).isTrue();

        FilterPredicate onePresent = FilterPredicate.or(
                FilterPredicate.eq("code", 1), FilterPredicate.eq("id", 5L));
        assertThat(bloomDrop(onePresent)).isFalse();
    }

    @Test
    void readsBloomFilterWhenLengthIsAbsent() throws IOException {
        // Legacy writers omit bloom_filter_length, forcing the header-probe path. Blank the length
        // on the `name` chunk (keeping its offset) and confirm the filter is reconstructed from the
        // probe alone — a stored value must still report present (no false negatives).
        ColumnChunk original = rowGroup.columns().get(NAME_COLUMN);
        ColumnMetaData md = original.metaData();
        ColumnMetaData withoutLength = new ColumnMetaData(
                md.type(), md.encodings(), md.pathInSchema(), md.codec(),
                md.numValues(), md.totalUncompressedSize(), md.totalCompressedSize(),
                md.keyValueMetadata(), md.dataPageOffset(), md.dictionaryPageOffset(),
                md.statistics(), md.geospatialStatistics(), md.bloomFilterOffset(), null, md.encodingStats(), md.sizeStatistics());
        ColumnChunk patched = new ColumnChunk(withoutLength, original.offsetIndexOffset(),
                original.offsetIndexLength(), original.columnIndexOffset(), original.columnIndexLength(), "");

        List<ColumnChunk> columns = new ArrayList<>(rowGroup.columns());
        columns.set(NAME_COLUMN, patched);
        RowGroup patchedRowGroup = new RowGroup(columns, rowGroup.totalByteSize(), rowGroup.numRows());

        BloomFilter filter = new RowGroupBloomFilterSource(inputFile, patchedRowGroup).forColumn(NAME_COLUMN);
        assertThat(filter).isNotNull();
        assertThat(filter.mightContain(XxHash64.hash("x".getBytes(StandardCharsets.UTF_8)))).isTrue();
    }

    @Test
    void readsBloomFilterWhenLengthAbsentAndFilterFitsProbeWindow() throws Exception {
        // The other length-absent case: a filter small enough that the whole region fits inside the
        // 64-byte header probe, so the source slices the bitset straight out of the probe window
        // without a second read. The fixture's real filters all exceed the probe, so synthesize a
        // minimal one-block (32-byte bitset) filter with parquet-java — the writer the oracle test
        // already trusts — serialize header+bitset the way a legacy writer would, and place it a few
        // bytes into an in-memory file with trailing padding so the probe over-reads past its end.
        long presentHash = XxHash64.hash(42);
        byte[] serialized = serializeMinimalFilter(presentHash);
        assertThat(serialized.length).isLessThan(64); // must fit the probe for this path to trigger

        int offset = 4;
        byte[] fileBytes = new byte[offset + serialized.length + 32]; // leading + trailing padding
        System.arraycopy(serialized, 0, fileBytes, offset, serialized.length);
        CountingInputFile memory = new CountingInputFile(InputFile.of(ByteBuffer.wrap(fileBytes)));

        BloomFilter filter = new RowGroupBloomFilterSource(memory, singleColumnRowGroup(offset)).forColumn(0);
        assertThat(filter).isNotNull();
        assertThat(filter.header().numBytes()).isEqualTo(32);
        assertThat(filter.mightContain(presentHash)).isTrue(); // no false negative for a stored value
        // One read proves the direct-slice branch ran: the re-fetch branch would read twice (probe
        // window, then the full region). Both branches yield the same filter, so only the read count
        // distinguishes them.
        assertThat(memory.readCount()).isEqualTo(1);
    }

    @Test
    void invalidBloomFilterOffsetIsTreatedAsAbsent() throws IOException {
        // A present but non-positive bloom_filter_offset cannot name a real filter (it points at or
        // before the file's magic header). The source stays conservative — no filter, so the row
        // group is kept — rather than throwing or reading garbage.
        InputFile memory = InputFile.of(ByteBuffer.wrap(new byte[64]));
        assertThat(new RowGroupBloomFilterSource(memory, singleColumnRowGroup(0)).forColumn(0)).isNull();
    }

    @Test
    void unrecognizedBloomFilterAlgorithmIsTreatedAsAbsent() throws IOException {
        // Same fragment as ThriftFieldNamingTest.rejectsAVariantIdTheUnionDoesNotDefine: a
        // BloomFilterHeader whose algorithm union names variant 2, which the format does not
        // define. A file naming an algorithm this library predates is correct Parquet the
        // library cannot evaluate — decline to prune rather than fail the whole read.
        byte[] header = { 0x15, 0x40, 0x1c, 0x2c, 0x00, 0x00, 0x00 };
        int offset = 4; // must be positive: offset 0 would instead hit the invalid-offset branch
        byte[] fileBytes = new byte[offset + header.length + 32]; // leading + trailing padding
        System.arraycopy(header, 0, fileBytes, offset, header.length);
        InputFile memory = InputFile.of(ByteBuffer.wrap(fileBytes));

        assertThat(new RowGroupBloomFilterSource(memory, singleColumnRowGroup(offset)).forColumn(0))
                .isNull();
    }

    @Test
    void filterFailureNamesTheColumnInTheContextPrefix() {
        // Every message this source raises or logs carries the read position in the bracket
        // prefix EXCEPTION_MODEL.md prescribes, so the problem itself does not name the column.
        // The split-file refusal is the one that throws, so it is the one a test can assert on.
        InputFile memory = InputFile.of(ByteBuffer.wrap(new byte[64]));
        RowGroup splitFile = singleColumnRowGroup(8, "elsewhere.parquet");

        assertThatThrownBy(() -> new RowGroupBloomFilterSource(memory, splitFile).forColumn(0))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("[<memory>: column 'id'] Column chunk stores its data in a separate "
                        + "file ('elsewhere.parquet'); the split-file layout is not supported");
    }

    @Test
    void rowGroupBloomFilterSourceExposesFiltersPerColumn() throws IOException {
        RowGroupBloomFilterSource source = new RowGroupBloomFilterSource(inputFile, rowGroup);
        assertThat(source.forColumn(NAME_COLUMN)).isNotNull();
        assertThat(source.forColumn(VALUE_COLUMN)).isNull();
        // Out-of-bounds index (e.g. a narrower file in a multi-file scan) is conservatively
        // treated as "no filter", not an exception.
        assertThat(source.forColumn(rowGroup.columns().size())).isNull();
    }

    /// Reads of only the header and the blocks the equalities probing a filter select, where the
    /// footer gives the filter's extent.
    @Nested
    class BlockReads {

        private static final int OFFSET = 4;
        private static final int NUM_BYTES = 4096;

        @ParameterizedTest
        @ValueSource(ints = { 32, 4064, 4096, 8192, 1 << 20, 1 << 27 })
        void derivesTheHeaderLengthBothWritersLayOut(int numBytes) throws Exception {
            int parquetJava = parquetJavaHeader(numBytes).length;
            ThriftCompactWriter hardwood = new ThriftCompactWriter();
            BloomFilterHeaderWriter.write(hardwood, numBytes);

            assertThat(hardwood.toByteArray()).hasSize(parquetJava);
            assertThat(RowGroupBloomFilterSource.headerLength(parquetJava + numBytes)).isEqualTo(parquetJava);
        }

        @Test
        void readsTheHeaderAndTheBlocksTheHashesSelect() throws Exception {
            byte[] filter = filter(NUM_BYTES);
            int headerLength = filter.length - NUM_BYTES;
            CountingInputFile file = file(filter, 0);
            long present = XxHash64.hash(7);
            long absent = XxHash64.hash(1_000_000);
            int first = Math.min(block(present), block(absent));
            int second = Math.max(block(present), block(absent));
            assertThat(first).as("the probes select different blocks").isLessThan(second);

            BloomFilter blocks = source(file, filter.length, present, absent).forColumn(0);

            assertThat(file.reads()).extracting(CountingInputFile.Read::offset, CountingInputFile.Read::length)
                    .containsExactly(
                            tuple((long) OFFSET, headerLength),
                            tuple(OFFSET + headerLength + (long) first * 32, 32),
                            tuple(OFFSET + headerLength + (long) second * 32, 32));
            assertThat(blocks.blocks()).containsExactly(first, second);
            BloomFilter whole = new RowGroupBloomFilterSource(file, singleColumnRowGroup(OFFSET, filter.length, ""))
                    .forColumn(0);
            assertThat(blocks.mightContain(present)).isTrue();
            assertThat(blocks.mightContain(absent)).isEqualTo(whole.mightContain(absent)).isFalse();
        }

        @Test
        void aProbeOfABlockNotReadFails() throws Exception {
            byte[] filter = filter(NUM_BYTES);
            long present = XxHash64.hash(7);
            long other = XxHash64.hash(1_000_000);

            BloomFilter blocks = source(file(filter, 0), filter.length, present).forColumn(0);

            assertThatThrownBy(() -> blocks.mightContain(other))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Bloom filter block " + block(other) + " was not read; the read holds blocks ["
                            + block(present) + "]");
        }

        @Test
        void aFilterShorterThanItsFooterLengthIsReadWhole() throws Exception {
            // The footer's length is a block longer than the filter, so the header the read derives
            // from it names fewer bytes than the length leaves for them: the blocks are not where
            // the length places them, and the filter is read whole.
            byte[] filter = filter(NUM_BYTES);
            int headerLength = filter.length - NUM_BYTES;
            int length = filter.length + 32;
            CountingInputFile file = file(filter, 32);
            long present = XxHash64.hash(7);

            BloomFilter read = source(file, length, present).forColumn(0);

            assertThat(file.reads()).extracting(CountingInputFile.Read::offset, CountingInputFile.Read::length)
                    .containsExactly(tuple((long) OFFSET, headerLength), tuple((long) OFFSET, length));
            assertThat(read.blocks()).isNull();
            assertThat(read.mightContain(present)).isTrue();
        }

        @Test
        void aHeaderLongerThanItsDerivedLengthIsReadWhole() throws Exception {
            // A field the reader skips, 32 bytes in all, before the header's stop: the footer's
            // length then fits the header the writers lay out, a block longer than this one, so
            // the header runs past the bytes read for it, and the filter is read whole.
            byte[] canonical = filter(NUM_BYTES);
            int canonicalHeader = canonical.length - NUM_BYTES;
            byte[] field = new byte[32];
            field[0] = (byte) 0xB8; // field 15 (delta 11 from field 4), binary
            field[1] = 30; // its length
            byte[] filter = new byte[canonical.length + field.length];
            System.arraycopy(canonical, 0, filter, 0, canonicalHeader - 1);
            System.arraycopy(field, 0, filter, canonicalHeader - 1, field.length);
            System.arraycopy(canonical, canonicalHeader - 1, filter, canonicalHeader - 1 + field.length,
                    NUM_BYTES + 1);
            CountingInputFile file = file(filter, 0);
            long present = XxHash64.hash(7);

            BloomFilter read = source(file, filter.length, present).forColumn(0);

            assertThat(file.reads()).extracting(CountingInputFile.Read::offset, CountingInputFile.Read::length)
                    .containsExactly(tuple((long) OFFSET, canonicalHeader), tuple((long) OFFSET, filter.length));
            assertThat(read.blocks()).isNull();
            assertThat(read.header().numBytes()).isEqualTo(NUM_BYTES);
            assertThat(read.mightContain(present)).isTrue();
        }

        @Test
        void aFooterLengthNoHeaderLayoutFitsIsReadWhole() throws Exception {
            byte[] filter = filter(NUM_BYTES);
            int length = filter.length + 1;
            CountingInputFile file = file(filter, 1);
            long present = XxHash64.hash(7);

            BloomFilter read = source(file, length, present).forColumn(0);

            assertThat(file.reads()).extracting(CountingInputFile.Read::offset, CountingInputFile.Read::length)
                    .containsExactly(tuple((long) OFFSET, length));
            assertThat(read.blocks()).isNull();
            assertThat(read.mightContain(present)).isTrue();
        }

        @Test
        void thePlanRecordsTheHashesEqualitiesProbeAndMembershipTestsWhole() throws IOException {
            // Every literal lies within its column's statistics, so each leaf asks for a filter.
            // `name` is probed by a membership test too, so its filter is needed whole.
            ResolvedPredicate filter = FilterPredicateResolver.resolve(FilterPredicate.or(
                    FilterPredicate.eq("code", 1), FilterPredicate.eq("code", 4),
                    FilterPredicate.eq("name", "x"), FilterPredicate.in("name", "w", "v")), schema);
            BloomFilterPruningPlan plan = new BloomFilterPruningPlan(rowGroup);

            RowGroupFilterEvaluator.planRowGroup(filter, rowGroup, plan, UNNAMED, BoundsReadability.ALL,
                    new RowGroupFilterEvaluator.LeafDecisions());

            BloomFilterProbes probes = plan.probes();
            assertThat(probes.columns().stream().toArray()).containsExactly(NAME_COLUMN, CODE_COLUMN);
            assertThat(probes.hashes(CODE_COLUMN)).containsExactly(XxHash64.hash(1), XxHash64.hash(4));
            assertThat(probes.hashes(NAME_COLUMN)).isNull();
        }

        /// A source over the single-column row group whose filter of `length` bytes lies at
        /// [#OFFSET], probed by equalities with `hashes` alone.
        private static RowGroupBloomFilterSource source(InputFile file, int length, long... hashes) {
            BitSet columns = new BitSet();
            columns.set(0);
            return new RowGroupBloomFilterSource(file, ByteSource.of(file), singleColumnRowGroup(OFFSET, length, ""),
                    new BloomFilterProbes(columns, new long[][] { hashes }));
        }

        /// The block of a filter of [#NUM_BYTES] that `hash` selects.
        private static int block(long hash) {
            return SplitBlockBloomFilter.targetBlock(NUM_BYTES / SplitBlockBloomFilter.BYTES_PER_BLOCK, hash);
        }

        /// A filter of `numBytes`, sized for 3,000 values, holding the values 0 to 99, its header as
        /// parquet-java writes it.
        private static byte[] filter(int numBytes) throws Exception {
            SplitBlockBloomFilterBuilder builder = SplitBlockBloomFilterBuilder.forDistinctValues(3_000, 0.01);
            for (int value = 0; value < 100; value++) {
                builder.insert(XxHash64.hash(value));
            }
            byte[] bitset = builder.toBytes();
            assertThat(bitset).as("a filter of " + numBytes + " bytes").hasSize(numBytes);
            byte[] header = parquetJavaHeader(numBytes);
            byte[] filter = Arrays.copyOf(header, header.length + numBytes);
            System.arraycopy(bitset, 0, filter, header.length, numBytes);
            return filter;
        }

        /// A file holding `filter` at [#OFFSET], followed by `trailing` zero bytes.
        private static CountingInputFile file(byte[] filter, int trailing) {
            byte[] bytes = new byte[OFFSET + filter.length + trailing];
            System.arraycopy(filter, 0, bytes, OFFSET, filter.length);
            return new CountingInputFile(InputFile.of(ByteBuffer.wrap(bytes)));
        }
    }

    /// A `BloomFilterHeader` naming `numBytes` of split-block, XXH64, uncompressed bitset, as
    /// parquet-java writes it.
    private static byte[] parquetJavaHeader(int numBytes) throws IOException {
        BloomFilterHeader header = new BloomFilterHeader(numBytes,
                BloomFilterAlgorithm.BLOCK(new SplitBlockAlgorithm()),
                BloomFilterHash.XXHASH(new XxHash()),
                BloomFilterCompression.UNCOMPRESSED(new Uncompressed()));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        Util.writeBloomFilterHeader(header, out);
        return out.toByteArray();
    }

    /// Bloom-filter pruning for FLOAT and DOUBLE columns containing only `-0.0`, against
    /// `bloom_filter_signed_zero_test.parquet`.
    ///
    /// Statistics are disabled in the fixture so these assertions exercise bloom-filter decisions
    /// directly.
    @Nested
    class SignedZero {

        private static ParquetFileReader signedZeroReader;
        private static InputFile signedZeroFile;
        private static RowGroup signedZeroRowGroup;
        private static FileSchema signedZeroSchema;

        @BeforeAll
        static void open() throws Exception {
            signedZeroFile = InputFile.of(Paths.get("src/test/resources/bloom_filter_signed_zero_test.parquet"));
            signedZeroReader = ParquetFileReader.open(signedZeroFile);
            signedZeroRowGroup = signedZeroReader.getFileMetaData().rowGroups().getFirst();
            signedZeroSchema = FileSchema.fromSchemaElements(signedZeroReader.getFileMetaData().schema());
        }

        @AfterAll
        static void close() throws Exception {
            signedZeroReader.close();
        }

        @Test
        void floatSignedZeroUsesBloomFilter() throws IOException {
            assertThat(statisticsDrop(FilterPredicate.eq("float_value", 0.0f))).isFalse();
            assertThat(bloomDrop(FilterPredicate.eq("float_value", 0.0f))).isTrue();
            assertThat(bloomDrop(FilterPredicate.eq("float_value", -0.0f))).isFalse();
        }

        @Test
        void doubleSignedZeroUsesBloomFilter() throws IOException {
            assertThat(statisticsDrop(FilterPredicate.eq("double_value", 0.0))).isFalse();
            assertThat(bloomDrop(FilterPredicate.eq("double_value", 0.0))).isTrue();
            assertThat(bloomDrop(FilterPredicate.eq("double_value", -0.0))).isFalse();
        }

        @Test
        void nanRemainsConservative() throws IOException {
            assertThat(bloomDrop(FilterPredicate.eq("float_value", Float.NaN))).isFalse();
            assertThat(bloomDrop(FilterPredicate.eq("double_value", Double.NaN))).isFalse();
        }

        @Test
        void floatSignedZeroInListUsesBloomFilter() throws IOException {
            assertThat(statisticsDrop(FilterPredicate.in("float_value", 0.0f))).isFalse();
            assertThat(bloomDrop(FilterPredicate.in("float_value", 0.0f))).isTrue();
            assertThat(bloomDrop(FilterPredicate.in("float_value", -0.0f))).isFalse();
        }

        @Test
        void doubleSignedZeroInListUsesBloomFilter() throws IOException {
            assertThat(statisticsDrop(FilterPredicate.in("double_value", 0.0d))).isFalse();
            assertThat(bloomDrop(FilterPredicate.in("double_value", 0.0d))).isTrue();
            assertThat(bloomDrop(FilterPredicate.in("double_value", -0.0d))).isFalse();
        }

        @Test
        void nanProbeInListDisablesBloomDrop() throws IOException {
            double customNan = Double.longBitsToDouble(0x7ff8000000000001L);
            float customFloatNan = Float.intBitsToFloat(0x7fc00001);
            assertThat(bloomDrop(FilterPredicate.in("float_value", 5.0f, Float.NaN))).isFalse();
            assertThat(bloomDrop(FilterPredicate.in("double_value", 5.0d, Double.NaN))).isFalse();
            assertThat(bloomDrop(FilterPredicate.in("float_value", 5.0f, customFloatNan))).isFalse();
            assertThat(bloomDrop(FilterPredicate.in("double_value", 5.0d, customNan))).isFalse();
        }

        @Test
        void infinityInListUsesBloomFilter() throws IOException {
            // Fixture stores -0.0; +Inf and -Inf are absent, so bloom filter drops them.
            assertThat(bloomDrop(FilterPredicate.in("float_value", Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY))).isTrue();
            assertThat(bloomDrop(FilterPredicate.in("double_value", Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY))).isTrue();
        }

        private static boolean bloomDrop(FilterPredicate filter) throws IOException {
            return bloomDropIn(filter, signedZeroFile, signedZeroRowGroup, signedZeroSchema);
        }

        private static boolean statisticsDrop(FilterPredicate filter) throws IOException {
            return statisticsDropIn(filter, signedZeroRowGroup, signedZeroSchema);
        }
    }

    private static boolean bloomDrop(FilterPredicate filter) throws IOException {
        return bloomDropIn(filter, inputFile, rowGroup, schema);
    }

    private static boolean statisticsDrop(FilterPredicate filter) throws IOException {
        return statisticsDropIn(filter, rowGroup, schema);
    }

    private static boolean bloomDropIn(FilterPredicate filter, InputFile file, RowGroup group, FileSchema fileSchema)
            throws IOException {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(filter, fileSchema);
        return RowGroupFilterEvaluator.decideRowGroup(resolved, group,
                new RowGroupBloomFilterSource(file, group), null, UNNAMED, BoundsReadability.ALL) == FilterDecision.CANNOT_MATCH;
    }

    private static boolean statisticsDropIn(FilterPredicate filter, RowGroup group, FileSchema fileSchema) throws IOException {
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(filter, fileSchema);
        return RowGroupFilterEvaluator.decideRowGroup(resolved, group, null, null, UNNAMED, BoundsReadability.ALL) == FilterDecision.CANNOT_MATCH;
    }

    /// A `BloomFilterHeader` thrift struct followed by a minimal one-block (32-byte) bitset holding
    /// `presentHash`, serialized exactly as a Parquet writer lays it out at `bloom_filter_offset`.
    private static byte[] serializeMinimalFilter(long presentHash) throws Exception {
        BlockSplitBloomFilter reference = new BlockSplitBloomFilter(32); // one 32-byte split block
        reference.insertHash(presentHash);
        ByteArrayOutputStream bitset = new ByteArrayOutputStream();
        reference.writeTo(bitset); // bitset only — the header is written separately below

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.write(parquetJavaHeader(bitset.size()));
        bitset.writeTo(out);
        return out.toByteArray();
    }

    /// A single-column row group whose only column carries a bloom filter at `bloomOffset` with no
    /// declared length, forcing the header-probe path. Non-bloom metadata is copied from a real
    /// column since the source reads only `bloomFilterOffset` / `bloomFilterLength`.
    private static RowGroup singleColumnRowGroup(long bloomOffset) {
        return singleColumnRowGroup(bloomOffset, "");
    }

    private static RowGroup singleColumnRowGroup(long bloomOffset, String filePath) {
        return singleColumnRowGroup(bloomOffset, null, filePath);
    }

    /// A single-column row group whose only column carries a bloom filter at `bloomOffset` of
    /// `bloomLength` bytes, `null` where the footer gives no length.
    private static RowGroup singleColumnRowGroup(long bloomOffset, Integer bloomLength, String filePath) {
        ColumnChunk template = rowGroup.columns().getFirst();
        ColumnMetaData md = template.metaData();
        ColumnMetaData withBloom = new ColumnMetaData(
                md.type(), md.encodings(), md.pathInSchema(), md.codec(),
                md.numValues(), md.totalUncompressedSize(), md.totalCompressedSize(),
                md.keyValueMetadata(), md.dataPageOffset(), md.dictionaryPageOffset(),
                md.statistics(), md.geospatialStatistics(), bloomOffset, bloomLength, md.encodingStats(), md.sizeStatistics());
        ColumnChunk chunk = new ColumnChunk(withBloom, template.offsetIndexOffset(),
                template.offsetIndexLength(), template.columnIndexOffset(),
                template.columnIndexLength(), filePath);
        return new RowGroup(List.of(chunk), rowGroup.totalByteSize(), rowGroup.numRows());
    }
}
