/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import dev.hardwood.InputFile;
import dev.hardwood.internal.bloomfilter.SplitBlockBloomFilter;
import dev.hardwood.internal.bloomfilter.XxHash64;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.predicate.RowGroupBloomFilterSource;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;

/// The bloom-filter requests of whole reads: a window's filters are fetched together, when the
/// read reaches the window, never while the file is planned. Of a filter only equalities probe,
/// the header and the block each selects are fetched; of one a membership test probes, the whole
/// filter.
///
/// Uses bloom_filter_multi_rg_test.parquet: five row groups of 200 rows, `id` counting 0..999,
/// `code` cycling 0, 3, 6, 9 within every row group, bloom filters on `id`, `name` and `code`, no
/// dictionary and no page index; bloom_filter_multi_rg_dict_index_test.parquet holds the same rows
/// dictionary-encoded and with a page index. At the default budget the five row groups are one
/// window.
class BloomFilterWindowIoTest {

    private static final Path FIXTURE = Path.of("src/test/resources/bloom_filter_multi_rg_test.parquet");
    private static final Path DICT_INDEX_FIXTURE =
            Path.of("src/test/resources/bloom_filter_multi_rg_dict_index_test.parquet");
    private static final int CODE = 3;
    private static final int ROW_GROUPS = 5;

    @ParameterizedTest
    @EnumSource(ReadKind.class)
    void aWindowsBloomFilterBlocksAreFetchedInOneRequest(ReadKind kind) throws Exception {
        FileMetaData metaData = metaData();
        CountingInputFile file = countingFile();

        // Between the statistics' 0 and 9, but in no row group: every row group is a candidate,
        // and its bloom filter drops it. The filters lie close together, so the headers and
        // blocks of all five are one request, from the first header to the last block.
        long rows = count(kind, file, FilterPredicate.eq("code", 5));

        assertThat(rows).isZero();
        ColumnMetaData first = metaData.rowGroups().getFirst().columns().get(CODE).metaData();
        ColumnMetaData last = metaData.rowGroups().get(ROW_GROUPS - 1).columns().get(CODE).metaData();
        long end = blockEnd(last, XxHash64.hash(5));
        assertThat(pruningReads(file)).containsExactly(new CountingInputFile.Read(first.bloomFilterOffset(),
                Math.toIntExact(end - first.bloomFilterOffset()), "rg=0-4 pruning"));
    }

    @ParameterizedTest
    @EnumSource(ReadKind.class)
    void aWindowsBloomFiltersAMembershipTestProbesAreFetchedWholeInOneRequest(ReadKind kind) throws Exception {
        FileMetaData metaData = metaData();
        CountingInputFile file = countingFile();

        long rows = count(kind, file, FilterPredicate.in("code", 5, 7));

        assertThat(rows).isZero();
        ColumnMetaData first = metaData.rowGroups().getFirst().columns().get(CODE).metaData();
        ColumnMetaData last = metaData.rowGroups().get(ROW_GROUPS - 1).columns().get(CODE).metaData();
        long end = last.bloomFilterOffset() + last.bloomFilterLength();
        assertThat(pruningReads(file)).containsExactly(new CountingInputFile.Read(first.bloomFilterOffset(),
                Math.toIntExact(end - first.bloomFilterOffset()), "rg=0-4 pruning"));
    }

    /// Every probe the evaluation makes once the filters have arrived finds its block read:
    /// several equalities on one column, an equality and a membership test on one column, and
    /// filters that decide a leaf before another is reached.
    @ParameterizedTest
    @EnumSource(ReadKind.class)
    void everyProbeFindsItsBlock(ReadKind kind) throws Exception {
        // `code` cycles 0, 3, 6, 9 in every row group of 200 rows, so 50 rows of each hold 3.
        assertThat(count(kind, countingFile(), FilterPredicate.or(FilterPredicate.eq("code", 5),
                FilterPredicate.eq("code", 7), FilterPredicate.eq("code", 3)))).isEqualTo(250);
        assertThat(count(kind, countingFile(), FilterPredicate.or(FilterPredicate.eq("code", 5),
                FilterPredicate.in("code", 7, 3)))).isEqualTo(250);
        assertThat(count(kind, countingFile(), FilterPredicate.and(FilterPredicate.eq("code", 5),
                FilterPredicate.eq("id", 450L)))).isZero();
        assertThat(count(kind, countingFile(), FilterPredicate.or(
                FilterPredicate.and(FilterPredicate.eq("code", 5), FilterPredicate.eq("id", 10L)),
                FilterPredicate.eq("id", 450L)))).isEqualTo(1);
    }

    @ParameterizedTest
    @EnumSource(ReadKind.class)
    void aRowGroupItsStatisticsDropHasNoBloomFilterFetched(ReadKind kind) throws Exception {
        FileMetaData metaData = metaData();
        CountingInputFile file = countingFile();

        // `id` is ascending, so statistics keep row group 2 alone, and only its filter is read.
        long rows = count(kind, file, FilterPredicate.eq("id", 450L));

        assertThat(rows).isEqualTo(1);
        ColumnMetaData id = metaData.rowGroups().get(2).columns().get(0).metaData();
        assertThat(pruningReads(file)).containsExactly(new CountingInputFile.Read(id.bloomFilterOffset(),
                Math.toIntExact(blockEnd(id, XxHash64.hash(450L)) - id.bloomFilterOffset()), "rg=2 pruning"));
    }

    @ParameterizedTest
    @EnumSource(ReadKind.class)
    void aRowGroupStatisticsProveToMatchHasNoBloomFilterFetched(ReadKind kind) throws Exception {
        FileMetaData metaData = metaData();
        CountingInputFile file = countingFile();

        // `eq(code, 5)` is open in every row group and asks for `code`'s filter before
        // `lt(id, 200)` decides the OR: statistics prove row group 0 matches in full, so its
        // filter cannot change the decision, and the bloom filters drop row groups 1 to 4.
        long rows = count(kind, file, FilterPredicate.or(FilterPredicate.eq("code", 5), FilterPredicate.lt("id", 200L)));

        assertThat(rows).isEqualTo(200);
        ColumnMetaData first = metaData.rowGroups().get(1).columns().get(CODE).metaData();
        ColumnMetaData last = metaData.rowGroups().get(ROW_GROUPS - 1).columns().get(CODE).metaData();
        long end = blockEnd(last, XxHash64.hash(5));
        assertThat(pruningReads(file)).containsExactly(new CountingInputFile.Read(first.bloomFilterOffset(),
                Math.toIntExact(end - first.bloomFilterOffset()), "rg=0-4 pruning"));
    }

    @ParameterizedTest
    @EnumSource(ReadKind.class)
    void aColumnsBloomFiltersAnswerForItsDictionariesWhichAreNotRead(ReadKind kind) throws Exception {
        // The same rows, dictionary-encoded and with a page index: `code`'s dictionary could drop
        // every row group too, but its Bloom filter answers the leaf first, and says "maybe" only
        // where the dictionary holds the literal as well, so no dictionary is read, nor the page
        // index of a row group the filters drop.
        CountingInputFile file = countingFile(DICT_INDEX_FIXTURE);

        long rows = count(kind, file, FilterPredicate.eq("code", 5));

        assertThat(rows).isZero();
        assertThat(file.reads()).extracting(CountingInputFile.Read::reason)
                .filteredOn(reason -> reason.startsWith("rg="))
                .containsExactly("rg=0-4 pruning");
    }

    /// Listing a file reads no Bloom filter; the read's first question about its work items reads
    /// the window's filters in one request.

    private static long count(ReadKind kind, CountingInputFile file, FilterPredicate filter) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(file)) {
            return kind.count(reader, ColumnProjection.all(), filter);
        }
    }

    /// The end of the block of `metaData`'s filter that `hash` selects, which a read probing the
    /// filter with `hash` alone fetches up to.
    private static long blockEnd(ColumnMetaData metaData, long hash) {
        int headerLength = RowGroupBloomFilterSource.blockReadHeaderLength(metaData, new long[] { hash });
        assertThat(headerLength).as("a filter whose blocks are read").isPositive();
        int numBlocks = (metaData.bloomFilterLength() - headerLength) / SplitBlockBloomFilter.BYTES_PER_BLOCK;
        int block = SplitBlockBloomFilter.targetBlock(numBlocks, hash);
        return metaData.bloomFilterOffset() + headerLength + (long) (block + 1) * SplitBlockBloomFilter.BYTES_PER_BLOCK;
    }

    private static List<CountingInputFile.Read> pruningReads(CountingInputFile file) {
        return file.reads().stream().filter(read -> read.reason().endsWith(" pruning")).toList();
    }

    private static FileMetaData metaData() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE))) {
            return reader.getFileMetaData();
        }
    }

    private static CountingInputFile countingFile() throws Exception {
        return countingFile(FIXTURE);
    }

    private static CountingInputFile countingFile(Path fixture) throws Exception {
        CountingInputFile file = new CountingInputFile(InputFile.of(fixture));
        file.open();
        return file;
    }
}
