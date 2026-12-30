/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.LongPredicate;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import com.sun.management.ThreadMXBean;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.BinaryDictionary;
import dev.hardwood.reader.BinaryValues;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// Pins the default non-aliasing contract documented on [ColumnReader]:
/// every array and [dev.hardwood.Validity] handed back by an accessor
/// is freshly allocated by the [ColumnReader#nextBatch()] that produced it,
/// and a later `nextBatch()` never reuses or overwrites an array returned for
/// an earlier batch. That guarantee is what lets a caller retain a returned
/// array and process it after advancing — including handing it to another
/// thread.
///
/// `batch_array_identity_test.parquet` carries one flat column per accessor
/// family plus a `list<int32>`, four rows with the null pattern
/// `present / null / null / present`. Read with `batchSize(2)` it yields two
/// batches that each carry a real (backed) validity bitmap — never the shared
/// [dev.hardwood.Validity#NO_NULLS] singleton — so the validity check
/// compares freshly allocated backing `long[]`s rather than the always-fresh
/// wrapper.
class ColumnReaderBatchArrayIdentityTest {

    private static final Path FILE =
            Paths.get("src/test/resources/batch_array_identity_test.parquet");
    /// Three row groups of 100 rows, `id` and `value` from 1 to 300.
    private static final Path FILTER_FILE =
            Paths.get("src/test/resources/filter_pushdown_int.parquet");

    @Test
    void intArrayFreshPerBatch() throws Exception {
        assertBackingFreshPerBatch("ints", ColumnReader::getInts);
    }

    @Test
    void longArrayFreshPerBatch() throws Exception {
        assertBackingFreshPerBatch("longs", ColumnReader::getLongs);
    }

    @Test
    void floatArrayFreshPerBatch() throws Exception {
        assertBackingFreshPerBatch("floats", ColumnReader::getFloats);
    }

    @Test
    void doubleArrayFreshPerBatch() throws Exception {
        assertBackingFreshPerBatch("doubles", ColumnReader::getDoubles);
    }

    @Test
    void booleanArrayFreshPerBatch() throws Exception {
        assertBackingFreshPerBatch("flags", ColumnReader::getBooleans);
    }

    /// The leaf validity is reported through an always-fresh wrapper, so the
    /// load-bearing pin is its backing bitmap: `getLeafValidity().words()` must
    /// be a distinct `long[]` per batch. Both batches carry nulls, so neither
    /// collapses to the [dev.hardwood.Validity#NO_NULLS] singleton.
    @Test
    void leafValidityBitmapFreshPerBatch() throws Exception {
        assertBackingFreshPerBatch("ints", col -> col.getLeafValidity().words());
    }

    /// A batch's [BinaryValues] and the array its values are read from are fresh per batch.
    @Test
    void binaryBuffersFreshPerBatch() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE));
             ColumnReader col = reader.buildColumnReader("labels").batchSize(2).build()) {

            assertThat(col.nextBatch()).isTrue();
            BinaryValues binary0 = col.getBinaryValues();

            assertThat(col.nextBatch()).isTrue();
            BinaryValues binary1 = col.getBinaryValues();

            assertThat(binary0).as("getBinaryValues()").isNotSameAs(binary1);
            assertThat(binary0.buffer(0)).as("getBinaryValues() buffer").isNotSameAs(binary1.buffer(0));
        }
    }

    /// The layered case: for a `REPEATED` layer, `getLayerOffsets(k)`,
    /// `getLayerValidity(k).words()` and the leaf value array must all be fresh
    /// per batch. Both batches contain a null list, so the layer validity is
    /// backed in each.
    @Test
    void layerBuffersFreshPerBatch() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE));
             ColumnReader col = reader.buildColumnReader("nums.list.element").batchSize(2).build()) {

            assertThat(col.nextBatch()).isTrue();
            assertThat(col.getLayerKind(0)).isEqualTo(LayerKind.REPEATED);
            int[] offsets0 = col.getLayerOffsets(0);
            long[] layerValidity0 = col.getLayerValidity(0).words();
            int[] leaf0 = col.getInts();
            assertThat(layerValidity0).as("batch 0 list-layer validity must be backed").isNotNull();

            assertThat(col.nextBatch()).isTrue();
            int[] offsets1 = col.getLayerOffsets(0);
            long[] layerValidity1 = col.getLayerValidity(0).words();
            int[] leaf1 = col.getInts();
            assertThat(layerValidity1).as("batch 1 list-layer validity must be backed").isNotNull();

            assertThat(offsets0).as("getLayerOffsets(0) buffer").isNotSameAs(offsets1);
            assertThat(layerValidity0).as("getLayerValidity(0) bitmap").isNotSameAs(layerValidity1);
            assertThat(leaf0).as("nested leaf value array").isNotSameAs(leaf1);
        }
    }

    /// The non-aliasing guarantee is only useful if the retained array also
    /// keeps its contents — "never reuses **or overwrites**". Capture batch 0's
    /// values, advance, and assert the held array still reads batch 0's data
    /// (rows `[10, null]` → `ints[0] == 10`) and is a distinct object from
    /// batch 1's.
    @Test
    void retainedArrayNotOverwrittenAfterAdvance() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE));
             ColumnReader col = reader.buildColumnReader("ints").batchSize(2).build()) {

            assertThat(col.nextBatch()).isTrue();
            int[] batch0 = col.getInts();
            assertThat(batch0[0]).isEqualTo(10);

            assertThat(col.nextBatch()).isTrue();
            int[] batch1 = col.getInts();

            assertThat(batch1).isNotSameAs(batch0);
            // Batch 1 is rows [null, 40]; the real-items-only leaf holds 40.
            assertThat(batch1[batch1.length - 1]).isEqualTo(40);
            // The retained batch-0 array is untouched by the advance.
            assertThat(batch0[0]).isEqualTo(10);
        }
    }

    /// A filtered read fills the arrays of the column batches no reader sees again. What it returned
    /// for a batch keeps its contents until the read's end, for a filter that keeps some records of
    /// every batch, every record of some batches, and none of others. `value` equals `id`, and
    /// `label` is `rg<row group>_<id>`.
    @ParameterizedTest(name = "{0}")
    @MethodSource("filters")
    void retainedArraysOfAFilteredReadAreNotOverwritten(String name, FilterPredicate filter, LongPredicate matches)
            throws Exception {
        List<long[]> values = new ArrayList<>();
        List<BinaryValues> labels = new ArrayList<>();
        List<Integer> counts = new ArrayList<>();
        // on a context without threads the read decodes as it is polled, so later row groups are
        // decoded into what earlier batches handed back
        try (HardwoodContext context = HardwoodContext.create(0);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILTER_FILE), context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("value", "label"))
                     .filter(filter).batchSize(8).build()) {
            while (columns.nextBatch()) {
                counts.add(columns.getRecordCount());
                values.add(columns.getColumnReader("value").getLongs());
                labels.add(columns.getColumnReader("label").getBinaryValues());
            }
        }

        List<Long> readValues = new ArrayList<>();
        List<String> readLabels = new ArrayList<>();
        for (int b = 0; b < counts.size(); b++) {
            for (int i = 0; i < counts.get(b); i++) {
                readValues.add(values.get(b)[i]);
                BinaryValues binary = labels.get(b);
                int start = binary.start(i);
                readLabels.add(new String(binary.buffer(i), start, binary.end(i) - start, StandardCharsets.UTF_8));
            }
        }
        List<Long> expected = LongStream.rangeClosed(1, 300).filter(matches).boxed().toList();
        assertThat(readValues).isEqualTo(expected);
        assertThat(readLabels).isEqualTo(expected.stream().map(id -> "rg" + ((id - 1) / 100 + 1) + "_" + id).toList());
    }

    static Stream<Arguments> filters() {
        long[] thirds = LongStream.rangeClosed(1, 300).filter(id -> id % 3 == 0).toArray();
        return Stream.of(
                Arguments.of("some of every batch, filter-only column", FilterPredicate.in("id", thirds),
                        (LongPredicate) id -> id % 3 == 0),
                Arguments.of("some of every batch, projected column", FilterPredicate.in("value", thirds),
                        (LongPredicate) id -> id % 3 == 0),
                Arguments.of("whole batches and none", FilterPredicate.or(FilterPredicate.lt("id", 60L),
                        FilterPredicate.gt("id", 230L)), (LongPredicate) id -> id < 60 || id > 230));
    }

    /// What a filtered read returned of columns with nulls, of dictionary ids and of a struct's
    /// leaf: values, validity, layer validity and ids keep their contents until the read's end.
    @Test
    void retainedValidityAndIdsOfAFilteredReadAreNotOverwritten() throws Exception {
        int rows = 3_000;
        InMemoryOutputFile out = mixedColumns(rows);
        List<Retained> batches = new ArrayList<>();
        long[] ids = LongStream.range(0, rows).filter(id -> id % 3 == 0).toArray();
        try (HardwoodContext context = HardwoodContext.create(0);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()), context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("v", "city", "s.x"))
                     .filter(FilterPredicate.in("id", ids)).batchSize(100).build()) {
            while (columns.nextBatch()) {
                ColumnReader v = columns.getColumnReader("v");
                ColumnReader city = columns.getColumnReader("city");
                ColumnReader x = columns.getColumnReader("s.x");
                batches.add(new Retained(columns.getRecordCount(), v.getInts(), v.getLeafValidity(),
                        city.getBinaryDictionary(), city.getDictionaryIds(), city.getBinaryValues(), city.getLeafValidity(),
                        x.getLongs(), x.getLayerValidity(0), x.getLeafValidity()));
            }
        }

        List<String> read = new ArrayList<>();
        for (Retained batch : batches) {
            for (int i = 0; i < batch.count(); i++) {
                read.add(batch.row(i));
            }
        }
        List<String> expected = new ArrayList<>();
        for (long id : ids) {
            String x = id % 4 == 0 ? "no struct" : id % 9 == 0 ? "null" : String.valueOf(-id);
            String city = id % 7 == 0 ? "null/null" : "city" + id % 11 + "/city" + id % 11;
            expected.add((id % 5 == 0 ? "null" : id) + "/" + city + "/" + x);
        }
        assertThat(read).isEqualTo(expected);
    }

    private static InMemoryOutputFile mixedColumns(int rows) throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("v", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("city", LogicalType.string(), RepetitionType.OPTIONAL)
                .list("tags", RepetitionType.REQUIRED, element -> element.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .primitive("x", PhysicalType.INT64, RepetitionType.OPTIONAL))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema,
                WriterConfig.builder().rowGroupTargetRows(500).build())) {
            for (int i = 0; i < rows; i++) {
                int id = i;
                writer.rowWriter().writeRow(row -> {
                    row.setLong("id", id);
                    row.setList("tags", tags -> {
                        for (int j = 0; j < id % 4; j++) {
                            tags.addInt(id + j);
                        }
                    });
                    if (id % 5 == 0) {
                        row.setNull("v");
                    }
                    else {
                        row.setInt("v", id);
                    }
                    if (id % 7 == 0) {
                        row.setNull("city");
                    }
                    else {
                        row.setString("city", "city" + id % 11);
                    }
                    if (id % 4 == 0) {
                        row.setNull("s");
                    }
                    else if (id % 9 == 0) {
                        row.setStruct("s", s -> s.setNull("x"));
                    }
                    else {
                        row.setStruct("s", s -> s.setLong("x", -id));
                    }
                });
            }
        }
        return out;
    }

    @ParameterizedTest
    @CsvSource({ "false, 0", "true, 0", "false, 4", "true, 4" })
    void reuseMatchesDefaultForStructDictionaryAndRepeatedValues(boolean filtered, int threads) throws Exception {
        InMemoryOutputFile out = mixedColumns(3000);
        try (HardwoodContext context = HardwoodContext.create(threads);
             ParquetFileReader file = ParquetFileReader.open(InputFile.of(out.buffer()), context)) {
            ParquetFileReader.ColumnReadersBuilder builder = file.buildColumnReaders(ColumnProjection.all()).batchSize(100);
            if (filtered) {
                builder.filter(FilterPredicate.in("id", LongStream.range(0, 3000).filter(i -> i % 3 == 0).toArray()));
            }
            try (ColumnReaders expected = builder.build();
                 ColumnReaders actual = builder.reuseArrays().build()) {
                BinaryDictionary first = null;
                String entry = null;
                int rows = 0;
                while (expected.nextBatch()) {
                    assertThat(actual.nextBatch()).isTrue();
                    assertThat(actual.getRecordCount()).isEqualTo(expected.getRecordCount());
                    rows += actual.getRecordCount();
                    ColumnReader city = actual.getColumnReader("city");
                    ColumnReader reference = expected.getColumnReader("city");
                    assertThat(city.getDictionaryIds()).isNotNull().isEqualTo(reference.getDictionaryIds());
                    if (first == null) {
                        first = city.getBinaryDictionary();
                        entry = first.getString(0);
                    }
                    BinaryValues values = city.getBinaryValues();
                    BinaryValues referenceValues = reference.getBinaryValues();
                    ColumnReader x = actual.getColumnReader("s.x");
                    ColumnReader referenceX = expected.getColumnReader("s.x");
                    for (int i = 0; i < actual.getRecordCount(); i++) {
                        assertThat(values.getBinary(i)).isEqualTo(referenceValues.getBinary(i));
                        assertThat(x.getLayerValidity(0).isNull(i)).isEqualTo(referenceX.getLayerValidity(0).isNull(i));
                        assertThat(x.getLeafValidity().isNull(i)).isEqualTo(referenceX.getLeafValidity().isNull(i));
                        if (!x.getLeafValidity().isNull(i)) {
                            assertThat(x.getLongs()[i]).isEqualTo(referenceX.getLongs()[i]);
                        }
                    }
                    ColumnReader tags = actual.getColumnReader("tags.list.element");
                    ColumnReader referenceTags = expected.getColumnReader("tags.list.element");
                    assertThat(tags.getLayerOffsets(0)).isEqualTo(referenceTags.getLayerOffsets(0));
                    assertThat(tags.getInts()).isEqualTo(referenceTags.getInts());
                }
                assertThat(actual.nextBatch()).isFalse();
                assertThat(rows).isEqualTo(filtered ? 1000 : 3000);
                assertThat(first.getString(0)).isEqualTo(entry);
            }
        }
    }

    /// What a caller retained of one batch of `v`, `city` and `s.x`.
    private record Retained(int count, int[] v, Validity vValidity, BinaryDictionary dictionary, int[] cityIds,
                            BinaryValues cities, Validity cityValidity, long[] x, Validity structValidity, Validity xValidity) {

        /// Row `i`, with its city both by value and by dictionary id.
        String row(int i) {
            String city = cityValidity.isNull(i) ? "null/null"
                    : new String(cities.getBinary(i), StandardCharsets.UTF_8) + "/" + dictionary.getString(cityIds[i]);
            String xText = structValidity.isNull(i) ? "no struct" : xValidity.isNull(i) ? "null" : String.valueOf(x[i]);
            return (vValidity.isNull(i) ? "null" : v[i]) + "/" + city + "/" + xText;
        }
    }

    /// A filtered read fills the arrays of the batches no reader sees again: a column's arrays, for
    /// a filter that keeps few records, take a fraction of the column's size.
    ///
    /// The values are plain: bit-unpacking dictionary ids through the Vector API allocates until it is
    /// compiled, far more than the arrays do.
    @Test
    void aFilteredReadAllocatesLessThanItDecodes() throws Exception {
        int rows = 400_000;
        FileSchema schema = FileSchema.builder("schema")
                .primitive("a", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("b", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema,
                WriterConfig.builder().rowGroupTargetRows(50_000).defaultEncoding(ColumnEncoding.PLAIN).build())) {
            for (int i = 0; i < rows; i++) {
                long value = i % 100;
                writer.rowWriter().writeRow(row -> row.setLong("a", value).setLong("b", value));
            }
        }
        FilterPredicate filter = FilterPredicate.eq("b", 42L);
        // the first read loads classes
        assertThat(sumOfA(out, filter)).isEqualTo(42L * rows / 100);
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long before = threads.getCurrentThreadAllocatedBytes();
        sumOfA(out, filter);
        long allocated = threads.getCurrentThreadAllocatedBytes() - before;

        assertThat(allocated).isLessThan((long) rows * Long.BYTES);
    }

    /// The sum of `a` over the rows `filter` keeps, read and decoded on the calling thread.
    private static long sumOfA(InMemoryOutputFile file, FilterPredicate filter) throws IOException {
        long sum = 0;
        try (HardwoodContext context = HardwoodContext.create(0);
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file.buffer()), context);
             ColumnReader a = reader.buildColumnReader("a").filter(filter).batchSize(4096).build()) {
            while (a.nextBatch()) {
                for (long value : a.getLongs()) {
                    sum += value;
                }
            }
        }
        return sum;
    }

    /// Reads two batches of `column` and asserts that the backing storage
    /// returned by `accessor` is a distinct, non-null object across them. The
    /// fixture is sized so both `nextBatch()` calls succeed and (for validity)
    /// both return a backed bitmap.
    private static void assertBackingFreshPerBatch(String column, Function<ColumnReader, Object> accessor)
            throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE));
             ColumnReader col = reader.buildColumnReader(column).batchSize(2).build()) {

            assertThat(col.nextBatch()).isTrue();
            Object first = accessor.apply(col);
            assertThat(first).as("batch 0 backing array").isNotNull();

            assertThat(col.nextBatch()).isTrue();
            Object second = accessor.apply(col);
            assertThat(second).as("batch 1 backing array").isNotNull();

            assertThat(first).as("a later nextBatch() must not reuse an earlier batch's array")
                    .isNotSameAs(second);
        }
    }
}
