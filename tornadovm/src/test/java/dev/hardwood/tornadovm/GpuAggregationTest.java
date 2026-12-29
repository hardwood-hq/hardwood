/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.jfr.AbstractJfrRecorderTest;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.tornadovm.internal.GpuRowGroupsEvent;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.DataPageVersion;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;
import jdk.jfr.consumer.RecordedEvent;

import static dev.hardwood.reader.FilterPredicate.and;
import static dev.hardwood.reader.FilterPredicate.eq;
import static dev.hardwood.reader.FilterPredicate.gt;
import static dev.hardwood.reader.FilterPredicate.gtEq;
import static dev.hardwood.reader.FilterPredicate.in;
import static dev.hardwood.reader.FilterPredicate.isNotNull;
import static dev.hardwood.reader.FilterPredicate.isNull;
import static dev.hardwood.reader.FilterPredicate.lt;
import static dev.hardwood.reader.FilterPredicate.ltEq;
import static dev.hardwood.reader.FilterPredicate.not;
import static dev.hardwood.reader.FilterPredicate.notEq;
import static dev.hardwood.reader.FilterPredicate.or;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.data.Offset.offset;

/// Computes aggregates under filters on the device and on the host, and checks them against the
/// rows Hardwood's own filtered [RowReader] returns.
class GpuAggregationTest extends AbstractJfrRecorderTest {

    private static final int ROWS = 60_000;
    private static final List<String> COLUMNS = List.of("a", "b", "c", "d");

    @TempDir
    static Path dir;

    private static final List<Aggregate> EVERYTHING = List.of(Aggregate.count(),
            Aggregate.sum("a"), Aggregate.sum("b"), Aggregate.sum("c"), Aggregate.sum("d"),
            Aggregate.min("a"), Aggregate.max("a"), Aggregate.min("b"), Aggregate.max("b"),
            Aggregate.min("c"), Aggregate.max("c"), Aggregate.min("d"), Aggregate.max("d"),
            Aggregate.sumOfProducts("a", "a"), Aggregate.sumOfProducts("b", "b"),
            Aggregate.sumOfProducts("c", "c"), Aggregate.sumOfProducts("d", "d"));

    static Stream<Arguments> queries() {
        List<FilterPredicate> filters = new ArrayList<>();
        filters.add(null);
        filters.add(and(gtEq("d", 100.0), lt("d", 40_000.0), ltEq("b", 7_000_000_049L), lt("a", 1_000_000)));
        filters.add(or(eq("b", 3_000_000_021L), isNull("a")));
        filters.add(not(or(lt("a", 0), isNull("c"))));
        filters.add(in("a", 26, 57, 88, 119, -5_000));
        filters.add(in("c", 0.5f, 1.5f, Float.NaN));
        filters.add(gt("c", 1.0f));
        filters.add(eq("d", -0.0));
        filters.add(eq("d", 0.0));
        filters.add(notEq("d", Double.NaN));
        filters.add(and(isNotNull("a"), isNotNull("c"), or(gt("b", 5_000_000_000L), lt("d", 50.0))));
        filters.add(lt("d", -1.0));
        List<Arguments> queries = new ArrayList<>();
        for (Compression compression : List.of(Compression.snappy(), Compression.zstd())) {
            for (ColumnEncoding encoding : List.of(ColumnEncoding.AUTO, ColumnEncoding.BYTE_STREAM_SPLIT)) {
                for (int f = 0; f < filters.size(); f++) {
                    for (GpuScanOptions.Decoder decoder : GpuScanOptions.Decoder.values()) {
                        queries.add(Arguments.of(compression, encoding, f, filters.get(f), decoder));
                    }
                }
            }
        }
        return queries.stream();
    }

    @ParameterizedTest(name = "{0} {1} filter {2} {4}")
    @MethodSource("queries")
    void matchesTheFilteredRowReader(Compression compression, ColumnEncoding encoding, int index,
                                     FilterPredicate filter, GpuScanOptions.Decoder decoder) throws IOException {
        Path file = write(compression, encoding);
        Expected expected = Expected.of(file, filter);
        AggregateResult result;
        try (HardwoodContext context = HardwoodContext.create()) {
            result = GpuAggregation.run(context, List.of(InputFile.of(file)), filter, EVERYTHING,
                    GpuScanOptions.defaults().withDecoder(decoder));
        }
        expected.check(result, decoder + " " + filter);

        // cuDF decodes every encoding; the kernels leave BYTE_STREAM_SPLIT to the host
        String reader = switch (decoder) {
            case AUTO, CUDF -> GpuRowGroupsEvent.DECODER_CUDF;
            case KERNELS -> encoding == ColumnEncoding.BYTE_STREAM_SPLIT ? GpuRowGroupsEvent.DECODER_HOST
                    : GpuRowGroupsEvent.DECODER_KERNELS;
            case HOST -> GpuRowGroupsEvent.DECODER_HOST;
        };
        awaitEvents();
        List<RecordedEvent> reads = events("dev.hardwood.GpuRowGroups").toList();
        assertThat(reads).isNotEmpty();
        assertThat(reads).extracting(e -> e.getString("decoder")).containsOnly(reader);
        assertThat(reads.stream().mapToLong(e -> e.getLong("rows")).sum()).isPositive();
    }

    @Test
    void aPreparedAggregationRunsOverManyFiles() throws IOException {
        Path snappy = write(Compression.snappy(), ColumnEncoding.AUTO);
        Path zstd = write(Compression.zstd(), ColumnEncoding.BYTE_STREAM_SPLIT);
        FilterPredicate filter = and(gtEq("d", 100.0), isNotNull("a"));
        List<Aggregate> aggregates = List.of(Aggregate.count(), Aggregate.sum("b"), Aggregate.max("c"));
        FileSchema schema;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(snappy))) {
            schema = reader.getFileSchema();
        }
        for (GpuScanOptions.Decoder decoder : GpuScanOptions.Decoder.values()) {
            try (HardwoodContext context = HardwoodContext.create();
                 PreparedAggregation prepared = GpuAggregation.prepare(context, schema, filter, aggregates,
                         GpuScanOptions.defaults().withDecoder(decoder))) {
                for (Path file : List.of(snappy, zstd, snappy)) {
                    AggregateResult result = prepared.run(List.of(InputFile.of(file)));
                    AggregateResult once = GpuAggregation.run(context, List.of(InputFile.of(file)), filter, aggregates,
                            GpuScanOptions.defaults().withDecoder(GpuScanOptions.Decoder.HOST));
                    assertThat(result.getLong(0)).as(decoder + " count").isEqualTo(once.getLong(0));
                    assertThat(result.getLong(1)).as(decoder + " sum").isEqualTo(once.getLong(1));
                    assertThat(Double.doubleToRawLongBits(result.getDouble(2))).as(decoder + " max")
                            .isEqualTo(Double.doubleToRawLongBits(once.getDouble(2)));
                }
                AggregateResult both = prepared.run(List.of(InputFile.of(snappy), InputFile.of(zstd)));
                assertThat(both.getLong(0)).isEqualTo(2 * prepared.run(List.of(InputFile.of(snappy))).getLong(0));
            }
        }
    }

    @Test
    void aPreparedAggregationRefusesFilesOfAnotherSchema() throws IOException {
        Path file = write(Compression.snappy(), ColumnEncoding.AUTO);
        FileSchema other = FileSchema.builder("other")
                .primitive("a", PhysicalType.INT64, RepetitionType.OPTIONAL)
                .build();
        try (HardwoodContext context = HardwoodContext.create();
             PreparedAggregation prepared = GpuAggregation.prepare(context, other, null, List.of(Aggregate.sum("a")),
                     GpuScanOptions.defaults())) {
            assertThatThrownBy(() -> prepared.run(List.of(InputFile.of(file))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Column 'a' is INT32 null (max definition level 1), not the INT64 null (max "
                            + "definition level 1) the aggregation was prepared for");
            prepared.close();
            assertThatThrownBy(() -> prepared.run(List.of(InputFile.of(file))))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("The prepared aggregation is closed");
        }
    }

    @Test
    void refusesWhatTheDeviceDoesNotCompute() throws IOException {
        Path file = write(Compression.snappy(), ColumnEncoding.AUTO);
        try (HardwoodContext context = HardwoodContext.create()) {
            assertThatThrownBy(() -> GpuAggregation.run(context, List.of(InputFile.of(file)), null,
                    List.of(Aggregate.sumOfProducts("a", "b")), GpuScanOptions.defaults()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("A sum of products takes two columns of one type, not INT32 'a' and INT64 'b'");
            assertThatThrownBy(() -> GpuAggregation.run(context, List.of(InputFile.of(file)), null, List.of(),
                    GpuScanOptions.defaults()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("A query computes at least one aggregate");
        }
    }

    @Test
    void anEmptySelectionGivesNulls() throws IOException {
        Path file = write(Compression.snappy(), ColumnEncoding.AUTO);
        try (HardwoodContext context = HardwoodContext.create()) {
            AggregateResult result = GpuAggregation.run(context, List.of(InputFile.of(file)), lt("a", -1_000_000),
                    List.of(Aggregate.count(), Aggregate.sum("a"), Aggregate.max("d")), GpuScanOptions.defaults());
            assertThat(result.getLong(0)).isZero();
            assertThat(result.isNull(1)).isTrue();
            assertThat(result.isNull(2)).isTrue();
            assertThatThrownBy(() -> result.getLong(1)).isInstanceOf(IllegalStateException.class)
                    .hasMessage("Aggregate 1 (SUM(a)) saw no value");
        }
    }

    /// a: optional INT32, a null every 7th row; b: required INT64, 13 distinct values; c: optional
    /// FLOAT, 5 distinct values and NaN, a null every 11th row; d: required DOUBLE rising with the row,
    /// with NaN, -0.0 and 0.0 among its values.
    private static Path write(Compression compression, ColumnEncoding encoding) throws IOException {
        FileSchema schema = FileSchema.builder("query")
                .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("b", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("c", PhysicalType.FLOAT, RepetitionType.OPTIONAL)
                .primitive("d", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        WriterConfig.Builder config = WriterConfig.builder()
                .compression(compression)
                .dataPageVersion(DataPageVersion.V2)
                .pageTargetRows(5_000)
                .rowGroupTargetRows(15_000);
        if (encoding == ColumnEncoding.BYTE_STREAM_SPLIT) {
            config.columnEncoding("c", encoding).columnEncoding("d", encoding);
        }
        Path path = Files.createTempFile(dir, "query", ".parquet");
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema, config.build())) {
            for (int i = 0; i < ROWS; i++) {
                int row = i;
                writer.rowWriter().writeRow(r -> {
                    if (row % 7 != 0) {
                        r.setInt("a", row * 31 - 5_000);
                    }
                    r.setLong("b", (row % 13) * 1_000_000_007L);
                    if (row % 11 != 0) {
                        r.setFloat("c", row % 97 == 0 ? Float.NaN : (row % 5) * 0.5f);
                    }
                    r.setDouble("d", d(row));
                });
            }
        }
        return path;
    }

    private static double d(int row) {
        if (row % 1_009 == 0) {
            return Double.NaN;
        }
        if (row % 1_013 == 0) {
            return -0.0;
        }
        if (row % 1_019 == 0) {
            return 0.0;
        }
        return row * 1.25 - 1_000.0;
    }

    /// The aggregates of the rows the filtered [RowReader] returns.
    private record Expected(long count, long[] longs, double[] doubles, long[] counts) {

        static Expected of(Path file, FilterPredicate filter) throws IOException {
            int n = EVERYTHING.size();
            long[] longs = new long[n];
            double[] doubles = new double[n];
            long[] counts = new long[n];
            long count = 0;
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
                 RowReader rows = filter == null ? reader.rowReader() : reader.buildRowReader().filter(filter).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    count++;
                    for (int i = 1; i < n; i++) {
                        accumulate(EVERYTHING.get(i), rows, i, longs, doubles, counts);
                    }
                }
            }
            return new Expected(count, longs, doubles, counts);
        }

        private static void accumulate(Aggregate aggregate, RowReader row, int i, long[] longs, double[] doubles,
                                       long[] counts) {
            String column = aggregate.column();
            if (row.isNull(column)) {
                return;
            }
            boolean floating = column.equals("c") || column.equals("d");
            double value = column.equals("c") ? row.getFloat(column) : column.equals("d") ? row.getDouble(column) : 0;
            long bits = column.equals("a") ? row.getInt(column) : column.equals("b") ? row.getLong(column) : 0;
            boolean first = counts[i] == 0;
            counts[i]++;
            switch (aggregate.kind()) {
                case SUM -> {
                    longs[i] += bits;
                    doubles[i] += value;
                }
                case SUM_OF_PRODUCTS -> {
                    longs[i] += bits * bits;
                    doubles[i] += value * value;
                }
                case MIN -> {
                    longs[i] = first || bits < longs[i] ? bits : longs[i];
                    doubles[i] = floating && (first || Double.compare(value, doubles[i]) < 0) ? value : doubles[i];
                }
                case MAX -> {
                    longs[i] = first || bits > longs[i] ? bits : longs[i];
                    doubles[i] = floating && (first || Double.compare(value, doubles[i]) > 0) ? value : doubles[i];
                }
                default -> throw new IllegalStateException("Unexpected " + aggregate);
            }
        }

        void check(AggregateResult result, String what) {
            assertThat(result.getLong(0)).as(what + ": count").isEqualTo(count);
            for (int i = 1; i < EVERYTHING.size(); i++) {
                Aggregate aggregate = EVERYTHING.get(i);
                String label = what + ": " + aggregate;
                assertThat(result.isNull(i)).as(label + " is null").isEqualTo(counts[i] == 0);
                if (counts[i] == 0) {
                    continue;
                }
                boolean floating = aggregate.column().equals("c") || aggregate.column().equals("d");
                if (!floating) {
                    assertThat(result.getLong(i)).as(label).isEqualTo(longs[i]);
                }
                else if (aggregate.kind() == Aggregate.Kind.MIN || aggregate.kind() == Aggregate.Kind.MAX) {
                    assertThat(Double.doubleToRawLongBits(result.getDouble(i))).as(label)
                            .isEqualTo(Double.doubleToRawLongBits(doubles[i]));
                }
                else if (Double.isNaN(doubles[i])) {
                    assertThat(result.getDouble(i)).as(label).isNaN();
                }
                else {
                    assertThat(result.getDouble(i)).as(label)
                            .isCloseTo(doubles[i], offset(Math.abs(doubles[i]) * 1e-12));
                }
            }
        }
    }
}
