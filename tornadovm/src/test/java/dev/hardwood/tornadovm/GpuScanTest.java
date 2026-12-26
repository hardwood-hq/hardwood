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
import java.util.Arrays;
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
import dev.hardwood.Validity;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.DataPageVersion;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Scans files written under every codec, page version and encoding on the device and checks every
/// column, value and null against Hardwood's own [ColumnReader].
class GpuScanTest {

    private static final int ROWS = 50_000;
    private static final List<String> COLUMNS = List.of("a", "b", "c", "d");

    @TempDir
    static Path dir;

    static Stream<Arguments> layouts() {
        List<Arguments> layouts = new ArrayList<>();
        for (Compression compression : List.of(Compression.uncompressed(), Compression.snappy(), Compression.zstd(),
                Compression.gzip())) {
            for (DataPageVersion version : DataPageVersion.values()) {
                for (ColumnEncoding encoding : List.of(ColumnEncoding.AUTO, ColumnEncoding.PLAIN,
                        ColumnEncoding.BYTE_STREAM_SPLIT)) {
                    layouts.add(Arguments.of(compression, version, encoding));
                }
            }
        }
        return layouts.stream();
    }

    @ParameterizedTest
    @MethodSource("layouts")
    void deviceDecodeMatchesTheColumnReader(Compression compression, DataPageVersion version, ColumnEncoding encoding)
            throws IOException {
        Path file = write(compression, version, encoding, ROWS);
        Expected expected = Expected.read(file);
        for (GpuScanOptions.Decoder decoder : List.of(GpuScanOptions.Decoder.AUTO, GpuScanOptions.Decoder.KERNELS,
                GpuScanOptions.Decoder.HOST)) {
            try (HardwoodContext context = HardwoodContext.create();
                 GpuScan scan = GpuScan.open(context, List.of(InputFile.of(file)), COLUMNS, null,
                         GpuScanOptions.defaults().withDecoder(decoder))) {
                assertThat(scan.rows()).isEqualTo(ROWS);
                int at = 0;
                boolean onDevice = false;
                while (scan.next()) {
                    DeviceTable table = scan.table();
                    for (int c = 0; c < COLUMNS.size(); c++) {
                        DeviceColumn column = table.columns().get(c);
                        onDevice |= column.decodedOnDevice();
                        expected.check(c, column, at);
                    }
                    at += table.rows();
                }
                assertThat(at).isEqualTo(ROWS);
                // every layout but BYTE_STREAM_SPLIT decodes on the device under AUTO
                assertThat(onDevice).as("decoded on the device")
                        .isEqualTo(decoder != GpuScanOptions.Decoder.HOST && encoding != ColumnEncoding.BYTE_STREAM_SPLIT);
            }
        }
    }

    @Test
    void readsSeveralFilesAsOneScan() throws IOException {
        Path first = write(Compression.zstd(), DataPageVersion.V2, ColumnEncoding.AUTO, ROWS);
        Path second = write(Compression.snappy(), DataPageVersion.V1, ColumnEncoding.AUTO, ROWS / 2);
        Expected one = Expected.read(first);
        Expected two = Expected.read(second);
        try (HardwoodContext context = HardwoodContext.create();
             GpuScan scan = GpuScan.open(context, List.of(InputFile.of(first), InputFile.of(second)), COLUMNS, null,
                     GpuScanOptions.defaults())) {
            assertThat(scan.rows()).isEqualTo(ROWS + ROWS / 2);
            // the first file's rows come first, its row groups ending where it ends
            int at = 0;
            while (scan.next()) {
                DeviceTable table = scan.table();
                boolean inFirst = at < ROWS;
                for (int c = 0; c < COLUMNS.size(); c++) {
                    (inFirst ? one : two).check(c, table.columns().get(c), inFirst ? at : at - ROWS);
                }
                at += table.rows();
            }
            assertThat(at).isEqualTo(ROWS + ROWS / 2);
        }
    }

    @Test
    void filterDropsRowGroupsByStatistics() throws IOException {
        Path file = write(Compression.snappy(), DataPageVersion.V1, ColumnEncoding.AUTO, ROWS);
        try (HardwoodContext context = HardwoodContext.create();
             GpuScan scan = GpuScan.open(context, List.of(InputFile.of(file)), List.of("a", "d"),
                     FilterPredicate.lt("d", 10.0), GpuScanOptions.defaults())) {
            // d = row * 1.25 rises with the row, so only the first row group of 12,500 holds d < 10
            assertThat(scan.rows()).isEqualTo(12_500);
            assertThat(scan.next()).isTrue();
            assertThat(scan.table().rows()).isEqualTo(12_500);
            assertThat(scan.next()).isFalse();
            assertThatThrownBy(scan::table).isInstanceOf(IllegalStateException.class)
                    .hasMessage("No row group: call next() first");
        }
    }

    @Test
    void refusesAValueOfAnotherType() throws IOException {
        Path file = write(Compression.uncompressed(), DataPageVersion.V1, ColumnEncoding.AUTO, 1_000);
        try (HardwoodContext context = HardwoodContext.create();
             GpuScan scan = GpuScan.open(context, List.of(InputFile.of(file)), List.of("a"), null,
                     GpuScanOptions.defaults())) {
            assertThat(scan.next()).isTrue();
            assertThatThrownBy(() -> scan.table().column("a").longs()).isInstanceOf(IllegalStateException.class)
                    .hasMessage("Column 'a' is INT32, its values are not a long[]");
            assertThatThrownBy(() -> scan.table().column("z")).isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("The scan does not project column 'z'");
        }
    }

    /// a: optional INT32, a null every 7th row; b: required INT64, 13 distinct values; c: optional
    /// FLOAT, 5 distinct values and NaN, a null every 11th row; d: required DOUBLE rising with the
    /// row.
    private static Path write(Compression compression, DataPageVersion version, ColumnEncoding encoding, int rows)
            throws IOException {
        FileSchema schema = FileSchema.builder("scan")
                .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("b", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("c", PhysicalType.FLOAT, RepetitionType.OPTIONAL)
                .primitive("d", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        WriterConfig.Builder config = WriterConfig.builder()
                .compression(compression)
                .dataPageVersion(version)
                .pageTargetRows(4_000)
                .rowGroupTargetRows(12_500);
        if (encoding == ColumnEncoding.BYTE_STREAM_SPLIT) {
            // BYTE_STREAM_SPLIT only for the floating-point columns, the device decodes the rest
            config.columnEncoding("c", encoding).columnEncoding("d", encoding);
        }
        else {
            config.defaultEncoding(encoding);
        }
        Path path = Files.createTempFile(dir, "scan", ".parquet");
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema, config.build())) {
            for (int i = 0; i < rows; i++) {
                int row = i;
                writer.rowWriter().writeRow(r -> {
                    if (row % 7 != 0) {
                        r.setInt("a", row * 31 - 5_000);
                    }
                    r.setLong("b", (row % 13) * 1_000_000_007L);
                    if (row % 11 != 0) {
                        r.setFloat("c", row % 97 == 0 ? Float.NaN : (row % 5) * 0.5f);
                    }
                    r.setDouble("d", row * 1.25);
                });
            }
        }
        return path;
    }

    /// Every column of a file as Hardwood's [ColumnReader] reads it.
    private record Expected(int[] a, long[] b, float[] c, double[] d, boolean[][] nulls) {

        static Expected read(Path file) throws IOException {
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
                int rows = Math.toIntExact(reader.getFileMetaData().numRows());
                int[] a = new int[rows];
                long[] b = new long[rows];
                float[] c = new float[rows];
                double[] d = new double[rows];
                boolean[][] nulls = new boolean[COLUMNS.size()][rows];
                for (int col = 0; col < COLUMNS.size(); col++) {
                    try (ColumnReader column = reader.columnReader(COLUMNS.get(col))) {
                        int at = 0;
                        while (column.nextBatch()) {
                            int n = column.getValueCount();
                            switch (col) {
                                case 0 -> System.arraycopy(column.getInts(), 0, a, at, n);
                                case 1 -> System.arraycopy(column.getLongs(), 0, b, at, n);
                                case 2 -> System.arraycopy(column.getFloats(), 0, c, at, n);
                                default -> System.arraycopy(column.getDoubles(), 0, d, at, n);
                            }
                            Validity validity = column.getLeafValidity();
                            for (int i = 0; i < n; i++) {
                                nulls[col][at + i] = validity.isNull(i);
                            }
                            at += n;
                        }
                        assertThat(at).isEqualTo(rows);
                    }
                }
                return new Expected(a, b, c, d, nulls);
            }
        }

        void check(int col, DeviceColumn column, int at) {
            int rows = column.rows();
            Validity validity = column.validity();
            boolean[] actualNulls = new boolean[rows];
            for (int i = 0; i < rows; i++) {
                actualNulls[i] = validity.isNull(i);
            }
            String what = "column " + COLUMNS.get(col) + " rows " + at + "..";
            assertThat(actualNulls).as(what).isEqualTo(Arrays.copyOfRange(nulls[col], at, at + rows));
            switch (col) {
                case 0 -> assertThat(column.ints()).as(what).isEqualTo(Arrays.copyOfRange(a, at, at + rows));
                case 1 -> assertThat(column.longs()).as(what).isEqualTo(Arrays.copyOfRange(b, at, at + rows));
                case 2 -> assertThat(bits(column.floats())).as(what)
                        .isEqualTo(bits(Arrays.copyOfRange(c, at, at + rows)));
                default -> assertThat(column.doubles()).as(what).isEqualTo(Arrays.copyOfRange(d, at, at + rows));
            }
        }

        private static int[] bits(float[] values) {
            int[] bits = new int[values.length];
            for (int i = 0; i < values.length; i++) {
                bits[i] = Float.floatToRawIntBits(values[i]);
            }
            return bits;
        }
    }
}
