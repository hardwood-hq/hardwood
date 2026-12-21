/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks.accessors;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.benchmarks.BenchmarkData;
import dev.hardwood.benchmarks.accessors.StructAccessorFileGenerator.Nulls;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqStruct;

/// The row reader's typed accessors on the reader itself, on a struct, a map value and a list,
/// each read without a null test on a file without nulls. Every accessor family a row surface has
/// appears by name and by index on the struct, physical and logical, so a change to how one
/// surface reaches a column's values shows against the others.
///
/// The corpus is generated on demand from `@Setup` ([StructAccessorFileGenerator], `accessors_none`).
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms2g", "-Xmx2g" })
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class StructAccessorReadBenchmark {

    private Path path;
    private HardwoodContext context;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        path = StructAccessorFileGenerator.ensureAccessorFile(Path.of(BenchmarkData.dir()), Nulls.NONE,
                BenchmarkData.rows());
        context = HardwoodContext.create();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        context.close();
    }

    @Benchmark
    public long flatPhysical() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getLong(3) + (long) rows.getDouble(4);
            }
        }
        return sum;
    }

    @Benchmark
    public long flatLogical() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getTimestamp(0).getNano() + rows.getDecimal(1).scale() + rows.getTime(2).getNano();
            }
        }
        return sum;
    }

    @Benchmark
    public long structPhysicalByName() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += s.getLong("l") + (long) s.getDouble("d") + s.getInt("i") + (s.getBoolean("b") ? 1 : 0);
            }
        }
        return sum;
    }

    @Benchmark
    public long structPhysicalByIndex() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += s.getLong(0) + (long) s.getDouble(1) + s.getInt(2) + (s.getBoolean(3) ? 1 : 0);
            }
        }
        return sum;
    }

    @Benchmark
    public long structLogicalByName() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += s.getTimestamp("ts").getNano() + s.getDecimal("dec").scale() + s.getTime("t").getNano();
            }
        }
        return sum;
    }

    @Benchmark
    public long structLogicalByIndex() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += s.getTimestamp(4).getNano() + s.getDecimal(5).scale() + s.getTime(6).getNano();
            }
        }
        return sum;
    }

    @Benchmark
    public long structBinary() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += s.getBinary("bin")[0] + s.getBinary(7)[1];
            }
        }
        return sum;
    }

    @Benchmark
    public long mapPhysical() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getMap(6).getEntries().get(0).getLongValue();
            }
        }
        return sum;
    }

    @Benchmark
    public long mapLogical() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getMap(6).getEntries().get(0).getTimestampValue().getNano();
            }
        }
        return sum;
    }

    @Benchmark
    public long listLogical() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                List<BigDecimal> decimals = rows.getList(7).decimals();
                for (int i = 0, n = decimals.size(); i < n; i++) {
                    sum += decimals.get(i).scale();
                }
            }
        }
        return sum;
    }
    @Benchmark
    public long structStringByName() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += s.getString("str").length();
            }
        }
        return sum;
    }

    @Benchmark
    public long structStringByIndex() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += s.getString(8).length();
            }
        }
        return sum;
    }

    @Benchmark
    public long mapStringKey() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getMap(6).getEntries().get(0).getStringKey().length();
            }
        }
        return sum;
    }

    @Benchmark
    public long mapLookup() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getMap(6).getEntry("k").getLongValue();
            }
        }
        return sum;
    }

    @Benchmark
    public long flatPhysicalByName() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                sum += rows.getLong("l") + (long) rows.getDouble("d");
            }
        }
        return sum;
    }
}
