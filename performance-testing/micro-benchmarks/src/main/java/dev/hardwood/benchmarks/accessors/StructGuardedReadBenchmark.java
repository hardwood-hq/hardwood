/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks.accessors;

import java.io.IOException;
import java.nio.file.Path;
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

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.benchmarks.BenchmarkData;
import dev.hardwood.benchmarks.accessors.StructAccessorFileGenerator.Nulls;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqStruct;

/// A struct's children read behind a null test, `isNull(x) ? … : getX(x)`, by name and by index,
/// on primitive and on object accessors. The read is cheap only where the null test and the
/// accessor test a value's presence the same way, so that the JIT folds the two tests into one;
/// with nulls in the data a second test is mispredicted, which `nulls = half` shows.
///
/// The corpus is generated on demand from `@Setup` ([StructAccessorFileGenerator], `accessors_<nulls>`).
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms2g", "-Xmx2g" })
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class StructGuardedReadBenchmark {

    @Param({ "none", "half" })
    private String nulls;

    private Path path;
    private HardwoodContext context;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        path = StructAccessorFileGenerator.ensureAccessorFile(Path.of(BenchmarkData.dir()),
                Nulls.valueOf(nulls.toUpperCase()), BenchmarkData.rows());
        context = HardwoodContext.create();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        context.close();
    }

    @Benchmark
    public long primitiveByName() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += (s.isNull("l") ? 0 : s.getLong("l")) + (s.isNull("d") ? 0 : (long) s.getDouble("d"))
                        + (s.isNull("i") ? 0 : s.getInt("i")) + (!s.isNull("b") && s.getBoolean("b") ? 1 : 0);
            }
        }
        return sum;
    }

    @Benchmark
    public long primitiveByIndex() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += (s.isNull(0) ? 0 : s.getLong(0)) + (s.isNull(1) ? 0 : (long) s.getDouble(1))
                        + (s.isNull(2) ? 0 : s.getInt(2)) + (!s.isNull(3) && s.getBoolean(3) ? 1 : 0);
            }
        }
        return sum;
    }

    @Benchmark
    public long objectByName() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += (s.isNull("ts") ? 0 : s.getTimestamp("ts").getNano())
                        + (s.isNull("bin") ? 0 : s.getBinary("bin")[0]);
            }
        }
        return sum;
    }

    @Benchmark
    public long objectByIndex() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct(5);
                sum += (s.isNull(4) ? 0 : s.getTimestamp(4).getNano())
                        + (s.isNull(7) ? 0 : s.getBinary(7)[0]);
            }
        }
        return sum;
    }
}
