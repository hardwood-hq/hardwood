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
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqStruct;

/// Structs created below a list, a map and another struct, each read through its children. Every
/// read creates a struct flyweight per element, so what a flyweight looks up when it is created
/// shows here.
///
/// The corpus is generated on demand from `@Setup` ([StructAccessorFileGenerator], `nested_structs`).
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms2g", "-Xmx2g" })
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class NestedStructReadBenchmark {

    private Path path;
    private HardwoodContext context;

    @Setup(Level.Trial)
    public void setup() throws IOException {
        path = StructAccessorFileGenerator.ensureNestedFile(Path.of(BenchmarkData.dir()), BenchmarkData.rows());
        context = HardwoodContext.create();
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        context.close();
    }

    @Benchmark
    public long listOfStructs() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                List<PqStruct> items = rows.getList(0).structs();
                for (int i = 0, n = items.size(); i < n; i++) {
                    PqStruct s = items.get(i);
                    sum += s.getLong("l") + (long) s.getDouble("d");
                }
            }
        }
        return sum;
    }

    @Benchmark
    public long mapOfStructs() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getMap(1).getEntries().get(0).getStructValue();
                sum += s.getLong("l") + (long) s.getDouble("d");
            }
        }
        return sum;
    }

    @Benchmark
    public long structInStructByName() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct outer = rows.getStruct(2);
                PqStruct inner = outer.getStruct("inner");
                sum += inner.getLong("l") + (long) inner.getDouble("d") + outer.getLong("x");
            }
        }
        return sum;
    }

    @Benchmark
    public long structInStructByIndex() throws IOException {
        long sum = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct outer = rows.getStruct(2);
                PqStruct inner = outer.getStruct(0);
                sum += inner.getLong(0) + (long) inner.getDouble(1) + outer.getLong(1);
            }
        }
        return sum;
    }
}
