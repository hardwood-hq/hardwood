/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks.accessors;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.apache.avro.LogicalTypes;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.parquet.hadoop.ParquetWriter;

import dev.hardwood.benchmarks.BenchmarkData;
import dev.hardwood.benchmarks.BenchmarkWriter;

/// Generates the corpus of the row accessor benchmarks ([StructAccessorReadBenchmark],
/// [StructGuardedReadBenchmark], [NestedStructReadBenchmark]). Each file is skipped when
/// present; its name carries the page version and row count, see [BenchmarkWriter#corpusFile].
///
/// The accessor file (`accessors_<nulls>`) has, in this order, the flat columns `ts`
/// (`TIMESTAMP(MICROS)`), `dec` (`DECIMAL(9, 2)` over a 4-byte fixed), `t` (`TIME(MICROS)`), `l`
/// (`INT64`) and `d` (`DOUBLE`); a struct `s` of the optional children `l`, `d`, `i` (`INT32`),
/// `b` (`BOOLEAN`), `ts`, `dec`, `t`, `bin` (`BYTE_ARRAY`) and `str` (`STRING`); a map `m` of one string key to a
/// timestamp per row; and a list `lt` of two decimals per row. The struct's children are null with
/// the [Nulls] share; nothing else is null.
///
/// The nested file (`nested_structs`) has a list `ls` of two structs `{l, d}` per row, a map `ms`
/// of one key to such a struct, and a struct `ns` of such a struct `inner` and an `INT64` `x`.
public final class StructAccessorFileGenerator {

    private static final long SEED = 971L;

    private StructAccessorFileGenerator() {
    }

    /// The share of null values among the children of the accessor file's struct.
    public enum Nulls {
        NONE("none", 0.0),
        HALF("half", 0.5);

        private final String token;
        private final double probability;

        Nulls(String token, double probability) {
            this.token = token;
            this.probability = probability;
        }

        public String token() {
            return token;
        }
    }

    public static Path accessorFile(Path dir, Nulls nulls, long rows) {
        return BenchmarkWriter.corpusFile(dir, "accessors_" + nulls.token(), rows);
    }

    public static Path nestedFile(Path dir, long rows) {
        return BenchmarkWriter.corpusFile(dir, "nested_structs", rows);
    }

    /// Writes the accessor file for `nulls` if it is not already present, and returns it.
    public static Path ensureAccessorFile(Path dir, Nulls nulls, long rows) throws IOException {
        Path path = accessorFile(dir, nulls, rows);
        if (!BenchmarkWriter.present(path)) {
            Files.createDirectories(dir);
            System.out.printf("Generating accessor corpus nulls=%s (%,d rows)...%n", nulls.token(), rows);
            writeAccessorFile(path, nulls, rows);
        }
        return path;
    }

    /// Writes the nested file if it is not already present, and returns it.
    public static Path ensureNestedFile(Path dir, long rows) throws IOException {
        Path path = nestedFile(dir, rows);
        if (!BenchmarkWriter.present(path)) {
            Files.createDirectories(dir);
            System.out.printf("Generating nested struct corpus (%,d rows)...%n", rows);
            writeNestedFile(path, rows);
        }
        return path;
    }

    private static void writeAccessorFile(Path path, Nulls nulls, long rows) throws IOException {
        Schema timestamp = LogicalTypes.timestampMicros().addToSchema(Schema.create(Schema.Type.LONG));
        Schema decimal = LogicalTypes.decimal(9, 2)
                .addToSchema(Schema.createFixed("dec4", null, "dev.hardwood.benchmarks", 4));
        Schema time = LogicalTypes.timeMicros().addToSchema(Schema.create(Schema.Type.LONG));
        Schema struct = SchemaBuilder.record("s").fields()
                .name("l").type(BenchmarkWriter.optional(Schema.create(Schema.Type.LONG))).withDefault(null)
                .name("d").type(BenchmarkWriter.optional(Schema.create(Schema.Type.DOUBLE))).withDefault(null)
                .name("i").type(BenchmarkWriter.optional(Schema.create(Schema.Type.INT))).withDefault(null)
                .name("b").type(BenchmarkWriter.optional(Schema.create(Schema.Type.BOOLEAN))).withDefault(null)
                .name("ts").type(BenchmarkWriter.optional(timestamp)).withDefault(null)
                .name("dec").type(BenchmarkWriter.optional(decimal)).withDefault(null)
                .name("t").type(BenchmarkWriter.optional(time)).withDefault(null)
                .name("bin").type(BenchmarkWriter.optional(Schema.create(Schema.Type.BYTES))).withDefault(null)
                .name("str").type(BenchmarkWriter.optional(Schema.create(Schema.Type.STRING))).withDefault(null)
                .endRecord();
        Schema schema = SchemaBuilder.record("accessors").fields()
                .name("ts").type(timestamp).noDefault()
                .name("dec").type(decimal).noDefault()
                .name("t").type(time).noDefault()
                .name("l").type(Schema.create(Schema.Type.LONG)).noDefault()
                .name("d").type(Schema.create(Schema.Type.DOUBLE)).noDefault()
                .name("s").type(struct).noDefault()
                .name("m").type(Schema.createMap(timestamp)).noDefault()
                .name("lt").type(Schema.createArray(decimal)).noDefault()
                .endRecord();
        Random values = new Random(SEED);
        Random nullRng = new Random(SEED + 1);
        double p = nulls.probability;
        try (ParquetWriter<GenericRecord> writer = BenchmarkWriter.create(path, schema)) {
            for (long row = 0; row < rows; row++) {
                long ts = timestampMicros(values);
                GenericData.Fixed dec = decimal(decimal, values);
                long t = timeMicros(values);
                GenericRecord s = new GenericData.Record(struct);
                s.put("l", nullOr(nullRng, p, values.nextLong() >>> 24));
                s.put("d", nullOr(nullRng, p, values.nextDouble()));
                s.put("i", nullOr(nullRng, p, values.nextInt(1 << 30)));
                s.put("b", nullOr(nullRng, p, values.nextBoolean()));
                s.put("ts", nullOr(nullRng, p, ts));
                s.put("dec", nullOr(nullRng, p, dec));
                s.put("t", nullOr(nullRng, p, t));
                s.put("bin", nullOr(nullRng, p, bytes(values)));
                s.put("str", nullOr(nullRng, p, "v" + values.nextInt(1_000_000)));
                GenericRecord record = new GenericData.Record(schema);
                record.put("ts", ts);
                record.put("dec", dec);
                record.put("t", t);
                record.put("l", values.nextLong() >>> 24);
                record.put("d", values.nextDouble());
                record.put("s", s);
                record.put("m", Map.of("k", timestampMicros(values)));
                record.put("lt", List.of(decimal(decimal, values), decimal(decimal, values)));
                writer.write(record);
            }
        }
    }

    private static void writeNestedFile(Path path, long rows) throws IOException {
        Schema pair = SchemaBuilder.record("pair").fields()
                .requiredLong("l")
                .requiredDouble("d")
                .endRecord();
        Schema outer = SchemaBuilder.record("outer").fields()
                .name("inner").type(pair).noDefault()
                .requiredLong("x")
                .endRecord();
        Schema schema = SchemaBuilder.record("nested").fields()
                .name("ls").type(Schema.createArray(pair)).noDefault()
                .name("ms").type(Schema.createMap(pair)).noDefault()
                .name("ns").type(outer).noDefault()
                .endRecord();
        Random values = new Random(SEED + 2);
        try (ParquetWriter<GenericRecord> writer = BenchmarkWriter.create(path, schema)) {
            for (long row = 0; row < rows; row++) {
                GenericRecord ns = new GenericData.Record(outer);
                ns.put("inner", pair(pair, values));
                ns.put("x", values.nextLong() >>> 24);
                GenericRecord record = new GenericData.Record(schema);
                record.put("ls", List.of(pair(pair, values), pair(pair, values)));
                record.put("ms", Map.of("k", pair(pair, values)));
                record.put("ns", ns);
                writer.write(record);
            }
        }
    }

    private static GenericRecord pair(Schema pair, Random values) {
        GenericRecord record = new GenericData.Record(pair);
        record.put("l", values.nextLong() >>> 24);
        record.put("d", values.nextDouble());
        return record;
    }

    private static Object nullOr(Random nullRng, double p, Object value) {
        return p > 0 && nullRng.nextDouble() < p ? null : value;
    }

    /// Microseconds since the epoch, spread over roughly six years.
    private static long timestampMicros(Random values) {
        return 1_500_000_000_000_000L + (values.nextLong() >>> 8) % 200_000_000_000_000L;
    }

    /// Microseconds since midnight.
    private static long timeMicros(Random values) {
        return (values.nextLong() >>> 1) % 86_400_000_000L;
    }

    /// An unscaled value below 10^8, as the 4-byte big-endian two's complement the fixed holds.
    private static GenericData.Fixed decimal(Schema decimal, Random values) {
        byte[] minimal = BigInteger.valueOf(values.nextInt(100_000_000)).toByteArray();
        byte[] padded = new byte[4];
        int copyFrom = Math.max(0, minimal.length - 4);
        int copyLen = minimal.length - copyFrom;
        System.arraycopy(minimal, copyFrom, padded, 4 - copyLen, copyLen);
        return new GenericData.Fixed(decimal, padded);
    }

    private static ByteBuffer bytes(Random values) {
        byte[] bytes = new byte[8];
        values.nextBytes(bytes);
        return ByteBuffer.wrap(bytes);
    }

    public static void main(String[] args) throws IOException {
        Path dir = Path.of(args.length > 0 ? args[0] : BenchmarkData.dir());
        long rows = BenchmarkData.rows();
        for (Nulls nulls : Nulls.values()) {
            ensureAccessorFile(dir, nulls, rows);
        }
        ensureNestedFile(dir, rows);
    }
}
