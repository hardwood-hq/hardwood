/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.benchmarks;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.deltastrings.DeltaByteArrayWriter;
import org.apache.parquet.io.api.Binary;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.VariableWidthDecoder;

/// Measures decoding a `DELTA_BYTE_ARRAY` page of a required `BYTE_ARRAY` column: both length
/// streams, their check, the values reconstructed one after another from prefix and suffix, and the
/// byte prefix of the page's rows. Copying the values into a batch is not included.
///
/// The cost of a value depends on its length and on how its prefix length varies, so the shapes
/// of [Values] differ in those. The pages are encoded by parquet-java's writer.
///
/// Every shape is decoded before the measured one, as a reader's JVM decodes columns of many kinds:
/// the code compiled for one shape alone leaves out the branches that shape does not take.
///
/// Run with:
/// ```shell
/// java --add-modules jdk.incubator.vector -jar benchmarks.jar DeltaByteArrayDecodeBenchmark
/// ```
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Fork(value = 2, jvmArgsAppend = { "-Xms512m", "-Xmx512m", "--add-modules", "jdk.incubator.vector" })
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class DeltaByteArrayDecodeBenchmark {

    private static final int SLAB_SIZE = 64 * 1024;
    private static final int PAGE_SIZE = 4 * 1024 * 1024;

    /// Pages decoded in turn, so that the branch predictor cannot learn one page's lengths over the
    /// iterations.
    private static final int PAGES = 64;

    /// Pages of each shape decoded before the measured ones, and how often: enough for C2 to compile
    /// the decode with the branches of every shape taken.
    private static final int WARMUP_PAGES = 8;
    private static final int WARMUP_ROUNDS = 400;

    /// What a page holds.
    public enum Values {
        /// 8 to 16 bytes, sharing any part of the value before
        SHORT {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return sharingPrefix(random, previous, 8 + random.nextInt(9));
            }
        },
        /// 2 bytes, as `FLOAT16` values are
        TWO_BYTES {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return sharingPrefix(random, previous, 2);
            }
        },
        /// 16 random bytes, as random UUIDs are: hardly any prefix
        UUIDS {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                byte[] value = new byte[16];
                random.nextBytes(value);
                return value;
            }
        },
        /// 12 random digits: one value in ten shares a prefix, of a byte or two
        RANDOM_DIGITS {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return ascii("%012d".formatted(random.nextLong(1_000_000_000_000L)));
            }
        },
        /// Sorted keys of 12 bytes: long prefixes, all of about the same length
        SORTED_KEYS {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return ascii("key-%08d".formatted(index * 7));
            }
        },
        /// Dates of 10 bytes in runs of eight: most values repeat the one before whole
        REPEATED_DATES {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                int day = index / 8;
                return ascii("%04d-%02d-%02d".formatted(2000 + day / 336, 1 + day / 28 % 12, 1 + day % 28));
            }
        },
        /// 4 to 32 bytes, on both sides of 16 in no order a branch predictor could learn
        MIXED {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return sharingPrefix(random, previous, 4 + random.nextInt(29));
            }
        },
        /// Paths of 18 to 22 bytes, the data of [DeltaEncodedScanBenchmark]
        PATHS {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return ascii("/api/v1/resource/" + random.nextInt(100_000));
            }
        },
        /// 8 to 16 bytes, but for one value in ten of 150
        OUTLIERS {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return sharingPrefix(random, previous, random.nextInt(10) == 0 ? 150 : 8 + random.nextInt(9));
            }
        },
        /// Empty or 33 to 44 bytes, 27 on average
        EMPTY_OR_LONG {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return sharingPrefix(random, previous, random.nextInt(10) < 3 ? 0 : 33 + random.nextInt(12));
            }
        },
        /// 60 to 100 bytes, sharing any part of the value before
        LONG {
            @Override
            byte[] next(Random random, int index, byte[] previous) {
                return sharingPrefix(random, previous, 60 + random.nextInt(41));
            }
        };

        /// The value at `index`, after `previous`, which is empty for the first.
        abstract byte[] next(Random random, int index, byte[] previous);

        private static byte[] ascii(String value) {
            return value.getBytes(StandardCharsets.US_ASCII);
        }

        /// Random bytes behind a random number of `previous`'s, `length` in all.
        private static byte[] sharingPrefix(Random random, byte[] previous, int length) {
            byte[] value = new byte[length];
            random.nextBytes(value);
            int shared = random.nextInt(Math.min(previous.length, length) + 1);
            System.arraycopy(previous, 0, value, 0, shared);
            return value;
        }
    }

    /// Values decoded per invocation, i.e. the size of one decoded page.
    @Param({ "4096" })
    private int size;

    @Param
    private Values values;

    private byte[][] pages;
    private int nextPage;
    private PageDecoder.LevelScratch scratch;

    @Setup
    public void setUp() throws IOException {
        scratch = new PageDecoder.LevelScratch();
        decodeEveryShape();
        pages = pagesOf(values, PAGES);
    }

    private void decodeEveryShape() throws IOException {
        List<byte[]> warmup = new ArrayList<>();
        for (Values shape : Values.values()) {
            warmup.addAll(Arrays.asList(pagesOf(shape, WARMUP_PAGES)));
        }
        Collections.shuffle(warmup, new Random(42));
        for (int round = 0; round < WARMUP_ROUNDS; round++) {
            for (byte[] page : warmup) {
                decode(page);
            }
        }
    }

    private byte[][] pagesOf(Values shape, int count) throws IOException {
        byte[][] encoded = new byte[count][];
        Random random = new Random(42);
        for (int p = 0; p < count; p++) {
            byte[][] expected = new byte[size][];
            byte[] previous = new byte[0];
            for (int i = 0; i < size; i++) {
                expected[i] = shape.next(random, p * size + i, previous);
                previous = expected[i];
            }
            encoded[p] = encode(expected);
            verify(encoded[p], expected);
        }
        return encoded;
    }

    /// Reads the page's values back, so that a decoder misreading the page cannot post a score.
    private void verify(byte[] page, byte[][] expected) {
        VariableWidthDecoder decoder = decode(page);
        BinaryBatchValues batch = new BinaryBatchValues(size);
        PlainBytes bytes = new PlainBytes(batch, decoder.bytes(0, size));
        int[] starts = new int[size];
        int[] ends = new int[size];
        int[] bufferIds = new int[size];
        decoder.readBytes(size, starts, ends, bufferIds, 0, bytes);
        for (int i = 0; i < size; i++) {
            byte[] value = Arrays.copyOfRange(batch.buffers()[bufferIds[i]], starts[i], ends[i]);
            if (!Arrays.equals(value, expected[i])) {
                throw new IllegalStateException("DELTA_BYTE_ARRAY mismatch at " + i + ": expected "
                        + Arrays.toString(expected[i]) + ", got " + Arrays.toString(value));
            }
        }
    }

    @Benchmark
    public VariableWidthDecoder decode() {
        byte[] page = pages[nextPage];
        nextPage = (nextPage + 1) % PAGES;
        return decode(page);
    }

    private VariableWidthDecoder decode(byte[] page) {
        return VariableWidthDecoder.deltaByteArray(0, null, 0, size, size, page, 0, page.length, scratch,
                bytes -> { });
    }

    private static byte[] encode(byte[][] values) throws IOException {
        try (DeltaByteArrayWriter writer = new DeltaByteArrayWriter(SLAB_SIZE, PAGE_SIZE,
                HeapByteBufferAllocator.getInstance())) {
            for (byte[] value : values) {
                writer.writeBytes(Binary.fromConstantByteArray(value));
            }
            return writer.getBytes().toByteArray();
        }
    }
}
