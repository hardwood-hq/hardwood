/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InputFile;
import dev.hardwood.internal.reader.fetch.FileRange;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;

import static org.assertj.core.api.Assertions.assertThat;

class RangeFetchTest {

    private static final byte[] MARKER = "BEYOND-2GB-MARK!".getBytes(StandardCharsets.US_ASCII);
    private static final long OFFSET = (long) Integer.MAX_VALUE + 4096;

    /// A mapped input can need a fresh mapping for the eight lengths above the segment slice limit.
    /// Fail the inline read deliberately so the boundary can be tested without allocating a huge buffer.
    @Test
    void oversizedSlicesAreScheduledOutsideThePlanningLock() throws Exception {
        JobScheduler scheduler = new JobScheduler(new ReadAheadBuffer(1024), () -> {}, 1, 1024);
        RangeFetcher fetcher = new RangeFetcher(scheduler);
        try (InputFile file = new InputFile() {
            @Override
            public boolean supportsNonBlockingSlices() {
                return true;
            }

            @Override
            public ByteBuffer readRange(long offset, int length) throws IOException {
                throw new IOException("inline");
            }

            @Override
            public long length() {
                return Integer.MAX_VALUE;
            }

            @Override
            public String name() {
                return "mapped";
            }

            @Override
            public void open() {
            }

            @Override
            public void close() {
            }
        }) {
            file.open();
            for (int n = 0; n <= 8; n++) {
                RangeFetch range = RangeFetch.of(file, new FileRange(0, Integer.MAX_VALUE - n, "boundary"));
                fetcher.fetch(file, range, n);
                assertThat(range.output().ended()).isEqualTo(n == 8);
                assertThat(range.fetch() != null).isEqualTo(n < 8);
            }
        }
    }

    /// A range of a local file larger than 2 GB is a slice of its mapping, with no fetch job to wait
    /// for; one the file gives no slice of is left to its fetch, neither arrived nor failed.
    @Test
    void aRangeOfALocalFileArrivesInPlaceWhereAMappingCoversIt(@TempDir Path tmpDir) throws Exception {
        try (InputFile file = InputFile.of(largeFile(tmpDir))) {
            file.open();

            RangeFetch covered = RangeFetch.of(file, new FileRange(OFFSET, MARKER.length, "test"));
            RangeFetch uncovered = RangeFetch.of(file, new FileRange(1, Integer.MAX_VALUE, "test"));

            assertThat(covered.output().value()).isEqualTo(ByteBuffer.wrap(MARKER));
            assertThat(uncovered.output().ended()).isFalse();
        }
    }

    /// A read is answered from a range that holds it whatever the ranges' order, including one a
    /// later range lies inside, as a footer laying one page-index structure over another makes.
    @Test
    void aReadHeldByARangeAnotherLiesInsideIsSliced() {
        List<RangeFetch> ranges = List.of(arrived(237, 470), arrived(342, 357));

        assertThat(RangeFetch.read(ranges, 237, 233)).isEqualTo(region(237, 470));
    }

    @Test
    void aReadStraddlingTwoRangesIsCopied() {
        List<RangeFetch> ranges = List.of(arrived(10, 20), arrived(0, 10));

        assertThat(RangeFetch.read(ranges, 5, 10)).isEqualTo(region(5, 15));
    }

    /// A read across a gap between the ranges is not held by them, rather than copied with the
    /// gap's bytes left as zeros.
    @Test
    void aReadAcrossAGapIsNotHeld() {
        List<RangeFetch> ranges = List.of(arrived(0, 10), arrived(12, 20));

        assertThat(RangeFetch.read(ranges, 5, 10)).isNull();
    }

    /// The bytes `[start, end)` of a file whose byte at `i` is `i`, as a range that has arrived.
    private static RangeFetch arrived(long start, long end) {
        RangeFetch range = new RangeFetch(new FileRange(start, Math.toIntExact(end - start), "test"));
        range.output().arrived(region(start, end));
        return range;
    }

    private static ByteBuffer region(long start, long end) {
        byte[] bytes = new byte[Math.toIntExact(end - start)];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) (start + i);
        }
        return ByteBuffer.wrap(bytes);
    }

    /// A sparse file larger than 2 GB with [#MARKER] at [#OFFSET].
    private static Path largeFile(Path tmpDir) throws IOException {
        Path path = tmpDir.resolve("large.bin");
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
            // sparse: the hole before the marker takes no blocks
            raf.setLength(OFFSET + MARKER.length);
            raf.seek(OFFSET);
            raf.write(MARKER);
        }
        return path;
    }
}
