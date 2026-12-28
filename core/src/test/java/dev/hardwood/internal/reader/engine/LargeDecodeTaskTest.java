/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.forked.ForkedJvm;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;
import dev.hardwood.internal.thrift.RleExpansionFile;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;

import static org.assertj.core.api.Assertions.assertThat;

/// A read's decodes, and the dictionary parses its dictionary pruning runs, whose buffers
/// exceed the retention size run beside the one its consumer's next batch needs only within the
/// read-ahead buffer.
///
/// The tests run in a JVM of 128 MiB, whatever heap the JVM running the class has, so that little
/// has to be decompressed to exceed it. The buffers stay just above the retention size.
@ForkedJvm(jvmArgs = "-Xmx128m", timeoutSeconds = 60)
class LargeDecodeTaskTest {

    private static final int COLUMNS = 9;
    private static final int PAGE_VALUES = 1024;
    /// what each page's decode decompresses: the heap holds a few of them, not all at once
    private static final int PAGE_BYTES = 17 * 1024 * 1024;
    private static final int ROW_GROUPS = 6;
    /// what each row group's dictionary decompresses to; its parse holds as much again in entries
    private static final int DICTIONARY_BYTES = 17 * 1024 * 1024;
    /// the columns of the file whose dictionaries are read rather than pruned by
    private static final int DICTIONARY_COLUMNS = 5;

    private static byte[] scannedPages;
    private static byte[] indexedPages;
    private static byte[] prunedDictionaries;
    private static byte[] indexedDictionaries;

    /// Builds each file once for the tests that read it.
    @BeforeAll
    static void buildFiles() throws IOException {
        scannedPages = RleExpansionFile.buildWide(COLUMNS, 1, Long.BYTES, PAGE_VALUES, false, PAGE_BYTES);
        indexedPages = RleExpansionFile.buildWide(COLUMNS, 1, Long.BYTES, PAGE_VALUES, true, PAGE_BYTES);
        prunedDictionaries = RleExpansionFile.buildWide(1, ROW_GROUPS, DICTIONARY_BYTES, PAGE_VALUES);
        indexedDictionaries = RleExpansionFile.buildWide(DICTIONARY_COLUMNS, 1, DICTIONARY_BYTES, PAGE_VALUES, true);
    }

    @AfterEach
    void clearBuffer() {
        System.clearProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY);
    }

    /// Nine columns whose one data page each decompresses to 17 MiB, a few KiB on disk, read
    /// with no read-ahead buffer on a pool of eight threads and on none, their pages found by a
    /// scan or listed by an offset index: the read returns every row in a heap that cannot hold
    /// the nine pages' buffers at once.
    @ParameterizedTest
    @CsvSource({ "8, false", "0, false", "8, true", "0, true" })
    void largePagesOfEveryColumnReadInAHeapSmallerThanTheirSum(int threads, boolean indexed) throws IOException {
        assertThat(Runtime.getRuntime().maxMemory()).isLessThan((long) COLUMNS * PAGE_BYTES);
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, "0");
        byte[] file = indexed ? indexedPages : scannedPages;

        try (HardwoodContext context = HardwoodContext.create(threads);
                ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)), context);
                RowReader rows = reader.buildRowReader().build()) {
            long count = 0;
            while (rows.hasNext()) {
                rows.next();
                assertThat(rows.getLong("c8")).isZero();
                count++;
            }
            assertThat(count).isEqualTo(PAGE_VALUES);
        }
    }

    /// The same nine columns read with a read-ahead buffer that holds one page's task but not two,
    /// on a pool of eight threads: decodes that find no room for their task are added again,
    /// charged what they need, and run as room is released or need forces them. The read returns
    /// every row, and once it is closed the buffer holds nothing, so no charge is lost or returned
    /// twice on the way.
    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void largePagesReadWithRoomForOneTaskReturnEveryCharge(boolean indexed) throws IOException {
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, Long.toString(PAGE_BYTES * 3L / 2));
        byte[] file = indexed ? indexedPages : scannedPages;

        try (HardwoodContextImpl context = HardwoodContextImpl.create(8)) {
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)), context);
                    RowReader rows = reader.buildRowReader().build()) {
                long count = 0;
                while (rows.hasNext()) {
                    rows.next();
                    assertThat(rows.getLong("c8")).isZero();
                    count++;
                }
                assertThat(count).isEqualTo(PAGE_VALUES);
            }
            assertThat(context.readAheadBuffer().held()).isZero();
        }
    }

    /// Six row groups whose one column's dictionary decompresses to 17 MiB of zeros, a few
    /// KiB on disk, read under a filter for a value none holds, with no read-ahead buffer on a
    /// pool of eight threads and on none: each row group's dictionary pruning parses its
    /// dictionary and drops it, and the read returns no row in a heap that cannot hold six
    /// parses at once.
    @ParameterizedTest
    @ValueSource(ints = { 8, 0 })
    void largeDictionariesPruneEveryRowGroupInAHeapSmallerThanTheirSum(int threads) throws IOException {
        assertThat(Runtime.getRuntime().maxMemory()).isLessThan(ROW_GROUPS * 2L * DICTIONARY_BYTES);
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, "0");

        try (HardwoodContext context = HardwoodContext.create(threads);
                ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(prunedDictionaries)),
                        context);
                RowReader rows = reader.buildRowReader().filter(FilterPredicate.eq("c0", 1L)).build()) {
            assertThat(rows.hasNext()).isFalse();
        }
    }

    /// Five columns whose dictionary decompresses to 17 MiB of zeros, a few KiB on disk, listed by
    /// an offset index and read without a filter from a file that holds every byte but slices none,
    /// as a local file does for a range no mapping covers, with no read-ahead buffer on a pool of eight threads: each
    /// dictionary page's parse is charged from its header once its range has arrived, and the read
    /// returns every row in a heap that cannot hold the five parses at once.
    @ParameterizedTest
    @ValueSource(ints = { 8, 0 })
    void largeDictionariesFetchedFromAFileInMemoryReadInAHeapSmallerThanTheirSum(int threads) throws IOException {
        assertThat(Runtime.getRuntime().maxMemory()).isLessThan(DICTIONARY_COLUMNS * 2L * DICTIONARY_BYTES);
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, "0");

        try (HardwoodContext context = HardwoodContext.create(threads);
                ParquetFileReader reader = ParquetFileReader.open(new UnslicedInMemoryFile(indexedDictionaries),
                        context);
                RowReader rows = reader.buildRowReader().build()) {
            long count = 0;
            while (rows.hasNext()) {
                rows.next();
                count++;
            }
            assertThat(count).isEqualTo(PAGE_VALUES);
        }
    }

    /// A file in memory that holds every byte but slices none, as a local file does for a range no
    /// mapping covers: each range is read as a request.
    private static final class UnslicedInMemoryFile implements InputFile, HeldBytes {

        private final InputFile delegate;

        UnslicedInMemoryFile(byte[] bytes) {
            this.delegate = InputFile.of(ByteBuffer.wrap(bytes));
        }

        @Override
        public void open() throws IOException {
            delegate.open();
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            return delegate.readRange(offset, length);
        }

        @Override
        public long length() throws IOException {
            return delegate.length();
        }

        @Override
        public String name() {
            return "unsliced";
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }

        @Override
        public ByteBuffer sliceHeld(long offset, int length) {
            return null;
        }
    }
}
