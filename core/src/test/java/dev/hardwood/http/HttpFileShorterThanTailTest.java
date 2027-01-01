/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.http;

import java.io.IOException;
import java.util.Random;
import java.util.stream.LongStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import dev.hardwood.InputFile;
import dev.hardwood.internal.reader.fetch.TailedInputFile;

import static org.assertj.core.api.Assertions.assertThat;

/// Checks that a file shorter than the tail [InputFile#open()] fetches takes one request, or a second
/// one where the server refuses a suffix range longer than the file.
@Isolated("sets system properties that every read takes its limits from")
class HttpFileShorterThanTailTest extends AbstractHttpSourceTest {

    private static byte[] smallFile;
    private static long expectedSum;

    private String tailBytes;

    @BeforeAll
    static void writeFile() throws IOException {
        long[] values = new Random(42).longs(10).toArray();
        smallFile = write(values);
        expectedSum = LongStream.of(values).sum();
    }

    /// Reads tails of 256 KiB, in place of the eight bytes the build sets for test JVMs.
    @BeforeEach
    void useTailLongerThanFile() {
        tailBytes = System.setProperty(TailedInputFile.TAIL_BYTES_PROPERTY, Integer.toString(256 * 1024));
        contents.put("/small.parquet", smallFile);
    }

    @AfterEach
    void restoreTail() {
        if (tailBytes == null) {
            System.clearProperty(TailedInputFile.TAIL_BYTES_PROPERTY);
        }
        else {
            System.setProperty(TailedInputFile.TAIL_BYTES_PROPERTY, tailBytes);
        }
    }

    @Test
    void readsFileShorterThanTailWithOneRequest() throws IOException {
        assertThat(sum(source.inputFile(originBase + "/small.parquet"))).isEqualTo(expectedSum);

        assertThat(originRequests).extracting(Request::range).containsExactly("bytes=-262144");
    }

    @Test
    void readsFileShorterThanTailFromServerRefusingLongSuffix() throws IOException {
        refusesLongSuffix = true;

        assertThat(sum(source.inputFile(originBase + "/small.parquet"))).isEqualTo(expectedSum);

        assertThat(originRequests).extracting(Request::range)
                .containsExactly("bytes=-262144", "bytes=-" + smallFile.length);
    }

    @Test
    void readsFileShorterThanTailBehindRedirectToServerRefusingLongSuffix() throws IOException {
        refusesLongSuffix = true;
        redirects.put("/moved.parquet", cdnBase + "/small.parquet");

        assertThat(sum(source.inputFile(originBase + "/moved.parquet"))).isEqualTo(expectedSum);

        assertThat(cdnRequests).extracting(Request::range)
                .containsExactly("bytes=-262144", "bytes=-" + smallFile.length);
    }
}
