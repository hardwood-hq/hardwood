/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.http;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.stream.LongStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import dev.hardwood.Hardwood;
import dev.hardwood.InputFile;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnProjection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Checks that [HttpSource] reads files over HTTP with range requests, follows redirects at open,
/// and keeps its headers to the origin of each file's URL, against local endpoints.
class HttpSourceTest extends AbstractHttpSourceTest {

    private static final int ROWS = 200_000;

    /// A file several times the size of the tail [InputFile#open()] fetches, so a read takes
    /// range requests beyond it. Random values do not compress, which keeps it that size.
    private static byte[] file;
    private static long expectedSum;

    @BeforeAll
    static void writeFile() throws IOException {
        long[] values = new Random(42).longs(ROWS).toArray();
        file = write(values);
        expectedSum = LongStream.of(values).sum();
    }

    @BeforeEach
    void serveFile() {
        contents.put("/data.parquet", file);
    }

    @Test
    void readsFileWithRangeRequests() throws IOException {
        assertThat(sum(source.inputFile(originBase + "/data.parquet"))).isEqualTo(expectedSum);

        assertThat(originRequests).hasSizeGreaterThan(1);
        assertThat(originRequests).allSatisfy(request -> {
            assertThat(request.path()).isEqualTo("/data.parquet");
            assertThat(request.range()).startsWith("bytes=");
            assertThat(request.authorization()).isEqualTo(TOKEN);
        });
    }

    /// 300 years, more nanoseconds than a `long` holds.
    @Test
    void readsFileWithTimeoutOfCenturies() throws IOException {
        try (HttpSource patient = HttpSource.builder()
                .requestTimeout(Duration.ofDays(300 * 365))
                .maxRetries(0)
                .build()) {
            assertThat(sum(patient.inputFile(originBase + "/data.parquet"))).isEqualTo(expectedSum);
        }
    }

    @Test
    void readsSeveralFilesAsOneDataset() throws IOException {
        List<InputFile> files = source.inputFiles(originBase + "/data.parquet", originBase + "/data.parquet");
        long sum = 0;
        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader reader = hardwood.openAll(files);
             ColumnReaders columns = reader.columnReaders(ColumnProjection.columns("value"))) {
            ColumnReader values = columns.getColumnReader(0);
            while (columns.nextBatch()) {
                long[] batch = values.getLongs();
                for (int i = 0; i < values.getValueCount(); i++) {
                    sum += batch[i];
                }
            }
        }

        assertThat(sum).isEqualTo(2 * expectedSum);
    }

    @Test
    void followsRedirectOnceWhenOpening() throws IOException {
        redirects.put("/latest.parquet", "/data.parquet");

        assertThat(sum(source.inputFile(originBase + "/latest.parquet"))).isEqualTo(expectedSum);

        assertThat(originRequests).filteredOn(request -> request.path().equals("/latest.parquet")).hasSize(1);
        assertThat(originRequests).filteredOn(request -> request.path().equals("/data.parquet"))
                .hasSize(originRequests.size() - 1);
    }

    @Test
    void sendsNoHeadersToAnotherOrigin() throws IOException {
        redirects.put("/data.parquet", cdnBase + "/data.parquet");

        assertThat(sum(source.inputFile(originBase + "/data.parquet"))).isEqualTo(expectedSum);

        assertThat(originRequests).singleElement()
                .satisfies(request -> assertThat(request.authorization()).isEqualTo(TOKEN));
        assertThat(cdnRequests).hasSizeGreaterThan(1);
        assertThat(cdnRequests).allSatisfy(request -> assertThat(request.authorization()).isNull());
    }

    @Test
    void followsRedirectAgainWhenItsTargetExpires() throws IOException {
        redirects.put("/data.parquet", cdnBase + "/data.parquet?signature=1");

        try (InputFile inputFile = source.inputFile(originBase + "/data.parquet")) {
            inputFile.open();
            // The signed URL the redirect handed out expires; the origin now hands out another
            expiredSignature = "1";
            redirects.put("/data.parquet", cdnBase + "/data.parquet?signature=2");
            ByteBuffer head = inputFile.readRange(0, 4);

            assertThat(head).isEqualTo(ByteBuffer.wrap(file, 0, 4));
        }
        assertThat(originRequests).hasSize(2);
        assertThat(cdnRequests).extracting(Request::query)
                .containsExactly("signature=1", "signature=1", "signature=2");
    }

    @Test
    void readsAgainAfterFollowingRedirectOfExpiredTargetFailedOnce() throws IOException {
        redirects.put("/data.parquet", cdnBase + "/data.parquet?signature=1");

        try (InputFile inputFile = source.inputFile(originBase + "/data.parquet")) {
            inputFile.open();
            expiredSignature = "1";
            redirects.put("/data.parquet", cdnBase + "/data.parquet?signature=2");
            originFailure = 429;
            assertThatThrownBy(() -> inputFile.readRange(0, 4)).isInstanceOf(IOException.class);
            originFailure = 0;

            assertThat(inputFile.readRange(0, 4)).isEqualTo(ByteBuffer.wrap(file, 0, 4));
        }
    }

    @Test
    void readFailsWhenPresignedUrlExpires() throws IOException {
        try (InputFile inputFile = source.inputFile(cdnBase + "/data.parquet?signature=1")) {
            inputFile.open();
            expiredSignature = "1";

            assertThatThrownBy(() -> inputFile.readRange(0, 4))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Failed to read range [0, 4) from " + cdnBase
                            + "/data.parquet: HTTP 403 Request has expired");
        }
        assertThat(cdnRequests).hasSize(2);
    }

    @Test
    void rangeReadAnsweredWithRedirectDoesNotShowItsBody() throws IOException {
        try (InputFile inputFile = source.inputFile(originBase + "/data.parquet")) {
            inputFile.open();
            redirects.put("/data.parquet", cdnBase + "/data.parquet?signature=secret");

            assertThatThrownBy(() -> inputFile.readRange(0, 4))
                    .isInstanceOf(IOException.class)
                    .hasMessage("Failed to read range [0, 4) from " + originBase + "/data.parquet: HTTP 302");
        }
    }

    @Test
    void openAnsweredWithRedirectWithoutLocationDoesNotShowItsBody() {
        originFailure = 302;

        assertThatThrownBy(source.inputFile(originBase + "/data.parquet")::open)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open " + originBase + "/data.parquet: HTTP 302");
    }

    @Test
    void openFailsAfterTooManyRedirects() {
        redirects.put("/loop.parquet", "/loop.parquet");
        InputFile inputFile = source.inputFile(originBase + "/loop.parquet");

        assertThatThrownBy(inputFile::open)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open " + originBase + "/loop.parquet: more than 10 redirects");
        assertThat(originRequests).hasSize(11);
    }

    /// No range of an empty file can be satisfied, so its `416` says all there is to know.
    @Test
    void opensEmptyFileFromServerRefusingItsSuffix() throws IOException {
        contents.put("/empty.parquet", new byte[0]);
        refusesLongSuffix = true;

        try (InputFile inputFile = source.inputFile(originBase + "/empty.parquet")) {
            inputFile.open();
            assertThat(inputFile.length()).isZero();
        }
        assertThatThrownBy(() -> ParquetFileReader.open(source.inputFile(originBase + "/empty.parquet")))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("[" + originBase + "/empty.parquet] File too small to be a valid Parquet file");
    }

    @Test
    void tailKeptByTheFileCannotBeWritten() throws IOException {
        try (InputFile inputFile = source.inputFile(originBase + "/data.parquet")) {
            inputFile.open();

            assertThat(inputFile.readRange(inputFile.length() - 4, 4).isReadOnly()).isTrue();
        }
    }

    @Test
    void openFailsOnMissingFile() {
        InputFile inputFile = source.inputFile(originBase + "/missing.parquet?token=abc");

        assertThatThrownBy(inputFile::open)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open " + originBase + "/missing.parquet: HTTP 404 not found");
    }

    @Test
    void identityIsNameAndStrongEtag() throws IOException {
        etag = "\"v1\"";
        try (InputFile inputFile = source.inputFile(originBase + "/data.parquet?token=abc")) {
            inputFile.open();

            assertThat(inputFile.identity()).contains(originBase + "/data.parquet"
                    + "?sha256=906b1a00bc75e17ce0089843e63c602bd9e911df9197c84edde3f3c4f174b392 \"v1\"");
        }
    }

    @Test
    void identityWithoutQueryIsNameAndEtag() throws IOException {
        etag = "\"v1\"";
        try (InputFile inputFile = source.inputFile(originBase + "/data.parquet")) {
            inputFile.open();

            assertThat(inputFile.identity()).contains(originBase + "/data.parquet \"v1\"");
        }
    }

    @Test
    void identityIsEmptyForWeakEtag() throws IOException {
        etag = "W/\"v1\"";
        try (InputFile inputFile = source.inputFile(originBase + "/data.parquet")) {
            inputFile.open();

            assertThat(inputFile.identity()).isEmpty();
        }
    }

    @Test
    void nameLeavesOutQuery() {
        assertThat(source.inputFile("https://example.com/data.parquet?X-Amz-Signature=abc").name())
                .isEqualTo("https://example.com/data.parquet");
    }

    @Test
    void rejectsUrlOfOtherScheme() {
        assertThatThrownBy(() -> source.inputFile("s3://bucket/data.parquet?signature=abc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Not an http or https URL: s3://bucket/data.parquet");
    }

    @Test
    void rejectsUrlWithoutHost() {
        assertThatThrownBy(() -> source.inputFile("https:/data.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("URL has no host: https:/data.parquet");
    }

    @Test
    void rejectsMalformedUrlWithoutShowingItsQuery() {
        assertThatThrownBy(() -> source.inputFile("https://example.com/data.parquet?signature=a|b"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Not a valid URL: https://example.com/data.parquet (Illegal character in query)")
                .hasNoCause();
    }

    @Test
    void rejectsMalformedUrlWithoutShowingItsPassword() {
        assertThatThrownBy(() -> source.inputFile("https://user:pass|word@example.com/data.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Not a valid URL: https:… (Illegal character in authority)")
                .hasNoCause();
    }

    @Test
    void rejectsUrlWithUnescapedPasswordWithoutShowingIt() {
        for (String url : List.of("https://user:pa/ss@example.com/x", "https://user:pa?ss@example.com/x",
                "https://user:pa#ss@example.com/x", "https:user:pass@example.com/x")) {
            assertThatThrownBy(() -> source.inputFile(url))
                    .as(url)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("URL has no host: https:…");
        }
    }

    @Test
    void rejectsUrlWithPortOutOfRange() {
        assertThatThrownBy(() -> source.inputFile("https://example.com:99999/data.parquet?signature=abc"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("URL has a port out of range: https://example.com:99999/data.parquet");
    }

    @Test
    void rejectsNullUrls() {
        assertThatThrownBy(() -> source.inputFiles((String[]) null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("urls must not be null");
    }

    @Test
    void rejectsUrlWithUserInformation() {
        assertThatThrownBy(() -> source.inputFile("https://user:password@example.com/data.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("URL carries user information, which is not supported: https://example.com/data.parquet");
    }

    @Test
    void rejectsHeaderTheSourceSets() {
        assertThatThrownBy(() -> HttpSource.builder().header("range", "bytes=0-1"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Header range is set by the source on each request");
    }

    @Test
    void rejectsHeaderAlteringRangeResponse() {
        assertThatThrownBy(() -> HttpSource.builder().header("Accept-Encoding", "gzip"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Header Accept-Encoding changes what a range request returns");
    }

    @Test
    void rejectsNonPositiveTimeout() {
        assertThatThrownBy(() -> HttpSource.builder().requestTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("requestTimeout must be positive: PT0S");
    }

    @Test
    void rejectsHeaderTheClientSets() {
        assertThatThrownBy(() -> HttpSource.builder().header("Host", "example.com"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("restricted header name: \"Host\"");
    }

    @Test
    void rejectsNegativeRetries() {
        assertThatThrownBy(() -> HttpSource.builder().maxRetries(-1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("maxRetries must not be negative: -1");
    }
}
