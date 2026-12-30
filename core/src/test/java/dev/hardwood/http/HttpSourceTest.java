/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.http;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.LongStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import dev.hardwood.Hardwood;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.reader.fetch.TailedInputFile;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Checks that [HttpSource] reads files over HTTP with range requests, follows redirects at open,
/// and keeps its headers to the origin of each file's URL, against local endpoints.
@Isolated("sets system properties that every read takes its limits from")
class HttpSourceTest {

    private static final int ROWS = 200_000;
    private static final String TOKEN = "Bearer secret";

    /// A file several times the size of the tail [InputFile#open()] fetches, so a read takes
    /// range requests beyond it. Random values do not compress, which keeps it that size.
    private static byte[] file;
    private static long expectedSum;
    /// A file smaller than the tail, served at `/small.parquet`.
    private static byte[] smallFile;
    private static long expectedSmallSum;

    private HttpServer origin;
    private HttpServer cdn;
    private String originBase;
    private String cdnBase;
    private final List<Request> originRequests = new CopyOnWriteArrayList<>();
    private final List<Request> cdnRequests = new CopyOnWriteArrayList<>();
    /// Paths of the origin answered with a redirect, to the location they map to.
    private final Map<String, String> redirects = new ConcurrentHashMap<>();
    private HttpSource source;
    private String tailBytes;
    private volatile String etag;
    /// Whether a suffix range longer than the file is refused with `416` rather than answered with
    /// the whole file.
    private volatile boolean refusesLongSuffix;
    /// The signature the CDN no longer accepts, or `null`.
    private volatile String expiredSignature;
    /// The status the origin fails every request with, or 0 for none. The body names a signed URL.
    private volatile int originFailure;

    private record Request(String path, String query, String range, String authorization) {
    }

    @BeforeAll
    static void writeFiles() throws IOException {
        Random random = new Random(42);
        long[] values = random.longs(ROWS).toArray();
        file = write(values);
        expectedSum = LongStream.of(values).sum();
        long[] smallValues = random.longs(10).toArray();
        smallFile = write(smallValues);
        expectedSmallSum = LongStream.of(smallValues).sum();
    }

    private static byte[] write(long[] values) throws IOException {
        FileSchema schema = FileSchema.builder("values")
                .primitive("value", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            RowWriter rows = writer.rowWriter();
            for (long value : values) {
                rows.writeRow(row -> row.setLong("value", value));
            }
        }
        ByteBuffer buffer = out.buffer();
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    @BeforeEach
    void setUp() throws IOException {
        tailBytes = System.getProperty(TailedInputFile.TAIL_BYTES_PROPERTY);
        origin = start(originRequests);
        cdn = start(cdnRequests);
        originBase = "http://localhost:" + origin.getAddress().getPort();
        cdnBase = "http://127.0.0.1:" + cdn.getAddress().getPort();
        source = HttpSource.builder()
                .requestTimeout(Duration.ofSeconds(10))
                .maxRetries(0)
                .header("Authorization", TOKEN)
                .build();
    }

    @AfterEach
    void tearDown() {
        source.close();
        origin.stop(0);
        cdn.stop(0);
        if (tailBytes == null) {
            System.clearProperty(TailedInputFile.TAIL_BYTES_PROPERTY);
        }
        else {
            System.setProperty(TailedInputFile.TAIL_BYTES_PROPERTY, tailBytes);
        }
    }

    /// Reads tails of 256 KiB, in place of the eight bytes the build sets for test JVMs.
    private static void useTailLongerThanSmallFile() {
        System.setProperty(TailedInputFile.TAIL_BYTES_PROPERTY, Integer.toString(256 * 1024));
    }

    private HttpServer start(List<Request> requests) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> respond(exchange, requests));
        server.start();
        return server;
    }

    private void respond(HttpExchange exchange, List<Request> requests) throws IOException {
        String path = exchange.getRequestURI().getPath();
        String range = exchange.getRequestHeaders().getFirst("Range");
        requests.add(new Request(path, exchange.getRequestURI().getRawQuery(), range,
                exchange.getRequestHeaders().getFirst("Authorization")));
        if (requests == cdnRequests && expiredSignature != null
                && ("signature=" + expiredSignature).equals(exchange.getRequestURI().getRawQuery())) {
            respondWithText(exchange, 403, "Request has expired");
            return;
        }
        if (requests == originRequests && originFailure != 0) {
            respondWithText(exchange, originFailure, "See " + cdnBase + "/data.parquet?signature=secret");
            return;
        }
        String location = requests == originRequests ? redirects.get(path) : null;
        if (location != null) {
            exchange.getResponseHeaders().add("Location", location);
            respondWithText(exchange, 302, "Redirecting to " + location);
            return;
        }
        byte[] content = switch (path) {
            case "/small.parquet" -> smallFile;
            case "/empty.parquet" -> new byte[0];
            default -> file;
        };
        if (content == file && !path.equals("/data.parquet")) {
            respondWithText(exchange, 404, "not found");
            return;
        }
        int from;
        int to;
        String spec = range.substring("bytes=".length());
        if (spec.startsWith("-")) {
            int suffix = Integer.parseInt(spec.substring(1));
            if (refusesLongSuffix && suffix > content.length) {
                exchange.getResponseHeaders().add("Content-Range", "bytes */" + content.length);
                exchange.sendResponseHeaders(416, -1);
                exchange.close();
                return;
            }
            from = Math.max(0, content.length - suffix);
            to = content.length - 1;
        }
        else {
            int dash = spec.indexOf('-');
            from = Integer.parseInt(spec.substring(0, dash));
            to = Integer.parseInt(spec.substring(dash + 1));
        }
        if (etag != null) {
            exchange.getResponseHeaders().add("ETag", etag);
        }
        exchange.getResponseHeaders().add("Content-Range", "bytes " + from + "-" + to + "/" + content.length);
        exchange.sendResponseHeaders(206, to - from + 1);
        try (OutputStream body = exchange.getResponseBody()) {
            body.write(content, from, to - from + 1);
        }
    }

    private static void respondWithText(HttpExchange exchange, int status, String text) throws IOException {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream body = exchange.getResponseBody()) {
            body.write(bytes);
        }
    }

    private static long sum(InputFile inputFile) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(inputFile);
             ColumnReader values = reader.columnReader("value")) {
            long sum = 0;
            while (values.nextBatch()) {
                long[] batch = values.getLongs();
                for (int i = 0; i < values.getValueCount(); i++) {
                    sum += batch[i];
                }
            }
            return sum;
        }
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

    @Test
    void readsFileShorterThanTailWithOneRequest() throws IOException {
        useTailLongerThanSmallFile();

        assertThat(sum(source.inputFile(originBase + "/small.parquet"))).isEqualTo(expectedSmallSum);

        assertThat(originRequests).extracting(Request::range).containsExactly("bytes=-262144");
    }

    @Test
    void readsFileShorterThanTailFromServerRefusingLongSuffix() throws IOException {
        useTailLongerThanSmallFile();
        refusesLongSuffix = true;

        assertThat(sum(source.inputFile(originBase + "/small.parquet"))).isEqualTo(expectedSmallSum);

        assertThat(originRequests).extracting(Request::range)
                .containsExactly("bytes=-262144", "bytes=-" + smallFile.length);
    }

    @Test
    void readsFileShorterThanTailBehindRedirectToServerRefusingLongSuffix() throws IOException {
        useTailLongerThanSmallFile();
        refusesLongSuffix = true;
        redirects.put("/moved.parquet", cdnBase + "/small.parquet");

        assertThat(sum(source.inputFile(originBase + "/moved.parquet"))).isEqualTo(expectedSmallSum);

        assertThat(cdnRequests).extracting(Request::range)
                .containsExactly("bytes=-262144", "bytes=-" + smallFile.length);
    }

    /// No range of an empty file can be satisfied, so its `416` says all there is to know.
    @Test
    void opensEmptyFileFromServerRefusingItsSuffix() throws IOException {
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
        try (InputFile inputFile = source.inputFile(originBase + "/small.parquet")) {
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
