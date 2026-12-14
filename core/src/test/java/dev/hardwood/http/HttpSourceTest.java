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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import dev.hardwood.Hardwood;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Checks that [HttpSource] reads files over HTTP with range requests, follows redirects at open,
/// and keeps its headers to the origin of each file's URL, against local endpoints.
class HttpSourceTest {

    private static final int ROWS = 200_000;
    private static final String TOKEN = "Bearer secret";

    /// A file several times the size of the tail [InputFile#open()] fetches, so a read takes
    /// range requests beyond it. Random values do not compress, which keeps it that size.
    private static byte[] file;
    private static long expectedSum;

    private HttpServer origin;
    private HttpServer cdn;
    private String originBase;
    private String cdnBase;
    private final List<Request> originRequests = new CopyOnWriteArrayList<>();
    private final List<Request> cdnRequests = new CopyOnWriteArrayList<>();
    /// Paths of the origin answered with a redirect, to the location they map to.
    private final Map<String, String> redirects = new ConcurrentHashMap<>();
    private HttpSource source;
    private volatile String etag;
    /// The signature the CDN no longer accepts, or `null`.
    private volatile String expiredSignature;

    private record Request(String path, String query, String range, String authorization) {
    }

    @BeforeAll
    static void writeFile() throws IOException {
        FileSchema schema = FileSchema.builder("values")
                .primitive("value", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        Random random = new Random(42);
        long sum = 0;
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < ROWS; i++) {
                long value = random.nextLong();
                sum += value;
                rows.writeRow(row -> row.setLong("value", value));
            }
        }
        ByteBuffer buffer = out.buffer();
        file = new byte[buffer.remaining()];
        buffer.get(file);
        expectedSum = sum;
    }

    @BeforeEach
    void setUp() throws IOException {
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
            exchange.sendResponseHeaders(403, -1);
            exchange.close();
            return;
        }
        String location = requests == originRequests ? redirects.get(path) : null;
        if (location != null) {
            exchange.getResponseHeaders().add("Location", location);
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
            return;
        }
        if (!path.equals("/data.parquet")) {
            byte[] notFound = "not found".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(404, notFound.length);
            try (OutputStream body = exchange.getResponseBody()) {
                body.write(notFound);
            }
            return;
        }
        int from;
        int to;
        String spec = range.substring("bytes=".length());
        if (spec.startsWith("-")) {
            from = Math.max(0, file.length - Integer.parseInt(spec.substring(1)));
            to = file.length - 1;
        }
        else {
            int dash = spec.indexOf('-');
            from = Integer.parseInt(spec.substring(0, dash));
            to = Integer.parseInt(spec.substring(dash + 1));
        }
        if (etag != null) {
            exchange.getResponseHeaders().add("ETag", etag);
        }
        exchange.getResponseHeaders().add("Content-Range", "bytes " + from + "-" + to + "/" + file.length);
        exchange.sendResponseHeaders(206, to - from + 1);
        try (OutputStream body = exchange.getResponseBody()) {
            body.write(file, from, to - from + 1);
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
    void openFailsAfterTooManyRedirects() {
        redirects.put("/loop.parquet", "/loop.parquet");
        InputFile inputFile = source.inputFile(originBase + "/loop.parquet");

        assertThatThrownBy(inputFile::open)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open " + originBase + "/loop.parquet: more than 10 redirects");
        assertThat(originRequests).hasSize(11);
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
