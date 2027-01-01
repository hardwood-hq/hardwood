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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;

/// Two local servers, an origin and a CDN, that answer range requests for the files a test puts into
/// [#contents], and an [HttpSource] that sends the origin's token.
abstract class AbstractHttpSourceTest {

    static final String TOKEN = "Bearer secret";

    HttpServer origin;
    HttpServer cdn;
    String originBase;
    String cdnBase;
    final List<Request> originRequests = new CopyOnWriteArrayList<>();
    final List<Request> cdnRequests = new CopyOnWriteArrayList<>();
    /// The files both servers serve, by path; any other path is answered with a `404`.
    final Map<String, byte[]> contents = new ConcurrentHashMap<>();
    /// Paths of the origin answered with a redirect, to the location they map to.
    final Map<String, String> redirects = new ConcurrentHashMap<>();
    HttpSource source;
    volatile String etag;
    /// Whether a suffix range longer than the file is refused with `416` rather than answered with
    /// the whole file.
    volatile boolean refusesLongSuffix;
    /// The signature the CDN no longer accepts, or `null`.
    volatile String expiredSignature;
    /// The status the origin fails every request with, or 0 for none. The body names a signed URL.
    volatile int originFailure;

    record Request(String path, String query, String range, String authorization) {
    }

    @BeforeEach
    final void startServers() throws IOException {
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
    final void stopServers() {
        source.close();
        origin.stop(0);
        cdn.stop(0);
    }

    static byte[] write(long[] values) throws IOException {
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
        byte[] content = contents.get(path);
        if (content == null) {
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

    static long sum(InputFile inputFile) throws IOException {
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
}
