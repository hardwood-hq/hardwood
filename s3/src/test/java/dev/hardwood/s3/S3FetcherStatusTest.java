/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import dev.hardwood.internal.http.HttpFetcher;
import dev.hardwood.internal.reader.fetch.TailedInputFile;
import dev.hardwood.s3.internal.S3Api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Checks how [S3Fetcher] treats the HTTP status of its range GETs, against
/// a local endpoint that ignores the `Range` header and answers `200` with
/// the whole object. Unless told to ignore it as well, the endpoint answers
/// the open-time suffix range with `206`. It denies `private.parquet` with `403`, and
/// `tail-only.parquet` likewise except for the suffix range. It answers `small.parquet`, an
/// object no longer than the open-time suffix, with `200` and the whole object.
class S3FetcherStatusTest {

    /// Larger than the open-time suffix, so a range read at `100_000` lies outside it.
    private static final int OBJECT_SIZE = 1024 * 1024;
    private static final String ACCESS_DENIED = "<Error><Code>AccessDenied</Code></Error>";

    private final byte[] object = new byte[OBJECT_SIZE];
    private final byte[] small = new byte[TailedInputFile.tailBytes() - 2];
    private volatile boolean ignoreSuffixRange;
    private HttpServer server;
    private HttpClient httpClient;
    private S3Api signedApi;
    private S3Api anonymousApi;
    private HttpFetcher fetcher;

    @BeforeEach
    void setUp() throws IOException {
        for (int i = 0; i < object.length; i++) {
            object[i] = (byte) i;
        }
        for (int i = 0; i < small.length; i++) {
            small[i] = (byte) (i + 1);
        }
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::respond);
        server.start();

        httpClient = HttpClient.newHttpClient();
        URI endpoint = URI.create("http://localhost:" + server.getAddress().getPort());
        S3Credentials credentials = S3Credentials.of("access", "secret");
        signedApi = new S3Api(httpClient, () -> credentials,
                "us-east-1", endpoint, true, Duration.ofSeconds(10), 0);
        anonymousApi = new S3Api(httpClient, null,
                "us-east-1", endpoint, true, Duration.ofSeconds(10), 0);
        fetcher = S3Fetcher.create(signedApi, "bucket", "object.parquet");
    }

    @AfterEach
    void tearDown() {
        httpClient.close();
        server.stop(0);
    }

    private void respond(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        boolean suffixRange = exchange.getRequestHeaders().getFirst("Range").startsWith("bytes=-");
        if (path.endsWith("/private.parquet") || (path.endsWith("/tail-only.parquet") && !suffixRange)) {
            byte[] denied = ACCESS_DENIED.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(403, denied.length);
            try (OutputStream body = exchange.getResponseBody()) {
                body.write(denied);
            }
            return;
        }
        if (path.endsWith("/small.parquet")) {
            exchange.sendResponseHeaders(200, small.length);
            try (OutputStream body = exchange.getResponseBody()) {
                body.write(small);
            }
            return;
        }
        String range = exchange.getRequestHeaders().getFirst("Range");
        int from = 0;
        int status = 200;
        if (range != null && range.startsWith("bytes=-") && !ignoreSuffixRange) {
            // A suffix longer than the object returns the whole object, as S3 answers it
            from = Math.max(0, OBJECT_SIZE - Integer.parseInt(range.substring("bytes=-".length())));
            status = 206;
            exchange.getResponseHeaders().add("Content-Range",
                    "bytes " + from + "-" + (OBJECT_SIZE - 1) + "/" + OBJECT_SIZE);
        }
        exchange.sendResponseHeaders(status, OBJECT_SIZE - from);
        try (OutputStream body = exchange.getResponseBody()) {
            body.write(object, from, OBJECT_SIZE - from);
        }
    }

    @Test
    void rangeReadRejectsResponseIgnoringRange() throws IOException {
        fetcher.open();
        long requestsAfterOpen = fetcher.networkRequestCount();

        assertThatThrownBy(() -> fetcher.readRange(100_000, 100))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to read range [100000, 100100) from s3://bucket/object.parquet:"
                        + " HTTP 200, expected 206; the endpoint ignored the Range header");
        assertThat(fetcher.networkRequestCount()).isEqualTo(requestsAfterOpen + 1);
    }

    @Test
    void deniedAnonymousOpenNamesUnsignedRequest() throws IOException {
        HttpFetcher anonymousFetcher = S3Fetcher.create(anonymousApi, "bucket", "private.parquet");

        assertThatThrownBy(anonymousFetcher::open)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open s3://bucket/private.parquet: HTTP 403 " + ACCESS_DENIED
                        + " (the request was sent unsigned, without credentials)");
    }

    @Test
    void deniedAnonymousRangeReadNamesUnsignedRequest() throws IOException {
        HttpFetcher anonymousFetcher = S3Fetcher.create(anonymousApi, "bucket", "tail-only.parquet");
        anonymousFetcher.open();

        assertThatThrownBy(() -> anonymousFetcher.readRange(100, 100))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to read range [100, 200) from s3://bucket/tail-only.parquet: HTTP 403 "
                        + ACCESS_DENIED + " (the request was sent unsigned, without credentials)");
    }

    @Test
    void deniedSignedOpenHasNoUnsignedHint() {
        HttpFetcher signedFetcher = S3Fetcher.create(signedApi, "bucket", "private.parquet");

        assertThatThrownBy(signedFetcher::open)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open s3://bucket/private.parquet: HTTP 403 " + ACCESS_DENIED);
    }

    @Test
    void openRejectsWholeObjectAnswerLongerThanSuffix() {
        ignoreSuffixRange = true;

        assertThatThrownBy(fetcher::open)
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open s3://bucket/object.parquet: HTTP 200 with a body longer than the "
                        + TailedInputFile.tailBytes() + " bytes requested; the endpoint ignored the Range header");
    }

    @Test
    void openAcceptsWholeObjectAnswerWithinSuffix() throws IOException {
        HttpFetcher smallFetcher = S3Fetcher.create(signedApi, "bucket", "small.parquet");
        smallFetcher.open();

        assertThat(smallFetcher.length()).isEqualTo(small.length);
        ByteBuffer whole = smallFetcher.readRange(0, small.length);
        assertThat(whole.isDirect()).isTrue();
        byte[] actual = new byte[small.length];
        whole.get(actual);
        assertThat(actual).isEqualTo(small);
        assertThat(smallFetcher.networkRequestCount()).isEqualTo(1);
        assertThat(smallFetcher.networkBytesFetched()).isEqualTo(small.length);
    }
}
