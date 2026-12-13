/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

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

/// Checks how reads and writes treat an [S3CredentialsProvider] that throws, against a local
/// endpoint that answers every range `GET` with `206` and every `PUT` with `200`. The provider
/// throws [#failure] for its first [#failuresLeft] calls and returns credentials afterwards; one
/// retry is allowed per request.
class S3FetcherCredentialsTest {

    /// Larger than the open-time suffix, so a range read at `100_000` lies outside it.
    private static final int OBJECT_SIZE = 1024 * 1024;
    private static final String PROVIDER_FAILURE = "java.lang.IllegalStateException: token expired";

    private final IllegalStateException failure = new IllegalStateException("token expired");
    private final AtomicInteger failuresLeft = new AtomicInteger();
    private final AtomicInteger providerCalls = new AtomicInteger();
    private final AtomicInteger requests = new AtomicInteger();
    private volatile boolean returnNull;
    private volatile boolean interruptOnFailure;
    private HttpServer server;
    private HttpClient httpClient;
    private S3Api api;
    private HttpFetcher fetcher;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", this::respond);
        server.start();

        httpClient = HttpClient.newHttpClient();
        URI endpoint = URI.create("http://localhost:" + server.getAddress().getPort());
        S3Credentials credentials = S3Credentials.of("access", "secret");
        S3CredentialsProvider provider = () -> {
            providerCalls.incrementAndGet();
            if (failuresLeft.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                if (interruptOnFailure) {
                    Thread.currentThread().interrupt();
                }
                throw failure;
            }
            return returnNull ? null : credentials;
        };
        api = new S3Api(httpClient, provider, "us-east-1", endpoint, true, Duration.ofSeconds(10), 1);
        fetcher = S3Fetcher.create(api, "bucket", "object.parquet");
    }

    @AfterEach
    void tearDown() {
        httpClient.close();
        server.stop(0);
    }

    private void respond(HttpExchange exchange) throws IOException {
        requests.incrementAndGet();
        exchange.getRequestBody().readAllBytes();
        if (!"GET".equals(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
            return;
        }
        String range = exchange.getRequestHeaders().getFirst("Range");
        String spec = range.substring("bytes=".length());
        int from;
        int to;
        if (spec.startsWith("-")) {
            from = OBJECT_SIZE - Integer.parseInt(spec.substring(1));
            to = OBJECT_SIZE - 1;
        }
        else {
            from = Integer.parseInt(spec.substring(0, spec.indexOf('-')));
            to = Integer.parseInt(spec.substring(spec.indexOf('-') + 1));
        }
        exchange.getResponseHeaders().add("Content-Range", "bytes " + from + "-" + to + "/" + OBJECT_SIZE);
        exchange.sendResponseHeaders(206, to - from + 1);
        try (OutputStream body = exchange.getResponseBody()) {
            body.write(new byte[to - from + 1]);
        }
    }

    @Test
    void openRetriesFailedProvider() throws IOException {
        failuresLeft.set(1);

        fetcher.open();

        assertThat(fetcher.length()).isEqualTo(OBJECT_SIZE);
        assertThat(providerCalls.get()).isEqualTo(2);
        assertThat(requests.get()).isEqualTo(1);
    }

    @Test
    void openFailsWithIOExceptionWhenProviderKeepsFailing() {
        failuresLeft.set(Integer.MAX_VALUE);

        assertThatThrownBy(fetcher::open)
                .isInstanceOf(IOException.class)
                .hasMessage("GET s3://bucket/object.parquet range bytes=-" + TailedInputFile.tailBytes()
                        + " failed: the credentials provider threw " + PROVIDER_FAILURE)
                .cause().isSameAs(failure);
        assertThat(providerCalls.get()).isEqualTo(2);
        assertThat(requests.get()).isZero();
    }

    @Test
    void rangeReadRetriesFailedProvider() throws IOException {
        fetcher.open();
        failuresLeft.set(1);

        assertThat(fetcher.readRange(100_000, 100).remaining()).isEqualTo(100);
        assertThat(requests.get()).isEqualTo(2);
    }

    @Test
    void rangeReadFailsWithIOExceptionWhenProviderKeepsFailing() throws IOException {
        fetcher.open();
        failuresLeft.set(Integer.MAX_VALUE);

        assertThatThrownBy(() -> fetcher.readRange(100_000, 100))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to read range [100000, 100100) from s3://bucket/object.parquet:"
                        + " received 0 of 100 bytes in 2 attempts")
                .cause()
                .isInstanceOf(IOException.class)
                .hasMessage("GET s3://bucket/object.parquet range bytes=100000-100099"
                        + " failed: the credentials provider threw " + PROVIDER_FAILURE)
                .cause().isSameAs(failure);
        assertThat(requests.get()).isEqualTo(1);
    }

    @Test
    void writeRetriesFailedProvider() throws IOException {
        failuresLeft.set(1);

        api.putObject("bucket", "object.parquet", new byte[]{ 1, 2, 3 }, 3);

        assertThat(providerCalls.get()).isEqualTo(2);
        assertThat(requests.get()).isEqualTo(1);
    }

    @Test
    void writeFailsWithIOExceptionWhenProviderKeepsFailing() {
        failuresLeft.set(Integer.MAX_VALUE);

        assertThatThrownBy(() -> api.putObject("bucket", "object.parquet", new byte[]{ 1, 2, 3 }, 3))
                .isInstanceOf(IOException.class)
                .hasMessage("PUT s3://bucket/object.parquet failed: the credentials provider threw " + PROVIDER_FAILURE)
                .cause().isSameAs(failure);
        assertThat(requests.get()).isZero();
    }

    @Test
    void providerFailingWithInterruptIsNotRetried() {
        failuresLeft.set(Integer.MAX_VALUE);
        interruptOnFailure = true;

        try {
            assertThatThrownBy(fetcher::open)
                    .isInstanceOf(InterruptedIOException.class)
                    .hasMessage("Interrupted during GET s3://bucket/object.parquet range bytes=-"
                            + TailedInputFile.tailBytes())
                    .cause().isSameAs(failure);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally {
            Thread.interrupted();
        }
        assertThat(providerCalls.get()).isEqualTo(1);
        assertThat(requests.get()).isZero();
    }

    @Test
    void providerReturningNullIsRejected() {
        returnNull = true;

        assertThatThrownBy(fetcher::open)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("GET s3://bucket/object.parquet range bytes=-" + TailedInputFile.tailBytes()
                        + " failed: the credentials provider returned null");
        assertThat(requests.get()).isZero();
    }
}
