/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.http;

import java.io.Closeable;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import dev.hardwood.InputFile;
import dev.hardwood.internal.http.HttpFetcher;
import dev.hardwood.internal.http.HttpFileRequests;
import dev.hardwood.internal.http.HttpRangeClient;
import dev.hardwood.internal.http.IdleTimer;

/// A configured HTTP client, the source of files read over plain HTTP(S).
///
/// Creates [InputFile] instances for `http://` and `https://` URLs. A file is read with range
/// requests (`Range: bytes=…`), so only the bytes a read needs are transferred; the server must
/// answer them with `206 Partial Content`. Opening a file takes one request, which fetches the
/// file's tail with the footer and returns the file's length. Redirects are followed when the
/// file is opened, and the file's later requests go to the URL they end at.
///
/// Reuse a single `HttpSource` across files, for connection pooling.
///
/// ```java
/// try (HttpSource source = HttpSource.builder().build();
///      ParquetFileReader reader = ParquetFileReader.open(
///              source.inputFile("https://example.com/data/events.parquet"))) {
///     // ...
/// }
/// ```
public final class HttpSource implements Closeable {

    private final HttpRangeClient client;
    private final HttpClient httpClient;
    private final boolean externalClient;
    private final List<String> headers;

    private HttpSource(HttpRangeClient client, HttpClient httpClient, boolean externalClient, List<String> headers) {
        this.client = client;
        this.httpClient = httpClient;
        this.externalClient = externalClient;
        this.headers = headers;
    }

    /// Creates an [InputFile] for the file at `uri`.
    ///
    /// The file's [InputFile#name()] is its URL without the query and fragment, so that a
    /// signature in the query string of a presigned URL does not appear in messages.
    ///
    /// @throws IllegalArgumentException if `uri` is not an absolute `http` or `https` URL with a
    ///         host, or carries user information (send credentials with
    ///         [Builder#header(String, String)] instead)
    public InputFile inputFile(URI uri) {
        Objects.requireNonNull(uri, "uri must not be null");
        String scheme = uri.getScheme();
        if (!"http".equalsIgnoreCase(scheme) && !"https".equalsIgnoreCase(scheme)) {
            throw new IllegalArgumentException("Not an http or https URL: " + withoutSecrets(uri.toString()));
        }
        if (uri.getHost() == null) {
            throw new IllegalArgumentException("URL has no host: " + withoutSecrets(uri.toString()));
        }
        if (uri.getRawUserInfo() != null) {
            throw new IllegalArgumentException("URL carries user information, which is not supported: "
                    + HttpFileRequests.displayName(uri));
        }
        String name = HttpFileRequests.displayName(uri);
        if (HttpFileRequests.portOutOfRange(uri)) {
            throw new IllegalArgumentException("URL has a port out of range: " + name);
        }
        return new HttpFetcher(name, new HttpFileRequests(client, uri, headers, name));
    }

    /// The rejected `url` as messages show it: up to its query or fragment, and only its scheme
    /// when it contains an `@`, since a password with an unescaped `/`, `?` or `#` can stand
    /// anywhere before it.
    private static String withoutSecrets(String url) {
        if (url.indexOf('@') >= 0) {
            int colon = url.indexOf(':');
            return colon >= 0 ? url.substring(0, colon + 1) + "…" : "…";
        }
        int end = url.length();
        int query = url.indexOf('?');
        int fragment = url.indexOf('#');
        if (query >= 0) {
            end = query;
        }
        if (fragment >= 0 && fragment < end) {
            end = fragment;
        }
        return url.substring(0, end);
    }

    /// Creates an [InputFile] for the file at `url`; see [#inputFile(URI)].
    ///
    /// @throws IllegalArgumentException if `url` is not a valid URI, or not a URL that
    ///         [#inputFile(URI)] accepts
    public InputFile inputFile(String url) {
        Objects.requireNonNull(url, "url must not be null");
        URI uri;
        try {
            uri = new URI(url);
        }
        catch (URISyntaxException e) {
            // Without the cause, whose message shows the URL with any signature in its query
            throw new IllegalArgumentException("Not a valid URL: " + withoutSecrets(url) + " (" + e.getReason() + ")");
        }
        return inputFile(uri);
    }

    /// Creates [InputFile] instances for the files at `urls`; see [#inputFile(URI)].
    public List<InputFile> inputFiles(String... urls) {
        Objects.requireNonNull(urls, "urls must not be null");
        List<InputFile> files = new ArrayList<>(urls.length);
        for (String url : urls) {
            files.add(inputFile(url));
        }
        return files;
    }

    /// Closes the HTTP client when the source built it, after which files created from this
    /// source cannot be read. A client passed to [Builder#httpClient(HttpClient)] is left open,
    /// and the files stay readable while it is.
    @Override
    public void close() {
        if (!externalClient) {
            httpClient.close();
        }
    }

    /// Creates a new [Builder].
    public static Builder builder() {
        return new Builder();
    }

    /// Builder for [HttpSource].
    public static final class Builder {

        /// Headers a range request must not carry: an encoded body is not the file's bytes, and
        /// a conditional request can be answered without them.
        private static final String[] RANGE_ALTERING_HEADERS = {
                "Accept-Encoding", "If-None-Match", "If-Range", "If-Modified-Since", "If-Unmodified-Since" };

        private Duration connectTimeout = Duration.ofSeconds(10);
        private Duration requestTimeout = Duration.ofSeconds(30);
        private int maxRetries = 3;
        private HttpClient httpClient;
        private final List<String> headers = new ArrayList<>();

        private Builder() {
        }

        /// Sets the connect timeout for the HTTP client (default 10 seconds). Ignored when a
        /// client is passed to [#httpClient(HttpClient)].
        ///
        /// @throws IllegalArgumentException if `connectTimeout` is zero or negative
        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = requirePositive(connectTimeout, "connectTimeout");
            return this;
        }

        /// Sets the per-request timeout (default 30 seconds). It bounds the time until a
        /// response's headers arrive, and then each gap between bytes of its body: a body that
        /// stops sending bytes can take up to twice this time to fail, and its request is retried
        /// like a network error.
        ///
        /// @throws IllegalArgumentException if `requestTimeout` is zero or negative
        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requirePositive(requestTimeout, "requestTimeout");
            return this;
        }

        private static Duration requirePositive(Duration duration, String name) {
            Objects.requireNonNull(duration, name + " must not be null");
            if (duration.isZero() || duration.isNegative()) {
                throw new IllegalArgumentException(name + " must be positive: " + duration);
            }
            return duration;
        }

        /// Sets the maximum number of retries per request on transient failures (HTTP 500/503
        /// and network errors). Default is 3.
        ///
        /// @throws IllegalArgumentException if `maxRetries` is negative
        public Builder maxRetries(int maxRetries) {
            if (maxRetries < 0) {
                throw new IllegalArgumentException("maxRetries must not be negative: " + maxRetries);
            }
            this.maxRetries = maxRetries;
            return this;
        }

        /// Sets the HTTP client to send requests with, for full control over connection pooling,
        /// proxies, TLS and redirects. The caller closes it; [HttpSource#close()] does not. The
        /// connect timeout is ignored. A client that follows redirects on its own does so with
        /// its own policy, which decides whether the headers set here reach the redirect target.
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = Objects.requireNonNull(httpClient, "httpClient must not be null");
            return this;
        }

        /// Adds a header to every request, such as `Authorization` with a bearer token. A header
        /// added more than once is sent with each of its values. The headers go only to the
        /// scheme, host and port of each file's own URL, not to a host a redirect leads to.
        ///
        /// @throws IllegalArgumentException if the name or value is not valid in an HTTP header,
        ///         or the name is one the HTTP client sets itself (such as `Host`), one the source
        ///         sets on each request (`Range`, `If-Match`), or one that changes what a range
        ///         request returns (`Accept-Encoding`, `If-None-Match`, `If-Range`,
        ///         `If-Modified-Since`, `If-Unmodified-Since`)
        public Builder header(String name, String value) {
            Objects.requireNonNull(name, "name must not be null");
            Objects.requireNonNull(value, "value must not be null");
            if (name.equalsIgnoreCase("Range") || name.equalsIgnoreCase("If-Match")) {
                throw new IllegalArgumentException("Header " + name + " is set by the source on each request");
            }
            for (String rangeAltering : RANGE_ALTERING_HEADERS) {
                if (name.equalsIgnoreCase(rangeAltering)) {
                    throw new IllegalArgumentException("Header " + name + " changes what a range request returns");
                }
            }
            // Rejects restricted and malformed headers now rather than on the first request
            HttpRequest.newBuilder().header(name, value);
            headers.add(name);
            headers.add(value);
            return this;
        }

        /// Builds the [HttpSource].
        public HttpSource build() {
            boolean externalClient = httpClient != null;
            HttpClient client = externalClient
                    ? httpClient
                    : HttpClient.newBuilder()
                            .connectTimeout(connectTimeout)
                            .followRedirects(HttpClient.Redirect.NEVER)
                            .build();
            return new HttpSource(new HttpRangeClient(client, requestTimeout, maxRetries, IdleTimer.DELAYED),
                    client, externalClient, List.copyOf(headers));
        }
    }
}
