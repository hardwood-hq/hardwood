/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/// The requests of one file read over plain HTTP(S): range `GET`s against its URL, carrying the
/// static headers of the source it came from.
///
/// The open request follows redirects itself, up to [#MAX_REDIRECTS] of them, and every range
/// request after it goes to the URL the redirects end at, so a file behind a redirect costs one
/// redirect per file, not one per request. The static headers go only to the origin (scheme,
/// host and port) of the URL the file was created from: a redirect to another host, such as a
/// CDN, does not receive a bearer token meant for the original one. A redirect from HTTPS to
/// HTTP is refused. A signed URL a redirect hands out may expire while the file is read; a range
/// request it denies follows the redirects again ([#getRange]). A client supplied by the caller that follows redirects on its own does so
/// with its own policy; the range requests then go to the URL its response names.
public final class HttpFileRequests implements HttpFetcher.Requests {

    /// The most redirects the open request follows.
    static final int MAX_REDIRECTS = 10;

    private static final int MAX_PORT = 65535;

    private final HttpRangeClient client;
    private final URI uri;
    private final List<String> headers;
    private final String name;
    /// The URL range requests go to, set by the open request.
    private volatile URI target;

    /// @param client  sends the requests
    /// @param uri     the file's URL, absolute, `http` or `https`
    /// @param headers the static headers, as name-value pairs
    /// @param name    the file's name, as messages show it
    public HttpFileRequests(HttpRangeClient client, URI uri, List<String> headers, String name) {
        this.client = client;
        this.uri = uri;
        this.headers = headers;
        this.name = name;
    }

    @Override
    public HttpResponse<RangeBody> getSuffix(int length) throws IOException {
        return follow(to -> client.getSuffix(request(to), length, name), "Failed to open " + name);
    }

    /// Sends the request `send` makes to the file's URL, and again to the location of each
    /// redirect it is answered with, and keeps the URL the redirects end at as the target of
    /// later range requests when it answers with the file's bytes.
    ///
    /// @param failure the start of the message of a failure, naming the request and the file
    private HttpResponse<RangeBody> follow(Send send, String failure) throws IOException {
        URI current = uri;
        for (int redirects = 0;; redirects++) {
            HttpResponse<RangeBody> response = send.to(current);
            Optional<String> location = response.headers().firstValue("Location");
            if (!isRedirect(response.statusCode()) || location.isEmpty()) {
                // A failure names no URL to read from: the next range request finds the old target
                // expired again and follows the redirects again
                if (response.statusCode() == 200 || response.statusCode() == 206) {
                    target = response.uri();
                }
                return response;
            }
            if (redirects == MAX_REDIRECTS) {
                throw new IOException(failure + ": more than " + MAX_REDIRECTS + " redirects");
            }
            current = redirectTarget(failure, current, location.get());
        }
    }

    /// A request to one URL.
    @FunctionalInterface
    private interface Send {

        HttpResponse<RangeBody> to(URI uri) throws IOException;
    }

    /// Leaves out the body of a redirect, which commonly repeats its location and with it the
    /// signature of a signed URL.
    @Override
    public boolean showsBody(int status) {
        return status < 300 || status >= 400;
    }

    /// The file's URL and its `ETag` when that is a strong entity tag, empty otherwise. An HTTP
    /// entity tag tells versions of one resource apart, not two resources: a server may derive it
    /// from size and modification time, which two different files can share. A weak tag marks
    /// equivalent content, not identical bytes. The URL stands in its name with the SHA-256 of
    /// its query in place of the query, so two URLs that differ only in their query have
    /// different identities while a signature in the query stays out of the identity.
    @Override
    public Optional<String> identity(Optional<String> etag) {
        String query = uri.getRawQuery();
        String resource = query == null ? name : name + "?sha256=" + sha256Hex(query);
        return etag.filter(tag -> !tag.startsWith("W/")).map(tag -> resource + " " + tag);
    }

    private static String sha256Hex(String text) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        }
    }

    /// Sends the range request to the URL the open's redirects ended at. When that URL is not
    /// the file's own and answers `401`, `403` or `410`, as a signed URL a redirect handed out
    /// does once it expires, the redirects are followed again from the file's URL, once. The
    /// range is asked for in the same `version`, so the bytes stay those of the version the
    /// open observed.
    @Override
    public HttpResponse<RangeBody> getRange(long offset, int length, FileVersion version) throws IOException {
        URI current = target;
        if (current == null) {
            throw new IllegalStateException("File not opened: " + name);
        }
        HttpResponse<RangeBody> response = client.getRange(request(current), offset, length, version, name);
        if (current.equals(uri) || !isExpiry(response.statusCode())) {
            return response;
        }
        return follow(to -> client.getRange(request(to), offset, length, version, name),
                "Failed to read range [" + offset + ", " + (offset + length) + ") from " + name);
    }

    /// `location` resolved against `from` as RFC 3986 defines it. [URI#resolve(URI)] follows the
    /// older RFC 2396, which drops the last path segment for a location that is only a query.
    private static URI resolve(URI from, URI location) throws URISyntaxException {
        boolean queryOnly = location.getScheme() == null && location.getRawAuthority() == null
                && location.getRawPath().isEmpty() && location.getRawQuery() != null;
        return queryOnly
                ? new URI(from.getScheme() + "://" + from.getRawAuthority() + from.getRawPath() + "?"
                        + location.getRawQuery())
                : from.resolve(location);
    }

    /// Whether `uri` names a port no connection can be made to, which the HTTP client rejects only
    /// once a request is sent.
    public static boolean portOutOfRange(URI uri) {
        return uri.getPort() > MAX_PORT;
    }

    /// The URL a redirect from `from` to `location` leads to.
    ///
    /// @param failure the start of the message of a failure, naming the request and the file
    /// @throws IOException if the location is not a valid URI, not an `http` or `https` URL with
    ///         a host and a port in range, or leads from HTTPS to HTTP
    static URI redirectTarget(String failure, URI from, String location) throws IOException {
        URI next;
        try {
            next = resolve(from, new URI(location));
        }
        catch (URISyntaxException e) {
            // Without the cause, whose message shows the location with any signature in its query
            throw new IOException(failure + ": redirect to an invalid location (" + e.getReason() + ")");
        }
        String scheme = next.getScheme();
        if (!"https".equalsIgnoreCase(scheme) && !"http".equalsIgnoreCase(scheme)) {
            throw new IOException(failure + ": redirect to a URL with scheme " + scheme
                    + ", expected http or https");
        }
        if (next.getHost() == null) {
            throw new IOException(failure + ": redirect to a URL without a host");
        }
        if (portOutOfRange(next)) {
            throw new IOException(failure + ": redirect to port " + next.getPort() + ", out of range");
        }
        if ("https".equalsIgnoreCase(from.getScheme()) && "http".equalsIgnoreCase(scheme)) {
            throw new IOException(failure + ": redirect from HTTPS to HTTP refused");
        }
        return next;
    }

    private HttpRangeClient.GetRequest request(URI to) {
        boolean sameOrigin = sameOrigin(uri, to);
        return (description, rangeHeaders) -> {
            HttpRequest.Builder builder = HttpRequest.newBuilder(to).GET();
            if (client.requestTimeout() != null) {
                builder.timeout(client.requestTimeout());
            }
            if (sameOrigin) {
                for (int i = 0; i < headers.size(); i += 2) {
                    builder.header(headers.get(i), headers.get(i + 1));
                }
            }
            for (int i = 0; i < rangeHeaders.length; i += 2) {
                builder.header(rangeHeaders[i], rangeHeaders[i + 1]);
            }
            return builder.build();
        };
    }

    private static boolean isExpiry(int status) {
        return status == 401 || status == 403 || status == 410;
    }

    private static boolean isRedirect(int status) {
        return status == 301 || status == 302 || status == 303 || status == 307 || status == 308;
    }

    static boolean sameOrigin(URI a, URI b) {
        return a.getScheme().equalsIgnoreCase(b.getScheme())
                && a.getHost().equalsIgnoreCase(b.getHost())
                && port(a) == port(b);
    }

    private static int port(URI uri) {
        if (uri.getPort() != -1) {
            return uri.getPort();
        }
        return "https".equalsIgnoreCase(uri.getScheme()) ? 443 : 80;
    }

    /// The name of the file at `uri`, as messages and logs show it: scheme, host, port and path.
    /// The query and fragment are left out, as a presigned URL carries its signature in the query.
    public static String displayName(URI uri) {
        Objects.requireNonNull(uri, "uri must not be null");
        StringBuilder sb = new StringBuilder(uri.getScheme()).append("://").append(uri.getHost());
        if (uri.getPort() != -1) {
            sb.append(':').append(uri.getPort());
        }
        return sb.append(uri.getRawPath()).toString();
    }
}
