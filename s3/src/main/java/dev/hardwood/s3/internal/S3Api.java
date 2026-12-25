/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3.internal;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import dev.hardwood.internal.http.FileVersion;
import dev.hardwood.internal.http.HttpRangeClient;
import dev.hardwood.internal.http.IdleTimer;
import dev.hardwood.internal.http.RangeBody;
import dev.hardwood.s3.S3Credentials;
import dev.hardwood.s3.S3CredentialsProvider;

/// Low-level S3 REST API client. Signs and issues HTTP requests.
///
/// Encapsulates credential resolution, SigV4 signing, URI construction,
/// and HTTP transport. Used by [dev.hardwood.s3.S3InputFile] for reads, by
/// [dev.hardwood.s3.S3OutputFile] for uploads, and by test infrastructure.
public final class S3Api {

    private static final String SERVICE = "s3";
    private static final String SHA256_EMPTY = Aws4Signer.sha256Empty();

    private final HttpRangeClient client;
    private final S3CredentialsProvider credentialsProvider;
    private final String region;
    private final URI endpoint;
    private final boolean pathStyle;

    /// Creates an S3Api instance.
    ///
    /// @param httpClient          the HTTP client to use
    /// @param credentialsProvider provides credentials for signing, or `null` to send requests unsigned
    /// @param region              the AWS region (e.g. "us-east-1")
    /// @param endpoint            custom endpoint URI, or `null` for AWS virtual-hosted style
    /// @param pathStyle           if `true`, use path-style access (`endpoint/bucket/key`)
    /// @param requestTimeout      timeout for individual HTTP requests up to their response headers, and
    ///                            for each gap between bytes of a response body; `null` for no timeout
    /// @param maxRetries          maximum number of retries per request (0 means no retries)
    public S3Api(HttpClient httpClient, S3CredentialsProvider credentialsProvider,
            String region, URI endpoint, boolean pathStyle,
            Duration requestTimeout, int maxRetries) {
        this(httpClient, credentialsProvider, region, endpoint, pathStyle, requestTimeout, maxRetries,
                IdleTimer.DELAYED);
    }

    /// Creates an S3Api instance whose checks for a stalled response body run on `idleTimer`.
    public S3Api(HttpClient httpClient, S3CredentialsProvider credentialsProvider,
            String region, URI endpoint, boolean pathStyle,
            Duration requestTimeout, int maxRetries, IdleTimer idleTimer) {
        this.client = new HttpRangeClient(httpClient, requestTimeout, maxRetries, idleTimer);
        this.credentialsProvider = credentialsProvider;
        this.region = region;
        this.endpoint = endpoint != null ? withoutDefaultPort(endpoint) : null;
        this.pathStyle = pathStyle;
    }

    /// Whether requests are sent unsigned, without credentials.
    public boolean anonymous() {
        return credentialsProvider == null;
    }

    /// Sends a GET request for the last `length` bytes of an object; see
    /// [HttpRangeClient#getSuffix(HttpRangeClient.GetRequest, int, String)].
    public HttpResponse<RangeBody> getSuffix(String bucket, String key, int length) throws IOException {
        return client.getSuffix(getRequest(bucket, key), length, "s3://" + bucket + "/" + key);
    }

    /// Sends a GET request for the `length` bytes at `offset` of an object; see
    /// [HttpRangeClient#getRange(HttpRangeClient.GetRequest, long, int, FileVersion, String)].
    ///
    /// @param version the version of the object its open observed
    public HttpResponse<RangeBody> getRange(String bucket, String key, long offset, int length,
            FileVersion version) throws IOException {
        return client.getRange(getRequest(bucket, key), offset, length, version, "s3://" + bucket + "/" + key);
    }

    private HttpRangeClient.GetRequest getRequest(String bucket, String key) {
        URI uri = objectUri(bucket, key);
        return (description, headers) -> signRequest(credentials(description), "GET", uri, SHA256_EMPTY,
                HttpRequest.BodyPublishers.noBody(), headers);
    }

    /// The provider's current credentials, or `null` for an [#anonymous()] API. Asked for on each
    /// attempt, so a retry carries refreshed credentials, and a provider failure is retried like a
    /// network error.
    ///
    /// @throws InterruptedIOException when the provider throws and leaves the thread interrupted
    /// @throws IOException naming the request, with the provider's exception as its cause, when
    ///                     the provider throws
    private S3Credentials credentials(String description) throws IOException {
        if (anonymous()) {
            return null;
        }
        S3Credentials credentials;
        try {
            credentials = credentialsProvider.credentials();
        }
        catch (RuntimeException e) {
            // A provider whose blocking call was interrupted fails with the interrupt flag set
            if (Thread.currentThread().isInterrupted()) {
                InterruptedIOException interrupted = new InterruptedIOException("Interrupted during " + description);
                interrupted.initCause(e);
                throw interrupted;
            }
            throw new IOException(description + " failed: the credentials provider threw " + e, e);
        }
        if (credentials == null) {
            throw new IllegalStateException(description + " failed: the credentials provider returned null");
        }
        return credentials;
    }

    /// Sends a PUT request uploading the first `length` bytes of `body` as the whole object.
    public void putObject(String bucket, String key, byte[] body, int length) throws IOException {
        String description = "PUT s3://" + bucket + "/" + key;
        sendWrite("PUT", objectUri(bucket, key), body, length, 200, description);
    }

    // ==================== Multipart upload ====================

    /// Starts a multipart upload and returns its upload ID.
    public String createMultipartUpload(String bucket, String key) throws IOException {
        String description = "Create multipart upload s3://" + bucket + "/" + key;
        HttpResponse<byte[]> response = sendWrite("POST", URI.create(objectUri(bucket, key) + "?uploads="),
                new byte[0], 0, 200, description);
        return S3Xml.uploadId(response.body(), description);
    }

    /// Uploads the first `length` bytes of `body` as part `partNumber` and returns its `ETag`.
    public String uploadPart(String bucket, String key, String uploadId, int partNumber, byte[] body, int length)
            throws IOException {
        String description = "Upload part " + partNumber + " of s3://" + bucket + "/" + key;
        URI uri = uploadUri(bucket, key, "partNumber=" + partNumber + "&uploadId=" + Aws4Signer.uriEncode(uploadId));
        HttpResponse<byte[]> response = sendWrite("PUT", uri, body, length, 200, description);
        return response.headers().firstValue("ETag")
                .orElseThrow(() -> new IOException(description + " failed: response has no ETag"));
    }

    /// Completes a multipart upload from its parts, in part-number order.
    public void completeMultipartUpload(String bucket, String key, String uploadId, List<S3Xml.Part> parts)
            throws IOException {
        String description = "Complete multipart upload s3://" + bucket + "/" + key;
        byte[] body = S3Xml.completionBody(parts);
        URI uri = uploadUri(bucket, key, "uploadId=" + Aws4Signer.uriEncode(uploadId));
        for (int attempt = 0;; attempt++) {
            if (attempt > 0) {
                HttpRangeClient.sleepBeforeRetry(attempt);
            }
            HttpResponse<byte[]> response = sendWrite("POST", uri, body, body.length, 200, description);
            try {
                // S3 can answer 200 and report a failure in the body, once the response has started.
                S3Xml.checkCompletion(response.body(), description);
                return;
            }
            catch (S3Xml.CompletionFailure e) {
                if (!e.transientFailure() || attempt >= client.maxRetries()) {
                    throw e;
                }
            }
        }
    }

    /// Aborts a multipart upload, releasing its parts. An upload that no longer exists counts as
    /// aborted.
    public void abortMultipartUpload(String bucket, String key, String uploadId) throws IOException {
        String description = "Abort multipart upload s3://" + bucket + "/" + key;
        URI uri = uploadUri(bucket, key, "uploadId=" + Aws4Signer.uriEncode(uploadId));
        HttpResponse<byte[]> response = client.send(
                () -> signRequest(credentials(description), "DELETE", uri, SHA256_EMPTY, HttpRequest.BodyPublishers.noBody()),
                HttpResponse.BodyHandlers.ofByteArray(), description);
        if (response.statusCode() != 204 && response.statusCode() != 404) {
            throw failure(response, description);
        }
    }

    private URI uploadUri(String bucket, String key, String query) {
        return URI.create(objectUri(bucket, key) + "?" + query);
    }

    /// Sends a request with the first `length` bytes of `body`, retried like a GET, and checks
    /// its status. The payload is hashed once; each attempt re-signs it.
    private HttpResponse<byte[]> sendWrite(String method, URI uri, byte[] body, int length, int expectedStatus,
            String description) throws IOException {
        String payloadHash = Aws4Signer.hexEncode(Aws4Signer.sha256(body, 0, length));
        HttpResponse<byte[]> response = client.send(
                () -> signRequest(credentials(description), method, uri, payloadHash,
                        HttpRequest.BodyPublishers.ofByteArray(body, 0, length)),
                HttpResponse.BodyHandlers.ofByteArray(), description);
        if (response.statusCode() != expectedStatus) {
            throw failure(response, description);
        }
        return response;
    }

    private static IOException failure(HttpResponse<byte[]> response, String description) {
        return new IOException(description + " failed: HTTP " + response.statusCode()
                + S3Xml.errorSummary(response.body()));
    }

    // ==================== URI construction ====================

    /// Builds the request URI for an object.
    public URI objectUri(String bucket, String key) {
        String encodedKey = uriEncodePath(key);
        if (pathStyle) {
            return URI.create(pathStyleBase(bucket) + "/" + encodedKey);
        }
        return URI.create(virtualHostedBase(bucket) + "/" + encodedKey);
    }

    /// Path-style: `{endpoint}/{bucket}` or `https://s3.{region}.amazonaws.com/{bucket}`.
    private String pathStyleBase(String bucket) {
        if (endpoint != null) {
            String base = endpoint.toString();
            if (base.endsWith("/")) {
                base = base.substring(0, base.length() - 1);
            }
            return base + "/" + bucket;
        }
        return "https://s3." + region + ".amazonaws.com/" + bucket;
    }

    /// Virtual-hosted: `{scheme}://{bucket}.{host}[:{port}]` or
    /// `https://{bucket}.s3.{region}.amazonaws.com`.
    private String virtualHostedBase(String bucket) {
        if (endpoint != null) {
            String scheme = endpoint.getScheme();
            String host = endpoint.getHost();
            int port = endpoint.getPort();
            String portSuffix = port > 0 ? ":" + port : "";
            return scheme + "://" + bucket + "." + host + portSuffix;
        }
        return "https://" + bucket + ".s3." + region + ".amazonaws.com";
    }

    /// URI-encodes a key path, preserving `/` as path separators.
    private static String uriEncodePath(String key) {
        String[] segments = key.split("/", -1);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < segments.length; i++) {
            if (i > 0) {
                sb.append('/');
            }
            sb.append(Aws4Signer.uriEncode(segments[i]));
        }
        return sb.toString();
    }

    // ==================== Signing and sending ====================

    /// Builds a request, signed with SigV4 with `credentials`, or unsigned when they are `null`
    /// for an [#anonymous()] API.
    private HttpRequest signRequest(S3Credentials credentials, String method, URI uri, String payloadHash,
            HttpRequest.BodyPublisher bodyPublisher, String... extraHeaders) {

        HttpRequest.Builder jdkBuilder = HttpRequest.newBuilder()
                .uri(uri)
                .method(method, bodyPublisher);

        if (client.requestTimeout() != null) {
            jdkBuilder.timeout(client.requestTimeout());
        }

        if (credentials == null) {
            for (int i = 0; i < extraHeaders.length; i += 2) {
                jdkBuilder.header(extraHeaders[i], extraHeaders[i + 1]);
            }
            return jdkBuilder.build();
        }

        Map<String, String> headers = new LinkedHashMap<>();
        headers.put("Host", hostHeader(uri));
        headers.put("x-amz-content-sha256", payloadHash);
        for (int i = 0; i < extraHeaders.length; i += 2) {
            headers.put(extraHeaders[i], extraHeaders[i + 1]);
        }

        Aws4Signer.SignResult signed = Aws4Signer.sign(
                method, uri, headers, payloadHash,
                credentials.accessKeyId(), credentials.secretAccessKey(),
                credentials.sessionToken(),
                region, SERVICE,
                ZonedDateTime.now(ZoneOffset.UTC));

        for (Map.Entry<String, String> entry : signed.headers().entrySet()) {
            if (!"host".equals(entry.getKey())) {
                jdkBuilder.header(entry.getKey(), entry.getValue());
            }
        }
        jdkBuilder.header("Authorization", signed.authorizationHeader());

        return jdkBuilder.build();
    }

    private static String hostHeader(URI uri) {
        return uri.getHost() + (uri.getPort() > 0 ? ":" + uri.getPort() : "");
    }

    /// Drops a port equal to the scheme's default from `endpoint`. The JDK
    /// `HttpClient` leaves a default port out of the HTTP/1.1 `Host` header
    /// but keeps it in the HTTP/2 `:authority`, so only a request URI
    /// without one is sent with the same host the request is signed for.
    private static URI withoutDefaultPort(URI endpoint) {
        int port = endpoint.getPort();
        int defaultPort = "https".equalsIgnoreCase(endpoint.getScheme()) ? 443 : 80;
        if (port != defaultPort) {
            return endpoint;
        }
        String authority = endpoint.getRawAuthority();
        String hostOnly = authority.substring(0, authority.length() - (":" + port).length());
        return URI.create(endpoint.getScheme() + "://" + hostOnly
                + nullToEmpty(endpoint.getRawPath())
                + (endpoint.getRawQuery() != null ? "?" + endpoint.getRawQuery() : "")
                + (endpoint.getRawFragment() != null ? "#" + endpoint.getRawFragment() : ""));
    }

    private static String nullToEmpty(String value) {
        return value != null ? value : "";
    }
}
