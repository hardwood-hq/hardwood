/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.io.Closeable;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import dev.hardwood.internal.http.HttpRangeClient;
import dev.hardwood.s3.internal.S3Api;

/// A configured connection to an S3-compatible object store, the source of the files read
/// from it and written to it.
///
/// Holds the region, endpoint, credentials (or anonymous access), and HTTP client needed
/// to create [S3InputFile] instances for reading and [S3OutputFile] instances for writing.
/// Reuse a single `S3Source` across multiple files, in either direction, for connection
/// pooling and credential reuse.
///
/// **URL styles:**
/// - **Virtual-hosted** (default): `https://{bucket}.s3.{region}.amazonaws.com/{key}`
/// - **Path-style** (opt-in via [Builder#pathStyle]): `{endpoint}/{bucket}/{key}`
public final class S3Source implements Closeable {

    private final S3Api api;
    private final HttpClient httpClient;
    private final boolean externalHttpClient;
    private final RangeBacking rangeBacking;
    private final Path tempDir;
    private final int uploadPartSize;

    private S3Source(S3Api api, HttpClient httpClient, boolean externalHttpClient,
                     RangeBacking rangeBacking, Path tempDir, int uploadPartSize) {
        this.api = api;
        this.httpClient = httpClient;
        this.externalHttpClient = externalHttpClient;
        this.rangeBacking = rangeBacking;
        this.tempDir = tempDir;
        this.uploadPartSize = uploadPartSize;
    }

    /// Creates an [S3InputFile] for the given bucket and key. When the
    /// source is configured with [RangeBacking#SPARSE_TEMPFILE], the
    /// returned file transparently caches fetched byte ranges in a
    /// mmap-backed sparse temp file; the cache is an internal
    /// implementation detail and does not change the returned type.
    public S3InputFile inputFile(String bucket, String key) {
        requireBucket(bucket);
        Objects.requireNonNull(key, "key must not be null");
        return new S3InputFile(this, bucket, key);
    }

    /// Creates an [S3InputFile] from an `s3://bucket/key` URI. See
    /// [#inputFile(String, String)] for the [RangeBacking] policy.
    public S3InputFile inputFile(String uri) {
        Objects.requireNonNull(uri, "uri must not be null");
        String[] parsed = parseS3Uri(uri);
        return inputFile(parsed[0], parsed[1]);
    }

    /// Creates an [S3OutputFile] that writes the object at the given bucket and key, for
    /// [dev.hardwood.writer.ParquetFileWriter].
    ///
    /// The output collects the file in parts of [Builder#uploadPartSize(int)] bytes. An object
    /// smaller than one part is sent in a single `PUT` on close; a larger one is sent as a
    /// multipart upload, with up to four parts uploading in the background while the writer fills
    /// the next, and completed on close. An output holds up to five parts in memory. Nothing is visible
    /// at the key before close, and a successful close replaces any object already there.
    /// Discarding the output aborts the multipart upload. The bucket must exist.
    ///
    /// When close fails after its final request reached S3 but its response was lost, the
    /// object may have been published although close throws.
    ///
    /// @throws IllegalStateException if the source sends requests unsigned ([Builder#anonymous(boolean)])
    public S3OutputFile outputFile(String bucket, String key) {
        requireBucket(bucket);
        Objects.requireNonNull(key, "key must not be null");
        if (api.anonymous()) {
            throw new IllegalStateException("Cannot write s3://" + bucket + "/" + key + " through an anonymous source");
        }
        return new S3OutputFile(api, bucket, key, uploadPartSize);
    }

    /// Creates an [S3OutputFile] from an `s3://bucket/key` URI. See
    /// [#outputFile(String, String)].
    public S3OutputFile outputFile(String uri) {
        Objects.requireNonNull(uri, "uri must not be null");
        String[] parsed = parseS3Uri(uri);
        return outputFile(parsed[0], parsed[1]);
    }

    /// Creates [S3InputFile] instances for multiple keys in the same bucket.
    public List<S3InputFile> inputFilesInBucket(String bucket, String... keys) {
        Objects.requireNonNull(bucket, "bucket must not be null");
        List<S3InputFile> files = new ArrayList<>(keys.length);
        for (String key : keys) {
            Objects.requireNonNull(key, "key must not be null");
            files.add(inputFile(bucket, key));
        }
        return files;
    }

    /// Creates [S3InputFile] instances from `s3://` URIs (may span buckets).
    public List<S3InputFile> inputFiles(String... uris) {
        List<S3InputFile> files = new ArrayList<>(uris.length);
        for (String uri : uris) {
            Objects.requireNonNull(uri, "uri must not be null");
            files.add(inputFile(uri));
        }
        return files;
    }

    S3Api api() {
        return api;
    }

    RangeBacking rangeBacking() {
        return rangeBacking;
    }

    Path tempDir() {
        return tempDir;
    }

    @Override
    public void close() {
        if (!externalHttpClient) {
            httpClient.close();
        }
    }

    /// Creates a new [Builder].
    public static Builder builder() {
        return new Builder();
    }

    private static void requireBucket(String bucket) {
        Objects.requireNonNull(bucket, "bucket must not be null");
        if (bucket.isEmpty()) {
            throw new IllegalArgumentException("bucket must not be empty");
        }
    }

    // ==================== URI parsing ====================

    private static String[] parseS3Uri(String uri) {
        if (!uri.startsWith("s3://")) {
            throw new IllegalArgumentException("Expected s3:// URI, got: " + uri);
        }
        String withoutScheme = uri.substring("s3://".length());
        int slash = withoutScheme.indexOf('/');
        if (slash < 0 || slash == withoutScheme.length() - 1) {
            throw new IllegalArgumentException("Invalid S3 URI (missing key): " + uri);
        }
        return new String[]{ withoutScheme.substring(0, slash), withoutScheme.substring(slash + 1) };
    }

    // ==================== Builder ====================

    /// Builder for [S3Source].
    public static final class Builder {

        private static final Duration DEFAULT_CONNECT_TIMEOUT = Duration.ofSeconds(10);
        private static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(30);
        private static final int DEFAULT_MAX_RETRIES = 3;
        private static final int DEFAULT_UPLOAD_PART_SIZE = 8 * 1024 * 1024;

        private String region;
        private String endpoint;
        private boolean pathStyle;
        private S3CredentialsProvider credentialsProvider;
        private boolean anonymous;
        private Duration connectTimeout = DEFAULT_CONNECT_TIMEOUT;
        private Duration requestTimeout = DEFAULT_REQUEST_TIMEOUT;
        private int maxRetries = DEFAULT_MAX_RETRIES;
        private HttpClient httpClient;
        private RangeBacking rangeBacking = RangeBacking.NONE;
        private Path tempDir;
        private int uploadPartSize = DEFAULT_UPLOAD_PART_SIZE;

        private Builder() {
        }

        /// Sets the part size of uploads through [S3Source#outputFile(String, String)] (default
        /// 8 MiB, at least 5 MiB). Each open output holds up to five buffers of this size. A multipart
        /// upload has at most 10,000 parts, which caps an object at 10,000 times the part size.
        public Builder uploadPartSize(int bytes) {
            S3OutputFile.validatePartSize(bytes);
            this.uploadPartSize = bytes;
            return this;
        }

        /// Sets the AWS region (e.g. `"eu-west-1"`, `"auto"`).
        ///
        /// @throws NullPointerException if `region` is `null`
        public Builder region(String region) {
            this.region = Objects.requireNonNull(region, "region must not be null");
            return this;
        }

        /// Sets the endpoint for S3-compatible services (e.g. MinIO, R2, GCP).
        ///
        /// @throws NullPointerException if `endpoint` is `null`
        public Builder endpoint(String endpoint) {
            this.endpoint = Objects.requireNonNull(endpoint, "endpoint must not be null");
            return this;
        }

        /// Forces path-style access (`endpoint/bucket/key` instead of
        /// `bucket.endpoint/key`).
        public Builder pathStyle(boolean pathStyle) {
            this.pathStyle = pathStyle;
            return this;
        }

        /// Sets the credential provider.
        public Builder credentials(S3CredentialsProvider provider) {
            this.credentialsProvider = Objects.requireNonNull(provider, "provider must not be null");
            return this;
        }

        /// Sets static credentials (convenience shorthand).
        public Builder credentials(S3Credentials credentials) {
            Objects.requireNonNull(credentials, "credentials must not be null");
            this.credentialsProvider = () -> credentials;
            return this;
        }

        /// Sends requests unsigned when `anonymous` is `true`, for buckets that allow public read access.
        /// Mutually exclusive with [#credentials(S3CredentialsProvider)]. A source built this
        /// way cannot create output files: [S3Source#outputFile(String, String)] throws
        /// [IllegalStateException].
        public Builder anonymous(boolean anonymous) {
            this.anonymous = anonymous;
            return this;
        }

        /// Sets the connect timeout for the HTTP client (default 10 seconds).
        ///
        /// @throws IllegalArgumentException if `connectTimeout` is zero or negative
        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = HttpRangeClient.requirePositive(connectTimeout, "connectTimeout");
            return this;
        }

        /// Sets the per-request timeout for individual HTTP requests (default 30 seconds). It bounds
        /// the time until a response's headers arrive, and then each gap between bytes of its body:
        /// a body that stops sending bytes can take up to twice this time to fail, and its request
        /// is retried like a network error.
        ///
        /// @throws IllegalArgumentException if `requestTimeout` is zero or negative
        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = HttpRangeClient.requirePositive(requestTimeout, "requestTimeout");
            return this;
        }

        /// Sets the maximum number of retries per request on transient failures
        /// (HTTP 500/503 and network errors). Default is 3.
        public Builder maxRetries(int maxRetries) {
            if (maxRetries < 0) {
                throw new IllegalArgumentException("maxRetries must not be negative: " + maxRetries);
            }
            this.maxRetries = maxRetries;
            return this;
        }

        /// Sets a custom [HttpClient] for full control over connection pooling
        /// and transport settings. When provided, the caller is responsible for
        /// closing the client — [S3Source#close()] will not close it.
        /// Connect timeout is ignored when a custom client is supplied.
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = Objects.requireNonNull(httpClient, "httpClient must not be null");
            return this;
        }

        /// Sets the range-caching strategy for files opened from this
        /// source. Default is [RangeBacking#NONE] (every `readRange`
        /// is a network GET). Opt in to [RangeBacking#SPARSE_TEMPFILE]
        /// for workloads that re-read the same byte ranges.
        public Builder rangeBacking(RangeBacking rangeBacking) {
            this.rangeBacking = Objects.requireNonNull(rangeBacking, "rangeBacking must not be null");
            return this;
        }

        /// Sets the temp directory used by [RangeBacking#SPARSE_TEMPFILE]
        /// for the sparse-file backing. Defaults to the JVM's
        /// `java.io.tmpdir`. Ignored when range backing is
        /// [RangeBacking#NONE].
        ///
        /// Under [RangeBacking#SPARSE_TEMPFILE] the directory must exist
        /// and be writeable; [#build()] rejects it otherwise.
        public Builder tempDir(Path tempDir) {
            this.tempDir = Objects.requireNonNull(tempDir, "tempDir must not be null");
            return this;
        }

        /// Builds the [S3Source].
        ///
        /// Region is required when targeting AWS S3 (no custom endpoint).
        /// When a custom endpoint is set, region is not used for routing
        /// and can be omitted — an arbitrary value is used for signing.
        public S3Source build() {
            if (anonymous && credentialsProvider != null) {
                throw new IllegalStateException("anonymous access and credentials are mutually exclusive");
            }
            if (!anonymous && credentialsProvider == null) {
                throw new IllegalStateException("credentials or anonymous access must be set");
            }
            URI endpointUri = endpoint != null ? URI.create(endpoint) : null;
            String effectiveRegion = region;
            if (effectiveRegion == null) {
                if (endpointUri == null) {
                    throw new IllegalStateException("region must be set when no custom endpoint is configured");
                }
                effectiveRegion = "auto";
            }
            Path effectiveTempDir = tempDir != null
                    ? tempDir
                    : Path.of(System.getProperty("java.io.tmpdir"));
            if (rangeBacking == RangeBacking.SPARSE_TEMPFILE) {
                requireUsableTempDir(effectiveTempDir);
            }
            // Built only after all validation, so a rejected configuration leaves no client behind
            boolean externalClient = httpClient != null;
            HttpClient client = externalClient
                    ? httpClient
                    : HttpClient.newBuilder().connectTimeout(connectTimeout).build();
            S3Api api = new S3Api(client, credentialsProvider, effectiveRegion, endpointUri, pathStyle,
                    requestTimeout, maxRetries);
            return new S3Source(api, client, externalClient, rangeBacking, effectiveTempDir, uploadPartSize);
        }

        /// Rejects a temp directory that [RangeBacking#SPARSE_TEMPFILE]
        /// could not create its backing file in, so the misconfiguration
        /// surfaces here rather than at the first [S3InputFile#open()].
        private static void requireUsableTempDir(Path dir) {
            if (!Files.isDirectory(dir)) {
                throw new IllegalStateException("tempDir does not exist or is not a directory: " + dir
                        + " (required by RangeBacking.SPARSE_TEMPFILE)");
            }
            if (!Files.isWritable(dir)) {
                throw new IllegalStateException("tempDir is not writeable: " + dir
                        + " (required by RangeBacking.SPARSE_TEMPFILE)");
            }
        }
    }
}
