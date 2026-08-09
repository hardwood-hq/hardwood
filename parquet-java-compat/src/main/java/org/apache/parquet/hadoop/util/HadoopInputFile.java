/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package org.apache.parquet.hadoop.util;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Method;
import java.net.URI;
import java.nio.file.FileSystemNotFoundException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.io.InputFile;

/// Shim for Hadoop's `HadoopInputFile`.
///
/// Implements [InputFile] (the parquet-java shim interface) and internally
/// wraps a Hardwood [dev.hardwood.InputFile] for actual I/O.
///
/// For local paths, delegates to [dev.hardwood.InputFile#of(java.nio.file.Path)].
/// For S3 paths (`s3://`, `s3a://`, or `s3n://`), uses reflection to load
/// `hardwood-s3` classes, avoiding a compile-time dependency on the S3 module.
public final class HadoopInputFile implements InputFile {

    private static final Set<String> S3_SCHEMES = Set.of("s3", "s3a", "s3n");

    private static final String CREDENTIALS_PROVIDER = "fs.s3a.aws.credentials.provider";
    /// S3A's anonymous provider, and the AWS SDK v1 class name S3A maps to it.
    private static final Set<String> ANONYMOUS_PROVIDERS = Set.of(
            "org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider",
            "com.amazonaws.auth.AnonymousAWSCredentials");

    private final dev.hardwood.InputFile delegate;
    private final Path path;
    private final Configuration conf;
    private final long length;

    private HadoopInputFile(dev.hardwood.InputFile delegate, Path path, Configuration conf, long length) {
        this.delegate = delegate;
        this.path = path;
        this.conf = conf;
        this.length = length;
    }

    /// Create a [HadoopInputFile] from a Hadoop-style Path and Configuration.
    ///
    /// For local paths, the Configuration is ignored and a local file is returned.
    /// For S3 paths, the Configuration is used to construct an S3 client with properties:
    ///
    /// - `fs.s3a.access.key` + `fs.s3a.secret.key` — static credentials
    /// - `fs.s3a.aws.credentials.provider` set to `org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider`
    ///   — unsigned requests, for public buckets; the static credentials are then not used
    /// - `fs.s3a.endpoint` — endpoint override (e.g. LocalStack, MinIO)
    /// - `fs.s3a.path.style.access` — force path-style access
    ///
    /// @param path the Hadoop path
    /// @param conf the Hadoop configuration
    /// @return an input file backed by the given path
    /// @throws IOException if the file does not exist, its length cannot be read, or the scheme
    ///         of the path is not supported
    public static HadoopInputFile fromPath(Path path, Configuration conf) throws IOException {
        URI uri = path.toUri();

        if (!isS3(uri)) {
            java.nio.file.Path localPath = toLocalPath(uri);
            long length = Files.size(localPath);
            return new HadoopInputFile(dev.hardwood.InputFile.of(localPath), path, conf, length);
        }

        // S3 has no equivalent: the length comes from the response to the initial fetch.
        dev.hardwood.InputFile hardwoodFile = createS3InputFile(uri, conf);
        try {
            hardwoodFile.open();
            long length = hardwoodFile.length();
            return new HadoopInputFile(hardwoodFile, path, conf, length);
        }
        catch (IOException | RuntimeException e) {
            closeQuietly(hardwoodFile, e);
            throw e;
        }
    }

    /// Same as [#fromPath(Path, Configuration)], but wraps an [IOException] in an
    /// unchecked exception.
    ///
    /// The wrapper is an [UncheckedIOException], which preserves the cause as an
    /// [IOException]. Upstream parquet-java wraps in a plain `RuntimeException`.
    ///
    /// @param path the Hadoop path
    /// @param conf the Hadoop configuration
    /// @return an input file backed by the given path
    public static HadoopInputFile fromPathUnchecked(Path path, Configuration conf) {
        try {
            return fromPath(path, conf);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Path getPath() {
        return path;
    }

    public Configuration getConfiguration() {
        return conf;
    }

    @Override
    public String toString() {
        return path.toString();
    }

    // --- org.apache.parquet.io.InputFile ---

    @Override
    public long getLength() {
        return length;
    }

    // --- package-private access for InputFiles bridge ---

    dev.hardwood.InputFile delegate() {
        return delegate;
    }

    // --- internal helpers ---

    /// Reports a scheme without a file system as an [IOException], which is what callers of
    /// [#fromPath] handle, rather than the unchecked [FileSystemNotFoundException].
    private static java.nio.file.Path toLocalPath(URI uri) throws IOException {
        try {
            return java.nio.file.Path.of(uri);
        }
        catch (FileSystemNotFoundException e) {
            throw new IOException("No file system for scheme \"" + uri.getScheme() + "\": " + uri, e);
        }
    }

    /// Releases a file that failed to open, attaching any close failure to the original
    /// exception so the cause of the failure is not lost.
    private static void closeQuietly(dev.hardwood.InputFile file, Exception failure) {
        try {
            file.close();
        }
        catch (IOException | RuntimeException e) {
            failure.addSuppressed(e);
        }
    }

    private static boolean isS3(URI uri) {
        String scheme = uri.getScheme();
        return scheme != null && S3_SCHEMES.contains(scheme.toLowerCase(Locale.ROOT));
    }

    private static dev.hardwood.InputFile createS3InputFile(URI uri, Configuration conf) {
        String bucket = uri.getHost();
        String key = uri.getPath();
        if (key.startsWith("/")) {
            key = key.substring(1);
        }

        try {
            // Build S3Credentials.of(accessKey, secretKey)
            Class<?> awsCredsClass = loadClass("dev.hardwood.s3.S3Credentials",
                    "dev.hardwood:hardwood-s3");

            boolean anonymous = isAnonymous(conf.get(CREDENTIALS_PROVIDER));
            String accessKey = conf.get("fs.s3a.access.key");
            String secretKey = conf.get("fs.s3a.secret.key");
            Object credentials = null;
            if (!anonymous && accessKey != null && secretKey != null) {
                Method ofMethod = awsCredsClass.getMethod("of", String.class, String.class);
                credentials = ofMethod.invoke(null, accessKey, secretKey);
            }

            // S3Source.builder()
            Class<?> s3SourceClass = loadClass("dev.hardwood.s3.S3Source",
                    "dev.hardwood:hardwood-s3");
            Method builderMethod = s3SourceClass.getMethod("builder");
            Object builder = builderMethod.invoke(null);
            Class<?> builderClass = builder.getClass();

            // .region(region)
            String region = conf.get("fs.s3a.endpoint.region", "us-east-1");
            Method regionMethod = builderClass.getMethod("region", String.class);
            regionMethod.invoke(builder, region);

            // .endpoint(endpoint) — optional
            String endpoint = conf.get("fs.s3a.endpoint");
            if (endpoint != null) {
                Method endpointMethod = builderClass.getMethod("endpoint", String.class);
                endpointMethod.invoke(builder, endpoint);
            }

            // .pathStyle(true) — optional
            boolean pathStyle = conf.getBoolean("fs.s3a.path.style.access", false);
            if (pathStyle) {
                Method pathStyleMethod = builderClass.getMethod("pathStyle", boolean.class);
                pathStyleMethod.invoke(builder, true);
            }

            // .anonymous(true) or .credentials(credentials)
            if (anonymous) {
                builderClass.getMethod("anonymous", boolean.class).invoke(builder, true);
            }
            else if (credentials != null) {
                Method credsMethod = builderClass.getMethod("credentials", awsCredsClass);
                credsMethod.invoke(builder, credentials);
            }

            // .build()
            Method buildMethod = builderClass.getMethod("build");
            Object source = buildMethod.invoke(builder);

            // source.inputFile(bucket, key)
            Method inputFileMethod = s3SourceClass.getMethod("inputFile", String.class, String.class);
            dev.hardwood.InputFile inputFile = (dev.hardwood.InputFile) inputFileMethod.invoke(source, bucket, key);

            // Wrap so that closing the InputFile also closes the S3Source (which owns the HttpClient)
            return new OwnedSourceInputFile(inputFile, (Closeable) source);
        }
        catch (UnsupportedOperationException e) {
            throw e;
        }
        catch (Exception e) {
            throw new UnsupportedOperationException(
                    "Failed to create S3 input file for " + uri + ": " + e.getMessage(), e);
        }
    }

    /// Whether the S3A provider list selects anonymous access. A list naming the anonymous
    /// provider among others is rejected: S3A tries such a list in order, which has no
    /// counterpart in [dev.hardwood.s3.S3Source].
    private static boolean isAnonymous(String providers) {
        if (providers == null) {
            return false;
        }
        List<String> names = Arrays.stream(providers.split(",")).map(String::strip).toList();
        boolean anonymous = names.stream().anyMatch(ANONYMOUS_PROVIDERS::contains);
        if (anonymous && names.size() > 1) {
            throw new UnsupportedOperationException(CREDENTIALS_PROVIDER
                    + " names the anonymous provider together with others, which is not supported: " + providers);
        }
        return anonymous;
    }

    private static Class<?> loadClass(String className, String dependency) {
        try {
            return Class.forName(className);
        }
        catch (ClassNotFoundException e) {
            throw new UnsupportedOperationException(
                    "Cannot read S3 Parquet file: required library not found. " +
                            "Add the following dependency to your project: " + dependency);
        }
    }

    /// Wraps an [dev.hardwood.InputFile] and closes an owned resource (the [dev.hardwood.s3.S3Source])
    /// when the file is closed. This ensures the `HttpClient` created for a one-off S3 read
    /// via `HadoopInputFile` is properly cleaned up.
    private record OwnedSourceInputFile(
            dev.hardwood.InputFile delegate,
            Closeable ownedResource) implements dev.hardwood.InputFile {

        @Override
        public void open() throws IOException {
            delegate.open();
        }

        @Override
        public java.nio.ByteBuffer readRange(long offset, int length) throws IOException {
            return delegate.readRange(offset, length);
        }

        @Override
        public long length() throws IOException {
            return delegate.length();
        }

        @Override
        public String name() {
            return delegate.name();
        }

        @Override
        public void close() throws IOException {
            try {
                delegate.close();
            }
            finally {
                ownedResource.close();
            }
        }
    }
}
