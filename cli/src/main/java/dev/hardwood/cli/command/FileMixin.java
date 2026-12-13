/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.command;

import java.nio.file.Path;

import org.aesh.command.option.Option;

import dev.hardwood.InputFile;
import dev.hardwood.aws.auth.SdkCredentialsProviders;
import dev.hardwood.aws.auth.internal.CredentialSources;
import dev.hardwood.http.HttpSource;
import dev.hardwood.internal.io.RangeBackedInputFile;
import dev.hardwood.s3.RangeBacking;
import dev.hardwood.s3.S3CredentialsProvider;
import dev.hardwood.s3.S3Source;
import software.amazon.awssdk.core.exception.SdkClientException;

public class FileMixin {

    private static final String[] REMOTE_PREFIXES = { "s3://" };
    private static final String[] HTTP_PREFIXES = { "http://", "https://" };
    private static final String[] UNSUPPORTED_REMOTE_PREFIXES = { "gs://", "gcs://", "hdfs://" };
    private static final String HTTP_BEARER_TOKEN = "HARDWOOD_HTTP_BEARER_TOKEN";

    @Option(shortName = 'f', name = "file", required = true, description = "Path to the Parquet file.")
    String file;

    /// Where the bearer token of HTTP(S) requests is read from.
    S3Settings.Environment environment = S3Settings.SYSTEM;

    private S3Source s3Source;
    private RangeBacking s3RangeBacking;
    private HttpSource httpSource;

    InputFile toInputFile() {
        return toInputFile(RangeBacking.NONE);
    }

    /// Resolves the configured `--file` to an [InputFile]. For remote
    /// (`s3://`, `http://` and `https://`) URIs, opens an [S3Source] or an
    /// [HttpSource], and applies the given range-caching strategy. Streaming commands (`print`, `convert`, `info`,
    /// `inspect`) leave the default [RangeBacking#NONE]; interactive
    /// commands like `dive` opt into [RangeBacking#SPARSE_TEMPFILE] so
    /// repeat reads of the same byte ranges hit a local mmap-backed
    /// cache instead of S3.
    InputFile toInputFile(RangeBacking rangeBacking) {
        for (String prefix : REMOTE_PREFIXES) {
            if (file.startsWith(prefix)) {
                return createS3InputFile(rangeBacking);
            }
        }
        if (isHttp()) {
            return createHttpInputFile(rangeBacking);
        }
        for (String prefix : UNSUPPORTED_REMOTE_PREFIXES) {
            if (file.startsWith(prefix)) {
                System.err.println("Remote URIs are not implemented yet.");
                return null;
            }
        }
        return InputFile.of(Path.of(file));
    }

    /// Opens the `s3://` file, or reports why it cannot be opened and returns `null`. The
    /// source behind it is built on the first call and shared by later ones, so a command that
    /// opens the file twice resolves credentials once.
    ///
    /// Requests are signed with the AWS default credential chain. When the chain finds no
    /// credentials and no local credential source is configured, they are sent unsigned, for
    /// public buckets. A configured source that fails is reported instead, so a broken profile
    /// or an expired token does not turn into a denied unsigned request.
    private InputFile createS3InputFile(RangeBacking rangeBacking) {
        if (s3Source == null) {
            s3Source = createS3Source(rangeBacking);
            if (s3Source == null) {
                return null;
            }
        }
        else if (s3RangeBacking != rangeBacking) {
            throw new IllegalStateException("S3 source opened with " + s3RangeBacking + ", requested " + rangeBacking);
        }
        s3RangeBacking = rangeBacking;
        return s3Source.inputFile(file);
    }

    /// The `--file` as messages and `dive` show it: for an `http://` or `https://` URL, the
    /// name of `inputFile`, which leaves out the query a presigned URL carries its signature in.
    String displayPath(InputFile inputFile) {
        return isHttp() ? inputFile.name() : file;
    }

    private boolean isHttp() {
        for (String prefix : HTTP_PREFIXES) {
            if (file.regionMatches(true, 0, prefix, 0, prefix.length())) {
                return true;
            }
        }
        return false;
    }

    /// Opens the `http://` or `https://` file, or reports why it cannot be opened and returns
    /// `null`. Under [RangeBacking#SPARSE_TEMPFILE] the file sits behind the same range cache as
    /// an `s3://` file.
    private InputFile createHttpInputFile(RangeBacking rangeBacking) {
        if (httpSource == null) {
            httpSource = createHttpSource(environment.variable(HTTP_BEARER_TOKEN));
            if (httpSource == null) {
                return null;
            }
        }
        InputFile httpFile;
        try {
            httpFile = httpSource.inputFile(file);
        }
        catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            return null;
        }
        return rangeBacking == RangeBacking.SPARSE_TEMPFILE
                ? new RangeBackedInputFile(httpFile, Path.of(System.getProperty("java.io.tmpdir")))
                : httpFile;
    }

    /// The source of HTTP(S) files, sending `bearerToken` unless it is unset or blank, or
    /// `null` after reporting a token no header can carry.
    private static HttpSource createHttpSource(String bearerToken) {
        HttpSource.Builder builder = HttpSource.builder();
        if (bearerToken != null && !bearerToken.isBlank()) {
            try {
                builder.header("Authorization", "Bearer " + bearerToken.strip());
            }
            catch (IllegalArgumentException e) {
                // Without the exception's message, which shows the token
                System.err.println("Environment variable " + HTTP_BEARER_TOKEN
                        + " contains characters that are not valid in an HTTP header.");
                return null;
            }
        }
        return builder.build();
    }

    private static S3Source createS3Source(RangeBacking rangeBacking) {
        // Region and endpoint come from local settings and profile files only (no IMDS)
        S3Settings.Resolved settings;
        try {
            settings = S3Settings.resolve();
        }
        catch (S3Settings.InvalidSettingException e) {
            System.err.println(e.getMessage());
            return null;
        }

        S3Source.Builder builder = S3Source.builder()
                .rangeBacking(rangeBacking);

        if (settings.endpoint() != null) {
            builder.endpoint(settings.endpoint());
        }

        if (resolvePathStyle()) {
            builder.pathStyle(true);
        }

        if (settings.region() != null) {
            builder.region(settings.region());
        }

        boolean sourceConfigured = CredentialSources.anyConfigured();
        S3CredentialsProvider chain = SdkCredentialsProviders.defaultChain();
        try {
            chain.credentials();
            builder.credentials(chain);
        }
        catch (SdkClientException e) {
            if (sourceConfigured) {
                System.err.println("Unable to load AWS credentials:");
                System.err.println(e.getMessage());
                return null;
            }
            builder.anonymous(true);
        }

        return builder.build();
    }

    /// Resolves whether path-style access is enabled from system property or env var.
    private static boolean resolvePathStyle() {
        String pathStyle = System.getProperty("aws.pathStyle");
        if (pathStyle != null) {
            return "true".equalsIgnoreCase(pathStyle);
        }
        return "true".equalsIgnoreCase(System.getenv("AWS_PATH_STYLE"));
    }
}
