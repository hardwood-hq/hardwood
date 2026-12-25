/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.io.IOException;
import java.net.http.HttpResponse;

import dev.hardwood.internal.http.FileVersion;
import dev.hardwood.internal.http.HttpFetcher;
import dev.hardwood.internal.http.RangeBody;
import dev.hardwood.s3.internal.S3Api;

/// The network path behind [S3InputFile]: a [HttpFetcher] whose requests are signed range
/// `GET`s against one S3 object.
///
/// The fetcher is unaware of [RangeBacking]. Under [RangeBacking#SPARSE_TEMPFILE] the
/// mmap-backed range cache wraps it, so cache hits never reach it and its counters keep
/// reporting network traffic only.
final class S3Fetcher implements HttpFetcher.Requests {

    private static final int HTTP_UNAUTHORIZED = 401;
    private static final int HTTP_FORBIDDEN = 403;

    private final S3Api api;
    private final String bucket;
    private final String key;

    private S3Fetcher(S3Api api, String bucket, String key) {
        this.api = api;
        this.bucket = bucket;
        this.key = key;
    }

    /// Creates the fetcher of the object at `bucket` and `key`, named `s3://bucket/key`.
    static HttpFetcher create(S3Api api, String bucket, String key) {
        return new HttpFetcher("s3://" + bucket + "/" + key, new S3Fetcher(api, bucket, key));
    }

    @Override
    public HttpResponse<RangeBody> getSuffix(int length) throws IOException {
        return api.getSuffix(bucket, key, length);
    }

    @Override
    public HttpResponse<RangeBody> getRange(long offset, int length, FileVersion version) throws IOException {
        return api.getRange(bucket, key, offset, length, version);
    }

    /// Points out that a request the object store denied carried no credentials.
    @Override
    public String failureHint(int status) {
        boolean denied = status == HTTP_UNAUTHORIZED || status == HTTP_FORBIDDEN;
        return denied && api.anonymous()
                ? " (the request was sent unsigned, without credentials)"
                : "";
    }
}
