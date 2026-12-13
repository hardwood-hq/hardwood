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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Checks where [HttpFileRequests] lets a redirect lead, and which URLs share an origin.
class HttpFileRequestsTest {

    private static final String NAME = "https://example.com/data.parquet";
    private static final String FAILURE = "Failed to open " + NAME;

    @Test
    void resolvesRelativeLocation() throws IOException {
        URI target = HttpFileRequests.redirectTarget(FAILURE, URI.create("https://example.com/a/data.parquet"),
                "../b/data.parquet");

        assertThat(target).isEqualTo(URI.create("https://example.com/b/data.parquet"));
    }

    @Test
    void refusesRedirectFromHttpsToHttp() {
        assertThatThrownBy(() -> HttpFileRequests.redirectTarget(FAILURE, URI.create(NAME),
                "http://cdn.example.com/data.parquet"))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open https://example.com/data.parquet: redirect from HTTPS to HTTP refused");
    }

    @Test
    void refusesRedirectToOtherScheme() {
        assertThatThrownBy(() -> HttpFileRequests.redirectTarget(FAILURE, URI.create(NAME),
                "ftp://example.com/data.parquet"))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open https://example.com/data.parquet: redirect to a URL with scheme ftp,"
                        + " expected http or https");
    }

    @Test
    void refusesMalformedRedirectWithoutShowingIt() {
        assertThatThrownBy(() -> HttpFileRequests.redirectTarget("Failed to open file",
                URI.create("https://example.com/data.parquet"), "https://cdn.example.com/data?signature=a|b"))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open file: redirect to an invalid location (Illegal character in query)")
                .hasNoCause();
    }

    @Test
    void refusesRedirectToUrlWithoutHost() {
        assertThatThrownBy(() -> HttpFileRequests.redirectTarget(FAILURE, URI.create(NAME), "https:data.parquet"))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open https://example.com/data.parquet: redirect to a URL without a host");
    }

    @Test
    void refusesRedirectToPortOutOfRange() {
        assertThatThrownBy(() -> HttpFileRequests.redirectTarget(FAILURE, URI.create(NAME),
                "https://example.com:99999/data.parquet"))
                .isInstanceOf(IOException.class)
                .hasMessage("Failed to open https://example.com/data.parquet: redirect to port 99999, out of range");
    }

    @Test
    void queryOnlyLocationKeepsThePath() throws IOException {
        URI target = HttpFileRequests.redirectTarget(FAILURE, URI.create("https://example.com:8443/a/data%20file?v=1"),
                "?signature=a%2Fb");

        assertThat(target).isEqualTo(URI.create("https://example.com:8443/a/data%20file?signature=a%2Fb"));
    }

    @Test
    void allowsRedirectFromHttpToHttps() throws IOException {
        URI target = HttpFileRequests.redirectTarget(FAILURE,
                URI.create("http://example.com/data.parquet"), "https://example.com/data.parquet");

        assertThat(target).isEqualTo(URI.create("https://example.com/data.parquet"));
    }

    @Test
    void originComparesSchemeHostAndEffectivePort() {
        assertThat(HttpFileRequests.sameOrigin(URI.create("https://Example.com/a"),
                URI.create("https://example.com:443/b"))).isTrue();
        assertThat(HttpFileRequests.sameOrigin(URI.create("https://example.com/a"),
                URI.create("https://cdn.example.com/a"))).isFalse();
        assertThat(HttpFileRequests.sameOrigin(URI.create("https://example.com/a"),
                URI.create("http://example.com/a"))).isFalse();
        assertThat(HttpFileRequests.sameOrigin(URI.create("http://example.com:8080/a"),
                URI.create("http://example.com/a"))).isFalse();
    }

    @Test
    void displayNameLeavesOutQueryAndFragment() {
        assertThat(HttpFileRequests.displayName(
                URI.create("https://bucket.s3.amazonaws.com:8443/dir/data%20file.parquet?X-Amz-Signature=abc#part")))
                .isEqualTo("https://bucket.s3.amazonaws.com:8443/dir/data%20file.parquet");
    }
}
