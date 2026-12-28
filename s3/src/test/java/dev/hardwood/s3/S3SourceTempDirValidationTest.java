/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.nio.file.Path;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Tests that [S3Source.Builder#build()] rejects a temp directory the
/// [RangeBacking#SPARSE_TEMPFILE] backing could not use, instead of
/// deferring the failure to the first [S3InputFile#open()].
@Isolated("looks for the HTTP client threads of the whole JVM")
class S3SourceTempDirValidationTest {

    @TempDir
    Path tempDir;

    @Test
    void sparseTempFileRejectsMissingTempDir() {
        Path missing = tempDir.resolve("does-not-exist");

        assertThatThrownBy(() -> builder()
                .rangeBacking(RangeBacking.SPARSE_TEMPFILE)
                .tempDir(missing)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("tempDir does not exist or is not a directory: " + missing
                        + " (required by RangeBacking.SPARSE_TEMPFILE)");
    }

    @Test
    void rejectedTempDirBuildsNoHttpClient() {
        Path missing = tempDir.resolve("does-not-exist");
        Set<String> clientThreadsBefore = httpClientThreads();

        assertThatThrownBy(() -> builder()
                .rangeBacking(RangeBacking.SPARSE_TEMPFILE)
                .tempDir(missing)
                .build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("tempDir does not exist or is not a directory: " + missing
                        + " (required by RangeBacking.SPARSE_TEMPFILE)");

        assertThat(httpClientThreads()).isSubsetOf(clientThreadsBefore);
    }

    @Test
    void sparseTempFileAcceptsExistingTempDir() {
        assertThatCode(() -> builder()
                .rangeBacking(RangeBacking.SPARSE_TEMPFILE)
                .tempDir(tempDir)
                .build()
                .close())
                .doesNotThrowAnyException();
    }

    @Test
    void noneIgnoresMissingTempDir() {
        assertThatCode(() -> builder()
                .tempDir(tempDir.resolve("does-not-exist"))
                .build()
                .close())
                .doesNotThrowAnyException();
    }

    /// Names of the selector threads, one per live [java.net.http.HttpClient].
    private static Set<String> httpClientThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .map(Thread::getName)
                .filter(name -> name.startsWith("HttpClient-") && name.endsWith("-SelectorManager"))
                .collect(Collectors.toSet());
    }

    private static S3Source.Builder builder() {
        return S3Source.builder()
                .endpoint("http://localhost:1234")
                .pathStyle(true)
                .credentials(S3Credentials.of("access", "secret"));
    }
}
