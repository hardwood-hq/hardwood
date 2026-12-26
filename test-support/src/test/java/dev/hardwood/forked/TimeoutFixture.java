/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.forked;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

/// A class whose `@BeforeAll` method hangs the first child JVM past its timeout, before any of its
/// tests, and would let the tests pass in a second one, run by [ForkedJvmExtensionTest].
@EnabledIfSystemProperty(named = ForkedJvmExtensionTest.FIXTURE_PROPERTY, matches = "true")
@ForkedJvm(jvmArgs = "-Xmx64m", timeoutSeconds = 1)
class TimeoutFixture {

    /// the file the first child creates before it hangs
    static final String HUNG_FILE_PROPERTY = "hardwood.forkedJvm.hungFile";

    @BeforeAll
    static void hangInTheFirstChild() throws IOException, InterruptedException {
        Path hungFile = Path.of(System.getProperty(HUNG_FILE_PROPERTY));
        if (Files.notExists(hungFile)) {
            Files.createFile(hungFile);
            new CountDownLatch(1).await();
        }
    }

    @Test
    void passes() {
    }

    @Test
    void passesToo() {
    }
}
