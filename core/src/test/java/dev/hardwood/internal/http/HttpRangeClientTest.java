/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.io.InterruptedIOException;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HttpRangeClientTest {

    @AfterEach
    void clearInterrupt() {
        Thread.interrupted();
    }

    /// Doubling the delay for each of 63 retries exceeds a `long`. The thread is interrupted, so
    /// that the sleep ends as it begins.
    @Test
    void sleepsBeforeRetry64() {
        Thread.currentThread().interrupt();

        assertThatThrownBy(() -> HttpRangeClient.sleepBeforeRetry(64))
                .isInstanceOf(InterruptedIOException.class)
                .hasMessage("Interrupted during retry backoff");
    }
}
