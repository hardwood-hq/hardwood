/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.s3;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Checks that [S3Source.Builder] rejects timeouts that are not positive when they are set.
class S3SourceTimeoutValidationTest {

    @Test
    void rejectsZeroConnectTimeout() {
        assertThatThrownBy(() -> S3Source.builder().connectTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("connectTimeout must be positive: PT0S");
    }

    @Test
    void rejectsNegativeConnectTimeout() {
        assertThatThrownBy(() -> S3Source.builder().connectTimeout(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("connectTimeout must be positive: PT-1S");
    }

    @Test
    void rejectsZeroRequestTimeout() {
        assertThatThrownBy(() -> S3Source.builder().requestTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("requestTimeout must be positive: PT0S");
    }

    @Test
    void rejectsNegativeRequestTimeout() {
        assertThatThrownBy(() -> S3Source.builder().requestTimeout(Duration.ofSeconds(-1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("requestTimeout must be positive: PT-1S");
    }
}
