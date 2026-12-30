/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.util;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ByteArrayPoolTest {

    private final ByteArrayPool pool = new ByteArrayPool();

    @Test
    void reusesAnArrayGivenBack() {
        byte[] first = pool.take(100);
        pool.give(first);

        assertThat(pool.take(50)).isSameAs(first);
    }

    @Test
    void lendsAnArrayToOneCallerAtATime() {
        byte[] first = pool.take(100);

        assertThat(pool.take(100)).isNotSameAs(first);
    }

    @Test
    void replacesAnArrayTooSmall() {
        pool.give(pool.take(50));

        assertThat(pool.take(100)).hasSize(100);
    }

    @Test
    void keepsNoArrayAboveTheRetainedSize() {
        pool.give(new byte[ByteArrayPool.RETAINED_BYTES + 1]);

        assertThat(pool.take(1)).hasSize(1);
    }

    /// The limit is on all idle arrays together, and one taken makes room again.
    @Test
    void keepsArraysUpToTheRetainedSizeInTotal() {
        byte[] first = new byte[ByteArrayPool.RETAINED_BYTES / 2 + 1];
        byte[] second = new byte[ByteArrayPool.RETAINED_BYTES / 2];
        pool.give(first);
        pool.give(second);

        assertThat(pool.take(1)).isSameAs(first);
        assertThat(pool.take(1)).as("the second found no room").hasSize(1);

        pool.give(second);
        assertThat(pool.take(1)).isSameAs(second);
    }
}
