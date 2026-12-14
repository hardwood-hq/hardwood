/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ReadEngineFetchAheadTest {

    @Test
    void scalesDefaultFetchAheadWithHeapAndCapsAt256MiB() {
        assertThat(ReadEngine.defaultFetchAheadBytes(512L << 20)).isEqualTo(32L << 20);
        assertThat(ReadEngine.defaultFetchAheadBytes(2048L << 20)).isEqualTo(128L << 20);
        assertThat(ReadEngine.defaultFetchAheadBytes(4096L << 20)).isEqualTo(256L << 20);
        assertThat(ReadEngine.defaultFetchAheadBytes(8192L << 20)).isEqualTo(256L << 20);
    }

    @Test
    void explicitPropertyStillOverridesDefault() {
        String previous = System.getProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY);
        try {
            System.setProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY, "16777216");
            assertThat(ReadEngine.fetchAheadBytes()).isEqualTo(16L << 20);
        }
        finally {
            if (previous == null) {
                System.clearProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY);
            }
            else {
                System.setProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY, previous);
            }
        }
    }
}
