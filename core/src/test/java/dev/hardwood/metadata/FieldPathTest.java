/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.metadata;

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.sun.management.ThreadMXBean;

import static org.assertj.core.api.Assertions.assertThat;

class FieldPathTest {

    @Test
    void pathsWithTheSameElementsAreEqualWhateverTheirList() {
        FieldPath immutable = FieldPath.of("address", "zip");
        FieldPath copied = new FieldPath(List.copyOf(new ArrayList<>(List.of("address", "zip"))));
        FieldPath mutable = new FieldPath(new ArrayList<>(List.of("address", "zip")));
        FieldPath array = new FieldPath(Arrays.asList("address", "zip"));

        for (FieldPath other : List.of(copied, mutable, array)) {
            assertThat(immutable).isEqualTo(other);
            assertThat(other).isEqualTo(immutable);
            assertThat(other.hashCode()).isEqualTo(immutable.hashCode());
        }
    }

    @Test
    void pathsThatDifferAreNotEqual() {
        FieldPath path = FieldPath.of("address", "zip");

        assertThat(path).isNotEqualTo(FieldPath.of("address"));
        assertThat(path).isNotEqualTo(FieldPath.of("address", "zip", "code"));
        assertThat(path).isNotEqualTo(FieldPath.of("address", "city"));
        assertThat(path).isNotEqualTo(FieldPath.of("zip", "address"));
        assertThat(FieldPath.of()).isEqualTo(new FieldPath(new ArrayList<>()));
        assertThat(path).isNotEqualTo(List.of("address", "zip"));
        assertThat(path).isNotEqualTo(null);
    }

    @Test
    void comparingPathsAllocatesNothing() {
        // Distinct lists with distinct strings, as a footer's path and a schema's path are
        FieldPath schemaPath = FieldPath.of("address", "zip");
        FieldPath chunkPath = new FieldPath(List.of(new String("address"), new String("zip")));
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long thread = Thread.currentThread().threadId();
        int comparisons = 10_000;
        int equal = 0;

        long before = threads.getThreadAllocatedBytes(thread);
        for (int i = 0; i < comparisons; i++) {
            equal += schemaPath.equals(chunkPath) ? 1 : 0;
        }
        long allocated = threads.getThreadAllocatedBytes(thread) - before;

        assertThat(equal).isEqualTo(comparisons);
        // An iterator per comparison would be 10,000 objects of at least 16 bytes each
        assertThat(allocated).isLessThan(comparisons);
    }
}
