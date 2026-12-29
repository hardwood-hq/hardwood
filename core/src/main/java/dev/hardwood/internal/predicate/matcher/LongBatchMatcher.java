/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate.matcher;

/// Marker for `long` typed [ColumnBatchMatcher]s. Implementations cast `batch.values` to `long[]`.
non-sealed interface LongBatchMatcher extends ColumnBatchMatcher {
}
