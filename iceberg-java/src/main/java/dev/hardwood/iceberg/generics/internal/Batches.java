/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.io.IOException;

/// The batches of a file read.
@FunctionalInterface
interface Batches {

    /// The next batch, `null` after the last.
    RecordBatch next() throws IOException;
}
