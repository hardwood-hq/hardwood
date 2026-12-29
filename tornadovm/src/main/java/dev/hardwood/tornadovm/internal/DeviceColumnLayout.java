/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import dev.hardwood.metadata.PhysicalType;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/// Where a column's values lie on the device for the query kernels ([QueryKernels]): a row's value
/// at `values[base + row]` and its validity at `validity[validBase + row]`.
///
/// @param type the type the values are held as: `INT32` in an `IntArray`, `INT64` in a
///        `LongArray`, `FLOAT` in a `FloatArray`, `DOUBLE` in a `DoubleArray`; a reader that widens
///        a column holds it as the wider type
/// @param meta the column's metadata ([DeviceKernels]): the rows, and whether `validity` was written
public record DeviceColumnLayout(PhysicalType type, TornadoNativeArray values, int base, ByteArray validity,
                                 int validBase, IntArray meta) {
}
