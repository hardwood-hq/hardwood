/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.TornadoNativeArray;

/// Transfers of arrays some of which a graph may not have.
final class TornadoArrays {

    private TornadoArrays() {
    }

    /// Copies each array that is not `null` to the host after every execution of `graph`.
    static void transferToHost(TaskGraph graph, TornadoNativeArray... arrays) {
        for (TornadoNativeArray array : arrays) {
            if (array != null) {
                graph.transferToHost(DataTransferMode.EVERY_EXECUTION, array);
            }
        }
    }
}
