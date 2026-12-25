/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.row.PqMap;

/// What a read's projection kept of a map, for the modules that render a map's entries.
public final class MapProjection {

    private MapProjection() {
    }

    /// Whether the projection left out the values of `map`, a map a row reader returned: its
    /// value accessors then fail, and its keys still read. A map without a value column has no
    /// value to leave out; its every value is null.
    public static boolean valueLeftOut(PqMap map) {
        return map instanceof PqMapImpl impl && impl.isValueUnprojected();
    }
}
