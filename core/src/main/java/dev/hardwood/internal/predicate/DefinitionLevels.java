/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

/// The definition levels of the current record of an accessor's leaves held without the groups
/// above them, so that a matcher tests a group above such a leaf for null from the leaf's level
/// rather than by walking to the group. [RecordFilterCompiler] takes it beside the accessor's
/// leaf index.
public interface DefinitionLevels {

    /// The index [#definitionLevel] reads `columnIndex` at, or `-1` where the accessor reaches
    /// the column's groups by name instead.
    int levelIndexOf(int columnIndex);

    /// The definition level of the current record at `index`, which [#levelIndexOf] returned.
    int definitionLevel(int index);
}
