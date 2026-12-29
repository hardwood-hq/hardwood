/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;


/// The nullness, in the current record, of the groups above an accessor's leaves that it holds
/// without those groups, so that a matcher tests such a group for null from the validity of its
/// layer rather than by walking to it.
/// [dev.hardwood.internal.predicate.matcher.RecordFilterCompiler] takes it beside the accessor's leaf
/// index.
public interface GroupNullness {

    /// The index [#isGroupNull] reads the group at definition level `definitionLevel` above
    /// `columnIndex` at, or `-1` where the accessor reaches the column's groups by name instead.
    int groupIndexOf(int columnIndex, int definitionLevel);

    /// Whether the group at `index`, which [#groupIndexOf] returned, is null in the current record.
    boolean isGroupNull(int index);
}
