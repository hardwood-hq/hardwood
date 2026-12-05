/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.metadata;

import java.util.List;
import java.util.Objects;

/// Path from the root schema to a leaf column, represented as a list of field names.
///
/// For flat schemas, the path has a single element (the column name).
/// For nested schemas, it contains each intermediate group name
/// (e.g. `["address", "zip"]` for a `zip` field inside an `address` struct).
///
/// @param elements the path components from root to leaf
public record FieldPath(List<String> elements) {

    /// Creates a FieldPath from individual path components.
    public static FieldPath of(String... elements) {
        return new FieldPath(List.of(elements));
    }

    /// Returns the leaf (last) element of the path.
    public String leafName() {
        return elements.getLast();
    }

    /// Returns the first (top-level) element of the path.
    public String topLevelName() {
        return elements.getFirst();
    }

    /// Returns true if this path matches the given dotted name.
    ///
    /// A dotted name like `"address.zip"` matches the path `["address", "zip"]`.
    /// A prefix match is allowed: `"address"` matches `["address", "zip"]`, so a group name
    /// selects every leaf below it. An element containing a dot is matched whole, so
    /// `"sepal.length"` matches the path `["sepal.length"]`.
    ///
    /// @param dottedName a dot-separated field reference (e.g. `"address.zip"`)
    /// @return true if this path matches the dotted name
    public boolean matchesDottedName(String dottedName) {
        int position = 0;
        for (String element : elements) {
            if (!dottedName.startsWith(element, position)) {
                return false;
            }
            position += element.length();
            if (position == dottedName.length()) {
                return true;
            }
            if (dottedName.charAt(position) != '.') {
                return false;
            }
            position++;
        }
        return false;
    }

    /// Returns true if `other` is a [FieldPath] with the same elements in the same order.
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof FieldPath that)) {
            return false;
        }
        // An indexed loop: List.equals of the JDK's immutable lists allocates an iterator over
        // the other list, and paths are compared in reader setup, where that is not optimized away
        int size = elements.size();
        if (size != that.elements.size()) {
            return false;
        }
        for (int i = 0; i < size; i++) {
            if (!Objects.equals(elements.get(i), that.elements.get(i))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int hashCode() {
        return elements.hashCode();
    }

    /// Returns the dot-separated string representation of this path.
    @Override
    public String toString() {
        return String.join(".", elements);
    }

    /// Whether this path is empty (has no elements) or not.
    public boolean isEmpty() {
        return elements.isEmpty();
    }
}
