/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.row;

/// The elements of a [PqList] whose element is a `BOOLEAN` column, read without boxing.
///
/// [PqList#booleans()] returns this view for an element of physical type `BOOLEAN`.
///
/// A null element has no `boolean` value: [#get(int)] and [#toArray()] throw [NullPointerException]
/// on reaching one. Check [#isNull(int)] first, or read the elements through [PqList#values()],
/// which returns `null` for a null element.
///
/// This interface is not meant to be implemented outside Hardwood.
public interface PqBooleanList {

    /// Get the number of elements in this list.
    ///
    /// @return the element count
    int size();

    /// Check if this list is empty.
    ///
    /// @return true if the list has no elements
    boolean isEmpty();

    /// Get an element by index.
    ///
    /// @param index the element index (0-based)
    /// @return the boolean value
    /// @throws NullPointerException if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    boolean get(int index);

    /// Check if an element is null by index.
    ///
    /// @param index the element index (0-based)
    /// @return true if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    boolean isNull(int index);

    /// Copy the elements into a new array, which the caller owns.
    ///
    /// @return a new array containing all elements
    /// @throws NullPointerException if an element is null
    boolean[] toArray();
}
