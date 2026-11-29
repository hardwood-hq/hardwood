/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.row;

/// The elements of a [PqList] whose element is a `FLOAT` column, read without boxing.
///
/// [PqList#floats()] returns this view for an element of physical type `FLOAT`, and for a
/// `FIXED_LEN_BYTE_ARRAY(2)` annotated `FLOAT16`, each half-precision element widened to `float`.
///
/// ```java
/// float[] embedding = row.getList("embedding").floats().toArray();
/// ```
///
/// A null element has no `float` value: [#get(int)] and [#toArray()] throw [NullPointerException]
/// on reaching one. Check [#isNull(int)] first, or read the elements through [PqList#values()],
/// which returns `null` for a null element.
///
/// This interface is not meant to be implemented outside Hardwood.
public interface PqFloatList {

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
    /// @return the float value
    /// @throws NullPointerException if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    float get(int index);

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
    float[] toArray();
}
