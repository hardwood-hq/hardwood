/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.row;

import java.util.PrimitiveIterator;
import java.util.function.DoubleConsumer;

/// The elements of a [PqList] whose element is a `DOUBLE` column, read without boxing.
///
/// [PqList#doubles()] returns this view for an element of physical type `DOUBLE`.
///
/// A null element has no `double` value: [#get(int)] and [#toArray()] throw [NullPointerException]
/// on reaching one, and so do the iterator and [#forEach]. Check [#isNull(int)] first, or read the
/// elements through [PqList#values()], which returns `null` for a null element.
///
/// This interface is not meant to be implemented outside Hardwood.
public interface PqDoubleList {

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
    /// @return the double value
    /// @throws NullPointerException if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    double get(int index);

    /// Check if an element is null by index.
    ///
    /// @param index the element index (0-based)
    /// @return true if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    boolean isNull(int index);

    /// Get a primitive iterator over the elements.
    ///
    /// @return a primitive double iterator, whose next value throws [NullPointerException]
    ///         for a null element
    PrimitiveIterator.OfDouble iterator();

    /// Perform an action for each element.
    ///
    /// @param action the action to perform
    /// @throws NullPointerException on reaching a null element
    void forEach(DoubleConsumer action);

    /// Copy the elements into a new array, which the caller owns.
    ///
    /// @return a new array containing all elements
    /// @throws NullPointerException if an element is null
    double[] toArray();
}
