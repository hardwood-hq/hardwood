/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.row;

import java.util.PrimitiveIterator;
import java.util.function.IntConsumer;

/// The elements of a [PqList] whose element is an `INT32` column, read without boxing.
///
/// [PqList#ints()] returns this view for an element of physical type `INT32` with any annotation
/// (`INT(8)`, `INT(16)`, unsigned `INT`, `DATE`, `TIME(MILLIS)`, `DECIMAL`), each element as the
/// `int` it stores.
///
/// ```java
/// PqIntList scores = row.getList("scores").ints();
/// for (PrimitiveIterator.OfInt it = scores.iterator(); it.hasNext(); ) {
///     int score = it.nextInt();
/// }
///
/// // Or with forEach:
/// scores.forEach(score -> System.out.println(score));
/// ```
///
/// A null element has no `int` value: [#get(int)] and [#toArray()] throw [NullPointerException] on
/// reaching one, and so do the iterator and [#forEach]. Check [#isNull(int)] first, or read the
/// elements through [PqList#values()], which returns `null` for a null element.
///
/// This interface is not meant to be implemented outside Hardwood.
public interface PqIntList {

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
    /// @return the int value
    /// @throws NullPointerException if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    int get(int index);

    /// Check if an element is null by index.
    ///
    /// @param index the element index (0-based)
    /// @return true if the element is null
    /// @throws IndexOutOfBoundsException if index is out of range
    boolean isNull(int index);

    /// Get a primitive iterator over the elements.
    ///
    /// @return a primitive int iterator, whose next value throws [NullPointerException]
    ///         for a null element
    PrimitiveIterator.OfInt iterator();

    /// Perform an action for each element.
    ///
    /// @param action the action to perform
    /// @throws NullPointerException on reaching a null element
    void forEach(IntConsumer action);

    /// Copy the elements into a new array, which the caller owns.
    ///
    /// @return a new array containing all elements
    /// @throws NullPointerException if an element is null
    int[] toArray();
}
