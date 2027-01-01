/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

/// A data file this module leaves to Iceberg's reader. The message says what about it is not supported.
final class UnsupportedFileException extends Exception {

    private static final long serialVersionUID = 1L;

    UnsupportedFileException(String reason) {
        super(reason, null, false, false);
    }
}
