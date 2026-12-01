/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

/// Thrown in a multi-file read when a later file cannot be read under the schema the read was
/// planned against, the first file's.
///
/// In a multi-file read the reference schema is the schema of the first file in the
/// input list. Every column the read touches — the projected ones plus any a filter
/// predicate tests — must exist in each subsequent file, matched by field path, with
/// the same physical type, logical type and repetition type, the same fixed byte
/// length, and enclosing groups of the same nullability and repeatedness. Columns
/// that are neither projected nor filtered on are not checked.
///
/// A [ParquetReadException]: the bytes arrived and cannot be read as asked, and
/// reading them again will not change that.
public class SchemaIncompatibleException extends ParquetReadException {

    public SchemaIncompatibleException(String message) {
        super(message);
    }

    public SchemaIncompatibleException(String message, Throwable cause) {
        super(message, cause);
    }
}
