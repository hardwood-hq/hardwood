/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

/// Which derived structures a nested column computes for each batch as its cell completes,
/// selected by the constructing reader:
///
/// - `REAL_VIEW` — the row reader, and a [dev.hardwood.reader.ColumnReader] whose scan compacts
///   nothing: the real-items [NestedLevelComputer.RealView], built as the cell completes so the
///   serial consumer does no scan, and the values written at their real leaf positions. The raw
///   levels and the record offsets are dropped — nothing reads them.
/// - `REAL_VIEW_KEEP_LEVELS` — a `ColumnReader` whose scan compacts its batches: one with an
///   exact filter, or one that drops leading rows or applies a limit. The raw levels are kept so
///   the scan can slice them per kept record, and the consumer rebuilds the view lazily from the
///   compacted levels.
public enum NestedIndexMode {
    REAL_VIEW,
    REAL_VIEW_KEEP_LEVELS
}
