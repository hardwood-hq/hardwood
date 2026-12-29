/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

/// How a rejection names the two kinds of the TIMESTAMP logical type (#568).
///
/// The Parquet TIMESTAMP logical type carries an `isAdjustedToUTC` flag that
/// picks between two distinct semantic kinds (UTC-adjusted instant vs.
/// wall-clock local timestamp). The row-level accessors are split along the
/// same line: `getTimestamp` requires UTC-adjusted, `getLocalTimestamp`
/// requires local, as [dev.hardwood.internal.reader.row.LogicalAccessorKind#objectReads]
/// decides. The filter resolver names the kinds in this wording.
final class TimestampAccessorKind {

    private TimestampAccessorKind() {
    }

    /// The kind of an unannotated `INT96` column, as a rejection names it.
    public static String describeLegacyInt96() {
        return "a legacy INT96 TIMESTAMP (no isAdjustedToUTC field)";
    }

    /// The kind of a column annotated TIMESTAMP, as a rejection names it.
    public static String describe(boolean utcAdjusted) {
        return utcAdjusted
                ? "a UTC-adjusted TIMESTAMP (isAdjustedToUTC=true)"
                : "a local-wall-clock TIMESTAMP (isAdjustedToUTC=false)";
    }
}
