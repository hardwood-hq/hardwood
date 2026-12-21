/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.SchemaNode;

/// Shared dispatch guards for the TIMESTAMP accessor pair (#568).
///
/// The Parquet TIMESTAMP logical type carries an `isAdjustedToUTC` flag that
/// picks between two distinct semantic kinds (UTC-adjusted instant vs.
/// wall-clock local timestamp). The row-level accessors are split along the
/// same line: `getTimestamp` requires UTC-adjusted, `getLocalTimestamp`
/// requires local. Each impl funnels through [#isOtherKind] and [#otherKind] so the rejection
/// message is identical everywhere and the INT96 fallthrough is handled in
/// one place.
public final class TimestampAccessorKind {

    private TimestampAccessorKind() {
    }

    /// Whether `schema` is a TIMESTAMP leaf of the kind the accessor being called does not read.
    /// A group node is not a timestamp leaf, as a column that is no timestamp is not.
    static boolean isOtherKind(SchemaNode schema, boolean wantUtcAdjusted) {
        return schema instanceof SchemaNode.PrimitiveNode primitive
                && isOtherKind(primitive.type(), primitive.logicalType(), wantUtcAdjusted);
    }

    /// Whether a column of `type` annotated `lt` is a TIMESTAMP of the kind the accessor being
    /// called does not read.
    ///
    /// A legacy `INT96` column carries no `isAdjustedToUTC` field and is conventionally
    /// UTC-adjusted. A column that is neither it nor a `TIMESTAMP` is not the other kind: the
    /// caller's subsequent typed read rejects it as a column of another type. The check is a
    /// predicate, and the rejection [#otherKind] is built by the caller only once it holds, so the
    /// accessor passes nothing on every call that only the rejection needs.
    static boolean isOtherKind(PhysicalType type, LogicalType lt, boolean wantUtcAdjusted) {
        if (lt instanceof LogicalType.TimestampType timestamp) {
            return timestamp.isAdjustedToUTC() != wantUtcAdjusted;
        }
        return !wantUtcAdjusted && LogicalTypeConverter.isLegacyInt96Timestamp(type, lt);
    }

    /// The rejection of a timestamp accessor called on a column of the other kind, worded as
    /// [LogicalAccessorKind] words its rejections.
    static IllegalArgumentException otherKind(String fileName, String column, PhysicalType type, LogicalType lt,
                                              boolean wantUtcAdjusted, LogicalAccessorKind.Surface surface) {
        return LogicalAccessorKind.mismatch(fileName, column, type, lt,
                wantUtcAdjusted ? "a timestamp" : "a local timestamp", surface);
    }

    /// The same, for a caller holding the leaf's schema node.
    static IllegalArgumentException otherKind(String fileName, SchemaNode.PrimitiveNode leaf,
                                              boolean wantUtcAdjusted, LogicalAccessorKind.Surface surface) {
        return otherKind(fileName, LogicalAccessorKind.pathOf(leaf), leaf.type(), leaf.logicalType(), wantUtcAdjusted,
                surface);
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
