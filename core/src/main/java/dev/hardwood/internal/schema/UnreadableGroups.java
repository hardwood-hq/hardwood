/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Deque;
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// The groups of a file's schema whose columns the reader cannot serve under the schema the file
/// declares, each with the leaf ordinals below it: a list of variants in the bare repeated form
/// ([BareRepeatedGroups]), a `VARIANT` group of a specification version the reader does not
/// implement ([VariantSpecVersions]), and a `VARIANT` group of the supported version whose
/// children are not a Variant group's ([VariantGroups]). The footer parse finds them as it walks
/// the schema elements and then the schema built from them ([Collector]), and a read checks the
/// columns it touches against them ([#refuseTouched]).
///
/// The first two are groups of a valid file the reader does not serve, refused with
/// `UnsupportedOperationException`; a malformed `VARIANT` group is invalid, refused with
/// [ParquetReadException].
public final class UnreadableGroups {

    /// A group's leaf ordinals, `[firstLeaf, endLeaf)`, why a read of one is refused, and whether
    /// the group is invalid rather than unsupported.
    private record Group(int firstLeaf, int endLeaf, String message, boolean invalid) {
    }

    private final Group[] groups;

    private UnreadableGroups(Group[] groups) {
        this.groups = groups;
    }

    /// Refuses a read that touches a column below one of the groups: the first bare repeated
    /// `VARIANT` group in schema order that it touches, else the first `VARIANT` group of an
    /// unsupported version, else the first malformed `VARIANT` group.
    ///
    /// @param fileName the file the schema was read from, for the message; may be `null`
    /// @param touchedColumns the leaf ordinals, in the schema, the read projects or filters on
    /// @throws UnsupportedOperationException if a touched column lies below a group the reader
    ///         does not serve
    /// @throws ParquetReadException if a touched column lies below a malformed `VARIANT` group
    public void refuseTouched(String fileName, BitSet touchedColumns) {
        for (Group group : groups) {
            int touched = touchedColumns.nextSetBit(group.firstLeaf());
            if (touched >= 0 && touched < group.endLeaf()) {
                String message = ExceptionContext.filePrefix(fileName) + group.message();
                throw group.invalid() ? new ParquetReadException(message) : new UnsupportedOperationException(message);
            }
        }
    }

    /// Gathers the unreadable groups as a walk visits a schema's elements in their order:
    /// [#leaf] for each primitive, [#open] as it enters a group and [#close] as it leaves it, so
    /// the leaves counted in between are the group's. The malformed `VARIANT` groups are gathered
    /// afterwards from the schema built from those elements ([#malformedVariants]), whose shape
    /// check reads a group's children as nodes.
    public static final class Collector {

        private final List<Group> bareVariants = new ArrayList<>();
        private final List<Group> unsupportedVersions = new ArrayList<>();
        private final List<Group> malformedVariants = new ArrayList<>();
        private int leaves;

        /// A group [#open] entered: its slot in each list it belongs to, `-1` for a list it is not in.
        public record Opened(int bareSlot, int versionSlot) {
        }

        /// A group in neither list.
        private static final Opened NEITHER = new Opened(-1, -1);

        /// The walk passed a primitive.
        void leaf() {
            leaves++;
        }

        /// The walk entered the group at `names`, from the root, `bare` where it is
        /// repeated outside a `LIST` or `MAP` group, annotated `logicalType`. A group is listed
        /// where it is entered, so each list holds its groups in schema order.
        Opened open(Deque<String> names, boolean bare, LogicalType logicalType) {
            if (!(logicalType instanceof LogicalType.VariantType variant)) {
                return NEITHER;
            }
            String path = String.join(".", names);
            int bareSlot = bare ? reserve(bareVariants, "Repeated group '" + path + "' is annotated " + variant
                    + " outside a LIST or MAP group; a list of variants in this form is not supported") : -1;
            int versionSlot = variant.specVersion() != VariantSpecVersions.SUPPORTED
                    ? reserve(unsupportedVersions, "Group '" + path + "' is annotated " + variant + "; version "
                            + variant.specVersion() + " of the Variant specification is not supported, the"
                            + " supported version is " + VariantSpecVersions.SUPPORTED)
                    : -1;
            return new Opened(bareSlot, versionSlot);
        }

        /// The walk left the group `opened` entered.
        void close(Opened opened) {
            complete(bareVariants, opened.bareSlot());
            complete(unsupportedVersions, opened.versionSlot());
        }

        /// Collects each `VARIANT` group of `schema` of the supported version whose children are
        /// not a Variant group's ([VariantGroups#fault]). The schema is the one built from the
        /// elements the walk visited, so its column indexes are the walk's leaf ordinals.
        public void malformedVariants(FileSchema schema) {
            collectMalformed(schema.getRootNode(), null);
        }

        private void collectMalformed(SchemaNode.GroupNode group, String path) {
            for (SchemaNode child : group.children()) {
                if (!(child instanceof SchemaNode.GroupNode childGroup)) {
                    continue;
                }
                String childPath = path == null ? childGroup.name() : path + "." + childGroup.name();
                String fault = childGroup.logicalType() instanceof LogicalType.VariantType variant
                        && variant.specVersion() == VariantSpecVersions.SUPPORTED
                        ? VariantGroups.fault(childGroup, childPath)
                        : null;
                if (fault != null) {
                    malformedVariants.add(new Group(firstLeaf(childGroup), endLeaf(childGroup),
                            fault + "; the file is malformed, and the group's columns cannot be read", true));
                }
                else {
                    collectMalformed(childGroup, childPath);
                }
            }
        }

        /// The column index of the first leaf below `node`, `-1` for a group without one.
        private static int firstLeaf(SchemaNode node) {
            if (node instanceof SchemaNode.PrimitiveNode leaf) {
                return leaf.columnIndex();
            }
            for (SchemaNode child : ((SchemaNode.GroupNode) node).children()) {
                int first = firstLeaf(child);
                if (first >= 0) {
                    return first;
                }
            }
            return -1;
        }

        /// One past the column index of the last leaf below `node`, `-1` for a group without one.
        private static int endLeaf(SchemaNode node) {
            if (node instanceof SchemaNode.PrimitiveNode leaf) {
                return leaf.columnIndex() + 1;
            }
            List<SchemaNode> children = ((SchemaNode.GroupNode) node).children();
            for (int i = children.size() - 1; i >= 0; i--) {
                int end = endLeaf(children.get(i));
                if (end >= 0) {
                    return end;
                }
            }
            return -1;
        }

        /// The groups collected, the bare repeated `VARIANT` groups first, then those of an
        /// unsupported version, then the malformed ones; a group without a leaf, which no read
        /// touches, is left out.
        public UnreadableGroups build() {
            List<Group> groups = new ArrayList<>(bareVariants.size() + unsupportedVersions.size()
                    + malformedVariants.size());
            addWithLeaves(groups, bareVariants);
            addWithLeaves(groups, unsupportedVersions);
            addWithLeaves(groups, malformedVariants);
            return new UnreadableGroups(groups.toArray(new Group[0]));
        }

        private int reserve(List<Group> list, String message) {
            list.add(new Group(leaves, -1, message, false));
            return list.size() - 1;
        }

        private void complete(List<Group> list, int slot) {
            if (slot >= 0) {
                Group group = list.get(slot);
                list.set(slot, new Group(group.firstLeaf(), leaves, group.message(), false));
            }
        }

        private static void addWithLeaves(List<Group> target, List<Group> source) {
            for (Group group : source) {
                if (group.firstLeaf() < group.endLeaf()) {
                    target.add(group);
                }
            }
        }
    }
}
