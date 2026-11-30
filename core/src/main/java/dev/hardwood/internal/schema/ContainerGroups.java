/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// The groups of a schema a row read cannot assemble from part of their leaves: a MAP, which needs
/// its `key` column, and a VARIANT or FILE group, which is read whole. Built once per schema
/// ([#of]); [#complete] then pulls the missing leaves into a projection, visiting only the groups
/// that hold a projected leaf.
public final class ContainerGroups {

    /// Completes nothing: the projection stays as requested, as the columnar reads take it.
    public static final ContainerGroups NONE = new ContainerGroups(List.of(), new int[0]);

    /// A group's leaf ordinals `[firstLeaf, endLeaf)`, the ones it pulls in `[firstFill, endFill)`
    /// (all of them, or a MAP's key), and the innermost group enclosing it, `-1` for none.
    private record Group(int firstLeaf, int endLeaf, int firstFill, int endFill, int enclosing) {
    }

    private final Group[] groups;  // in pre-order: a group comes before the groups it encloses
    private final int[] innermost; // per leaf ordinal, the innermost group holding it, -1 for none; empty without groups

    private ContainerGroups(List<Group> groups, int[] innermost) {
        this.groups = groups.toArray(new Group[0]);
        this.innermost = groups.isEmpty() ? new int[0] : innermost;
    }

    /// Finds the MAP, VARIANT and FILE groups of `schema`.
    public static ContainerGroups of(FileSchema schema) {
        Builder builder = new Builder(schema.getColumnCount());
        for (SchemaNode child : schema.getRootNode().children()) {
            builder.visit(child, -1);
        }
        return new ContainerGroups(builder.groups, builder.innermost);
    }

    /// Assigns each leaf that a group holding a projected leaf cannot be read without, and that no
    /// request selected yet, the first request selecting anything in that group, so a pulled-in
    /// leaf sits with the rest of it. Groups are completed innermost first, so the leaves one
    /// group pulls in count towards the groups enclosing it.
    ///
    /// @param projectedLeaves the leaf ordinals the requests select
    /// @param requestByOriginal per leaf ordinal, the first request selecting it, `-1` for none;
    ///        updated in place
    public void complete(List<Integer> projectedLeaves, int[] requestByOriginal) {
        if (groups.length == 0) {
            return;
        }
        BitSet touched = new BitSet(groups.length);
        for (int leaf : projectedLeaves) {
            for (int group = innermost[leaf]; group >= 0 && !touched.get(group); group = groups[group].enclosing()) {
                touched.set(group);
            }
        }
        for (int index = touched.previousSetBit(groups.length - 1); index >= 0;
                index = touched.previousSetBit(index - 1)) {
            Group group = groups[index];
            int request = firstRequest(group.firstLeaf(), group.endLeaf(), requestByOriginal);
            for (int leaf = group.firstFill(); leaf < group.endFill(); leaf++) {
                if (requestByOriginal[leaf] < 0) {
                    requestByOriginal[leaf] = request;
                }
            }
        }
    }

    /// The lowest request among the leaves `[first, end)`, `-1` if none is selected.
    private static int firstRequest(int first, int end, int[] requestByOriginal) {
        int lowest = -1;
        for (int leaf = first; leaf < end; leaf++) {
            int request = requestByOriginal[leaf];
            if (request >= 0 && (lowest < 0 || request < lowest)) {
                lowest = request;
            }
        }
        return lowest;
    }

    /// Walks the schema depth first, numbering the leaves as it reaches them.
    private static final class Builder {

        private final List<Group> groups = new ArrayList<>();
        private final int[] innermost;
        private int leaves;

        Builder(int leafCount) {
            this.innermost = new int[leafCount];
            Arrays.fill(innermost, -1);
        }

        /// Visits `node`, whose innermost enclosing container group is `enclosing` (-1 for none).
        void visit(SchemaNode node, int enclosing) {
            switch (node) {
                case SchemaNode.PrimitiveNode prim -> {
                    if (prim.columnIndex() != leaves) {
                        throw new IllegalStateException(
                                "Leaf " + prim.columnIndex() + " reached as leaf ordinal " + leaves);
                    }
                    innermost[leaves++] = enclosing;
                }
                case SchemaNode.GroupNode group -> visitGroup(group, enclosing);
            }
        }

        private void visitGroup(SchemaNode.GroupNode group, int enclosing) {
            if (!(group.isVariant() || group.isFile() || group.isMap())) {
                for (SchemaNode child : group.children()) {
                    visit(child, enclosing);
                }
                return;
            }
            int index = groups.size();
            groups.add(null);
            int first = leaves;
            for (SchemaNode child : group.children()) {
                visit(child, index);
            }
            int[] fill = group.isMap() ? leafRange(group.getMapKey()) : new int[] { first, leaves };
            groups.set(index, new Group(first, leaves, fill[0], fill[1], enclosing));
        }

        /// The leaf ordinals below `node`, `{first, end}`; empty for no node or a group without
        /// leaves.
        private static int[] leafRange(SchemaNode node) {
            int[] range = { Integer.MAX_VALUE, Integer.MIN_VALUE };
            collectLeafRange(node, range);
            return range[0] > range[1] ? new int[] { 0, 0 } : new int[] { range[0], range[1] + 1 };
        }

        private static void collectLeafRange(SchemaNode node, int[] range) {
            switch (node) {
                case null -> {
                }
                case SchemaNode.PrimitiveNode prim -> {
                    range[0] = Math.min(range[0], prim.columnIndex());
                    range[1] = Math.max(range[1], prim.columnIndex());
                }
                case SchemaNode.GroupNode group -> {
                    for (SchemaNode child : group.children()) {
                        collectLeafRange(child, range);
                    }
                }
            }
        }
    }
}
