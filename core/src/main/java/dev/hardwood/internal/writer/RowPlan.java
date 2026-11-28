/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import dev.hardwood.internal.schema.FiniteVectors;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.writer.ColumnBatch;
import dev.hardwood.writer.PrecisionLossPolicy;
import dev.hardwood.writer.StructBuilder;

/// The schema as the row-oriented layer sees it: a tree of [RowNode]s that doubles as the
/// builders handed to a caller, and the staging one batch of records accumulates into.
///
/// Built once per writer and reused for the whole file. A record is staged in full or not at
/// all, and so is every value nested in one: a node whose filler fails drops what it staged
/// ([RowNode#truncate]), down to the count of instances it held before, and a `LIST` or `MAP`
/// node knows from its offsets how many entries those instances have. The record's root does
/// the same for the record.
///
/// The plan keeps flat arrays of every node that stages something, so filling and resetting are
/// loops over arrays rather than walks of the tree.
public final class RowPlan {

    /// What every node of the tree is built with: the schema its leaves resolve their columns
    /// in, the policy its leaves apply, and the payload count its variable-width leaves share.
    private record Build(FileSchema schema, PrecisionLossPolicy policy, StagedPayload payload) {
    }

    /// Collects the tree's nodes by role while the plan is built.
    ///
    /// @param perElementStages the stages of the leaves beneath a repeated field
    /// @param nestedRepeated the repeated fields beneath another one
    record Nodes(List<RowLeafNode> leaves, List<RowStructNode> structs, List<RowRepeatedNode> repeated,
                 List<LeafStage> perElementStages, List<RowRepeatedNode> nestedRepeated) {

        Nodes() {
            this(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        }

        void addRepeated(RowRepeatedNode node, boolean beneathRepeated) {
            repeated.add(node);
            if (beneathRepeated) {
                nestedRepeated.add(node);
            }
        }
    }

    private final RowStructNode root;
    /// The payload staged across every variable-width leaf, kept by the leaves as they stage.
    private final StagedPayload payload;

    private final RowLeafNode[] leaves;
    private final RowStructNode[] structs;
    private final RowRepeatedNode[] repeated;

    /// The stages of the leaves beneath a repeated field, which hold an entry per element.
    private final LeafStage[] perElementStages;
    /// The repeated fields nested in another, whose offsets and null mask hold an entry per
    /// element of the enclosing one.
    private final RowRepeatedNode[] nestedRepeated;

    private RowPlan(RowStructNode root, Nodes nodes, StagedPayload payload) {
        this.root = root;
        this.payload = payload;
        this.leaves = nodes.leaves().toArray(new RowLeafNode[0]);
        this.structs = nodes.structs().toArray(new RowStructNode[0]);
        this.repeated = nodes.repeated().toArray(new RowRepeatedNode[0]);
        this.perElementStages = nodes.perElementStages().toArray(new LeafStage[0]);
        this.nestedRepeated = nodes.nestedRepeated().toArray(new RowRepeatedNode[0]);
    }

    /// Builds the plan for a schema, rejecting the shapes the write path cannot produce.
    ///
    /// @param schema the schema to write
    /// @param precisionLossPolicy what a leaf does with a value finer than it can hold
    /// @return the plan
    /// @throws UnsupportedOperationException if the schema has a shape the writer cannot
    ///         produce
    public static RowPlan build(FileSchema schema, PrecisionLossPolicy precisionLossPolicy) {
        Build build = new Build(schema, precisionLossPolicy, new StagedPayload());
        RowStructNode root = buildStruct(schema.getRootNode(), "", build, false);
        Nodes nodes = new Nodes();
        root.collect(nodes, false);
        requireAddressableGroups(schema, nodes);
        return new RowPlan(root, nodes, build.payload());
    }

    /// Rejects a group the batch is handed nulls or offsets for by a path that names another
    /// field too, as field names containing dots allow: a flat `a.b` and a list `b` in `a`.
    private static void requireAddressableGroups(FileSchema schema, Nodes nodes) {
        SchemaPathResolver paths = SchemaPathResolver.of(schema);
        for (RowStructNode struct : nodes.structs()) {
            if (struct.nulls() != null) {
                requireAddressable(paths, struct);
            }
        }
        for (RowRepeatedNode node : nodes.repeated()) {
            requireAddressable(paths, node);
        }
    }

    private static void requireAddressable(SchemaPathResolver paths, RowNode group) {
        if (paths.isAmbiguous(group.path)) {
            throw new UnsupportedOperationException("Schema has more than one field with the path " + group.path
                    + "; the row API cannot write the " + group.kind() + " there");
        }
    }

    /// Stages one record, resolving the fields the filler left unset and undoing everything
    /// it staged if it fails.
    ///
    /// @param filler populates the record
    public void writeRecord(Consumer<StructBuilder> filler) {
        root.stageInstance(filler);
    }

    /// The records staged since the last [#reset()].
    public int stagedRecords() {
        return root.instanceCount();
    }

    /// Hands every staged column, struct mask and list offset to the batch.
    public void fill(ColumnBatch batch) {
        for (RowLeafNode leaf : leaves) {
            leaf.fill(batch);
        }
        for (RowStructNode struct : structs) {
            struct.fill(batch);
        }
        for (RowRepeatedNode node : repeated) {
            node.fill(batch);
        }
    }

    /// Returns the staging to empty, ready for the next batch.
    public void reset() {
        payload.bytes = 0;
        for (RowLeafNode leaf : leaves) {
            leaf.stage().reset();
        }
        for (RowStructNode struct : structs) {
            struct.reset();
        }
        for (RowRepeatedNode node : repeated) {
            node.reset();
        }
    }

    /// Whether a staged array that holds an entry per element of a `LIST` or `MAP`, rather than
    /// one per record, has reached half of [RowGroupBuffer#MAX_SLICE_RECORDS] entries: a leaf
    /// beneath a repeated field, or the offsets and null mask of a repeated field nested in
    /// another. Those arrays can outgrow the record count, and a record can carry a count past
    /// the threshold; the half left over keeps them within the most a slice holds unless a
    /// single record has more elements than that. Always `false` for a schema without repeated
    /// fields.
    public boolean perElementStagesFull() {
        int threshold = RowGroupBuffer.MAX_SLICE_RECORDS / 2;
        for (LeafStage stage : perElementStages) {
            if (stage.count >= threshold) {
                return true;
            }
        }
        for (RowRepeatedNode node : nestedRepeated) {
            if (node.instanceCount() >= threshold) {
                return true;
            }
        }
        return false;
    }

    /// The staged payload of the variable-width columns, which bounds how much a batch holds
    /// beyond its record count.
    public long variableWidthBytes() {
        return payload.bytes;
    }

    // ==================== Plan construction ====================

    /// Builds a struct node: the record's root or a nested struct.
    private static RowStructNode buildStruct(SchemaNode.GroupNode group, String path, Build build,
                                             boolean nullable) {
        List<SchemaNode> children = group.children();
        RowNode[] nodes = new RowNode[children.size()];
        String[] fieldNames = new String[children.size()];
        for (int i = 0; i < children.size(); i++) {
            SchemaNode child = children.get(i);
            nodes[i] = buildNode(child, childPath(path, child.name()), build);
            fieldNames[i] = child.name();
        }
        // The node builds its own name-to-index map from these, and rejects a duplicate name
        // as it does so.
        return new RowStructNode(path, nodes, fieldNames, nullable, group.isFile(), group.isVariant());
    }

    private static RowNode buildNode(SchemaNode node, String path, Build build) {
        return switch (node) {
            case SchemaNode.PrimitiveNode leaf -> {
                // A REPEATED leaf reaching a struct's field or a three-level list's element is
                // unproducible and ParquetFileWriter.create has already refused it; the guard
                // repeats it so a plan built on an unvalidated schema fails the same way rather
                // than addressing a shape the shredder cannot honour. The one REPEATED leaf that
                // is producible — a legacy two-level list's entry — is refused by
                // repeatedChild(...) before reaching here.
                WriterSchemaShape.requireWritableLeaf(leaf, path, false);
                yield new RowLeafNode(path, build.schema().getColumn(leaf.columnIndex()), build.policy(),
                        build.payload(), false);
            }
            case SchemaNode.GroupNode group -> buildGroup(group, path, build);
        };
    }

    private static RowNode buildGroup(SchemaNode.GroupNode group, String path, Build build) {
        boolean optional = group.repetitionType() == RepetitionType.OPTIONAL;
        // Producibility — a group's own repetition, and an annotated group's entry — is settled
        // by ParquetFileWriter.create before this plan is built. Asking the same helper again
        // keeps a plan built on an unvalidated schema from addressing a shape the shredder
        // cannot honour, and keeps one defect to one wording. A LIST's or MAP's own scaffolding
        // never reaches here: the branch below navigates through it.
        WriterSchemaShape.requireWritableGroup(group, path, false);
        if (group.isList() || group.isMap()) {
            SchemaNode.GroupNode repeated = repeatedChild(group, path);
            String repeatedPath = childPath(path, repeated.name());
            if (group.isMap()) {
                // The key is the entry's first field and the value its second, by position;
                // WriterSchemaShape has refused an entry of no fields or of more than two.
                List<SchemaNode> fields = repeated.children();
                SchemaNode key = fields.get(0);
                RowNode keyNode = buildNode(key, childPath(repeatedPath, key.name()), build);
                RowNode valueNode = null;
                if (fields.size() > 1) {
                    SchemaNode value = fields.get(1);
                    valueNode = buildNode(value, childPath(repeatedPath, value.name()), build);
                }
                return new RowMapNode(path, optional, keyNode, valueNode);
            }
            SchemaNode element = listElement(repeated, repeatedPath);
            String elementPath = childPath(repeatedPath, element.name());
            if (group.logicalType() instanceof LogicalType.FiniteVectorType vector) {
                // The schema guarantees a REQUIRED primitive element, whose values must be finite
                RowLeafNode leaf = new RowLeafNode(elementPath,
                        build.schema().getColumn(((SchemaNode.PrimitiveNode) element).columnIndex()), build.policy(),
                        build.payload(), true);
                return new RowListNode(path, optional, leaf, vector.numElements());
            }
            return new RowListNode(path, optional, buildNode(element, elementPath, build), FiniteVectors.NONE);
        }
        // Any other group is written field by field like a struct: a plain struct, a FILE group,
        // which only setFile fills, or one carrying an annotation the write path does not
        // interpret, such as VARIANT.
        return buildStruct(group, path, build, optional);
    }

    /// Returns the annotated group's repeated entry group. That the entry exists and is
    /// `REPEATED` is settled before the plan is built; what is left is the row layer's own
    /// limit — the builders navigate a list through an element node below the entry, which a
    /// legacy two-level list, whose entry *is* the element, does not have.
    private static SchemaNode.GroupNode repeatedChild(SchemaNode.GroupNode group, String path) {
        SchemaNode child = onlyChild(group, path);
        if (!(child instanceof SchemaNode.GroupNode repeated)) {
            throw new UnsupportedOperationException("Group " + path + " is annotated LIST or MAP and its entry "
                    + child.name() + " is a leaf (a legacy two-level list); the row API reaches a list's values"
                    + " through an element node below the entry, so it writes three-level LIST groups only."
                    + " The columnar API writes this schema");
        }
        return repeated;
    }

    private static SchemaNode onlyChild(SchemaNode.GroupNode group, String path) {
        if (group.children().size() != 1) {
            throw new IllegalArgumentException("Group " + path + " holds "
                    + group.children().size() + " fields where the LIST or MAP layout it is part of "
                    + "requires exactly one");
        }
        return group.children().get(0);
    }

    /// Returns the element node below a three-level list's repeated entry. An entry holding
    /// several fields is the list's element itself — the legacy two-level list of structs, which
    /// the columnar API writes and the row builders, which reach a list's values through a
    /// single element node below the entry, cannot.
    private static SchemaNode listElement(SchemaNode.GroupNode repeated, String path) {
        if (repeated.children().size() != 1) {
            throw new UnsupportedOperationException("Group " + path + " holds " + repeated.children().size()
                    + " fields and is therefore the list's element itself (a legacy two-level list of structs);"
                    + " the row API reaches a list's values through a single element node below the entry, so it"
                    + " writes three-level LIST groups only. The columnar API writes this schema");
        }
        return repeated.children().get(0);
    }

    /// Spells a field's path the way [WriterSchemaShape] does, so a path naming a field in a
    /// rejection reads the same whichever of the two raised it.
    private static String childPath(String path, String name) {
        return WriterSchemaShape.childPath(path, name);
    }
}
