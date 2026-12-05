/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import dev.hardwood.internal.util.Lazy;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// Resolves a dot-separated field path (e.g. `"address.city"`) against the [SchemaNode] tree of
/// one schema, and a column to the nodes on its path.
///
/// [FileSchema#getColumn(String)] is keyed on leaf paths only, so a name denoting a group
/// resolves to nothing there. This resolver indexes every node, group or leaf, and can therefore
/// stop on a group, which is what callers need in order to report *why* a name is not a usable
/// leaf.
///
/// A field name may itself contain dots, as in a flat column named `sepal.length`, so a dot in
/// the path does not necessarily separate two levels. A path names every node whose field names,
/// joined by dots, spell it. Should two such nodes' lists of names differ, the name is ambiguous
/// and resolving it fails. Sibling fields may also share a name, giving several nodes one
/// identical path: [#resolve] fails for such a path, and [#resolveAll] returns them all.
///
/// The first lookup indexes every node of the schema; each lookup afterwards costs a hash lookup,
/// however many fields the schema holds. A caller resolving more than one name or column against
/// a schema keeps one resolver for all of them.
public final class SchemaPathResolver {

    private final FileSchema schema;
    /// Built on the first lookup, so that holding a resolver costs nothing until a name or a
    /// column's path is asked for
    private final Lazy<Index> index;

    private SchemaPathResolver(FileSchema schema) {
        this.schema = Objects.requireNonNull(schema, "schema");
        this.index = Lazy.of(() -> new Index(schema));
    }

    /// A resolver over `schema`, which indexes the schema's nodes on its first lookup.
    public static SchemaPathResolver of(FileSchema schema) {
        return new SchemaPathResolver(schema);
    }

    /// The schema this resolver indexes.
    public FileSchema schema() {
        return schema;
    }

    /// One node of the tree and where it sits.
    ///
    /// @param parent the entry of the group holding the node, or `null` for a top-level field
    /// @param topLevel the index among the root's children of the top-level field the node is or
    ///        lies under
    /// @param variantAncestor as for [Resolution#variantAncestor()]
    private record Entry(SchemaNode node, Entry parent, int topLevel, String variantAncestor) {

        Resolution resolution() {
            return new Resolution(node, topLevel, false, variantAncestor);
        }
    }

    /// Every node of the schema, by dot-joined path and, for the leaves, by column index.
    private static final class Index {

        /// Per dot-joined path, the first node it names in schema order
        private final Map<String, Entry> byPath = new HashMap<>();
        /// Per dot-joined path naming more than one node, all of them in schema order
        private final Map<String, List<Entry>> shared = new HashMap<>();
        /// Per column index, the entry of its leaf
        private final Entry[] leaves;

        Index(FileSchema schema) {
            leaves = new Entry[schema.getColumnCount()];
            index(schema.getRootNode(), null, null, null);
        }

        private void index(SchemaNode.GroupNode group, String prefix, Entry parent, String variantAncestor) {
            List<SchemaNode> children = group.children();
            for (int i = 0; i < children.size(); i++) {
                SchemaNode child = children.get(i);
                String path = prefix == null ? child.name() : prefix + "." + child.name();
                Entry entry = new Entry(child, parent, parent == null ? i : parent.topLevel(), variantAncestor);
                add(path, entry);
                switch (child) {
                    case SchemaNode.PrimitiveNode primitive -> leaves[primitive.columnIndex()] = entry;
                    case SchemaNode.GroupNode childGroup -> index(childGroup, path, entry,
                            childGroup.isVariant() ? path : variantAncestor);
                }
            }
        }

        private void add(String path, Entry entry) {
            Entry first = byPath.putIfAbsent(path, entry);
            if (first != null) {
                shared.computeIfAbsent(path, p -> new ArrayList<>(List.of(first))).add(entry);
            }
        }

        List<Entry> entriesAt(String path) {
            List<Entry> entries = shared.get(path);
            if (entries != null) {
                return entries;
            }
            Entry entry = byPath.get(path);
            return entry == null ? List.of() : List.of(entry);
        }
    }

    /// The nodes from the root's child down to the leaf of the column at `columnIndex`, in
    /// root-to-leaf order. Found by the column's index rather than its path's names, since two
    /// siblings may share a name.
    ///
    /// @throws IndexOutOfBoundsException if `columnIndex` is not a column of the schema
    public List<SchemaNode> nodesOnPath(int columnIndex) {
        Objects.checkIndex(columnIndex, schema.getColumnCount());
        List<SchemaNode> nodes = new ArrayList<>();
        for (Entry entry = index.get().leaves[columnIndex]; entry != null; entry = entry.parent()) {
            nodes.add(entry.node());
        }
        Collections.reverse(nodes);
        return nodes;
    }

    /// The index among the root's children of the top-level field holding the column at
    /// `columnIndex`.
    ///
    /// @throws IndexOutOfBoundsException if `columnIndex` is not a column of the schema
    public int topLevelField(int columnIndex) {
        Objects.checkIndex(columnIndex, schema.getColumnCount());
        return index.get().leaves[columnIndex].topLevel();
    }

    /// The outcome of resolving a dot-separated path over a schema tree.
    ///
    /// @param node the node at the requested path, or `null` when the path names no node
    /// @param topLevelChildIndex index of the path's first segment among the root's children,
    ///        or `-1` when the root has no child of that name
    /// @param blockedByPrimitive `true` when the path names no node because one of its segments
    ///        would have had to descend into a primitive column
    /// @param variantAncestor the path of the innermost `VARIANT` group above the node, or `null`
    ///        when there is none. A node below one holds a variant's encoded payload rather than a
    ///        value of its own
    public record Resolution(SchemaNode node, int topLevelChildIndex, boolean blockedByPrimitive,
            String variantAncestor) {
    }

    /// Resolves `path` to the one node it names.
    ///
    /// @throws IllegalArgumentException if `path` names more than one node
    public Resolution resolve(String path) {
        Index nodes = index.get();
        Entry entry = nodes.byPath.get(path);
        if (entry == null) {
            return unresolved(nodes, path);
        }
        if (nodes.shared.containsKey(path)) {
            throw ambiguous(path);
        }
        return entry.resolution();
    }

    /// Resolves `path` to every node it names, in schema order. Sibling fields may share a name,
    /// so one path may name several nodes; a selection takes all of them. A path that reaches no
    /// node yields an empty list, and [#resolve] tells why.
    ///
    /// @throws IllegalArgumentException if `path` names nodes whose paths differ, as field names
    ///         containing dots allow: a flat `a.b` and a `b` nested in `a`
    public List<Resolution> resolveAll(String path) {
        Index nodes = index.get();
        Entry entry = nodes.byPath.get(path);
        if (entry == null) {
            return List.of();
        }
        List<Entry> entries = nodes.shared.get(path);
        if (entries == null) {
            return List.of(entry.resolution());
        }
        List<Resolution> resolutions = new ArrayList<>(entries.size());
        for (Entry candidate : entries) {
            if (!sameNames(candidate, entry)) {
                throw ambiguous(path);
            }
            resolutions.add(candidate.resolution());
        }
        return resolutions;
    }

    /// Whether `a` and `b` lie at the same depth under fields of the same names.
    private static boolean sameNames(Entry a, Entry b) {
        while (a != null && b != null) {
            if (!a.node().name().equals(b.node().name())) {
                return false;
            }
            a = a.parent();
            b = b.parent();
        }
        return a == null && b == null;
    }

    /// Why `path`, which names no node, names none: the nodes its leading segments name, which
    /// are the prefixes ending before one of its dots.
    private static Resolution unresolved(Index nodes, String path) {
        int topLevelChildIndex = -1;
        boolean blockedByPrimitive = false;
        for (int dot = path.indexOf('.'); dot >= 0; dot = path.indexOf('.', dot + 1)) {
            String prefix = path.substring(0, dot);
            for (Entry entry : nodes.entriesAt(prefix)) {
                if (entry.parent() == null && (topLevelChildIndex < 0 || entry.topLevel() < topLevelChildIndex)) {
                    topLevelChildIndex = entry.topLevel();
                }
                blockedByPrimitive |= entry.node() instanceof SchemaNode.PrimitiveNode;
            }
        }
        return new Resolution(null, topLevelChildIndex, blockedByPrimitive, null);
    }

    private static IllegalArgumentException ambiguous(String path) {
        return new IllegalArgumentException("Column name '" + path
                + "' is ambiguous: it is the dot-separated path of more than one field in the schema");
    }
}
