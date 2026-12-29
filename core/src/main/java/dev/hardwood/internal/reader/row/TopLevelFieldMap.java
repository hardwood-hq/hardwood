/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.ArrayList;
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.util.InternedNameMap;
import dev.hardwood.internal.variant.ShredLevel;
import dev.hardwood.metadata.ConvertedType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// Maps each top-level field in the root schema to its leaf column(s) within a projection.
final class TopLevelFieldMap {

    sealed interface FieldDesc {

        /// The schema node of the field this descriptor reads.
        SchemaNode field();

        /// The dotted path of the field from the schema root, which caller-mistake messages name.
        String path();

        default String name() {
            return field().name();
        }

        record Primitive(int projectedCol, SchemaNode.PrimitiveNode schema) implements FieldDesc {

            @Override
            public SchemaNode field() {
                return schema;
            }

            @Override
            public String path() {
                return schema.column().fieldPath().toString();
            }
        }

        /// Variant logical-type group. Holds the `metadata` column index plus
        /// a [ShredLevel] tree describing the shape of `value` / `typed_value`
        /// (and, for shredded files, their nested sub-levels). The
        /// [ShredLevel] root's `valueCol` is the variant group's `value` column;
        /// its `typed` component is non-null iff the writer emitted a
        /// `typed_value` sibling.
        ///
        /// @param schema the Variant-annotated GroupNode
        /// @param metadataCol projected column index of the `metadata` binary child
        /// @param layer the Variant group's `STRUCT` layer among the layers of its first projected
        ///        binary child, `-1` for a required group
        /// @param root top-level shredded tree for this Variant column
        /// @param path dotted path of the Variant group, which a failure to decode its value names
        record Variant(SchemaNode.GroupNode schema,
                       int metadataCol, int layer,
                       ShredLevel root, String path) implements FieldDesc {

            @Override
            public SchemaNode field() {
                return schema;
            }

            /// Shorthand for the top-level `value` column index.
            int valueCol() {
                return root.valueCol();
            }

            /// A failure to decode this Variant's `metadata` or to reassemble its value
            /// is the file's fault: it is classified as a read failure and names the
            /// file and the Variant's path.
            RuntimeException decodeFailure(String fileName, RuntimeException e) {
                return ExceptionContext.readFailureAt(fileName, ExceptionContext.UNKNOWN_ROW_GROUP, path, e);
            }
        }

        /// @param nameToIndex       name → child ordinal (boundary lookup)
        /// @param children          ordinal → descriptor (internal lookup)
        /// @param firstLeafProjCol  projected column of the struct's first primitive child, else of
        ///                          its first leaf at any depth, `-1` if no leaf is projected: the
        ///                          column whose layers say whether the struct is null
        /// @param layer             the struct's `STRUCT` layer among the layers of
        ///                          `firstLeafProjCol`, `-1` for a required group
        /// @param leafSlots         ordinal → for a primitive child, its projected column in the low
        ///                          32 bits and the object accessors that read it
        ///                          ([LogicalAccessorKind#objectReads]) in the high 32; `-1` for a
        ///                          group child. One slot, so that a null test and the accessor it
        ///                          guards load the same word
        /// @param path              dotted path of the struct
        record Struct(SchemaNode.GroupNode schema,
                      InternedNameMap nameToIndex,
                      FieldDesc[] children,
                      int firstLeafProjCol, int layer, long[] leafSlots, String path) implements FieldDesc {

            @Override
            public SchemaNode field() {
                return schema;
            }

        }

        /// @param field            the field the list reads: `schema` itself, or the bare
        ///                         `REPEATED` field that `schema` synthetically wraps
        /// @param layer            the list's `REPEATED` layer among the layers of `firstLeafProjCol`
        /// @param elementDesc      pre-built descriptor for struct/list/map elements, null for primitives
        /// @param elementReads     the object views a primitive element answers
        ///                         ([LogicalAccessorKind#objectReads]), `0` for a group element
        /// @param path             dotted path of the list
        record ListOf(SchemaNode field, SchemaNode.GroupNode schema, SchemaNode elementSchema,
                      int firstLeafProjCol, int leafColCount, int layer,
                      FieldDesc elementDesc, int elementReads, String path) implements FieldDesc {}

        /// @param keySchema      the map's key node (`map.key_value.key`)
        /// @param valueSchema    the map's value node, `null` for a key-only `key_value` group
        /// @param keyProjCol     projected column of the key's first leaf, whose layers count the entries
        /// @param layer          the map's `REPEATED` layer among the layers of `keyProjCol`
        /// @param keyDesc        pre-built descriptor for a group key, null for a primitive one
        /// @param valueDesc      pre-built descriptor for struct/list/map values, null for primitives
        /// @param valueReads     the object accessors a primitive value answers
        ///                       ([LogicalAccessorKind#objectReads]), `0` for a group value, for none,
        ///                       and for one the projection left out
        /// @param path           dotted path of the map
        record MapOf(SchemaNode.GroupNode schema, SchemaNode keySchema, SchemaNode valueSchema,
                     int keyProjCol, int valueProjCol, int layer,
                     FieldDesc keyDesc, FieldDesc valueDesc, int valueReads, String path) implements FieldDesc {

            @Override
            public SchemaNode field() {
                return schema;
            }
        }
    }

    /// A column whose structure at `layer` must agree with that of `witness`: both lie below the
    /// list or map that contributes the layer.
    ///
    /// @param group the field a failure names: the list or map, or the Variant that holds it
    record SiblingCheck(int witness, int sibling, int layer, String group) {
    }

    private final InternedNameMap nameToIndex;
    private final FieldDesc[] byIndex;
    private final FieldDesc[] byOriginalIndex;
    private final SiblingCheck[] siblingChecks;
    /// Per projected column, whether a flyweight reads a layer's validity from it.
    private final boolean[] witnesses;

    private TopLevelFieldMap(InternedNameMap nameToIndex, FieldDesc[] byIndex, FieldDesc[] byOriginalIndex,
                             SiblingCheck[] siblingChecks, boolean[] witnesses) {
        this.nameToIndex = nameToIndex;
        this.byIndex = byIndex;
        this.byOriginalIndex = byOriginalIndex;
        this.siblingChecks = siblingChecks;
        this.witnesses = witnesses;
    }

    /// For every list and map, those inside a shredded Variant included, one column below it with
    /// each other one: a flyweight reads a group's structure from one column and its leaves from
    /// others, so a batch in which the two disagree is malformed.
    SiblingCheck[] siblingChecks() {
        return siblingChecks;
    }

    /// @param fileName the file being read, which a failed lookup names
    FieldDesc getByName(String name, String fileName) {
        int idx = nameToIndex.get(name);
        if (idx < 0) {
            throw RowMistakes.unknownName(fileName, name, idx);
        }
        return byIndex[idx];
    }

    FieldDesc getByOriginalIndex(int originalFieldIndex) {
        if (originalFieldIndex < 0 || originalFieldIndex >= byOriginalIndex.length) {
            return null;
        }
        return byOriginalIndex[originalFieldIndex];
    }

    /// @param layers the layers of every column of `schema`, by column index
    ///        ([NestedLevelComputer#computeLayers])
    static TopLevelFieldMap build(FileSchema schema, NestedLevelComputer.Layers[] layers,
                                  ProjectedSchema projectedSchema) {
        List<SchemaNode> rootChildren = schema.getRootNode().children();
        int[] projectedFieldIndices = projectedSchema.getProjectedFieldIndices();

        int fieldCount = projectedFieldIndices.length;
        String[] names = new String[fieldCount];
        FieldDesc[] byIndex = new FieldDesc[fieldCount];

        int maxOriginalIndex = rootChildren.size();
        FieldDesc[] byOriginalIndex = new FieldDesc[maxOriginalIndex];

        for (int i = 0; i < fieldCount; i++) {
            int projFieldIdx = projectedFieldIndices[i];
            SchemaNode topLevelNode = rootChildren.get(projFieldIdx);
            FieldDesc desc = topLevelNode.repetitionType() == RepetitionType.REPEATED
                    ? buildBareRepeatedListDesc(topLevelNode, topLevelNode.name(), layers, projectedSchema)
                    : buildDesc(topLevelNode, topLevelNode.name(), layers, projectedSchema);
            names[i] = topLevelNode.name();
            byIndex[i] = desc;
            byOriginalIndex[projFieldIdx] = desc;
        }

        List<SiblingCheck> checks = new ArrayList<>();
        boolean[] witnesses = new boolean[projectedSchema.getProjectedColumnCount()];
        for (FieldDesc desc : byIndex) {
            collectSiblingChecks(desc, layers, projectedSchema, checks);
            markWitnesses(desc, projectedSchema, witnesses);
        }
        return new TopLevelFieldMap(new InternedNameMap(names), byIndex, byOriginalIndex,
                checks.toArray(new SiblingCheck[0]), witnesses);
    }

    /// Marks each column a flyweight reads a layer's validity from: the witness of every struct,
    /// list, map and variant with a layer, and every column of a variant, whose reassembler reads
    /// the layers of a shredded object's or array's first leaf.
    private static void markWitnesses(FieldDesc desc, ProjectedSchema projectedSchema, boolean[] witnesses) {
        switch (desc) {
            case FieldDesc.Primitive primitive -> {
            }
            case FieldDesc.Struct struct -> {
                if (struct.layer() >= 0) {
                    witnesses[struct.firstLeafProjCol()] = true;
                }
                for (FieldDesc child : struct.children()) {
                    if (child != null) {
                        markWitnesses(child, projectedSchema, witnesses);
                    }
                }
            }
            case FieldDesc.ListOf list -> {
                witnesses[list.firstLeafProjCol()] = true;
                if (list.elementDesc() != null) {
                    markWitnesses(list.elementDesc(), projectedSchema, witnesses);
                }
            }
            case FieldDesc.MapOf map -> {
                if (map.keyProjCol() >= 0) {
                    witnesses[map.keyProjCol()] = true;
                }
                if (map.keyDesc() != null) {
                    markWitnesses(map.keyDesc(), projectedSchema, witnesses);
                }
                if (map.valueDesc() != null) {
                    markWitnesses(map.valueDesc(), projectedSchema, witnesses);
                }
            }
            case FieldDesc.Variant variant -> {
                int[] range = new int[] { Integer.MAX_VALUE, -1 };
                collectLeafRange(variant.schema(), projectedSchema, range);
                for (int c = range[0]; c <= range[1]; c++) {
                    witnesses[c] = true;
                }
            }
        }
    }

    /// Whether a flyweight reads a layer's validity from projected column `column`.
    boolean carriesLayers(int column) {
        return witnesses[column];
    }

    private static void collectSiblingChecks(FieldDesc desc, NestedLevelComputer.Layers[] layers,
                                             ProjectedSchema projectedSchema, List<SiblingCheck> checks) {
        switch (desc) {
            case FieldDesc.ListOf list -> {
                for (int c = list.firstLeafProjCol() + 1; c < list.firstLeafProjCol() + list.leafColCount(); c++) {
                    checks.add(new SiblingCheck(list.firstLeafProjCol(), c, list.layer(), list.field().name()));
                }
                if (list.elementDesc() != null) {
                    collectSiblingChecks(list.elementDesc(), layers, projectedSchema, checks);
                }
            }
            case FieldDesc.MapOf map -> {
                int[] range = new int[] { Integer.MAX_VALUE, -1 };
                collectLeafRange(map.schema(), projectedSchema, range);
                // a map read without its key, as a predicate on its value reads it, has no entries
                // to check against
                for (int c = range[0]; c <= range[1] && map.keyProjCol() >= 0; c++) {
                    if (c != map.keyProjCol()) {
                        checks.add(new SiblingCheck(map.keyProjCol(), c, map.layer(), map.schema().name()));
                    }
                }
                if (map.keyDesc() != null) {
                    collectSiblingChecks(map.keyDesc(), layers, projectedSchema, checks);
                }
                if (map.valueDesc() != null) {
                    collectSiblingChecks(map.valueDesc(), layers, projectedSchema, checks);
                }
            }
            case FieldDesc.Struct struct -> {
                for (FieldDesc child : struct.children()) {
                    if (child != null) {
                        collectSiblingChecks(child, layers, projectedSchema, checks);
                    }
                }
            }
            case FieldDesc.Primitive primitive -> {
            }
            case FieldDesc.Variant variant ->
                    collectShreddedSiblingChecks(variant.schema(), variant.name(), layers, projectedSchema, checks);
        }
    }

    /// The checks of the lists below `group`, a group of the shredded Variant `variant`, which no
    /// descriptor describes. Which column the reassembler reads a list's structure from does not
    /// matter: each is compared with the first, so all of them agree.
    private static void collectShreddedSiblingChecks(SchemaNode.GroupNode group, String variant,
                                                     NestedLevelComputer.Layers[] layers,
                                                     ProjectedSchema projectedSchema, List<SiblingCheck> checks) {
        if (group.isList()) {
            int[] range = new int[] { Integer.MAX_VALUE, -1 };
            collectLeafRange(group, projectedSchema, range);
            // none where the projection leaves the list out, as that of a predicate on the Variant may
            for (int c = range[1]; c > range[0]; c--) {
                int layer = layerOf(range[0], LayerKind.REPEATED, group.maxDefinitionLevel(), layers, projectedSchema);
                checks.add(new SiblingCheck(range[0], c, layer, variant));
            }
        }
        for (SchemaNode child : group.children()) {
            if (child instanceof SchemaNode.GroupNode childGroup) {
                collectShreddedSiblingChecks(childGroup, variant, layers, projectedSchema, checks);
            }
        }
    }

    /// The dotted path of `node`, a child of `group` or the child of its first child (a list's
    /// element below its repeated group, a map's key or value below its `key_value` group).
    private static String childPath(String groupPath, SchemaNode.GroupNode group, SchemaNode node) {
        for (SchemaNode child : group.children()) {
            if (child == node) {
                return groupPath + "." + node.name();
            }
        }
        return groupPath + "." + group.children().get(0).name() + "." + node.name();
    }

    private static FieldDesc buildDesc(SchemaNode node, String path, NestedLevelComputer.Layers[] layers,
                                       ProjectedSchema projectedSchema) {
        return switch (node) {
            case SchemaNode.PrimitiveNode prim -> {
                int projCol = projectedSchema.toProjectedIndex(prim.columnIndex());
                yield new FieldDesc.Primitive(projCol, prim);
            }
            case SchemaNode.GroupNode group -> {
                if (group.isVariant()) {
                    yield buildVariantDesc(group, layers, projectedSchema);
                }
                else if (group.isList()) {
                    yield buildListDesc(group, path, layers, projectedSchema);
                }
                else if (group.isMap()) {
                    yield buildMapDesc(group, path, layers, projectedSchema);
                }
                else {
                    yield buildStructDesc(group, path, layers, projectedSchema);
                }
            }
        };
    }

    static FieldDesc.Variant buildVariantDesc(SchemaNode.GroupNode group, NestedLevelComputer.Layers[] layers,
                                              ProjectedSchema projectedSchema) {
        SchemaNode.PrimitiveNode metadataNode = (SchemaNode.PrimitiveNode) group.children().get(0);
        int metadataCol = projectedSchema.toProjectedIndex(metadataNode.columnIndex());
        ShredLevel root = ShredLevel.build(group, projectedSchema);
        List<String> metadataPath = projectedSchema.getOriginalSchema()
                .getColumn(metadataNode.columnIndex()).fieldPath().elements();
        String path = String.join(".", metadataPath.subList(0, metadataPath.size() - 1));
        int witness = metadataCol >= 0 ? metadataCol : root.valueCol();
        return new FieldDesc.Variant(group, metadataCol, structLayer(group, witness, layers, projectedSchema), root,
                path);
    }

    static FieldDesc.Struct buildStructDesc(SchemaNode.GroupNode group, String path,
                                            NestedLevelComputer.Layers[] layers,
                                            ProjectedSchema projectedSchema) {
        // Children sit at the position the projection requested them in
        List<SchemaNode> projectedChildren = projectedSchema.projectedChildren(group);
        String[] names = new String[projectedChildren.size()];
        FieldDesc[] children = new FieldDesc[projectedChildren.size()];
        for (int idx = 0; idx < children.length; idx++) {
            SchemaNode child = projectedChildren.get(idx);
            children[idx] = child.repetitionType() == RepetitionType.REPEATED
                    ? buildBareRepeatedListDesc(child, path + "." + child.name(), layers, projectedSchema)
                    : buildDescForChild(child, path + "." + child.name(), layers, projectedSchema);
            names[idx] = child.name();
        }
        // The first primitive child in schema order, independent of the request order
        int firstPrimitiveCol = -1;
        for (SchemaNode child : group.children()) {
            if (child instanceof SchemaNode.PrimitiveNode prim && child.repetitionType() != RepetitionType.REPEATED) {
                int projCol = projectedSchema.toProjectedIndex(prim.columnIndex());
                if (projCol >= 0) {
                    firstPrimitiveCol = projCol;
                    break;
                }
            }
        }
        int firstLeafProjCol = firstPrimitiveCol >= 0
                ? firstPrimitiveCol
                : findFirstLeafProjCol(group, projectedSchema);
        long[] leafSlots = new long[children.length];
        for (int idx = 0; idx < children.length; idx++) {
            leafSlots[idx] = children[idx] instanceof FieldDesc.Primitive primitive
                    ? (long) LogicalAccessorKind.objectReads(primitive.schema()) << 32 | primitive.projectedCol()
                    : -1L;
        }
        return new FieldDesc.Struct(group, new InternedNameMap(names), children, firstLeafProjCol,
                structLayer(group, firstLeafProjCol, layers, projectedSchema), leafSlots, path);
    }

    static FieldDesc.ListOf buildListDesc(SchemaNode.GroupNode listGroup, String path,
                                          NestedLevelComputer.Layers[] layers,
                                          ProjectedSchema projectedSchema) {
        SchemaNode elementSchema = listGroup.getListElement();
        if (elementSchema == null) {
            throw new ParquetReadException("LIST group '" + listGroup.name()
                    + "' holds no repeated field, so its rows have no elements to read");
        }

        int[] range = new int[] { Integer.MAX_VALUE, -1 };
        collectLeafRange(elementSchema, projectedSchema, range);
        int firstProjCol = range[0];
        int lastProjCol = range[1];
        int leafCount = (firstProjCol <= lastProjCol) ? (lastProjCol - firstProjCol + 1) : 0;
        if (leafCount == 0) {
            // A list's elements are counted from the levels of its columns
            throw new ParquetReadException("LIST group '" + listGroup.name()
                    + "' holds no column, so its rows have no elements to read");
        }

        // Pre-build element descriptor for nested types
        FieldDesc elementDesc = null;
        if (elementSchema instanceof SchemaNode.GroupNode group) {
            elementDesc = buildDescForChild(elementSchema, childPath(path, listGroup, elementSchema), layers,
                    projectedSchema);
        }

        int layer = layerOf(firstProjCol, LayerKind.REPEATED, listGroup.maxDefinitionLevel(), layers,
                projectedSchema);
        return new FieldDesc.ListOf(listGroup, listGroup, elementSchema, firstProjCol, leafCount, layer,
                elementDesc, objectReadsOf(elementSchema), path);
    }

    /// Builds a list descriptor for a `REPEATED` field outside `LIST`/`MAP`
    /// scaffolding. Per the Parquet format spec, a repeated field that is neither
    /// contained by a `LIST`/`MAP`-annotated group nor itself `LIST`/`MAP`-annotated
    /// is a required list of required elements whose element type is the type of
    /// the field (see
    /// [Nested Types](https://parquet.apache.org/docs/file-format/types/logicaltypes/#nested-types)).
    /// The field is wrapped in a synthetic required `LIST` group and surfaced
    /// through the same machinery as an explicitly annotated list. The element is
    /// the field itself — a repeated primitive yields list-of-scalar, a repeated
    /// group list-of-struct, or list-of-map where the group reads as a legacy `MAP`
    /// — and is never unwrapped the way the
    /// `LIST`-annotated backward-compatibility rules in
    /// [SchemaNode.GroupNode#getListElement()] unwrap a single-field repeated group.
    ///
    /// Returns `null` when no leaf under `node` is part of the projection, so a
    /// caller can treat it the same as [#buildDescForChild] for projection filtering.
    static FieldDesc.ListOf buildBareRepeatedListDesc(SchemaNode node, String path,
                                                      NestedLevelComputer.Layers[] layers,
                                                      ProjectedSchema projectedSchema) {
        if (!isChildProjected(node, projectedSchema)) {
            return null;
        }
        SchemaNode.GroupNode listGroup = syntheticListWrapper(node);

        int[] range = new int[] { Integer.MAX_VALUE, -1 };
        collectLeafRange(node, projectedSchema, range);
        int firstProjCol = range[0];
        int lastProjCol = range[1];
        int leafCount = (firstProjCol <= lastProjCol) ? (lastProjCol - firstProjCol + 1) : 0;

        // A group that reads as a MAP (a legacy MAP inferred from a sole MAP_KEY_VALUE
        // child) is a list of maps; any other group, its annotation dropped at footer
        // read (BareRepeatedGroups), a list of structs.
        FieldDesc elementDesc = null;
        if (node instanceof SchemaNode.GroupNode group) {
            elementDesc = group.isMap()
                    ? buildMapDesc(group, path, layers, projectedSchema)
                    : buildStructDesc(group, path, layers, projectedSchema);
        }

        // A repeated field outside LIST or MAP scaffolding is a layer at the level outside it,
        // which is present wherever its parent is
        int layer = layerOf(firstProjCol, LayerKind.REPEATED, listGroup.maxDefinitionLevel(), layers,
                projectedSchema);
        return new FieldDesc.ListOf(node, listGroup, node, firstProjCol, leafCount, layer, elementDesc,
                objectReadsOf(node), path);
    }

    /// Synthesizes the required `LIST`-annotated container wrapping an
    /// unannotated `REPEATED` field. Its definition/repetition levels are one
    /// below the field's own (the levels outside the list), leaving the field as
    /// the list element.
    private static SchemaNode.GroupNode syntheticListWrapper(SchemaNode node) {
        return new SchemaNode.GroupNode(
                node.name(),
                RepetitionType.REQUIRED,
                ConvertedType.LIST,
                null,
                List.of(node),
                node.maxDefinitionLevel() - 1,
                node.maxRepetitionLevel() - 1,
                null);
    }

    /// The object accessors that read `node` ([LogicalAccessorKind#objectReads]), `0` for a group or none.
    private static int objectReadsOf(SchemaNode node) {
        return node instanceof SchemaNode.PrimitiveNode leaf ? LogicalAccessorKind.objectReads(leaf) : 0;
    }

    static FieldDesc.MapOf buildMapDesc(SchemaNode.GroupNode mapGroup, String path,
                                        NestedLevelComputer.Layers[] layers,
                                        ProjectedSchema projectedSchema) {
        if (mapGroup.getMapKey() == null) {
            throw new ParquetReadException("MAP group '" + mapGroup.name()
                    + "' holds no repeated group with a key, so its rows have no entries to read");
        }
        SchemaNode keyNode = mapGroup.getMapKey();
        if (!holdsColumn(keyNode)) {
            // A map's entries are counted from the levels of its key's column
            throw new ParquetReadException("MAP group '" + mapGroup.name()
                    + "' holds no column in its key, so its rows have no entries to read");
        }
        SchemaNode valueNode = mapGroup.getMapValue();

        int keyProjCol = findFirstLeafProjCol(keyNode, projectedSchema);
        int valueProjCol = (valueNode != null) ? findFirstLeafProjCol(valueNode, projectedSchema) : -1;

        // Pre-build key and value descriptors for nested types
        FieldDesc keyDesc = null;
        if (keyNode instanceof SchemaNode.GroupNode) {
            keyDesc = buildDescForChild(keyNode, childPath(path, mapGroup, keyNode), layers, projectedSchema);
        }
        FieldDesc valueDesc = null;
        if (valueNode instanceof SchemaNode.GroupNode) {
            valueDesc = buildDescForChild(valueNode, childPath(path, mapGroup, valueNode), layers, projectedSchema);
        }

        int layer = keyProjCol < 0 ? -1
                : layerOf(keyProjCol, LayerKind.REPEATED, mapGroup.maxDefinitionLevel(), layers, projectedSchema);
        // A value the projection left out answers no accessor, so each refuses it ahead of its null test
        return new FieldDesc.MapOf(mapGroup, keyNode, valueNode, keyProjCol, valueProjCol, layer, keyDesc, valueDesc,
                valueProjCol < 0 ? 0 : objectReadsOf(valueNode), path);
    }

    private static FieldDesc buildDescForChild(SchemaNode node, String path, NestedLevelComputer.Layers[] layers,
                                               ProjectedSchema projectedSchema) {
        return switch (node) {
            case SchemaNode.PrimitiveNode prim -> {
                int projCol = projectedSchema.toProjectedIndex(prim.columnIndex());
                if (projCol < 0) {
                    yield null;
                }
                yield new FieldDesc.Primitive(projCol, prim);
            }
            case SchemaNode.GroupNode group -> {
                if (!isChildProjected(group, projectedSchema)) {
                    yield null;
                }
                if (group.isVariant()) {
                    yield buildVariantDesc(group, layers, projectedSchema);
                }
                else if (group.isList()) {
                    yield buildListDesc(group, path, layers, projectedSchema);
                }
                else if (group.isMap()) {
                    yield buildMapDesc(group, path, layers, projectedSchema);
                }
                else {
                    yield buildStructDesc(group, path, layers, projectedSchema);
                }
            }
        };
    }

    /// The `STRUCT` layer `group` contributes among the layers of projected column `witness`, or
    /// `-1` for a group that contributes none (a required or repeated one) or has no projected
    /// column to read it from.
    private static int structLayer(SchemaNode.GroupNode group, int witness, NestedLevelComputer.Layers[] layers,
                                   ProjectedSchema projectedSchema) {
        if (witness < 0 || group.repetitionType() != RepetitionType.OPTIONAL) {
            return -1;
        }
        return layerOf(witness, LayerKind.STRUCT, group.maxDefinitionLevel(), layers, projectedSchema);
    }

    /// The layer of `kind` at definition level `threshold` among the layers of projected column
    /// `projCol`.
    private static int layerOf(int projCol, LayerKind kind, int threshold, NestedLevelComputer.Layers[] layers,
                               ProjectedSchema projectedSchema) {
        return layers[projectedSchema.toOriginalIndex(projCol)].indexOf(kind, threshold);
    }

    private static boolean isChildProjected(SchemaNode node, ProjectedSchema projectedSchema) {
        return switch (node) {
            case SchemaNode.PrimitiveNode prim -> projectedSchema.toProjectedIndex(prim.columnIndex()) >= 0;
            case SchemaNode.GroupNode group -> {
                for (SchemaNode child : group.children()) {
                    if (isChildProjected(child, projectedSchema)) {
                        yield true;
                    }
                }
                yield false;
            }
        };
    }

    private static void collectLeafRange(SchemaNode node, ProjectedSchema projectedSchema, int[] range) {
        switch (node) {
            case SchemaNode.PrimitiveNode prim -> {
                int projCol = projectedSchema.toProjectedIndex(prim.columnIndex());
                if (projCol >= 0) {
                    range[0] = Math.min(range[0], projCol);
                    range[1] = Math.max(range[1], projCol);
                }
            }
            case SchemaNode.GroupNode group -> {
                for (SchemaNode child : group.children()) {
                    collectLeafRange(child, projectedSchema, range);
                }
            }
        }
    }

    private static boolean holdsColumn(SchemaNode node) {
        return switch (node) {
            case SchemaNode.PrimitiveNode prim -> true;
            case SchemaNode.GroupNode group -> group.children().stream().anyMatch(TopLevelFieldMap::holdsColumn);
        };
    }

    private static int findFirstLeafProjCol(SchemaNode node, ProjectedSchema projectedSchema) {
        return switch (node) {
            case SchemaNode.PrimitiveNode prim -> projectedSchema.toProjectedIndex(prim.columnIndex());
            case SchemaNode.GroupNode group -> {
                for (SchemaNode child : group.children()) {
                    int result = findFirstLeafProjCol(child, projectedSchema);
                    if (result >= 0) {
                        yield result;
                    }
                }
                yield -1;
            }
        };
    }
}
