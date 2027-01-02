/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.schema;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.Consumer;

import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.FileReferences;
import dev.hardwood.internal.schema.FiniteVectors;
import dev.hardwood.internal.schema.LeafAnnotation;
import dev.hardwood.internal.schema.LogicalTypeAnnotations;
import dev.hardwood.internal.schema.LogicalTypeValidator;
import dev.hardwood.internal.schema.UnreadableAnnotations;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.internal.util.StringToIntMap;
import dev.hardwood.metadata.ConvertedType;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;

/// Root schema container representing the complete Parquet schema.
/// Supports both flat schemas and nested structures (structs, lists, maps).
///
/// @see <a href="https://parquet.apache.org/docs/file-format/">File Format</a>
/// @see <a href="https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift">parquet.thrift</a>
public class FileSchema {

    /// Marks a dot-separated path in `columnPathToIndex` that more than one column joins to, and a
    /// name in `fieldIndexByName` that more than one top-level field has.
    private static final int AMBIGUOUS_PATH = -2;

    private final String name;
    private final List<ColumnSchema> columns;
    private final StringToIntMap columnPathToIndex;
    private final SchemaNode.GroupNode rootNode;
    /// Top-level field name -> index among the root's children, [#AMBIGUOUS_PATH] for a name
    /// more than one has; built on the first [#getField(String)]
    private final Lazy<StringToIntMap> fieldIndexByName;

    private FileSchema(String name, List<ColumnSchema> columns, SchemaNode.GroupNode rootNode) {
        this.name = name;
        this.columns = columns;
        this.rootNode = rootNode;
        this.fieldIndexByName = Lazy.of(() -> indexFieldNames(rootNode));

        // Pre-compute field path -> index mapping for O(1) lookup.
        // Uses the dot-separated field path (e.g. "address.zip") as key, which tells apart
        // nested columns sharing a leaf name. Field names containing dots can still make two
        // fields' paths join to the same key (a flat "a.b" and "b" nested in "a"); a column's
        // key shared with another column or with a group is marked ambiguous.
        List<String> groupPaths = new ArrayList<>();
        collectGroupPaths(rootNode, "", groupPaths);
        this.columnPathToIndex = new StringToIntMap(columns.size());
        for (int i = 0; i < columns.size(); i++) {
            String path = columns.get(i).fieldPath().toString();
            columnPathToIndex.put(path, columnPathToIndex.containsKey(path) ? AMBIGUOUS_PATH : i);
        }
        for (String path : groupPaths) {
            if (columnPathToIndex.containsKey(path)) {
                columnPathToIndex.put(path, AMBIGUOUS_PATH);
            }
        }
    }

    /// Adds the dot-separated path of every group below `group` to `paths`.
    private static void collectGroupPaths(SchemaNode.GroupNode group, String prefix, List<String> paths) {
        for (SchemaNode child : group.children()) {
            if (child instanceof SchemaNode.GroupNode childGroup) {
                String path = prefix.isEmpty() ? childGroup.name() : prefix + "." + childGroup.name();
                paths.add(path);
                collectGroupPaths(childGroup, path, paths);
            }
        }
    }

    /// Returns the schema name (typically "schema" or "message").
    public String getName() {
        return name;
    }

    /// Returns an unmodifiable list of all leaf columns in schema order.
    public List<ColumnSchema> getColumns() {
        return columns;
    }

    /// Returns the column at the given zero-based index.
    ///
    /// @param index zero-based column index
    public ColumnSchema getColumn(int index) {
        return columns.get(index);
    }

    /// Returns the column with the given name or dot-separated path.
    ///
    /// For flat schemas, the name is the column name (e.g. `"passenger_count"`).
    /// For nested schemas, use the dot-separated field path (e.g. `"address.zip"`)
    /// to avoid ambiguity when multiple nested columns share a leaf name.
    ///
    /// A field name may contain dots itself (e.g. `"sepal.length"`). When the paths of
    /// two fields join to the same dot-separated name, the name is ambiguous; use
    /// [#getColumn(FieldPath)] or [#getColumn(int)] for such a column.
    ///
    /// @param name column name or dot-separated field path
    /// @throws IllegalArgumentException if no column with the given name exists, or the name
    ///         is the path of more than one column
    public ColumnSchema getColumn(String name) {
        int index = columnPathToIndex.get(name);
        if (index == AMBIGUOUS_PATH) {
            throw new IllegalArgumentException("Column name '" + name
                    + "' is ambiguous: it is the dot-separated path of more than one field in the schema");
        }
        if (index < 0) {
            throw new IllegalArgumentException("Column not found: " + name);
        }
        return columns.get(index);
    }

    /// Returns the column with the given field path.
    ///
    /// Sibling fields may share a name, so two columns may share a path; use
    /// [#getColumn(int)] for such a column.
    ///
    /// @param fieldPath path from schema root to leaf column
    /// @throws IllegalArgumentException if no column with the given path exists, or more than one
    ///         column has it
    public ColumnSchema getColumn(FieldPath fieldPath) {
        int index = columnPathToIndex.get(fieldPath.toString());
        if (index >= 0 && columns.get(index).fieldPath().equals(fieldPath)) {
            return columns.get(index);
        }
        ColumnSchema match = null;
        if (index == AMBIGUOUS_PATH) {
            for (ColumnSchema column : columns) {
                if (column.fieldPath().equals(fieldPath)) {
                    if (match != null) {
                        throw new IllegalArgumentException("Column path '" + fieldPath
                                + "' is ambiguous: it is the path of more than one column in the schema");
                    }
                    match = column;
                }
            }
        }
        if (match == null) {
            throw new IllegalArgumentException("Column not found: " + fieldPath);
        }
        return match;
    }

    /// Returns the total number of leaf columns in this schema.
    public int getColumnCount() {
        return columns.size();
    }

    /// Returns the hierarchical schema tree representation.
    public SchemaNode.GroupNode getRootNode() {
        return rootNode;
    }

    /// Finds a top-level field by name in the schema tree.
    ///
    /// Sibling fields may share a name; use [#getRootNode()] and its children for such a field.
    ///
    /// @throws IllegalArgumentException if no top-level field has the name, or more than one has it
    public SchemaNode getField(String name) {
        int index = fieldIndexByName.get().get(name);
        if (index == AMBIGUOUS_PATH) {
            throw new IllegalArgumentException("Field name '" + name
                    + "' is ambiguous: more than one top-level field has it");
        }
        if (index < 0) {
            throw new IllegalArgumentException("Field not found: " + name);
        }
        return rootNode.children().get(index);
    }

    private static StringToIntMap indexFieldNames(SchemaNode.GroupNode rootNode) {
        List<SchemaNode> children = rootNode.children();
        StringToIntMap byName = new StringToIntMap(children.size());
        for (int i = 0; i < children.size(); i++) {
            String name = children.get(i).name();
            byName.put(name, byName.containsKey(name) ? AMBIGUOUS_PATH : i);
        }
        return byName;
    }

    /// Returns true if this schema supports direct columnar access.
    /// For such schemas, enabling direct columnar access without record assembly.
    ///
    /// A schema supports columnar access if all top-level fields are primitives
    /// (no nested structs, lists, or maps) and no columns have repetition.
    public boolean isFlatSchema() {
        // Check that all top-level fields are primitives (no nested structs)
        for (SchemaNode child : rootNode.children()) {
            if (child instanceof SchemaNode.GroupNode) {
                return false;
            }
        }
        // Also check repetition levels
        for (ColumnSchema col : columns) {
            if (col.maxRepetitionLevel() > 0) {
                return false;
            }
        }
        return true;
    }

    /// Creates a builder for constructing a schema, flat or nested, programmatically, for use
    /// with the writer.
    ///
    /// @param name the schema (message) name, conventionally `"schema"`
    /// @throws NullPointerException if `name` is `null`
    public static Builder builder(String name) {
        return new Builder(name);
    }

    /// Creates a builder whose root fields `fields` declares on a [StructBuilder], the type a
    /// nested `struct` is declared on, so code that converts another schema model declares the
    /// root and every struct with the same method. More fields can be added to the returned
    /// builder before [Builder#build()].
    ///
    /// ```java
    /// FileSchema schema = FileSchema.builder("schema", root -> addFields(root, source.fields()))
    ///         .build();
    /// ```
    ///
    /// @param name the schema (message) name, conventionally `"schema"`
    /// @param fields declares the root's fields
    /// @throws IllegalArgumentException if `fields` declares an invalid field
    /// @throws NullPointerException if `name` or `fields` is `null`
    public static Builder builder(String name, Consumer<StructBuilder> fields) {
        Builder builder = new Builder(name);
        if (fields == null) {
            throw new NullPointerException("The fields lambda of schema " + name + " must not be null");
        }
        fields.accept(builder.content);
        return builder;
    }

    /// Reconstructs a schema from the depth-first [SchemaElement] list a footer carries: the root,
    /// then each group followed by as many descendants as its `numChildren` counts. An element
    /// without a repetition is read as `REQUIRED` at the root and `OPTIONAL` elsewhere.
    ///
    /// @throws IllegalArgumentException if the list is empty, its root is not a group, its child
    ///         counts do not describe exactly the elements it holds, a primitive declares
    ///         children, or an element carries an annotation its field cannot carry, such as
    ///         `STRING` on an `INT32`, `UUID` on a `FIXED_LEN_BYTE_ARRAY` of other than 16
    ///         bytes, or `FILE` on a group with a child the format does not define
    public static FileSchema fromSchemaElements(List<SchemaElement> elements) {
        if (elements.isEmpty()) {
            throw new IllegalArgumentException("Schema elements list is empty");
        }

        SchemaElement root = elements.get(0);
        if (root.isPrimitive()) {
            throw new IllegalArgumentException("Root schema element must be a group");
        }

        // Build hierarchical tree and flat column list simultaneously
        List<ColumnSchema> columns = new ArrayList<>();
        int[] columnIndex = { 0 }; // Mutable counter for column indexing

        // Shared read position into the flat element list; start past the root at index 0.
        int[] cursor = { 1 };
        List<SchemaNode> rootChildren = buildChildren(elements, cursor, root.numChildren() != null ? root.numChildren() : 0,
                0, 0, root.name(), List.of(), columns, columnIndex);
        if (cursor[0] != elements.size()) {
            throw new IllegalArgumentException("The schema elements hold " + (elements.size() - cursor[0])
                    + " element(s) past the root's last descendant, from '" + elements.get(cursor[0]).name() + "' on");
        }

        String rootName = root.name().intern();
        SchemaNode.GroupNode rootNode = new SchemaNode.GroupNode(
                rootName,
                root.repetitionType() != null ? root.repetitionType() : RepetitionType.REQUIRED,
                root.convertedType(),
                root.logicalType(),
                rootChildren,
                0, // Root has def level 0
                0, // Root has rep level 0
                root.fieldId());

        return new FileSchema(rootName, columns, rootNode);
    }

    /// Build children nodes from schema elements.
    ///
    /// @param groupName the dotted path of the group whose children these are, or the root's name
    private static List<SchemaNode> buildChildren(
                                                  List<SchemaElement> elements,
                                                  int[] cursor,
                                                  int numChildren,
                                                  int parentDefLevel,
                                                  int parentRepLevel,
                                                  String groupName,
                                                  List<String> parentPath,
                                                  List<ColumnSchema> columns,
                                                  int[] columnIndex) {

        List<SchemaNode> children = new ArrayList<>();

        for (int i = 0; i < numChildren; i++) {
            if (cursor[0] == elements.size()) {
                throw new IllegalArgumentException("Group '" + groupName + "' declares " + numChildren
                        + " children, but the schema elements end after " + i);
            }
            SchemaElement element = elements.get(cursor[0]);
            // Interned, as every name of the schema is: a reader resolves a name per row through
            // a map of interned names, which a name taken from the schema then hits by reference.
            String name = element.name().intern();
            RepetitionType repType = element.repetitionType() != null ? element.repetitionType() : RepetitionType.OPTIONAL;

            // Calculate levels for this node
            int defLevel = parentDefLevel + (repType != RepetitionType.REQUIRED ? 1 : 0);
            int repLevel = parentRepLevel + (repType == RepetitionType.REPEATED ? 1 : 0);

            // Build path for this node
            List<String> currentPath = new ArrayList<>(parentPath.size() + 1);
            currentPath.addAll(parentPath);
            currentPath.add(name);

            String fault = UnreadableAnnotations.fault(elements, cursor[0]);
            if (fault != null) {
                throw new IllegalArgumentException("Schema element '" + String.join(".", currentPath) + "': " + fault
                        + "; a schema carries no annotation its field cannot carry");
            }
            if (element.isPrimitive()) {
                if (element.numChildren() != null && element.numChildren() > 0) {
                    throw new IllegalArgumentException("Primitive element '" + String.join(".", currentPath)
                            + "' declares " + element.numChildren() + " children");
                }
                // Primitive node - represents an actual column
                int colIdx = columnIndex[0]++;
                ColumnSchema column = new ColumnSchema(
                        new FieldPath(List.copyOf(currentPath)),
                        element.type(),
                        repType,
                        element.typeLength(),
                        colIdx,
                        defLevel,
                        repLevel,
                        LeafAnnotation.effective(element),
                        element.fieldId());
                columns.add(column);
                children.add(new SchemaNode.PrimitiveNode(column));

                cursor[0]++;
            }
            else {
                // Group node - recurse into children
                int groupNumChildren = element.numChildren() != null ? element.numChildren() : 0;
                cursor[0]++; // Consume the group header; cursor now points at its first child

                List<SchemaNode> groupChildren = buildChildren(
                        elements,
                        cursor,
                        groupNumChildren,
                        defLevel,
                        repLevel,
                        String.join(".", currentPath),
                        currentPath,
                        columns,
                        columnIndex);

                SchemaNode.GroupNode groupNode = new SchemaNode.GroupNode(
                        name,
                        repType,
                        element.convertedType(),
                        effectiveGroupLogicalType(element, repType, groupChildren),
                        groupChildren,
                        defLevel,
                        repLevel,
                        element.fieldId());
                children.add(groupNode);
            }
        }

        return children;
    }

    /// Guards the read-side leniency against a schema the caller declared.
    ///
    /// [#fromSchemaElements] refuses an annotation the column's physical type cannot carry,
    /// and [LogicalTypeValidator] already refuses every such pairing when the leaf is declared,
    /// so reaching this means the writer's rule and the reader's have drifted apart rather than
    /// that the caller did anything wrong. Checked first, so the drift reads as such.
    private static void requireNoAnnotationDropped(List<SchemaElement> elements) {
        for (SchemaElement element : elements) {
            if (!element.isPrimitive()) {
                continue;
            }
            String fault = LeafAnnotation.dropFault(element);
            if (fault != null) {
                throw new IllegalStateException("Column '" + element.name() + "': " + fault
                        + ". A declared schema must not carry an annotation the reader drops.");
            }
        }
    }

    /// Resolve the effective logical type of a group element. The modern
    /// `logicalType()` wins when present. Otherwise, recognise the two legacy MAP
    /// encodings that carry the `MAP_KEY_VALUE` converted type and no `MAP`
    /// annotation: on the inner repeated `key_value` group under an unannotated
    /// outer group, as older parquet-mr / Hive / Impala writers emit, and on the
    /// outer group itself, which the format says to handle as a `MAP`-annotated
    /// group where no `MAP` group contains it. Surfacing either as a
    /// [LogicalType.MapType] lets the rest of the reader treat it identically to a
    /// MAP-annotated group.
    ///
    /// The outer form is recognised only on a group of a map's shape, a required
    /// or optional group whose only child is a repeated group: a repeated group
    /// annotated `MAP_KEY_VALUE` is either the `key_value` group of a map or, outside
    /// one, has lost the annotation to `BareRepeatedGroups`, and a group of any other
    /// shape reads as the struct it is in structure.
    ///
    /// @see <a href="https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#maps">Parquet LogicalTypes – Maps backward-compatibility rules</a>
    private static LogicalType effectiveGroupLogicalType(SchemaElement element, RepetitionType repetition,
                                                         List<SchemaNode> children) {
        if (element.logicalType() != null) {
            return element.logicalType();
        }
        if (hasMapKeyValueChild(children)
                || isMapKeyValueOuterGroup(element.convertedType(), repetition, children)) {
            return LogicalType.map();
        }
        return null;
    }

    /// Returns true if `children` is a single REPEATED group annotated with the
    /// legacy `MAP_KEY_VALUE` converted type, the hallmark of the legacy MAP
    /// encoding.
    private static boolean hasMapKeyValueChild(List<SchemaNode> children) {
        return children.size() == 1
                && children.get(0) instanceof SchemaNode.GroupNode child
                && child.repetitionType() == RepetitionType.REPEATED
                && child.convertedType() == ConvertedType.MAP_KEY_VALUE;
    }

    /// Returns true if a group annotated `converted` is the outer group of a legacy MAP that
    /// carries `MAP_KEY_VALUE` itself: required or optional, its only child a REPEATED group.
    private static boolean isMapKeyValueOuterGroup(ConvertedType converted, RepetitionType repetition,
                                                   List<SchemaNode> children) {
        return converted == ConvertedType.MAP_KEY_VALUE
                && repetition != RepetitionType.REPEATED
                && children.size() == 1
                && children.get(0) instanceof SchemaNode.GroupNode child
                && child.repetitionType() == RepetitionType.REPEATED;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("message ").append(name).append(" {\n");
        for (SchemaNode child : rootNode.children()) {
            appendNode(sb, child, 1);
        }
        sb.append("}");
        return sb.toString();
    }

    private void appendNode(StringBuilder sb, SchemaNode node, int indent) {
        String prefix = "  ".repeat(indent);
        switch (node) {
            case SchemaNode.GroupNode group -> {
                sb.append(prefix);
                sb.append(group.repetitionType().name().toLowerCase(Locale.ROOT));
                sb.append(" group ").append(group.name());
                if (group.logicalType() != null) {
                    sb.append(" (").append(group.logicalType()).append(")");
                }
                else if (group.convertedType() != null) {
                    sb.append(" (").append(group.convertedType()).append(")");
                }
                appendFieldId(sb, group.fieldId());
                sb.append(" {\n");
                for (SchemaNode child : group.children()) {
                    appendNode(sb, child, indent + 1);
                }
                sb.append(prefix).append("}\n");
            }
            case SchemaNode.PrimitiveNode prim -> {
                sb.append(prefix);
                sb.append(prim.repetitionType().name().toLowerCase(Locale.ROOT));
                sb.append(" ").append(prim.type().name().toLowerCase(Locale.ROOT));
                sb.append(" ").append(prim.name());
                if (prim.logicalType() != null) {
                    sb.append(" (").append(prim.logicalType()).append(")");
                }
                appendFieldId(sb, prim.fieldId());
                sb.append(";\n");
            }
        }
    }

    private static void appendFieldId(StringBuilder sb, Integer fieldId) {
        if (fieldId != null) {
            sb.append(" = ").append(fieldId);
        }
    }

    /// Builder for constructing a [FileSchema] programmatically.
    ///
    /// Fields are added as top-level primitive leaves ([#primitive]), nested `struct`
    /// groups ([#struct]), `LIST` groups ([#list]), or `MAP` groups ([#map]). The `LIST`
    /// and `MAP` groups emit the canonical 3-level and 2-level physical layouts.
    ///
    /// Every method of this builder and of the builders its lambdas receive throws
    /// `IllegalArgumentException` for a `null` argument, and for a field name that is empty or
    /// already declared among the same group's fields. Error messages name a nested field by its
    /// dotted path, a list element as `<list>.list.element` and a map value as
    /// `<map>.key_value.value`.
    ///
    /// The name, type and repetition of a primitive leaf are positional. An unannotated leaf is
    /// declared by its physical type, an annotated one by its annotation, which implies the
    /// physical type. The optional attributes are set in a lambda: type length and field id in a
    /// [PrimitiveBuilder], and for an annotated leaf also another physical type the annotation
    /// is legal on, in an [AnnotatedPrimitiveBuilder]:
    ///
    /// ```java
    /// FileSchema schema = FileSchema.builder("schema")
    ///         .primitive("id", LogicalType.uuid(), RepetitionType.REQUIRED, col -> col.fieldId(1))
    ///         .primitive("name", LogicalType.string(), RepetitionType.OPTIONAL)
    ///         .primitive("count", PhysicalType.INT64, RepetitionType.REQUIRED)
    ///         .build();
    /// ```
    public static final class Builder {

        private final String name;
        private final StructBuilder content;

        private Builder(String name) {
            if (name == null) {
                throw new NullPointerException("The schema name must not be null");
            }
            this.name = name;
            this.content = new StructBuilder("", "schema " + name);
        }

        /// Append an unannotated primitive column without optional attributes.
        ///
        /// @param columnName the column name
        /// @param type the physical type
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, or `type` is `FIXED_LEN_BYTE_ARRAY` (which needs a type length)
        /// @throws NullPointerException if an argument is `null`
        public Builder primitive(String columnName, PhysicalType type, RepetitionType repetition) {
            content.primitive(columnName, type, repetition);
            return this;
        }

        /// Append an unannotated primitive column whose type length and field id are set by
        /// `column`.
        ///
        /// @param columnName the column name
        /// @param type the physical type
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @param column sets the column's type length and field id
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, a type length is set on a type other than `FIXED_LEN_BYTE_ARRAY`
        ///         or is not positive, or `type` is `FIXED_LEN_BYTE_ARRAY` with no type length
        /// @throws NullPointerException if an argument is `null`
        public Builder primitive(String columnName, PhysicalType type, RepetitionType repetition,
                                 Consumer<PrimitiveBuilder> column) {
            content.primitive(columnName, type, repetition, column);
            return this;
        }

        /// Append a primitive column annotated `logicalType`, of the physical type the annotation
        /// implies:
        ///
        /// | Annotation | Physical type |
        /// |---|---|
        /// | `STRING`, `ENUM`, `JSON`, `BSON`, `GEOMETRY`, `GEOGRAPHY` | `BYTE_ARRAY` |
        /// | `DATE`, `TIME` of `MILLIS`, `INT` of 8, 16 or 32 bits | `INT32` |
        /// | `TIME` of `MICROS` or `NANOS`, `INT` of 64 bits, `TIMESTAMP` | `INT64` |
        /// | `UUID`, `FLOAT16`, `INTERVAL` | `FIXED_LEN_BYTE_ARRAY` of 16, 2 and 12 bytes |
        /// | `DECIMAL` | `INT32` up to precision 9, `INT64` up to 18, beyond that the shortest `FIXED_LEN_BYTE_ARRAY` that holds the precision |
        ///
        /// `UNKNOWN` implies no physical type; declare it with
        /// [#primitive(String, LogicalType, RepetitionType, Consumer)] and
        /// [AnnotatedPrimitiveBuilder#physicalType].
        ///
        /// @param columnName the column name
        /// @param logicalType the annotation
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, `logicalType` is `UNKNOWN`, or `logicalType` annotates a group
        ///         (`LIST`, `MAP`, `VARIANT`, `FILE`), which its own verb declares
        /// @throws NullPointerException if an argument is `null`
        public Builder primitive(String columnName, LogicalType logicalType, RepetitionType repetition) {
            content.primitive(columnName, logicalType, repetition);
            return this;
        }

        /// Append a primitive column annotated `logicalType`, whose physical type, type length and
        /// field id are set by `column`. The physical type defaults to the one the annotation
        /// implies, as [#primitive(String, LogicalType, RepetitionType)] lists it.
        ///
        /// A `FIXED_LEN_BYTE_ARRAY` column without an [AnnotatedPrimitiveBuilder#typeLength] takes
        /// the length its annotation implies: 16 bytes for `UUID`, 12 for `INTERVAL` and
        /// `TIMESTAMP`, 2 for `FLOAT16`, and for `DECIMAL` the fewest bytes that hold its precision.
        ///
        /// @param columnName the column name
        /// @param logicalType the annotation
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @param column sets the column's physical type, type length and field id
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, `logicalType` annotates a group, the annotation is not legal on
        ///         the physical type or type length, `logicalType` is `UNKNOWN` and `column` sets
        ///         no physical type, or the type is `FIXED_LEN_BYTE_ARRAY` with no type length and
        ///         the annotation implies none
        /// @throws NullPointerException if an argument is `null`
        public Builder primitive(String columnName, LogicalType logicalType, RepetitionType repetition,
                                 Consumer<AnnotatedPrimitiveBuilder> column) {
            content.primitive(columnName, logicalType, repetition, column);
            return this;
        }

        /// Append a `struct` group whose fields are declared by `filler`.
        ///
        /// @param structName the group name
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @param filler declares the group's fields, and optionally its field id
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED` or the group has no fields
        /// @throws NullPointerException if an argument is `null`
        public Builder struct(String structName, RepetitionType repetition, Consumer<StructBuilder> filler) {
            content.struct(structName, repetition, filler);
            return this;
        }

        /// Append a `FILE` group, a reference to a range of bytes stored inline or in an external
        /// file. The group declares all six children the format defines, each `OPTIONAL`:
        /// `uri` and `content_type` and `checksum` (`BYTE_ARRAY` annotated `STRING`), `offset`
        /// and `size` (`INT64`), and `inline` (`BYTE_ARRAY`). A row writes it through
        /// [dev.hardwood.writer.StructBuilder#setFile(String, dev.hardwood.row.PqFile)].
        ///
        /// @param fileName the group name
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @throws IllegalArgumentException if the name is empty or already declared, or
        ///         `repetition` is `REPEATED`
        /// @throws NullPointerException if an argument is `null`
        public Builder file(String fileName, RepetitionType repetition) {
            content.file(fileName, repetition);
            return this;
        }

        /// Append a `FILE` group whose own attributes are set by `group`, as
        /// [#file(String, RepetitionType)] describes. The children of the group have no field id.
        ///
        /// @param fileName the group name
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @param group sets the group's field id
        /// @throws IllegalArgumentException if the name is empty or already declared, or
        ///         `repetition` is `REPEATED`
        /// @throws NullPointerException if an argument is `null`
        public Builder file(String fileName, RepetitionType repetition, Consumer<GroupBuilder> group) {
            content.file(fileName, repetition, group);
            return this;
        }

        /// Append a `VARIANT` column: a group annotated `VARIANT(1)` with two `BYTE_ARRAY` children,
        /// `metadata` and `value`, both `REQUIRED`. The writer produces unshredded Variants only.
        ///
        /// @param variantName the group name
        /// @param repetition `REQUIRED` or `OPTIONAL`
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`
        public Builder variant(String variantName, RepetitionType repetition) {
            content.variant(variantName, repetition);
            return this;
        }

        /// Append a `VARIANT` column whose own attributes are set by `group`, as
        /// [#variant(String, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `variantName` is `null`, empty or already declared,
        ///         an argument is `null`, or `repetition` is `REPEATED`
        public Builder variant(String variantName, RepetitionType repetition, Consumer<GroupBuilder> group) {
            content.variant(variantName, repetition, group);
            return this;
        }

        /// Append a `LIST` group whose element is declared by `element`.
        ///
        /// @param listName the list group name
        /// @param repetition `REQUIRED` or `OPTIONAL` (whether the list itself may be null)
        /// @param element declares the list's element
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED` or no element is declared
        /// @throws NullPointerException if an argument is `null`
        public Builder list(String listName, RepetitionType repetition, Consumer<ElementBuilder> element) {
            content.list(listName, repetition, element);
            return this;
        }

        /// Append a `LIST` group whose own attributes are set by `group` and whose element is
        /// declared by `element`.
        ///
        /// @param listName the list group name
        /// @param repetition `REQUIRED` or `OPTIONAL` (whether the list itself may be null)
        /// @param group sets the list group's field id
        /// @param element declares the list's element
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED` or no element is declared
        /// @throws NullPointerException if an argument is `null`
        public Builder list(String listName, RepetitionType repetition, Consumer<GroupBuilder> group,
                            Consumer<ElementBuilder> element) {
            content.list(listName, repetition, group, element);
            return this;
        }

        /// Append a `FINITE_VECTOR` group of `numElements` elements, a `LIST` whose every non-null
        /// value holds exactly that many. `element` declares the element on a
        /// [VectorElementBuilder]: a `REQUIRED` primitive named `element`, of a type the annotation
        /// admits: `BOOLEAN`, `FLOAT` or `DOUBLE` unannotated, `INT32` or `INT64` unannotated or
        /// annotated `INT` or `DECIMAL`, or `FIXED_LEN_BYTE_ARRAY` annotated `FLOAT16` or `DECIMAL`.
        ///
        /// @param vectorName the vector group name
        /// @param repetition `REQUIRED` or `OPTIONAL` (whether the vector itself may be null)
        /// @param numElements the number of elements of each non-null vector
        /// @param element declares the element
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, `numElements` is not positive, `element` declares no element, or
        ///         the element is not one the annotation admits
        /// @throws NullPointerException if an argument is `null`
        public Builder finiteVector(String vectorName, RepetitionType repetition, int numElements,
                                    Consumer<VectorElementBuilder> element) {
            content.finiteVector(vectorName, repetition, numElements, element);
            return this;
        }

        /// Append a `FINITE_VECTOR` group whose own attributes are set by `group`, as
        /// [#finiteVector(String, RepetitionType, int, Consumer)] describes.
        ///
        /// @param group sets the vector group's field id
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, `numElements` is not positive, `element` declares no element, or
        ///         the element is not one the annotation admits
        /// @throws NullPointerException if an argument is `null`
        public Builder finiteVector(String vectorName, RepetitionType repetition, int numElements,
                                    Consumer<GroupBuilder> group, Consumer<VectorElementBuilder> element) {
            content.finiteVector(vectorName, repetition, numElements, group, element);
            return this;
        }

        /// Append a `MAP` group whose key is declared by `key` on a [KeyBuilder] and whose value
        /// is declared by `value` like a list element. The key is `REQUIRED`; a primitive key is
        /// the usual case, and a `struct` or `LIST` key is legal too.
        ///
        /// @param mapName the map group name
        /// @param repetition `REQUIRED` or `OPTIONAL` (whether the map itself may be null)
        /// @param key declares the map's key
        /// @param value declares the map's value
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, or no key or no value is declared
        /// @throws NullPointerException if an argument is `null`
        public Builder map(String mapName, RepetitionType repetition, Consumer<KeyBuilder> key,
                           Consumer<ElementBuilder> value) {
            content.map(mapName, repetition, key, value);
            return this;
        }

        /// Append a `MAP` group whose own attributes are set by `group`, as
        /// [#map(String, RepetitionType, Consumer, Consumer)] describes.
        ///
        /// @param mapName the map group name
        /// @param repetition `REQUIRED` or `OPTIONAL` (whether the map itself may be null)
        /// @param group sets the map group's field id
        /// @param key declares the map's key
        /// @param value declares the map's value
        /// @throws IllegalArgumentException if the name is empty or already declared, `repetition`
        ///         is `REPEATED`, or no key or no value is declared
        /// @throws NullPointerException if an argument is `null`
        public Builder map(String mapName, RepetitionType repetition, Consumer<GroupBuilder> group,
                           Consumer<KeyBuilder> key, Consumer<ElementBuilder> value) {
            content.map(mapName, repetition, group, key, value);
            return this;
        }

        /// Build the schema.
        ///
        /// @throws UnsupportedOperationException if no fields were added; the writer does not
        ///         produce a schema with no columns
        public FileSchema build() {
            if (content.children.isEmpty()) {
                throw new UnsupportedOperationException("Schema must have at least one column");
            }
            List<SchemaElement> elements = new ArrayList<>();
            elements.add(SchemaElements.group(name, RepetitionType.REQUIRED, content.children.size()));
            flatten(content.children, elements);
            requireNoAnnotationDropped(elements);
            return fromSchemaElements(elements);
        }
    }

    /// Sets the optional attributes of an unannotated primitive leaf: a column, a list or vector
    /// element, or a map key or value. Each attribute can be set one time.
    public static final class PrimitiveBuilder {

        private final String columnName;
        private Integer typeLength;
        private Integer fieldId;

        private PrimitiveBuilder(String columnName) {
            this.columnName = columnName;
        }

        /// Set the fixed byte length of a `FIXED_LEN_BYTE_ARRAY` leaf, which it requires.
        ///
        /// @throws IllegalArgumentException if the type length is already set. The leaf
        ///         declaration rejects a length that is not positive, or a length on a leaf
        ///         that is not `FIXED_LEN_BYTE_ARRAY`.
        public PrimitiveBuilder typeLength(int typeLength) {
            requireUnset(this.typeLength, "type length", columnName);
            this.typeLength = typeLength;
            return this;
        }

        /// Set the field id (`field_id` in `parquet.thrift`).
        ///
        /// @throws IllegalArgumentException if the field id is already set
        public PrimitiveBuilder fieldId(int fieldId) {
            requireUnset(this.fieldId, "field id", columnName);
            this.fieldId = fieldId;
            return this;
        }
    }

    /// Sets the optional attributes of an annotated primitive leaf: a column, a list or vector
    /// element, or a map key or value. Each attribute can be set one time.
    public static final class AnnotatedPrimitiveBuilder {

        private final String columnName;
        private PhysicalType physicalType;
        private Integer typeLength;
        private Integer fieldId;

        private AnnotatedPrimitiveBuilder(String columnName) {
            this.columnName = columnName;
        }

        /// Set the physical type, in place of the one the annotation implies. It must be one the
        /// annotation is legal on; restating the implied type is legal too. `UNKNOWN` implies none,
        /// so its leaf requires this method.
        ///
        /// @throws IllegalArgumentException if the physical type is already set. The leaf
        ///         declaration rejects a type the annotation is not legal on.
        /// @throws NullPointerException if `physicalType` is `null`
        public AnnotatedPrimitiveBuilder physicalType(PhysicalType physicalType) {
            requireArgument(physicalType, "physical type", columnName);
            requireUnset(this.physicalType, "physical type", columnName);
            this.physicalType = physicalType;
            return this;
        }

        /// Set the fixed byte length of a `FIXED_LEN_BYTE_ARRAY` leaf. It is necessary only if the
        /// annotation does not imply a length.
        ///
        /// @throws IllegalArgumentException if the type length is already set. The leaf
        ///         declaration rejects a length that is not positive, a length the annotation is
        ///         not legal on, or a length on a leaf that is not `FIXED_LEN_BYTE_ARRAY`.
        public AnnotatedPrimitiveBuilder typeLength(int typeLength) {
            requireUnset(this.typeLength, "type length", columnName);
            this.typeLength = typeLength;
            return this;
        }

        /// Set the field id (`field_id` in `parquet.thrift`).
        ///
        /// @throws IllegalArgumentException if the field id is already set
        public AnnotatedPrimitiveBuilder fieldId(int fieldId) {
            requireUnset(this.fieldId, "field id", columnName);
            this.fieldId = fieldId;
            return this;
        }
    }

    /// Sets the optional attributes of a `LIST`, `MAP` or `FILE` group itself, as opposed to
    /// its element, value or children. Each attribute can be set one time. A `struct` group sets
    /// its own attributes on the [StructBuilder] its filler receives.
    public static final class GroupBuilder {

        private final String groupName;
        private Integer fieldId;

        private GroupBuilder(String groupName) {
            this.groupName = groupName;
        }

        /// Set the field id (`field_id` in `parquet.thrift`).
        ///
        /// @throws IllegalArgumentException if the field id is already set
        public GroupBuilder fieldId(int fieldId) {
            requireUnset(this.fieldId, "field id", groupName);
            this.fieldId = fieldId;
            return this;
        }
    }

    /// Declares the fields of a `struct` group. Nested structs compose by calling
    /// [#struct] again inside the filler. The root of a schema is declared the same way, through
    /// [FileSchema#builder(String, Consumer)].
    public static final class StructBuilder {

        private final String path;
        private final String scope;
        private final List<BuilderNode> children = new ArrayList<>();
        private final Set<String> names = new HashSet<>();
        private Integer fieldId;

        /// @param path the dotted path of this group, empty for the schema root
        /// @param scope how messages name this group: `struct <path>`, or `schema <name>` for the root
        private StructBuilder(String path, String scope) {
            this.path = path;
            this.scope = scope;
        }

        /// Set the field id of this `struct` group.
        ///
        /// @throws IllegalArgumentException if the field id is already set, or this builder
        ///         declares the fields of the schema root, which has no field id
        public StructBuilder fieldId(int fieldId) {
            if (path.isEmpty()) {
                throw new IllegalArgumentException("The root of " + scope + " has no field id");
            }
            requireUnset(this.fieldId, "field id", path);
            this.fieldId = fieldId;
            return this;
        }

        /// Append an unannotated primitive field without optional attributes.
        ///
        /// @throws IllegalArgumentException if `columnName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or the type is `FIXED_LEN_BYTE_ARRAY`
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder primitive(String columnName, PhysicalType type, RepetitionType repetition) {
            return primitive(columnName, type, repetition, NO_ATTRIBUTES);
        }

        /// Append an unannotated primitive field whose optional attributes are set by `column`, as
        /// [Builder#primitive(String, PhysicalType, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `columnName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or the attributes do not match the type
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder primitive(String columnName, PhysicalType type, RepetitionType repetition,
                                       Consumer<PrimitiveBuilder> column) {
            String childPath = declare(columnName);
            requireFieldRepetition(childPath, repetition);
            children.add(leaf(columnName, childPath, type, repetition, column));
            return this;
        }

        /// Append a primitive field annotated `logicalType`, of the physical type the annotation
        /// implies, as [Builder#primitive(String, LogicalType, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `columnName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or `logicalType` is `UNKNOWN` or annotates a
        ///         group
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder primitive(String columnName, LogicalType logicalType, RepetitionType repetition) {
            return primitive(columnName, logicalType, repetition, NO_ANNOTATED_ATTRIBUTES);
        }

        /// Append a primitive field annotated `logicalType`, whose optional attributes are set by
        /// `column`, as [Builder#primitive(String, LogicalType, RepetitionType, Consumer)]
        /// describes.
        ///
        /// @throws IllegalArgumentException if `columnName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, `logicalType` annotates a group, or the
        ///         attributes do not match the annotation
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder primitive(String columnName, LogicalType logicalType, RepetitionType repetition,
                                       Consumer<AnnotatedPrimitiveBuilder> column) {
            String childPath = declare(columnName);
            requireFieldRepetition(childPath, repetition);
            children.add(leaf(columnName, childPath, logicalType, repetition, column));
            return this;
        }

        /// Append a nested `struct` field.
        ///
        /// @throws IllegalArgumentException if `structName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or the group has no fields
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder struct(String structName, RepetitionType repetition, Consumer<StructBuilder> filler) {
            String childPath = declare(structName);
            requireFieldRepetition(childPath, repetition);
            children.add(buildStruct(structName, childPath, repetition, filler));
            return this;
        }

        /// Append a nested `FILE` field, as [Builder#file(String, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `fileName` is empty or already declared in this
        ///         group, or `repetition` is `REPEATED`
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder file(String fileName, RepetitionType repetition) {
            return file(fileName, repetition, NO_GROUP_ATTRIBUTES);
        }

        /// Append a nested `FILE` field whose own attributes are set by `group`, as
        /// [Builder#file(String, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `fileName` is empty or already declared in this
        ///         group, or `repetition` is `REPEATED`
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder file(String fileName, RepetitionType repetition, Consumer<GroupBuilder> group) {
            String childPath = declare(fileName);
            requireFieldRepetition(childPath, repetition);
            children.add(new BuilderFile(fileName, repetition, groupFieldId(childPath, group)));
            return this;
        }

        /// Append a nested `VARIANT` field, as [Builder#variant(String, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `variantName` is `null`, empty or already declared in
        ///         this group, `repetition` is `null` or `REPEATED`
        public StructBuilder variant(String variantName, RepetitionType repetition) {
            return variant(variantName, repetition, NO_GROUP_ATTRIBUTES);
        }

        /// Append a nested `VARIANT` field whose own attributes are set by `group`, as
        /// [Builder#variant(String, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `variantName` is `null`, empty or already declared in
        ///         this group, an argument is `null`, or `repetition` is `REPEATED`
        public StructBuilder variant(String variantName, RepetitionType repetition, Consumer<GroupBuilder> group) {
            String childPath = declare(variantName);
            requireFieldRepetition(childPath, repetition);
            children.add(new BuilderVariant(variantName, repetition, groupFieldId(childPath, group)));
            return this;
        }

        /// Append a nested `LIST` field.
        ///
        /// @throws IllegalArgumentException if `listName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or no element is declared
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder list(String listName, RepetitionType repetition, Consumer<ElementBuilder> element) {
            return list(listName, repetition, NO_GROUP_ATTRIBUTES, element);
        }

        /// Append a nested `LIST` field whose own attributes are set by `group`, as
        /// [Builder#list(String, RepetitionType, Consumer, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `listName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or no element is declared
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder list(String listName, RepetitionType repetition, Consumer<GroupBuilder> group,
                                  Consumer<ElementBuilder> element) {
            String childPath = declare(listName);
            requireFieldRepetition(childPath, repetition);
            children.add(buildList(listName, childPath, repetition, group, element));
            return this;
        }

        /// Append a nested `FINITE_VECTOR` field, as
        /// [Builder#finiteVector(String, RepetitionType, int, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `vectorName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, `numElements` is not positive, `element`
        ///         declares no element, or the element is not one the annotation admits
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder finiteVector(String vectorName, RepetitionType repetition, int numElements,
                                          Consumer<VectorElementBuilder> element) {
            return finiteVector(vectorName, repetition, numElements, NO_GROUP_ATTRIBUTES, element);
        }

        /// Append a nested `FINITE_VECTOR` field whose own attributes are set by `group`, as
        /// [Builder#finiteVector(String, RepetitionType, int, Consumer, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `vectorName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, `numElements` is not positive, `element`
        ///         declares no element, or the element is not one the annotation admits
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder finiteVector(String vectorName, RepetitionType repetition, int numElements,
                                          Consumer<GroupBuilder> group, Consumer<VectorElementBuilder> element) {
            String childPath = declare(vectorName);
            requireFieldRepetition(childPath, repetition);
            children.add(buildVector(vectorName, childPath, repetition, numElements, group, element));
            return this;
        }

        /// Append a nested `MAP` field, as [Builder#map(String, RepetitionType, Consumer, Consumer)]
        /// describes.
        ///
        /// @throws IllegalArgumentException if `mapName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or no key or no value is declared
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder map(String mapName, RepetitionType repetition, Consumer<KeyBuilder> key,
                                 Consumer<ElementBuilder> value) {
            return map(mapName, repetition, NO_GROUP_ATTRIBUTES, key, value);
        }

        /// Append a nested `MAP` field whose own attributes are set by `group`, as
        /// [Builder#map(String, RepetitionType, Consumer, Consumer, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `mapName` is empty or already declared in this
        ///         group, `repetition` is `REPEATED`, or no key or no value is declared
        /// @throws NullPointerException if an argument is `null`
        public StructBuilder map(String mapName, RepetitionType repetition, Consumer<GroupBuilder> group,
                                 Consumer<KeyBuilder> key, Consumer<ElementBuilder> value) {
            String childPath = declare(mapName);
            requireFieldRepetition(childPath, repetition);
            children.add(buildMap(mapName, childPath, repetition, group, key, value));
            return this;
        }

        /// Checks a new field's name against this group and returns the field's dotted path.
        private String declare(String name) {
            if (name == null) {
                throw new NullPointerException("A field name in " + scope + " must not be null");
            }
            if (name.isEmpty()) {
                throw new IllegalArgumentException("A field name in " + scope + " must not be empty");
            }
            if (!names.add(name)) {
                throw new IllegalArgumentException("Field '" + name + "' is already declared in " + scope);
            }
            return path.isEmpty() ? name : path + "." + name;
        }
    }

    /// Declares the element of a `LIST`, or the value of a `MAP`: a primitive, a nested
    /// `struct`, `FILE`, `LIST` or `MAP`. The declared node is named `element` inside a list and
    /// `value` inside a map. A map's key is declared on a [KeyBuilder].
    ///
    /// The field id of the declared node is set where it is declared: in the [PrimitiveBuilder]
    /// or [AnnotatedPrimitiveBuilder] of a primitive, with [StructBuilder#fieldId(int)] for a
    /// `struct`, and in the [GroupBuilder] of a `FILE`, `LIST` or `MAP`. The
    /// field id of the enclosing `LIST` or `MAP` is set in its own [GroupBuilder].
    public static final class ElementBuilder {

        private final String childName;
        private final String container;
        private final String groupPath;
        private final String path;
        private BuilderNode element;

        /// @param childName `element`, `key` or `value`; `key` only behind a [KeyBuilder]
        /// @param container `LIST` or `MAP`, the kind of the enclosing group
        /// @param groupPath the dotted path of the enclosing `LIST` or `MAP`
        /// @param path the dotted path of the node this builder declares
        private ElementBuilder(String childName, String container, String groupPath, String path) {
            this.childName = childName;
            this.container = container;
            this.groupPath = groupPath;
            this.path = path;
        }

        /// Declare an unannotated primitive without optional attributes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or the type is
        ///         `FIXED_LEN_BYTE_ARRAY`
        /// @throws NullPointerException if an argument is `null`
        public void primitive(PhysicalType type, RepetitionType repetition) {
            primitive(type, repetition, NO_ATTRIBUTES);
        }

        /// Declare an unannotated primitive whose optional attributes are set by `column`, as
        /// [Builder#primitive(String, PhysicalType, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or the attributes do not
        ///         match the type
        /// @throws NullPointerException if an argument is `null`
        public void primitive(PhysicalType type, RepetitionType repetition, Consumer<PrimitiveBuilder> column) {
            requireFieldRepetition(path, repetition);
            set(leaf(childName, path, type, repetition, column));
        }

        /// Declare a primitive annotated `logicalType`, of the physical type the annotation
        /// implies, as [Builder#primitive(String, LogicalType, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or `logicalType` is
        ///         `UNKNOWN` or annotates a group
        /// @throws NullPointerException if an argument is `null`
        public void primitive(LogicalType logicalType, RepetitionType repetition) {
            primitive(logicalType, repetition, NO_ANNOTATED_ATTRIBUTES);
        }

        /// Declare a primitive annotated `logicalType`, whose optional attributes are set by
        /// `column`, as [Builder#primitive(String, LogicalType, RepetitionType, Consumer)]
        /// describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, `logicalType` annotates
        ///         a group, or the attributes do not match the annotation
        /// @throws NullPointerException if an argument is `null`
        public void primitive(LogicalType logicalType, RepetitionType repetition,
                              Consumer<AnnotatedPrimitiveBuilder> column) {
            requireFieldRepetition(path, repetition);
            set(leaf(childName, path, logicalType, repetition, column));
        }

        /// Declare a `struct` element.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or the struct has no
        ///         fields
        /// @throws NullPointerException if an argument is `null`
        public void struct(RepetitionType repetition, Consumer<StructBuilder> filler) {
            requireFieldRepetition(path, repetition);
            set(buildStruct(childName, path, repetition, filler));
        }

        /// Declare a `FILE` element, as [Builder#file(String, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`
        /// @throws NullPointerException if `repetition` is `null`
        public void file(RepetitionType repetition) {
            file(repetition, NO_GROUP_ATTRIBUTES);
        }

        /// Declare a `FILE` element whose own attributes are set by `group`, as
        /// [Builder#file(String, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`
        /// @throws NullPointerException if an argument is `null`
        public void file(RepetitionType repetition, Consumer<GroupBuilder> group) {
            requireFieldRepetition(path, repetition);
            set(new BuilderFile(childName, repetition, groupFieldId(path, group)));
        }

        /// Declare a `VARIANT` element, as [Builder#variant(String, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `null` or `REPEATED`
        public void variant(RepetitionType repetition) {
            variant(repetition, NO_GROUP_ATTRIBUTES);
        }

        /// Declare a `VARIANT` element whose own attributes are set by `group`, as
        /// [Builder#variant(String, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if an argument is `null` or `repetition` is `REPEATED`
        public void variant(RepetitionType repetition, Consumer<GroupBuilder> group) {
            requireFieldRepetition(path, repetition);
            set(new BuilderVariant(childName, repetition, groupFieldId(path, group)));
        }

        /// Declare a nested `LIST` element.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or no element is
        ///         declared
        /// @throws NullPointerException if an argument is `null`
        public void list(RepetitionType repetition, Consumer<ElementBuilder> element) {
            list(repetition, NO_GROUP_ATTRIBUTES, element);
        }

        /// Declare a nested `LIST` element whose own attributes are set by `group`.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or no element is
        ///         declared
        /// @throws NullPointerException if an argument is `null`
        public void list(RepetitionType repetition, Consumer<GroupBuilder> group, Consumer<ElementBuilder> element) {
            requireFieldRepetition(path, repetition);
            set(buildList(childName, path, repetition, group, element));
        }

        /// Declare a `FINITE_VECTOR` element, as
        /// [Builder#finiteVector(String, RepetitionType, int, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, `numElements` is not
        ///         positive, `element` declares no element, or the element is not one the
        ///         annotation admits
        /// @throws NullPointerException if an argument is `null`
        public void finiteVector(RepetitionType repetition, int numElements, Consumer<VectorElementBuilder> element) {
            finiteVector(repetition, numElements, NO_GROUP_ATTRIBUTES, element);
        }

        /// Declare a `FINITE_VECTOR` element whose own attributes are set by `group`, as
        /// [Builder#finiteVector(String, RepetitionType, int, Consumer, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, `numElements` is not
        ///         positive, `element` declares no element, or the element is not one the
        ///         annotation admits
        /// @throws NullPointerException if an argument is `null`
        public void finiteVector(RepetitionType repetition, int numElements, Consumer<GroupBuilder> group,
                                 Consumer<VectorElementBuilder> element) {
            requireFieldRepetition(path, repetition);
            set(buildVector(childName, path, repetition, numElements, group, element));
        }

        /// Declare a nested `MAP`, as [Builder#map(String, RepetitionType, Consumer, Consumer)]
        /// describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or no key or no value is
        ///         declared
        /// @throws NullPointerException if an argument is `null`
        public void map(RepetitionType repetition, Consumer<KeyBuilder> key, Consumer<ElementBuilder> value) {
            map(repetition, NO_GROUP_ATTRIBUTES, key, value);
        }

        /// Declare a nested `MAP` whose own attributes are set by `group`, as
        /// [Builder#map(String, RepetitionType, Consumer, Consumer, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `repetition` is `REPEATED`, or no key or no value is
        ///         declared
        /// @throws NullPointerException if an argument is `null`
        public void map(RepetitionType repetition, Consumer<GroupBuilder> group, Consumer<KeyBuilder> key,
                        Consumer<ElementBuilder> value) {
            requireFieldRepetition(path, repetition);
            set(buildMap(childName, path, repetition, group, key, value));
        }

        private void set(BuilderNode node) {
            if (element != null) {
                throw new IllegalArgumentException("The " + childName + " of " + groupPath + " is already declared");
            }
            element = node;
        }

        private BuilderNode require() {
            if (element == null) {
                throw new IllegalArgumentException("The " + childName + " lambda of " + container + " " + groupPath
                        + " declares nothing; call a verb such as primitive(...) on the builder it receives");
            }
            return element;
        }
    }

    /// Declares the key of a `MAP`: a primitive, a nested `struct`, `FILE`, `LIST`, `FINITE_VECTOR` or `MAP`,
    /// named `key` and declared exactly once. The format requires a map key to be `REQUIRED`, so
    /// no verb takes a repetition. The fields of a `struct` key, the element of a `LIST` key and
    /// the value of a `MAP` key state their own repetition as anywhere else.
    ///
    /// The field id of the key is set where it is declared, as on an [ElementBuilder].
    public static final class KeyBuilder {

        private final ElementBuilder key;

        /// @param groupPath the dotted path of the enclosing `MAP`
        private KeyBuilder(String groupPath) {
            this.key = new ElementBuilder(MAP_KEY, "MAP", groupPath, groupPath + ".key_value.key");
        }

        /// Declare an unannotated primitive key without optional attributes.
        ///
        /// @throws IllegalArgumentException if `type` is `FIXED_LEN_BYTE_ARRAY`, or the key is
        ///         already declared
        /// @throws NullPointerException if `type` is `null`
        public void primitive(PhysicalType type) {
            key.primitive(type, RepetitionType.REQUIRED);
        }

        /// Declare an unannotated primitive key whose optional attributes are set by `column`, as
        /// [Builder#primitive(String, PhysicalType, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if the attributes do not match the type, or the key is
        ///         already declared
        /// @throws NullPointerException if an argument is `null`
        public void primitive(PhysicalType type, Consumer<PrimitiveBuilder> column) {
            key.primitive(type, RepetitionType.REQUIRED, column);
        }

        /// Declare a primitive key annotated `logicalType`, of the physical type the annotation
        /// implies, as [Builder#primitive(String, LogicalType, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `logicalType` is `UNKNOWN` or annotates a group, or
        ///         the key is already declared
        /// @throws NullPointerException if `logicalType` is `null`
        public void primitive(LogicalType logicalType) {
            key.primitive(logicalType, RepetitionType.REQUIRED);
        }

        /// Declare a primitive key annotated `logicalType`, whose optional attributes are set by
        /// `column`, as [Builder#primitive(String, LogicalType, RepetitionType, Consumer)]
        /// describes.
        ///
        /// @throws IllegalArgumentException if `logicalType` annotates a group, the attributes do
        ///         not match the annotation, or the key is already declared
        /// @throws NullPointerException if an argument is `null`
        public void primitive(LogicalType logicalType, Consumer<AnnotatedPrimitiveBuilder> column) {
            key.primitive(logicalType, RepetitionType.REQUIRED, column);
        }

        /// Declare a `struct` key.
        ///
        /// @throws IllegalArgumentException if the struct has no fields, or the key is already
        ///         declared
        /// @throws NullPointerException if `filler` is `null`
        public void struct(Consumer<StructBuilder> filler) {
            key.struct(RepetitionType.REQUIRED, filler);
        }

        /// Declare a `FILE` key, as [Builder#file(String, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if the key is already declared
        public void file() {
            key.file(RepetitionType.REQUIRED);
        }

        /// Declare a `FILE` key whose own attributes are set by `group`.
        ///
        /// @throws IllegalArgumentException if the key is already declared
        /// @throws NullPointerException if `group` is `null`
        public void file(Consumer<GroupBuilder> group) {
            key.file(RepetitionType.REQUIRED, group);
        }

        /// Declare a `LIST` key.
        ///
        /// @throws IllegalArgumentException if `element` declares no element, or the key is already
        ///         declared
        /// @throws NullPointerException if `element` is `null`
        public void list(Consumer<ElementBuilder> element) {
            key.list(RepetitionType.REQUIRED, element);
        }

        /// Declare a `LIST` key whose own attributes are set by `group`.
        ///
        /// @throws IllegalArgumentException if no element is declared, or the key is already
        ///         declared
        /// @throws NullPointerException if an argument is `null`
        public void list(Consumer<GroupBuilder> group, Consumer<ElementBuilder> element) {
            key.list(RepetitionType.REQUIRED, group, element);
        }

        /// Declare a `FINITE_VECTOR` key, as
        /// [Builder#finiteVector(String, RepetitionType, int, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if `numElements` is not positive, `element` declares no
        ///         element, the element is not one the annotation admits, or the key is already
        ///         declared
        /// @throws NullPointerException if `element` is `null`
        public void finiteVector(int numElements, Consumer<VectorElementBuilder> element) {
            key.finiteVector(RepetitionType.REQUIRED, numElements, element);
        }

        /// Declare a `FINITE_VECTOR` key whose own attributes are set by `group`.
        ///
        /// @throws IllegalArgumentException if `numElements` is not positive, `element` declares no
        ///         element, the element is not one the annotation admits, or the key is already
        ///         declared
        /// @throws NullPointerException if an argument is `null`
        public void finiteVector(int numElements, Consumer<GroupBuilder> group, Consumer<VectorElementBuilder> element) {
            key.finiteVector(RepetitionType.REQUIRED, numElements, group, element);
        }

        /// Declare a `MAP` key, as [Builder#map(String, RepetitionType, Consumer, Consumer)]
        /// describes.
        ///
        /// @throws IllegalArgumentException if no key or no value is declared, or the key is
        ///         already declared
        /// @throws NullPointerException if an argument is `null`
        public void map(Consumer<KeyBuilder> key, Consumer<ElementBuilder> value) {
            this.key.map(RepetitionType.REQUIRED, key, value);
        }

        /// Declare a `MAP` key whose own attributes are set by `group`.
        ///
        /// @throws IllegalArgumentException if no key or no value is declared, or the key is
        ///         already declared
        /// @throws NullPointerException if an argument is `null`
        public void map(Consumer<GroupBuilder> group, Consumer<KeyBuilder> key, Consumer<ElementBuilder> value) {
            this.key.map(RepetitionType.REQUIRED, group, key, value);
        }
    }

    /// Declares the element of a `FINITE_VECTOR`: a primitive, `REQUIRED` and named `element`,
    /// declared exactly once. Its field id is set in its [PrimitiveBuilder] or
    /// [AnnotatedPrimitiveBuilder]; the field id of the enclosing vector is set in the vector's
    /// own [GroupBuilder].
    public static final class VectorElementBuilder {

        private final String vectorPath;
        private BuilderLeaf element;

        /// @param vectorPath the dotted path of the enclosing `FINITE_VECTOR`
        private VectorElementBuilder(String vectorPath) {
            this.vectorPath = vectorPath;
        }

        /// Declare an unannotated element without optional attributes.
        ///
        /// @throws IllegalArgumentException if the element is already declared
        /// @throws NullPointerException if `type` is `null`
        public void primitive(PhysicalType type) {
            primitive(type, NO_ATTRIBUTES);
        }

        /// Declare an unannotated element whose optional attributes are set by `column`, as
        /// [Builder#primitive(String, PhysicalType, RepetitionType, Consumer)] describes.
        ///
        /// @throws IllegalArgumentException if the attributes do not match the type, or the element
        ///         is already declared
        /// @throws NullPointerException if an argument is `null`
        public void primitive(PhysicalType type, Consumer<PrimitiveBuilder> column) {
            requireUndeclared();
            element = leaf("element", elementPath(), type, RepetitionType.REQUIRED, column);
        }

        /// Declare an element annotated `logicalType`, of the physical type the annotation
        /// implies, as [Builder#primitive(String, LogicalType, RepetitionType)] describes.
        ///
        /// @throws IllegalArgumentException if `logicalType` is `UNKNOWN` or annotates a group, or
        ///         the element is already declared
        /// @throws NullPointerException if `logicalType` is `null`
        public void primitive(LogicalType logicalType) {
            primitive(logicalType, NO_ANNOTATED_ATTRIBUTES);
        }

        /// Declare an element annotated `logicalType`, whose optional attributes are set by
        /// `column`, as [Builder#primitive(String, LogicalType, RepetitionType, Consumer)]
        /// describes.
        ///
        /// @throws IllegalArgumentException if `logicalType` annotates a group, the attributes do
        ///         not match the annotation, or the element is already declared
        /// @throws NullPointerException if an argument is `null`
        public void primitive(LogicalType logicalType, Consumer<AnnotatedPrimitiveBuilder> column) {
            requireUndeclared();
            element = leaf("element", elementPath(), logicalType, RepetitionType.REQUIRED, column);
        }

        private String elementPath() {
            return vectorPath + ".list.element";
        }

        private void requireUndeclared() {
            if (element != null) {
                throw new IllegalArgumentException("The element of " + vectorPath + " is already declared");
            }
        }

        private BuilderLeaf require() {
            if (element == null) {
                throw new IllegalArgumentException("The element lambda of FINITE_VECTOR " + vectorPath
                        + " declares nothing; call primitive(...) on the builder it receives");
            }
            return element;
        }
    }

    private static final Consumer<PrimitiveBuilder> NO_ATTRIBUTES = column -> {
    };

    private static final Consumer<AnnotatedPrimitiveBuilder> NO_ANNOTATED_ATTRIBUTES = column -> {
    };

    private static final Consumer<GroupBuilder> NO_GROUP_ATTRIBUTES = group -> {
    };

    /// The name of a map's key, which its [KeyBuilder] declares.
    private static final String MAP_KEY = "key";

    /// Refuses a `null` argument the builder would otherwise reinterpret or fail on later.
    private static <T> T requireArgument(T value, String what, String path) {
        if (value == null) {
            throw new NullPointerException("The " + what + " of " + path + " must not be null");
        }
        return value;
    }

    /// Checks the repetition of a declared field: present, and not `REPEATED`, which the
    /// builder expresses with `list` and `map` only.
    private static void requireFieldRepetition(String path, RepetitionType repetition) {
        requireArgument(repetition, "repetition", path);
        if (repetition == RepetitionType.REPEATED) {
            throw new IllegalArgumentException("Field " + path
                    + " is REPEATED; the builder declares a repeated field with list(...) or map(...)");
        }
    }

    /// Runs `group` against a fresh [GroupBuilder] for the group at `path` and returns the field
    /// id it set, or `null` if it set none.
    private static Integer groupFieldId(String path, Consumer<GroupBuilder> group) {
        GroupBuilder builder = new GroupBuilder(path);
        requireArgument(group, "group lambda", path).accept(builder);
        return builder.fieldId;
    }

    private static void requireUnset(Object current, String attribute, String name) {
        if (current != null) {
            throw alreadySet(attribute, name, current);
        }
    }

    private static IllegalArgumentException alreadySet(String attribute, String name, Object current) {
        return new IllegalArgumentException("The " + attribute + " of '" + name + "' is already set to " + current);
    }

    /// Builds a `struct` node named `name` at `path` whose fields `filler` declares. Shared by
    /// every `struct` verb.
    private static BuilderStruct buildStruct(String name, String path, RepetitionType repetition,
                                             Consumer<StructBuilder> filler) {
        StructBuilder nested = new StructBuilder(path, "struct " + path);
        requireArgument(filler, "filler", path).accept(nested);
        if (nested.children.isEmpty()) {
            throw new IllegalArgumentException("Struct " + path + " must have at least one field");
        }
        return new BuilderStruct(name, repetition, nested.fieldId, nested.children);
    }

    /// Builds a `LIST` node named `name` at `path` whose own attributes `group` sets and whose
    /// element `element` declares. Shared by every `list` verb.
    private static BuilderList buildList(String name, String path, RepetitionType repetition,
                                         Consumer<GroupBuilder> group, Consumer<ElementBuilder> element) {
        Integer fieldId = groupFieldId(path, group);
        ElementBuilder builder = new ElementBuilder("element", "LIST", path, path + ".list.element");
        requireArgument(element, "element lambda", path).accept(builder);
        return new BuilderList(name, repetition, fieldId, LogicalType.list(), builder.require());
    }

    /// Builds a `FINITE_VECTOR` node named `name` at `path`: a `LIST` of `numElements` whose
    /// element `element` declares. Shared by every `finiteVector` verb.
    private static BuilderList buildVector(String name, String path, RepetitionType repetition, int numElements,
                                           Consumer<GroupBuilder> group, Consumer<VectorElementBuilder> element) {
        if (numElements <= 0) {
            throw new IllegalArgumentException("The length of FINITE_VECTOR " + path + " must be positive, not "
                    + numElements);
        }
        Integer fieldId = groupFieldId(path, group);
        VectorElementBuilder builder = new VectorElementBuilder(path);
        requireArgument(element, "element lambda", path).accept(builder);
        BuilderLeaf leaf = builder.require();
        if (!FiniteVectors.admitsElement(leaf.type(), leaf.logicalType())) {
            throw new IllegalArgumentException("FINITE_VECTOR " + path + " cannot hold an element of "
                    + leaf.type() + (leaf.logicalType() == null ? "" : " annotated " + leaf.logicalType())
                    + "; its element must be " + FiniteVectors.ADMITTED_ELEMENTS);
        }
        return new BuilderList(name, repetition, fieldId, LogicalType.finiteVector(numElements), leaf);
    }

    /// Builds a `MAP` node named `name` at `path` whose `key` is declared through a [KeyBuilder]
    /// and whose `value` through the shared [ElementBuilder]. Shared by every `map` verb.
    private static BuilderMap buildMap(String name, String path, RepetitionType repetition,
                                       Consumer<GroupBuilder> group, Consumer<KeyBuilder> key,
                                       Consumer<ElementBuilder> value) {
        Integer fieldId = groupFieldId(path, group);
        KeyBuilder keyBuilder = new KeyBuilder(path);
        requireArgument(key, "key lambda", path).accept(keyBuilder);
        ElementBuilder valueBuilder = new ElementBuilder("value", "MAP", path, path + ".key_value.value");
        requireArgument(value, "value lambda", path).accept(valueBuilder);
        return new BuilderMap(name, repetition, fieldId, keyBuilder.key.require(), valueBuilder.require());
    }

    private sealed interface BuilderNode {}

    private record BuilderLeaf(String name, PhysicalType type, RepetitionType repetition, Integer typeLength,
                               LogicalType logicalType, Integer fieldId) implements BuilderNode {}

    /// Builds an unannotated primitive leaf named `name` at `path` from the attributes
    /// `attributes` sets.
    private static BuilderLeaf leaf(String name, String path, PhysicalType type, RepetitionType repetition,
                                    Consumer<PrimitiveBuilder> attributes) {
        requireArgument(type, "physical type", path);
        PrimitiveBuilder column = new PrimitiveBuilder(path);
        requireArgument(attributes, "attribute lambda", path).accept(column);
        return leaf(name, path, type, repetition, column.typeLength, null, column.fieldId);
    }

    /// Builds a primitive leaf named `name` at `path`, annotated `logicalType`, from the
    /// attributes `attributes` sets. Its physical type is the one `attributes` sets, else the one
    /// the annotation implies ([AnnotationKind#defaultPhysicalType]).
    private static BuilderLeaf leaf(String name, String path, LogicalType logicalType, RepetitionType repetition,
                                    Consumer<AnnotatedPrimitiveBuilder> attributes) {
        requireArgument(logicalType, "logical type", path);
        if (AnnotationKind.of(logicalType).annotatesGroup()) {
            throw LogicalTypeValidator.groupAnnotation(path, logicalType);
        }
        AnnotatedPrimitiveBuilder column = new AnnotatedPrimitiveBuilder(path);
        requireArgument(attributes, "attribute lambda", path).accept(column);
        PhysicalType type = column.physicalType != null
                ? column.physicalType
                : AnnotationKind.defaultPhysicalType(logicalType);
        if (type == null) {
            throw new IllegalArgumentException(logicalType + " implies no physical type; set one with "
                    + "physicalType(...) (column " + path + ")");
        }
        return leaf(name, path, type, repetition, column.typeLength, logicalType, column.fieldId);
    }

    /// Builds a primitive leaf, validating the type length — required and positive for a
    /// `FIXED_LEN_BYTE_ARRAY`, absent for every other type — and that the logical type
    /// annotation, if any, is legal for that physical type. A `FIXED_LEN_BYTE_ARRAY` declared
    /// without a length takes the one its annotation implies
    /// ([AnnotationKind#impliedFixedWidth]), where it implies one.
    private static BuilderLeaf leaf(String name, String path, PhysicalType type, RepetitionType repetition,
                                    Integer typeLength, LogicalType logicalType, Integer fieldId) {
        if (type != PhysicalType.FIXED_LEN_BYTE_ARRAY && typeLength != null) {
            throw new IllegalArgumentException("A type length is only valid for a FIXED_LEN_BYTE_ARRAY column, not "
                    + type + " (" + path + ")");
        }
        Integer length = type == PhysicalType.FIXED_LEN_BYTE_ARRAY && typeLength == null
                ? AnnotationKind.impliedFixedWidth(logicalType)
                : typeLength;
        LogicalTypeValidator.validateLeaf(path, type, repetition, length, logicalType);
        return new BuilderLeaf(name, type, repetition, length, logicalType, fieldId);
    }

    /// Lowers a primitive leaf to its [SchemaElement], deriving both annotation representations
    /// from the single declared logical type.
    private static SchemaElement leafElement(BuilderLeaf leaf) {
        LogicalTypeAnnotations annotations = LogicalTypeAnnotations.of(leaf.type(), leaf.logicalType());
        return new SchemaElement(leaf.name(), leaf.type(), leaf.typeLength(), leaf.repetition(), null,
                annotations.convertedType(), annotations.scale(), annotations.precision(), leaf.fieldId(),
                annotations.union());
    }

    private static SchemaElement groupElement(String name, RepetitionType repetition, int numChildren,
                                              ConvertedType convertedType, LogicalType logicalType,
                                              Integer fieldId) {
        return new SchemaElement(name, null, null, repetition, numChildren, convertedType, null, null, fieldId,
                logicalType);
    }

    private record BuilderStruct(String name, RepetitionType repetition, Integer fieldId,
                                 List<BuilderNode> children) implements BuilderNode {}

    private record BuilderFile(String name, RepetitionType repetition, Integer fieldId) implements BuilderNode {}

    private record BuilderVariant(String name, RepetitionType repetition, Integer fieldId) implements BuilderNode {}

    /// @param annotation `LIST`, or the `FINITE_VECTOR` the group is
    private record BuilderList(String name, RepetitionType repetition, Integer fieldId, LogicalType annotation,
                               BuilderNode element) implements BuilderNode {}

    private record BuilderMap(String name, RepetitionType repetition, Integer fieldId, BuilderNode key,
                              BuilderNode value) implements BuilderNode {}

    /// Flattens the builder's field tree into the depth-first [SchemaElement] list
    /// [#fromSchemaElements] consumes, a group element followed by its children. A `LIST`
    /// expands to the canonical 3-level shape (the annotated group, a synthetic `repeated
    /// group list`, then the element); a `MAP` expands to the canonical 2-level shape (the
    /// annotated group, a synthetic `repeated group key_value`, then the key and the value).
    /// The synthetic groups have no field id.
    private static void flatten(List<BuilderNode> nodes, List<SchemaElement> out) {
        for (BuilderNode node : nodes) {
            switch (node) {
                case BuilderLeaf leaf -> out.add(leafElement(leaf));
                case BuilderStruct group -> {
                    out.add(groupElement(group.name(), group.repetition(), group.children().size(), null, null,
                            group.fieldId()));
                    flatten(group.children(), out);
                }
                case BuilderFile file -> {
                    FileReferences.Child[] fileChildren = FileReferences.Child.values();
                    out.add(groupElement(file.name(), file.repetition(), fileChildren.length, null,
                            LogicalType.file(), file.fieldId()));
                    for (FileReferences.Child child : fileChildren) {
                        out.add(leafElement(leaf(child.fieldName(), file.name() + "." + child.fieldName(),
                                child.type(), RepetitionType.OPTIONAL, null, child.annotation(), null)));
                    }
                }
                case BuilderVariant variant -> {
                    out.add(groupElement(variant.name(), variant.repetition(), 2, null,
                            LogicalType.variant(1), variant.fieldId()));
                    out.add(leafElement(leaf("metadata", variant.name() + ".metadata",
                            PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED, null, null, null)));
                    out.add(leafElement(leaf("value", variant.name() + ".value",
                            PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED, null, null, null)));
                }
                case BuilderList list -> {
                    out.add(groupElement(list.name(), list.repetition(), 1, ConvertedType.LIST, list.annotation(),
                            list.fieldId()));
                    out.add(SchemaElements.group("list", RepetitionType.REPEATED, 1));
                    flatten(List.of(list.element()), out);
                }
                case BuilderMap map -> {
                    out.add(groupElement(map.name(), map.repetition(), 1, ConvertedType.MAP, LogicalType.map(),
                            map.fieldId()));
                    out.add(SchemaElements.group("key_value", RepetitionType.REPEATED, 2));
                    flatten(List.of(map.key(), map.value()), out);
                }
            }
        }
    }
}
