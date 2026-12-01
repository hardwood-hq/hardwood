/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.util.List;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.schema.SchemaNode;

/// The children a `VARIANT` group of the specification version the reader implements
/// ([VariantSpecVersions#SUPPORTED]) holds: a `metadata` child and a `value` child, both
/// `BYTE_ARRAY`, followed by at most one `typed_value` child, the shredded representation. Only
/// names, order and physical types are checked; the children's repetition is not.
///
/// Reading such a group as the plain group it is in structure would surface its encoded bytes as
/// binaries, so a group of other children keeps its annotation. A footer read opens the file,
/// and [UnreadableGroups] refuses a read that touches one of the group's columns. The writer
/// refuses to write such a group (`WriterSchemaShape`).
public final class VariantGroups {

    private VariantGroups() {
    }

    /// Why `group`, annotated `VARIANT` of the supported version, does not hold the children of a
    /// Variant group; `null` where it does.
    ///
    /// @param path the group's dotted path, for the message
    public static String fault(SchemaNode.GroupNode group, String path) {
        List<SchemaNode> children = group.children();
        if (children.size() < 2 || children.size() > 3) {
            return "Variant group '" + path + "' must have 2 or 3 children (metadata, value[, typed_value]), found: "
                    + children.size();
        }
        String fault = binaryChildFault(children.get(0), "metadata", path);
        if (fault == null) {
            fault = binaryChildFault(children.get(1), "value", path);
        }
        if (fault == null && children.size() == 3 && !"typed_value".equals(children.get(2).name())) {
            fault = "Variant group '" + path + "' third child must be named 'typed_value', found: "
                    + children.get(2).name();
        }
        return fault;
    }

    private static String binaryChildFault(SchemaNode child, String expectedName, String path) {
        if (!expectedName.equals(child.name())) {
            return "Variant group '" + path + "' expected child '" + expectedName + "', found: " + child.name();
        }
        if (!(child instanceof SchemaNode.PrimitiveNode leaf) || leaf.type() != PhysicalType.BYTE_ARRAY) {
            return "Variant group '" + path + "' child '" + expectedName + "' must be a BYTE_ARRAY primitive";
        }
        return null;
    }
}
