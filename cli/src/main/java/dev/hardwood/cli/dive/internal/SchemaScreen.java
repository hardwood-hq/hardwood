/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.dive.internal;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import dev.hardwood.cli.dive.NavigationStack;
import dev.hardwood.cli.dive.ParquetModel;
import dev.hardwood.cli.dive.ScreenState;
import dev.hardwood.cli.internal.Fmt;
import dev.hardwood.cli.internal.Strings;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.tamboui.buffer.Buffer;
import dev.tamboui.layout.Constraint;
import dev.tamboui.layout.Layout;
import dev.tamboui.layout.Rect;
import dev.tamboui.style.Style;
import dev.tamboui.text.Line;
import dev.tamboui.text.Span;
import dev.tamboui.text.Text;
import dev.tamboui.tui.event.KeyCode;
import dev.tamboui.tui.event.KeyEvent;
import dev.tamboui.widgets.block.Block;
import dev.tamboui.widgets.block.BorderType;
import dev.tamboui.widgets.block.Borders;
import dev.tamboui.widgets.paragraph.Paragraph;

/// Expandable tree of the Parquet schema. Groups (structs, lists, maps) can be
/// expanded with `→` / `Enter` and collapsed with `←`. `Enter` on a leaf column
/// drills into the [ColumnAcrossRowGroupsScreen] for that column.
///
/// `/` enters inline search: typed chars extend the filter, Backspace trims,
/// Enter commits, Esc clears. When the filter is non-empty the tree collapses
/// to a flat list of matching leaf columns.
public final class SchemaScreen {

    /// One row in the rendered view.
    record Row(int depth, SchemaNode node, String path, boolean isGroup, int columnIndex) {
    }

    private SchemaScreen() {
    }

    /// Used by [DiveApp] to decide whether the screen should receive printable
    /// chars instead of the global keymap.
    public static boolean isInInputMode(ScreenState.Schema state) {
        return state.searching();
    }

    public static boolean handle(KeyEvent event, ParquetModel model, NavigationStack stack) {
        ScreenState.Schema state = (ScreenState.Schema) stack.top();
        if (state.searching()) {
            return handleSearching(event, state, stack);
        }
        List<Row> rows = visibleRows(model.schema(), state.expanded(), state.filter());
        if (event.code() == KeyCode.CHAR && event.character() == '/') {
            stack.replaceTop(with(state, 0, state.expanded(), state.filter(), true));
            return true;
        }
        if (rows.isEmpty()) {
            return false;
        }
        int selected = CursorPane.select(event, state.selection(), rows.size());
        if (selected != CursorPane.UNHANDLED) {
            stack.replaceTop(with(state, selected, state.expanded(), state.filter(), false));
            return true;
        }
        // Expand / collapse all — modifier-free e / c. Filter mode (handled
        // earlier via handleSearching) intercepts typed letters first, so a
        // typed lowercase letter only fires this branch when the user is
        // navigating the tree, not editing the search filter.
        if (event.code() == KeyCode.CHAR && event.character() == 'e'
                && !event.hasCtrl() && !event.hasAlt()) {
            Set<String> all = model.allGroupPaths();
            stack.replaceTop(with(state, state.selection(), all, state.filter(), false));
            return true;
        }
        if (event.code() == KeyCode.CHAR && event.character() == 'c'
                && !event.hasCtrl() && !event.hasAlt()) {
            stack.replaceTop(with(state, 0, Set.of(), state.filter(), false));
            return true;
        }
        Row current = rows.get(Math.min(state.selection(), rows.size() - 1));
        if (event.isRight()) {
            if (current.isGroup() && !state.expanded().contains(current.path())) {
                Set<String> next = new HashSet<>(state.expanded());
                next.add(current.path());
                stack.replaceTop(with(state, state.selection(), next, state.filter(), false));
                return true;
            }
            return false;
        }
        if (event.isLeft()) {
            if (current.isGroup() && state.expanded().contains(current.path())) {
                Set<String> next = new HashSet<>(state.expanded());
                next.remove(current.path());
                stack.replaceTop(with(state, state.selection(), next, state.filter(), false));
                return true;
            }
            return false;
        }
        if (event.isConfirm()) {
            if (current.isGroup()) {
                Set<String> next = new HashSet<>(state.expanded());
                if (!next.remove(current.path())) {
                    next.add(current.path());
                }
                stack.replaceTop(with(state, state.selection(), next, state.filter(), false));
                return true;
            }
            stack.push(new ScreenState.ColumnAcrossRowGroups(current.columnIndex(), 0, true));
            return true;
        }
        return false;
    }

    private static boolean handleSearching(KeyEvent event, ScreenState.Schema state, NavigationStack stack) {
        if (event.isCancel()) {
            stack.replaceTop(with(state, 0, state.expanded(), "", false));
            return true;
        }
        if (event.isConfirm()) {
            stack.replaceTop(with(state, 0, state.expanded(), state.filter(), false));
            return true;
        }
        if (event.isDeleteBackward()) {
            String f = state.filter();
            String next = f.isEmpty() ? f : f.substring(0, f.length() - 1);
            stack.replaceTop(with(state, 0, state.expanded(), next, true));
            return true;
        }
        if (event.code() == KeyCode.CHAR) {
            char c = event.character();
            if (c >= ' ' && c != 127) {
                stack.replaceTop(with(state, 0, state.expanded(), state.filter() + c, true));
                return true;
            }
        }
        return false;
    }

    public static void render(Buffer buffer, Rect area, ParquetModel model, ScreenState.Schema state) {
        // Search bar (1) + Block borders (2) = 3 cells of chrome.
        Keys.observeViewport(area.height() - 3);
        List<Row> rows = visibleRows(model.schema(), state.expanded(), state.filter());
        List<Rect> split = Layout.vertical()
                .constraints(new Constraint.Length(1), new Constraint.Fill(1))
                .split(area);

        renderSearchBar(buffer, split.get(0), state, model.columnCount(), rows.size());

        List<Line> lines = new ArrayList<>();
        boolean filtering = !state.filter().isEmpty();
        // Pre-compute the longest width per aligned column so every row's
        // type / logical / repetition fields line up vertically. Name column
        // = indent + marker + name in tree mode, path in filtered mode.
        int maxName = "Name".length();
        int maxType = "Type".length();
        int maxLogical = "Logical".length();
        int maxRepetition = "Repetition".length();
        int maxFieldId = 0;
        TypeParts[] parts = new TypeParts[rows.size()];
        for (int i = 0; i < rows.size(); i++) {
            Row row = rows.get(i);
            int w = filtering
                    ? row.path().length()
                    : row.depth() * 2 + 2 + row.node().name().length();
            maxName = Math.max(maxName, w);
            parts[i] = typeOf(row.node());
            maxType = Math.max(maxType, parts[i].type().length());
            maxLogical = Math.max(maxLogical, parts[i].logical().length());
            maxRepetition = Math.max(maxRepetition, parts[i].repetition().length());
            maxFieldId = Math.max(maxFieldId, parts[i].fieldId().length());
        }
        // The field-id column appears only for a schema that carries field ids.
        if (maxFieldId > 0) {
            maxFieldId = Math.max(maxFieldId, "Field id".length());
        }
        // Column widths are measured over every row so they do not shift as
        // the tree scrolls; only the rows on screen become Lines. See
        // _designs/DIVE_UI_RULES.md#viewport-virtualization.
        RowWindow window = RowWindow.from(state.scrollTop(), state.selection(),
                rows.size(), Math.max(1, split.get(1).height() - 3));
        Style headerStyle = Theme.accent().bold();
        lines.add(Line.from(
                Span.raw("  "),
                new Span(padRight("Name", maxName), headerStyle),
                new Span("  " + padRight("Type", maxType), headerStyle),
                new Span("  " + padRight("Logical", maxLogical), headerStyle),
                new Span("  " + padRight("Repetition", maxRepetition), headerStyle),
                new Span(fieldIdCell("Field id", maxFieldId), headerStyle)));
        for (int i = window.start(); i < window.end(); i++) {
            Row row = rows.get(i);
            boolean selected = i == state.selection();
            // Every schema row is actionable — a group expands, a leaf drills
            // — so the marker rides the cursor. The tree's own ▶/▼ keeps its
            // own column and its own meaning.
            String cursor = CursorPane.marker(true, selected, false);
            Style rowStyle = selected ? Theme.selection() : Style.EMPTY;
            TypeParts p = parts[i];
            String colSuffix = !row.isGroup() ? "[col " + row.columnIndex() + "]" : "";
            if (filtering) {
                String pad = " ".repeat(maxName - row.path().length());
                lines.add(Line.from(
                        new Span(cursor, rowStyle),
                        new Span(row.path(), rowStyle),
                        Span.raw(pad),
                        new Span("  " + padRight(p.type(), maxType), rowStyle),
                        new Span("  " + padRight(p.logical(), maxLogical), rowStyle),
                        new Span("  " + padRight(p.repetition(), maxRepetition), rowStyle),
                        new Span(fieldIdCell(p.fieldId(), maxFieldId), rowStyle),
                        new Span("  " + colSuffix, rowStyle)));
                continue;
            }
            String indent = "  ".repeat(row.depth());
            String marker;
            if (row.isGroup()) {
                marker = state.expanded().contains(row.path()) ? "▼ " : "▶ ";
            }
            else {
                marker = "  ";
            }
            int rowName = row.depth() * 2 + 2 + row.node().name().length();
            String pad = " ".repeat(maxName - rowName);
            lines.add(Line.from(
                    new Span(cursor, rowStyle),
                    Span.raw(indent),
                    new Span(marker, selected ? rowStyle : Theme.accent()),
                    new Span(row.node().name(), rowStyle),
                    Span.raw(pad),
                    new Span("  " + padRight(p.type(), maxType), rowStyle),
                    new Span("  " + padRight(p.logical(), maxLogical), rowStyle),
                    new Span("  " + padRight(p.repetition(), maxRepetition), rowStyle),
                    new Span(fieldIdCell(p.fieldId(), maxFieldId), rowStyle),
                    new Span("  " + colSuffix, rowStyle)));
        }
        Block block = Block.builder()
                .title(" Schema "
                        + Plurals.rangeOf(window, rows.size())
                        + (filtering
                                ? " · "
                                        + Plurals.format(model.columnCount(), "leaf column", "leaf columns")
                                        + " total"
                                : "")
                        + " ")
                .borders(Borders.ALL)
                .borderType(BorderType.ROUNDED)
                .build();
        Paragraph.builder().block(block).text(Text.from(lines)).left().build().render(split.get(1), buffer);
    }

    public static String keybarKeys(ScreenState.Schema state, ParquetModel model) {
        List<Row> rows = visibleRows(model.schema(), state.expanded(), state.filter());
        int count = rows.size();
        Row current = count > 0 ? rows.get(Math.min(state.selection(), count - 1)) : null;
        boolean isGroup = current != null && current.isGroup();
        boolean expanded = isGroup && state.expanded().contains(current.path());
        boolean hasGroups = !model.allGroupPaths().isEmpty();
        return new Keys.Hints()
                .add(true, CursorPane.hints(count))
                .add(current != null, isGroup ? "[→/Enter] expand" : "[Enter] open")
                .add(expanded, "[←] collapse")
                .add(hasGroups, "[e/c] all")
                .add(true, "[/] search")
                .add(true, "[Esc] back")
                .build();
    }

    private static void renderSearchBar(Buffer buffer, Rect area, ScreenState.Schema state,
                                        int totalColumns, int matchCount) {
        if (!state.searching() && state.filter().isEmpty()) {
            Paragraph.builder()
                    .text(Text.from(Line.from(new Span(
                            " " + Plurals.format(totalColumns, "leaf column", "leaf columns")
                                    + ". Press / to filter by path.",
                            Theme.dim()))))
                    .left()
                    .build()
                    .render(area, buffer);
            return;
        }
        String cursor = state.searching() ? "█" : "";
        Line line = Line.from(
                new Span(" / ", Theme.primary()),
                new Span(state.filter() + cursor, Theme.primary()),
                new Span("  (" + Fmt.fmt("%,d", matchCount) + " / "
                        + Plurals.format(totalColumns, "leaf", "leaves") + ")", Theme.dim()));
        Paragraph.builder().text(Text.from(line)).left().build().render(area, buffer);
    }

    static List<Row> visibleRows(FileSchema schema, Set<String> expanded, String filter) {
        if (!filter.isEmpty()) {
            return matchingLeaves(schema, filter);
        }
        List<Row> out = new ArrayList<>();
        SchemaNode.GroupNode root = schema.getRootNode();
        for (SchemaNode child : root.children()) {
            collect(child, "", 0, expanded, out);
        }
        return out;
    }

    private static void collect(SchemaNode node, String parentPath, int depth,
                                Set<String> expanded, List<Row> out) {
        String path = parentPath.isEmpty() ? node.name() : parentPath + "." + node.name();
        if (node instanceof SchemaNode.PrimitiveNode p) {
            out.add(new Row(depth, node, path, false, p.columnIndex()));
            return;
        }
        SchemaNode.GroupNode group = (SchemaNode.GroupNode) node;
        out.add(new Row(depth, node, path, true, -1));
        if (expanded.contains(path)) {
            for (SchemaNode child : group.children()) {
                collect(child, path, depth + 1, expanded, out);
            }
        }
    }

    private static List<Row> matchingLeaves(FileSchema schema, String filter) {
        String needle = filter.toLowerCase(Locale.ROOT);
        List<Row> all = new ArrayList<>();
        SchemaNode.GroupNode root = schema.getRootNode();
        for (SchemaNode child : root.children()) {
            collectAllLeaves(child, "", all);
        }
        List<Row> matched = new ArrayList<>();
        for (Row r : all) {
            if (r.path().toLowerCase(Locale.ROOT).contains(needle)) {
                matched.add(r);
            }
        }
        return Collections.unmodifiableList(matched);
    }

    private static void collectAllLeaves(SchemaNode node, String parentPath, List<Row> out) {
        String path = parentPath.isEmpty() ? node.name() : parentPath + "." + node.name();
        if (node instanceof SchemaNode.PrimitiveNode p) {
            out.add(new Row(0, node, path, false, p.columnIndex()));
            return;
        }
        SchemaNode.GroupNode group = (SchemaNode.GroupNode) node;
        for (SchemaNode child : group.children()) {
            collectAllLeaves(child, path, out);
        }
    }

    /// Rebuilds the state, sliding the visible window the least it can to
    /// keep `selection` on screen. Expanding or filtering changes which rows
    /// exist, so the offset is recomputed on every transition rather than
    /// only on cursor movement.
    private static ScreenState.Schema with(ScreenState.Schema state,
                                            int selection, Set<String> expanded,
                                            String filter, boolean searching) {
        return new ScreenState.Schema(selection, expanded, filter, searching,
                RowWindow.adjustTop(state.scrollTop(), selection, Keys.viewportStride()));
    }

    /// Decomposed type-info columns (physical type or group tag, optional
    /// logical type, repetition, optional field id). Each is padded to a
    /// per-column max so the columns line up vertically across rows.
    private record TypeParts(String type, String logical, String repetition, String fieldId) {
    }

    /// The field-id cell, empty when no row of the schema carries a field id.
    private static String fieldIdCell(String text, int width) {
        return width == 0 ? "" : "  " + padRight(text, width);
    }

    private static String fieldIdOf(SchemaNode node) {
        return node.fieldId() != null ? node.fieldId().toString() : "";
    }

    private static TypeParts typeOf(SchemaNode node) {
        if (node instanceof SchemaNode.PrimitiveNode p) {
            String logical = p.logicalType() != null ? p.logicalType().toString() : "";
            return new TypeParts(p.type().name(), logical, p.repetitionType().name(), fieldIdOf(p));
        }
        SchemaNode.GroupNode g = (SchemaNode.GroupNode) node;
        String tag;
        if (g.logicalType() instanceof LogicalType.FiniteVectorType vector) {
            tag = "(" + vector + ")";
        }
        else if (g.isList()) {
            tag = "(LIST)";
        }
        else if (g.isMap()) {
            tag = "(MAP)";
        }
        else if (g.isVariant()) {
            tag = "(VARIANT)";
        }
        else if (g.isFile()) {
            tag = "(FILE)";
        }
        else {
            tag = "(group)";
        }
        return new TypeParts(tag, "", g.repetitionType().name(), fieldIdOf(g));
    }

    private static String padRight(String s, int width) {
        return Strings.padRight(s, width);
    }
}
