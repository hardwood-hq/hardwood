/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.dive.internal;

import java.util.ArrayList;
import java.util.List;

import dev.hardwood.cli.dive.NavigationStack;
import dev.hardwood.cli.dive.ParquetModel;
import dev.hardwood.cli.dive.ScreenState;
import dev.hardwood.cli.internal.FooterSummary;
import dev.hardwood.cli.internal.Strings;
import dev.tamboui.buffer.Buffer;
import dev.tamboui.layout.Rect;
import dev.tamboui.style.Style;
import dev.tamboui.text.Line;
import dev.tamboui.text.Span;
import dev.tamboui.text.Text;
import dev.tamboui.tui.event.KeyEvent;
import dev.tamboui.widgets.block.Block;
import dev.tamboui.widgets.block.BorderType;
import dev.tamboui.widgets.block.Borders;
import dev.tamboui.widgets.paragraph.Paragraph;

/// Raw file layout: size, footer location, encodings / codecs histograms,
/// page-index and dictionary coverage, aggregate sizes.
public final class FooterScreen {

    private FooterScreen() {
    }

    /// The state to push when opening the screen: the cursor on the first
    /// anchor that goes somewhere, so a file missing the section we would
    /// otherwise land on does not start on a dead line.
    ///
    /// Chosen here rather than corrected on each keypress — a screen that
    /// re-snapped the cursor every event would drag it back to an anchor the
    /// moment the reader moved off one.
    public static ScreenState.Footer initialState(ParquetModel model) {
        FooterBody body = bodyAndAnchors(model);
        int row = Math.max(0, body.document().rowAtLine(firstEnabledAnchorLine(body)));
        return new ScreenState.Footer(row);
    }

    public static boolean handle(KeyEvent event, ParquetModel model, NavigationStack stack) {
        ScreenState.Footer state = (ScreenState.Footer) stack.top();
        FooterBody body = bodyAndAnchors(model);
        int selected = body.document().select(event, state.cursorRow(), Keys.viewportStride());
        if (selected != CursorPane.UNHANDLED) {
            stack.replaceTop(new ScreenState.Footer(selected,
                    body.document().windowTopAfterMove(state.windowTop(), state.cursorRow(),
                            selected, Keys.viewportStride())));
            return true;
        }
        if (event.isConfirm()) {
            ScreenState.FileIndexes.Kind kind = kindAt(cursorLine(state, body), body);
            if (kind != null) {
                stack.push(new ScreenState.FileIndexes(kind, 0));
                return true;
            }
        }
        return false;
    }

    /// The body line the cursor is on. The state holds a row index; the
    /// rows are the lines `↑`/`↓` stop on, which excludes the section
    /// headings and the blanks between them.
    private static int cursorLine(ScreenState.Footer state, FooterBody body) {
        return Math.max(0, body.document().lineOfRow(state.cursorRow()));
    }

    /// The screen `Enter` opens from `line`, or null when the line is not an
    /// anchor or its section is empty.
    private static ScreenState.FileIndexes.Kind kindAt(int line, FooterBody body) {
        if (line == body.columnIndexLine() && body.columnIndexCount() > 0) {
            return ScreenState.FileIndexes.Kind.COLUMN;
        }
        if (line == body.offsetIndexLine() && body.offsetIndexCount() > 0) {
            return ScreenState.FileIndexes.Kind.OFFSET;
        }
        if (line == body.dictionaryLine() && body.dictionaryCount() > 0) {
            return ScreenState.FileIndexes.Kind.DICTIONARY;
        }
        return null;
    }

    private static int firstEnabledAnchorLine(FooterBody body) {
        int best = -1;
        for (int line : anchorLines(body)) {
            if (line >= 0 && (best < 0 || line < best)) {
                best = line;
            }
        }
        return best;
    }

    /// Body lines carrying an anchor `Enter` can act on, `-1` where the file
    /// has none of that kind.
    private static int[] anchorLines(FooterBody body) {
        return new int[] {
            body.columnIndexCount() > 0 ? body.columnIndexLine() : -1,
            body.offsetIndexCount() > 0 ? body.offsetIndexLine() : -1,
            body.dictionaryCount() > 0 ? body.dictionaryLine() : -1,
        };
    }

    public static void render(Buffer buffer, Rect area, ParquetModel model, ScreenState.Footer state) {
        // Block borders only — the in-body scroll hint was dropped earlier
        // in favor of the keybar carrying that information, so the body
        // chrome is just 2 rows (top + bottom border).
        Keys.observeViewport(area.height() - 2);
        FooterBody body = bodyAndAnchors(model);
        int cursorLine = cursorLine(state, body);
        List<Line> all = body.lines();
        int viewport = Math.max(1, area.height() - 2);
        RowWindow window = RowWindow.from(
                body.document().windowTop(state.windowTop(), state.cursorRow(), viewport),
                cursorLine, all.size(), viewport);
        int scroll = window.start();

        // Every anchor Enter can act on is marked, so they are discoverable
        // without arrowing onto each one; the cursor is the coloured line.
        List<Line> lines = new ArrayList<>(all.subList(scroll, window.end()));
        styleAnchor(lines, all, scroll, body.columnIndexLine(),
                cursorLine == body.columnIndexLine(), body.columnIndexCount() > 0);
        styleAnchor(lines, all, scroll, body.offsetIndexLine(),
                cursorLine == body.offsetIndexLine(), body.offsetIndexCount() > 0);
        styleAnchor(lines, all, scroll, body.dictionaryLine(),
                cursorLine == body.dictionaryLine(), body.dictionaryCount() > 0);
        // The cursor is coloured wherever it is, not only on the anchors:
        // painting it on three of thirty lines left it invisible everywhere
        // else, so the reader could not see what the arrows were moving.
        styleCursor(lines, all, scroll, cursorLine, kindAt(cursorLine, body) == null);

        Block block = Block.builder()
                .title(" Footer & indexes ")
                .borders(Borders.ALL)
                .borderType(BorderType.ROUNDED)
                .build();
        Paragraph.builder().block(block).text(Text.from(lines)).left().build().render(area, buffer);
    }

    /// Paints the cursor on a line the anchors did not already claim: the
    /// selection colour, and no marker, since `Enter` does nothing here.
    private static void styleCursor(List<Line> visible, List<Line> all, int scroll,
                                    int cursorLine, boolean paint) {
        if (!paint || cursorLine < 0) {
            return;
        }
        int offset = cursorLine - scroll;
        if (offset < 0 || offset >= visible.size()) {
            return;
        }
        visible.set(offset, Line.from(
                new Span(renderLine(all.get(cursorLine)), Theme.selection())));
    }

    /// Paints one anchor line: `▶` when `Enter` can act on it, and the
    /// selection colour when it is the line the cursor is on.
    private static void styleAnchor(List<Line> visible, List<Line> all, int scroll,
                                    int absoluteLine, boolean cursor, boolean enabled) {
        if (absoluteLine < 0) {
            return;
        }
        int offset = absoluteLine - scroll;
        if (offset < 0 || offset >= visible.size()) {
            return;
        }
        String text = renderLine(all.get(absoluteLine));
        // The body indents its rows, and the marker takes over the first cells
        // of that indent. The pane mixes anchors with facts `Enter` cannot act
        // on, so every enabled anchor is marked, not only the cursor's.
        String marker = CursorPane.marker(enabled, cursor, true);
        String shown = text.startsWith(CursorPane.NO_MARKER)
                ? marker + text.substring(CursorPane.NO_MARKER.length())
                : marker + text;
        visible.set(offset, Line.from(new Span(shown, cursor ? Theme.selection() : Theme.primary())));
    }

    private static String renderLine(Line line) {
        StringBuilder sb = new StringBuilder();
        for (Span span : line.spans()) {
            sb.append(span.content());
        }
        return sb.toString();
    }

    /// Body content plus indices of the drill-target lines so Enter can
    /// be context-aware without recomputing the layout.
    private record FooterBody(
            Document document,
            int columnIndexLine,
            int columnIndexCount,
            int offsetIndexLine,
            int offsetIndexCount,
            int dictionaryLine,
            int dictionaryCount) {

        List<Line> lines() {
            return document.lines();
        }
    }

    private static FooterBody bodyAndAnchors(ParquetModel model) {
        FooterSummary.Report report = summary(model);
        Document body = bodyLines(report);
        List<Line> lines = body.lines();
        int columnIndexLine = -1;
        int offsetIndexLine = -1;
        int dictionaryLine = -1;
        for (int i = 0; i < lines.size(); i++) {
            String text = renderLine(lines.get(i)).trim();
            if (text.startsWith("Column indexes")) {
                columnIndexLine = i;
            }
            else if (text.startsWith("Offset indexes")) {
                offsetIndexLine = i;
            }
            else if (text.startsWith("With dictionary")) {
                dictionaryLine = i;
            }
        }
        return new FooterBody(body, columnIndexLine, report.columnIndexCount(),
                offsetIndexLine, report.offsetIndexCount(),
                dictionaryLine, report.dictionaryCount());
    }

    private static Document bodyLines(FooterSummary.Report report) {
        Document.Builder lines = Document.builder();
        boolean first = true;
        for (FooterSummary.Section section : report.sections()) {
            if (!first) {
                lines.blank();
            }
            first = false;
            lines.decoration(Line.from(new Span(" " + section.title() + " ", Theme.accent().bold())));
            for (FooterSummary.Fact fact : section.facts()) {
                lines.row(fact("  " + fact.label(), fact.value()));
            }
        }
        return lines.build();
    }

    public static String keybarKeys(ScreenState.Footer state, ParquetModel model) {
        FooterBody body = bodyAndAnchors(model);
        return new Keys.Hints()
                .add(true, body.document().hints(Keys.viewportStride()))
                .add(kindAt(cursorLine(state, body), body) != null, "[Enter] open")
                .add(true, "[Esc] back")
                .build();
    }

    /// Total bytes occupied by the footer thrift + page indexes + trailer —
    /// everything past the data region. Used both here and by the Overview
    /// drill-into hint so the menu shows the size of "footer & indexes",
    /// not the whole file.
    public static long footerAndIndexBytes(ParquetModel model) {
        return FooterSummary.footerAndIndexBytes(model.metadata(), model.fileSizeBytes());
    }

    private static FooterSummary.Report summary(ParquetModel model) {
        return FooterSummary.of(model.metadata(), model.fileSizeBytes(),
                model.footerOffset(), model.footerLength());
    }

    private static Line fact(String key, String value) {
        return Line.from(
                new Span(" " + padRight(key, 26), Theme.primary()),
                new Span(value, Style.EMPTY));
    }

    private static String padRight(String s, int width) {
        return Strings.padRight(s, width);
    }
}
