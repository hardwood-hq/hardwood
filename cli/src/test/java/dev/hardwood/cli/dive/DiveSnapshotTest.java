/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.dive;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import dev.hardwood.InputFile;
import dev.hardwood.cli.TestResources;
import dev.hardwood.cli.dive.internal.Keys;
import dev.hardwood.cli.dive.internal.Theme;
import dev.tamboui.buffer.Buffer;
import dev.tamboui.buffer.Cell;
import dev.tamboui.layout.Rect;
import dev.tamboui.style.Color;
import dev.tamboui.style.Style;
import dev.tamboui.tui.event.KeyCode;
import dev.tamboui.tui.event.KeyEvent;

import static org.assertj.core.api.Assertions.assertThat;

/// Compares whole frames of [DiveApp], symbol and style of every cell, with the snapshots under
/// `dive-snapshots/` in the test resources. Shows what a TamboUI update or a change to the shared
/// chrome does to screens no other test looks at.
///
/// A snapshot holds the rows of the frame, each closed by `|` and with `◁` in the second cell of a
/// double-width character, followed by the styles: per row, the column each run of equally styled
/// cells starts at.
///
/// A frame that differs is written to `target/dive-snapshots/`. Where the difference is intended,
/// copy the file over the snapshot.
@ResourceLock("static state of the dive screens")
class DiveSnapshotTest {

    private static final String MULTI_ROW_GROUP = "/bloom_filter_multi_rg_dict_index_test.parquet";
    private static final String WIDE_CHARACTERS = "/cli_wide_value_test.parquet";
    private static final String MANY_COLUMNS = "/dive_screenshots_fixture.parquet";

    /// The help overlay's version line, which changes with every commit and names a dirty working tree
    private static final Pattern VERSION = Pattern.compile("Version: \\S+(?: \\([^)]*\\))? *");

    /// `keys` holds one character per key press: `E` for Enter, `D` for Down, `R` for Right, `N` for
    /// Page Down, `T` for Tab, and any other for itself.
    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "overview, 80, 24, ''",
            "schema, 80, 24, E",
            "column-across-row-groups, 80, 24, EE",
            "column-chunk-detail, 80, 24, EEE",
            "pages, 80, 24, EEEE",
            "page-header-modal, 80, 24, EEEEE",
            "column-index, 80, 24, EEEDE",
            "offset-index, 80, 24, EEEDDE",
            "dictionary, 80, 24, EEEDDDE",
            "row-groups, 80, 24, DE",
            "row-group-detail, 80, 24, DEE",
            "column-chunks, 80, 24, DEEE",
            "row-group-indexes, 80, 24, DEEDE",
            "footer, 80, 24, DDE",
            "file-indexes, 80, 24, DDEE",
            "data-preview, 80, 24, DDDE",
            "record-modal, 80, 24, DDDEE",
            "jump-prompt, 80, 24, DDDE:42",
            "help, 80, 24, ?",
            "key-value-modal, 80, 24, TE",
            "overview-large, 120, 40, ''",
            "overview-narrow, 40, 12, ''",
            "help-scrolled-narrow, 40, 12, ?N",
    })
    void rendersAsInSnapshot(String name, int width, int height, String keys) throws Exception {
        assertMatchesSnapshot(name, MULTI_ROW_GROUP, new Rect(0, 0, width, height), keys);
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
            "wide-characters-data-preview, 80, 24, DDDE",
            "wide-characters-under-help, 80, 24, DDDE?",
            "wide-characters-dictionary-modal, 40, 12, DDEEEDE",
    })
    void rendersWideCharactersAsInSnapshot(String name, int width, int height, String keys) throws Exception {
        assertMatchesSnapshot(name, WIDE_CHARACTERS, new Rect(0, 0, width, height), keys);
    }

    @Test
    void rendersScrolledDataPreviewAsInSnapshot() throws Exception {
        assertMatchesSnapshot("data-preview-scrolled-narrow", MANY_COLUMNS, new Rect(0, 0, 40, 12), "DDDENDR");
    }

    private static void assertMatchesSnapshot(String name, String fixture, Rect area, String keys) throws Exception {
        String actual = describe(renderAfter(fixture, area, keys), area);
        String snapshot = "/dive-snapshots/" + name + ".txt";
        String expected = DiveSnapshotTest.class.getResource(snapshot) == null
                ? ""
                : Files.readString(TestResources.path(snapshot)).replace("\r\n", "\n");
        if (!actual.equals(expected)) {
            writeActual(name, actual);
        }
        assertThat(actual).isEqualTo(expected);
    }

    private static void writeActual(String name, String actual) throws IOException {
        Path directory = Files.createDirectories(Path.of("target", "dive-snapshots"));
        Files.writeString(directory.resolve(name + ".txt"), actual);
    }

    /// Renders after every key press, as the runtime loop does: handlers use the geometry the last
    /// frame observed.
    private static Buffer renderAfter(String fixture, Rect area, String keys) throws IOException {
        Keys.resetObservedGeometry();
        Path file = TestResources.path(fixture);
        try (ParquetModel model = ParquetModel.open(InputFile.of(file), file.getFileName().toString())) {
            DiveApp app = new DiveApp(model);
            Buffer buffer = render(app, area);
            for (int i = 0; i < keys.length(); i++) {
                app.dispatchKey(key(keys.charAt(i)));
                buffer = render(app, area);
            }
            return buffer;
        }
    }

    private static Buffer render(DiveApp app, Rect area) {
        Buffer buffer = Buffer.empty(area);
        app.renderOnce(buffer);
        return buffer;
    }

    private static KeyEvent key(char key) {
        return switch (key) {
            case 'E' -> KeyEvent.ofKey(KeyCode.ENTER);
            case 'D' -> KeyEvent.ofKey(KeyCode.DOWN);
            case 'R' -> KeyEvent.ofKey(KeyCode.RIGHT);
            case 'N' -> KeyEvent.ofKey(KeyCode.PAGE_DOWN);
            case 'T' -> KeyEvent.ofKey(KeyCode.TAB);
            default -> KeyEvent.ofChar(key);
        };
    }

    private static String describe(Buffer buffer, Rect area) {
        StringBuilder text = new StringBuilder();
        StringBuilder styles = new StringBuilder();
        for (int y = 0; y < area.height(); y++) {
            String row = symbols(buffer, y, area.width());
            Matcher version = VERSION.matcher(row);
            boolean showsVersion = version.find();
            text.append(showsVersion ? maskVersion(row, version) : row).append("|\n");
            StringBuilder runs = new StringBuilder();
            Style previous = Style.EMPTY;
            for (int x = 0; x < area.width(); x++) {
                if (showsVersion && x > version.start() && x < version.end()) {
                    // The styles tell how long the version is
                    continue;
                }
                Style style = buffer.get(x, y).style();
                if (!style.equals(previous)) {
                    runs.append(' ').append(x).append('=').append(describe(style));
                    previous = style;
                }
            }
            if (!runs.isEmpty()) {
                styles.append(y).append(':').append(runs).append('\n');
            }
        }
        return text.append('\n').append(styles).toString();
    }

    private static String symbols(Buffer buffer, int y, int width) {
        StringBuilder row = new StringBuilder();
        for (int x = 0; x < width; x++) {
            Cell cell = buffer.get(x, y);
            row.append(cell.isContinuation() ? "◁" : cell.symbol());
        }
        return row.toString();
    }

    private static String maskVersion(String row, Matcher version) {
        String masked = "Version: <version>";
        int padding = Math.max(0, version.end() - version.start() - masked.length());
        return row.substring(0, version.start()) + masked + " ".repeat(padding) + row.substring(version.end());
    }

    private static String describe(Style style) {
        StringBuilder description = new StringBuilder();
        style.fg().ifPresent(color -> description.append(role(color)));
        style.bg().ifPresent(color -> description.append("/bg:").append(color));
        style.underlineColor().ifPresent(color -> description.append("/ul:").append(color));
        new TreeSet<>(style.effectiveModifiers()).forEach(modifier -> description.append('+').append(modifier));
        return description.isEmpty() ? "-" : description.toString();
    }

    /// Names a colour by its role in [Theme], whose colours depend on the terminal's capabilities.
    private static String role(Color color) {
        Optional<Color> foreground = Optional.of(color);
        if (foreground.equals(Theme.accent().fg())) {
            return "accent";
        }
        if (foreground.equals(Theme.selection().fg())) {
            return "selection";
        }
        if (foreground.equals(Theme.error().fg())) {
            return "error";
        }
        return color.toString();
    }
}
