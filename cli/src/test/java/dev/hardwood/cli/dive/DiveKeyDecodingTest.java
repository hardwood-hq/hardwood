/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.cli.dive;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.function.Predicate;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.cli.dive.internal.Keys;
import dev.tamboui.terminal.Backend;
import dev.tamboui.tui.event.Event;
import dev.tamboui.tui.event.EventParser;
import dev.tamboui.tui.event.KeyEvent;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;

/// Decodes what a terminal sends for the keys dive handles and checks that dive recognises each.
/// The other dive tests construct their [KeyEvent]s, so they pass whatever the decoder does.
class DiveKeyDecodingTest {

    /// What [Backend#read] returns once no input is left within the timeout
    private static final int READ_TIMEOUT = -2;

    static Stream<Arguments> keys() {
        return Stream.of(
                decodes("Up", "\u001b[A", Keys::isStepUp),
                decodes("Down", "\u001b[B", Keys::isStepDown),
                decodes("Up in application mode", "\u001bOA", Keys::isStepUp),
                decodes("Down in application mode", "\u001bOB", Keys::isStepDown),
                decodes("Right", "\u001b[C", KeyEvent::isRight),
                decodes("Left", "\u001b[D", KeyEvent::isLeft),
                decodes("Shift+Up", "\u001b[1;2A", Keys::isPageUp),
                decodes("Shift+Down", "\u001b[1;2B", Keys::isPageDown),
                decodes("Page Up", "\u001b[5~", Keys::isPageUp),
                decodes("Page Down", "\u001b[6~", Keys::isPageDown),
                decodes("Tab", "\t", KeyEvent::isFocusNext),
                decodes("Shift+Tab", "\u001b[Z", KeyEvent::isFocusPrevious),
                decodes("g", "g", Keys::isJumpTop),
                decodes("G", "G", Keys::isJumpBottom),
                decodes("d", "d", Keys::isOpenDataPreview),
                decodes(":", ":", Keys::isOpenJumpPrompt),
                decodes("q", "q", KeyEvent::isQuit),
                decodes("Ctrl-C", "\u0003", KeyEvent::isCtrlC),
                decodes("Enter", "\r", KeyEvent::isConfirm),
                decodes("Esc", "\u001b", KeyEvent::isCancel),
                decodes("Backspace", "\u007f", KeyEvent::isDeleteBackward));
    }

    private static Arguments decodes(String key, String input, Predicate<KeyEvent> recognised) {
        return argumentSet(key, input, recognised);
    }

    @ParameterizedTest
    @MethodSource("keys")
    void recognisesKey(String input, Predicate<KeyEvent> recognised) throws IOException {
        Backend terminal = terminalSending(input);

        Event event = EventParser.readEvent(terminal, 10);

        assertThat(event).isInstanceOfSatisfying(KeyEvent.class, key -> assertThat(key).matches(recognised));
        assertThat(terminal.read(10)).isEqualTo(READ_TIMEOUT);
    }

    /// The decoder only reads and peeks; [Backend] has dozens of methods for output besides.
    private static Backend terminalSending(String input) {
        int[] bytes = input.chars().toArray();
        int[] position = { 0 };
        return (Backend) Proxy.newProxyInstance(Backend.class.getClassLoader(), new Class<?>[]{ Backend.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "read" -> position[0] < bytes.length ? bytes[position[0]++] : READ_TIMEOUT;
                    case "peek" -> position[0] < bytes.length ? bytes[position[0]] : READ_TIMEOUT;
                    default -> throw new UnsupportedOperationException(method.getName());
                });
    }
}
