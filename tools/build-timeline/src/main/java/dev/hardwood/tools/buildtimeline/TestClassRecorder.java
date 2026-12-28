/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tools.buildtimeline;

import java.io.IOException;
import java.lang.annotation.Annotation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.StringJoiner;

import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.engine.UniqueId;
import org.junit.platform.engine.support.descriptor.ClassSource;
import org.junit.platform.launcher.TestExecutionListener;
import org.junit.platform.launcher.TestIdentifier;

/// JUnit listener that records when each top-level test class starts and ends. Each test JVM of
/// Surefire or Failsafe writes a `tests-<pid>.tsv` of its own into the directory named by
/// [#DIRECTORY]. The child JVM of a `@ForkedJvm` class records nothing, as its parent records the
/// class.
///
/// The module of a class is told by the system property `basedir`, which Surefire and Failsafe set to
/// the module's directory. The working directory can be that of another module.
public final class TestClassRecorder implements TestExecutionListener {

    /// Environment variable naming the directory of the recording. Test JVMs inherit it from Maven.
    static final String DIRECTORY = "BUILD_TIMELINE_DIR";

    private final String directory = System.getenv(DIRECTORY);
    private final boolean active = directory != null
            && System.getProperty("sun.java.command", "").contains("surefire");

    @Override
    public void executionStarted(TestIdentifier identifier) {
        record("class-start", identifier);
    }

    @Override
    public void executionFinished(TestIdentifier identifier, TestExecutionResult result) {
        record("class-end", identifier);
    }

    private void record(String event, TestIdentifier identifier) {
        if (!active || !identifier.getUniqueIdObject().getLastSegment().getType().equals("class")
                || !(identifier.getSource().orElse(null) instanceof ClassSource source)) {
            return;
        }
        String line = String.join("\t", String.valueOf(System.currentTimeMillis()), event, source.getClassName(),
                System.getProperty("basedir"), annotations(source.getJavaClass()),
                suite(identifier.getUniqueIdObject()), identifier.getUniqueId());
        synchronized (this) {
            try {
                Files.writeString(Path.of(directory, "tests-" + ProcessHandle.current().pid() + ".tsv"), line + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            }
            catch (IOException e) {
                System.err.println("build-timeline: cannot record " + source.getClassName() + ": " + e);
            }
        }
    }

    /// The annotations that decide how a class is run, inherited ones included
    private static String annotations(Class<?> testClass) {
        StringJoiner names = new StringJoiner(",");
        for (Annotation annotation : testClass.getAnnotations()) {
            String name = annotation.annotationType().getSimpleName();
            if (name.equals("Isolated") || name.equals("ForkedJvm") || name.startsWith("ResourceLock")) {
                names.add(name);
            }
        }
        return names.toString();
    }

    private static String suite(UniqueId id) {
        return id.getSegments().stream()
                .filter(segment -> segment.getType().equals("suite"))
                .map(segment -> segment.getValue().substring(segment.getValue().lastIndexOf('.') + 1))
                .findFirst().orElse("");
    }
}
