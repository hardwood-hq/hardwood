/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// The packages below `dev.hardwood.internal` depend only on the packages of their own layer and of
/// those before it in [#LAYERS]. The read path's packages are in the order the "Read Path Packages"
/// table in `ARCHITECTURE.md` lists them in. Code references count, doc links do not. References to
/// `dev.hardwood.internal` itself and to public packages are not checked. The sources for Java 22 count
/// like the others.
class InternalPackageLayersTest {

    /// Packages that use each other share a layer.
    private static final List<List<String>> LAYERS = List.of(
            List.of("util"),
            List.of("bloomfilter"),
            List.of("compression", "compression.libdeflate", "compression.lz4"),
            List.of("encoding.simd"),
            List.of("encoding"),
            List.of("conversion", "schema"),
            List.of("metadata"),
            List.of("thrift"),
            List.of("variant"),
            List.of("io"),
            List.of("reader.select"),
            List.of("reader.step"),
            List.of("reader.batch"),
            List.of("reader.memory"),
            List.of("reader.decode"),
            List.of("reader.fetch"),
            List.of("http"),
            List.of("predicate", "predicate.dictionary"),
            List.of("predicate.matcher.binaries", "predicate.matcher.booleans", "predicate.matcher.doubles",
                    "predicate.matcher.floats", "predicate.matcher.ints", "predicate.matcher.longs",
                    "predicate.matcher.nulls"),
            List.of("predicate.matcher"),
            List.of("reader.footer"),
            List.of("reader.plan"),
            List.of("reader.pipeline"),
            List.of("reader.engine"),
            List.of("reader.row"),
            List.of("writer"));

    private static final List<Path> SOURCES = List.of(
            Path.of("src/main/java/dev/hardwood/internal"),
            Path.of("src/main/java22/dev/hardwood/internal"));

    private static final Pattern REFERENCE = Pattern.compile("dev\\.hardwood\\.internal\\.([a-z][a-z0-9.]*)\\.[A-Z*]");

    private static final Pattern COMMENT = Pattern.compile("//[^\\n]*|/\\*.*?\\*/", Pattern.DOTALL);

    @Test
    void everyPackageHasALayer() throws IOException {
        Set<String> packages = new TreeSet<>();
        for (Path root : SOURCES) {
            try (Stream<Path> files = Files.walk(root)) {
                files.filter(InternalPackageLayersTest::isSource)
                        .map(file -> root.relativize(file.getParent()).toString().replace(file.getFileSystem().getSeparator(), "."))
                        .filter(name -> !name.isEmpty())
                        .forEach(packages::add);
            }
        }
        assertThat(LAYERS.stream().flatMap(List::stream)).containsExactlyInAnyOrderElementsOf(packages);
    }

    @Test
    void noPackageReferencesALaterLayer() throws IOException {
        List<String> violations = new ArrayList<>();
        for (int layer = 0; layer < LAYERS.size(); layer++) {
            for (String name : LAYERS.get(layer)) {
                for (Path root : SOURCES) {
                    Path dir = root.resolve(name.replace('.', '/'));
                    if (Files.isDirectory(dir)) {
                        collectViolations(dir, name, layer, violations);
                    }
                }
            }
        }
        assertThat(violations).isEmpty();
    }

    private static void collectViolations(Path dir, String name, int layer, List<String> violations)
            throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            for (Path file : files.filter(InternalPackageLayersTest::isSource).sorted().toList()) {
                String code = COMMENT.matcher(Files.readString(file)).replaceAll("");
                Matcher reference = REFERENCE.matcher(code);
                while (reference.find()) {
                    if (layerOf(reference.group(1)) > layer) {
                        violations.add(name + "." + file.getFileName() + " -> " + reference.group(1));
                    }
                }
            }
        }
    }

    private static int layerOf(String name) {
        for (int layer = 0; layer < LAYERS.size(); layer++) {
            if (LAYERS.get(layer).contains(name)) {
                return layer;
            }
        }
        throw new IllegalArgumentException("Package without a layer: " + name);
    }

    private static boolean isSource(Path file) {
        return file.toString().endsWith(".java");
    }
}
