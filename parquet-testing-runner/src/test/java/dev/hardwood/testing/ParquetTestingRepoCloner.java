/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.testing;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.errors.GitAPIException;

/// Utility to clone the parquet-testing repository for comparison tests.
public class ParquetTestingRepoCloner {

    private static final String REPO_URL = "https://github.com/apache/parquet-testing.git";
    private static final Path TARGET_DIR = Path.of("target/parquet-testing");

    /// Seconds a clone may wait on the remote for a connection or for data before it fails. JGit
    /// waits forever by default, so a stalled connection would hang the build instead of failing it.
    private static final int CLONE_TIMEOUT_SECONDS = 60;

    /// Ensure the parquet-testing repository is cloned to target/parquet-testing.
    /// If already present, returns the existing path without re-cloning.
    ///
    /// @return path to the cloned repository
    /// @throws IOException if cloning fails
    public static Path ensureCloned() throws IOException {
        return SharedFixture.produceOnce(TARGET_DIR, temporary -> {
            System.out.println("Cloning parquet-testing repository (shallow clone)...");
            try {
                Git.cloneRepository()
                        .setURI(REPO_URL)
                        .setDirectory(temporary.toFile())
                        .setDepth(1) // Shallow clone for speed
                        .setTimeout(CLONE_TIMEOUT_SECONDS)
                        .call()
                        .close();
            }
            catch (GitAPIException e) {
                throw new IOException(
                        "Failed to clone parquet-testing repository: " + e.getMessage(), e);
            }
            System.out.println("Successfully cloned to: " + TARGET_DIR.toAbsolutePath());
        });
    }

    /// Get the path to a test file within the parquet-testing repository.
    ///
    /// @param relativePath path relative to repo root (e.g., "data/alltypes_dictionary.parquet")
    /// @return absolute path to the file
    /// @throws IOException if repo is not cloned or file doesn't exist
    public static Path getTestFile(String relativePath) throws IOException {
        Path repoPath = ensureCloned();
        Path filePath = repoPath.resolve(relativePath);

        if (!Files.exists(filePath)) {
            throw new IOException("Test file not found: " + filePath);
        }

        return filePath;
    }
}
