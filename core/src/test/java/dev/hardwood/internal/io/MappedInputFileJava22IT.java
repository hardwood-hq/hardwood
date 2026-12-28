/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.io;

/// Runs [MappedInputFileSingleMappingTest] against the packaged multi-release JAR, which on Java 22 and
/// later takes [LargeFileMapping] from `META-INF/versions/22`.
class MappedInputFileJava22IT extends MappedInputFileSingleMappingTest {
}
