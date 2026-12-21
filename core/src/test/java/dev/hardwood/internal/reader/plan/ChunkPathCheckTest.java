/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import dev.hardwood.InputFile;
import dev.hardwood.internal.reader.plan.SchemaCompatibility.ChunkPathCheck;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ChunkPathCheckTest {

    @Test
    void reusesTheVerifiedPathAndStillRejectsALaterMismatch() {
        InputFile file = InputFile.of(Path.of("example.parquet"));
        ChunkPathCheck check = new ChunkPathCheck(new int[] { 0 }, new FieldPath[] { FieldPath.of("a", "id") });
        FieldPath shared = FieldPath.of("a", "id");
        check.verify(group(shared), 0, file);
        assertThat(check.schemaPaths()[0]).isSameAs(shared);

        check.verify(group(shared), 1, file);
        check.verify(group(FieldPath.of()), 2, file);
        assertThat(check.schemaPaths()[0]).isSameAs(shared);

        FieldPath equal = FieldPath.of("a", "id");
        check.verify(group(equal), 3, file);
        assertThat(check.schemaPaths()[0]).isSameAs(equal);
        assertThatThrownBy(() -> check.verify(group(FieldPath.of("b", "id")), 4, file))
                .isExactlyInstanceOf(ParquetReadException.class)
                .hasMessage("[example.parquet] Row group 4 lists column 'b.id' where the schema declares 'a.id'");
    }

    private static RowGroup group(FieldPath path) {
        ColumnMetaData metadata = new ColumnMetaData(PhysicalType.INT32, List.of(), path, CompressionCodec.UNCOMPRESSED,
                1, 4, 4, Map.of(), 4, null, null, null, null, null, List.of(), null);
        ColumnChunk chunk = new ColumnChunk(metadata, null, null, null, null, "");
        return new RowGroup(List.of(chunk), 4, 1);
    }
}
