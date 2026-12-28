/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Objects;

import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.internal.schema.FiniteVectors;
import dev.hardwood.internal.schema.FixedWidthValidator;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.internal.schema.UnreadableGroups;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.SchemaIncompatibleException;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// The schema checks of a read: the reference schema's own statement of the columns the read
/// touches ([#validateReferenceColumns]), each later file's columns against it
/// ([#validateSchemaCompatibility]), and each row group's chunk list against its file's schema
/// ([ChunkPathCheck]).
public final class SchemaCompatibility {

    /// The nodes of the reference schema, by name and column.
    private final SchemaPathResolver reference;
    /// Reference schema leaf ordinals this read touches: every projected column plus
    /// every column the filter tests — a predicate column need not be projected, but
    /// pruning still indexes into each file's metadata for it. Exactly the set that
    /// is validated per file and that [FileColumnOrdinals] resolves an ordinal for.
    private final BitSet touchedColumns;

    /// The length each reference leaf declares as the element of a `FINITE_VECTOR` group
    /// ([FiniteVectors#declaredLengths]); `null` when no touched column is repeated, as a vector's
    /// element is, so that a read of unrepeated columns does not walk the whole schema.
    private final int[] vectorLengths;

    /// @param projected the read's columns, projected from the reference schema
    /// @param filter the read's resolved filter, `null` for none
    public SchemaCompatibility(ProjectedSchema projected, ResolvedPredicate filter) {
        this.reference = projected.paths();
        FileSchema referenceSchema = reference.schema();
        this.touchedColumns = touchedColumns(projected, filter, referenceSchema.getColumnCount());
        this.vectorLengths = touchesRepeated(referenceSchema, touchedColumns)
                ? FiniteVectors.declaredLengths(referenceSchema)
                : null;
    }

    private static boolean touchesRepeated(FileSchema schema, BitSet touched) {
        for (int c = touched.nextSetBit(0); c >= 0; c = touched.nextSetBit(c + 1)) {
            if (schema.getColumn(c).maxRepetitionLevel() > 0) {
                return true;
            }
        }
        return false;
    }

    /// Whether another leaf of the reference schema has `refColumn`'s path, which sibling fields of
    /// one name give rise to; such a column is matched in each file by its position among the
    /// path's ([#counterpartOfShared]).
    private boolean sharedInReference(ColumnSchema refColumn) {
        try {
            reference.schema().getColumn(refColumn.fieldPath());
            return false;
        }
        catch (IllegalArgumentException e) {
            return true;
        }
    }

    /// Validates the reference schema's own statement of the columns this read touches,
    /// before any of them is planned for or decoded.
    ///
    /// [#validateSchemaCompatibility] cross-checks every file from the second onwards
    /// against the reference schema, but the first file *is* the reference schema and so
    /// is never cross-checked. What it declares therefore has to hold on its own terms:
    /// a fixed-width column whose width the footer omits cannot be decoded by any of the
    /// consumers downstream of here, and a read of a single file would otherwise reach
    /// them with nothing having said so.
    ///
    /// @throws ParquetReadException if a touched column cannot be decoded under the schema
    ///         the file declares for it, or lies below a malformed `VARIANT` group
    /// @throws UnsupportedOperationException if a touched column lies below one of
    ///         `unreadableGroups`, a list of variants in the bare repeated form or a `VARIANT`
    ///         group of an unsupported specification version ([UnreadableGroups])
    void validateReferenceColumns(String fileName, UnreadableGroups unreadableGroups) {
        for (int originalIndex = touchedColumns.nextSetBit(0); originalIndex >= 0;
                originalIndex = touchedColumns.nextSetBit(originalIndex + 1)) {
            FixedWidthValidator.validate(fileName, reference.schema().getColumn(originalIndex));
        }
        unreadableGroups.refuseTouched(fileName, touchedColumns);
    }

    /// Validates a read of `file`, the first, without a filter as its planning does before any row
    /// group is read: the touched columns' declarations ([#validateReferenceColumns]), then the
    /// chunk paths of each of `rowGroups` ([ChunkPathCheck#verify]).
    public static void validateFirstFile(InputFile file, FileSchema schema, UnreadableGroups unreadableGroups,
                                         ProjectedSchema projected, List<RowGroup> rowGroups, int start) {
        SchemaCompatibility compatibility = new SchemaCompatibility(projected, null);
        compatibility.validateReferenceColumns(file.name(), unreadableGroups);
        ChunkPathCheck paths = compatibility.chunkPathCheck(schema,
                FileColumnOrdinals.identity(schema.getColumnCount(), null, null));
        for (int i = 0; i < rowGroups.size(); i++) {
            paths.verify(rowGroups.get(i), start + i, file);
        }
    }

    /// The reference leaf ordinals a read with this projection and filter touches.
    private static BitSet touchedColumns(ProjectedSchema projected, ResolvedPredicate filter,
                                         int referenceColumnCount) {
        BitSet touched = new BitSet(referenceColumnCount);
        int projectedColumnCount = projected.getProjectedColumnCount();
        for (int projectedIndex = 0; projectedIndex < projectedColumnCount; projectedIndex++) {
            touched.set(projected.toOriginalIndex(projectedIndex));
        }
        if (filter != null) {
            ResolvedPredicate.collectColumnIndices(filter, touched);
        }
        return touched;
    }

    /// Validates the columns this read touches ([#touchedColumns]) against the
    /// reference schema and returns where each of them sits in `fileSchema`.
    ///
    /// Untouched columns map to `-1`; a file is free to differ in columns nobody reads.
    ///
    /// @return this file's leaf ordinal per reference leaf ordinal, `-1` where unresolved
    /// @throws SchemaIncompatibleException if a touched column is missing or its leaf
    ///         differs in a way that changes how its pages decode
    /// @throws UnsupportedOperationException if a touched column lies below a group the reader
    ///         cannot serve ([UnreadableGroups])
    /// @throws ParquetReadException if a touched column lies below a malformed `VARIANT` group
    public int[] validateSchemaCompatibility(FileMetadataCache.PreparedFile file) {
        InputFile inputFile = file.inputFile();
        FileSchema fileSchema = file.schema();
        int referenceColumnCount = reference.schema().getColumnCount();
        int[] fileOrdinals = new int[referenceColumnCount];
        Arrays.fill(fileOrdinals, -1);

        SchemaPathResolver filePaths = SchemaPathResolver.of(fileSchema);
        BitSet touchedInFile = new BitSet(fileSchema.getColumnCount());
        // A counterpart's repetition level matches its reference column's (#validateColumn), so
        // without a touched repeated column no counterpart is a vector's element either
        int[] fileVectorLengths = vectorLengths != null ? FiniteVectors.declaredLengths(fileSchema) : null;
        for (int originalIndex = touchedColumns.nextSetBit(0); originalIndex >= 0;
                originalIndex = touchedColumns.nextSetBit(originalIndex + 1)) {
            fileOrdinals[originalIndex] = validateColumn(inputFile, filePaths, originalIndex);
            touchedInFile.set(fileOrdinals[originalIndex]);
            if (fileVectorLengths != null) {
                requireVectorLength(inputFile, originalIndex, fileVectorLengths[fileOrdinals[originalIndex]]);
            }
        }
        file.unreadableGroups().refuseTouched(inputFile.name(), touchedInFile);
        return fileOrdinals;
    }

    /// Refuses a file whose counterpart of a reference column declares another `FINITE_VECTOR`
    /// length, or none where the reference declares one, or one where it declares none. The read
    /// checks every vector of a column against the length the reference schema declares, which
    /// would refuse a valid file's vectors or let an invalid file's through.
    private void requireVectorLength(InputFile inputFile, int originalIndex, int fileLength) {
        int refLength = vectorLengths[originalIndex];
        if (refLength != fileLength) {
            throw new SchemaIncompatibleException(
                    ExceptionContext.filePrefix(inputFile.name())
                            + "Column '" + reference.schema().getColumn(originalIndex).fieldPath()
                            + "' has incompatible FINITE_VECTOR length"
                            + ": expected " + describeLength(refLength) + " but found " + describeLength(fileLength));
        }
    }

    private static String describeLength(int length) {
        return length == FiniteVectors.NONE ? "none" : Integer.toString(length);
    }

    /// The counterpart of `refColumn` in `fileSchema` when sibling fields of one name give its path
    /// to several columns: the `k`-th column of the path in the reference schema matches the `k`-th
    /// in the file. `null` when the file holds no column at the path.
    ///
    /// @throws SchemaIncompatibleException if the file holds another number of columns at the path
    private ColumnSchema counterpartOfShared(InputFile inputFile, FileSchema fileSchema, ColumnSchema refColumn) {
        FieldPath path = refColumn.fieldPath();
        int rank = -1;
        int referenceCount = 0;
        for (ColumnSchema column : reference.schema().getColumns()) {
            if (column.fieldPath().equals(path)) {
                if (column.columnIndex() == refColumn.columnIndex()) {
                    rank = referenceCount;
                }
                referenceCount++;
            }
        }
        List<ColumnSchema> matches = new ArrayList<>();
        for (ColumnSchema candidate : fileSchema.getColumns()) {
            if (candidate.fieldPath().equals(path)) {
                matches.add(candidate);
            }
        }
        if (matches.isEmpty()) {
            return null;
        }
        if (matches.size() != referenceCount) {
            throw new SchemaIncompatibleException(ExceptionContext.filePrefix(inputFile.name())
                    + "Columns at path '" + path + "': " + referenceCount + " in the first file, " + matches.size()
                    + " in this file");
        }
        return matches.get(rank);
    }

    /// Validates one reference column against its counterpart in the file whose schema
    /// `filePaths` indexes, resolved by field path.
    ///
    /// @return the column's leaf ordinal in the file
    private int validateColumn(InputFile inputFile, SchemaPathResolver filePaths, int originalIndex) {
        FileSchema fileSchema = filePaths.schema();
        ColumnSchema refColumn = reference.schema().getColumn(originalIndex);

        // A path unique in the reference schema but shared in the file reaches the count check
        // through getColumn throwing for it
        ColumnSchema fileColumn;
        try {
            fileColumn = sharedInReference(refColumn)
                    ? counterpartOfShared(inputFile, fileSchema, refColumn)
                    : fileSchema.getColumn(refColumn.fieldPath());
        }
        catch (IllegalArgumentException e) {
            fileColumn = counterpartOfShared(inputFile, fileSchema, refColumn);
        }
        if (fileColumn == null) {
            throw new SchemaIncompatibleException(
                    ExceptionContext.filePrefix(inputFile.name())
                            + "Column '" + refColumn.fieldPath() + "' not found");
        }

        PhysicalType refType = refColumn.type();
        PhysicalType fileType = fileColumn.type();
        if (refType != fileType) {
            throw new SchemaIncompatibleException(
                    ExceptionContext.filePrefix(inputFile.name())
                            + "Column '" + refColumn.fieldPath() + "' has incompatible type"
                            + ": expected " + refType + " but found " + fileType);
        }

        LogicalType refLogical = refColumn.logicalType();
        LogicalType fileLogical = fileColumn.logicalType();
        if (!Objects.equals(refLogical, fileLogical)) {
            throw new SchemaIncompatibleException(
                    ExceptionContext.filePrefix(inputFile.name())
                            + "Column '" + refColumn.fieldPath() + "' has incompatible logical type"
                            + ": expected " + refLogical + " but found " + fileLogical);
        }

        RepetitionType refRep = refColumn.repetitionType();
        RepetitionType fileRep = fileColumn.repetitionType();
        if (refRep != fileRep) {
            throw new SchemaIncompatibleException(
                    ExceptionContext.filePrefix(inputFile.name())
                            + "Column '" + refColumn.fieldPath() + "' has incompatible repetition type"
                            + ": expected " + refRep + " but found " + fileRep);
        }

        // The FLBA width drives every decode of the column's bytes. On any other physical type
        // the field is only a maximum bit-length hint, which no decoder reads, so files that
        // differ in it stay readable.
        if (refType == PhysicalType.FIXED_LEN_BYTE_ARRAY) {
            Integer refLength = refColumn.typeLength();
            Integer fileLength = fileColumn.typeLength();
            if (!Objects.equals(refLength, fileLength)) {
                throw new SchemaIncompatibleException(
                        ExceptionContext.filePrefix(inputFile.name())
                                + "Column '" + refColumn.fieldPath() + "' has incompatible type length"
                                + ": expected " + refLength + " but found " + fileLength);
            }
        }

        validateGroups(inputFile, filePaths, refColumn, fileColumn);
        return fileColumn.columnIndex();
    }

    /// Refuses a file in which a group on the path of `refColumn` has another repetition type.
    ///
    /// Records are assembled from the definition and repetition levels of every file by the
    /// reference schema, where each optional or repeated group on the path adds a level. The
    /// column's maximum levels only count those groups: they are the same where `a` is optional and
    /// `b` below it required as the other way round, and a null `b` then reads as a null `a`.
    private void validateGroups(InputFile inputFile, SchemaPathResolver filePaths, ColumnSchema refColumn,
                                ColumnSchema fileColumn) {
        List<String> names = refColumn.fieldPath().elements();
        int groupCount = names.size() - 1;
        if (groupCount == 0) {
            // Spares a file read for its top-level columns only the indexing of its schema's nodes
            return;
        }
        List<SchemaNode> refNodes = reference.nodesOnPath(refColumn.columnIndex());
        List<SchemaNode> fileNodes = filePaths.nodesOnPath(fileColumn.columnIndex());
        for (int i = 0; i < groupCount; i++) {
            RepetitionType refRep = refNodes.get(i).repetitionType();
            RepetitionType fileRep = fileNodes.get(i).repetitionType();
            if (refRep != fileRep) {
                throw new SchemaIncompatibleException(
                        ExceptionContext.filePrefix(inputFile.name())
                                + "Column '" + refColumn.fieldPath() + "' has incompatible repetition type of its group '"
                                + String.join(".", names.subList(0, i + 1)) + "'"
                                + ": expected " + refRep + " but found " + fileRep);
            }
        }
    }

    /// Where each column this read touches sits in one file, and the path the chunk
    /// at that ordinal must carry. Both are properties of the file, while the chunk
    /// list that restates them belongs to each row group, so this is resolved once
    /// per file and each row group is scanned against it by [#verify].
    ///
    /// @param fileOrdinals this file's leaf ordinal per touched column
    /// @param schemaPaths this check's own copy of the expected paths, initially from the schema
    public record ChunkPathCheck(int[] fileOrdinals, FieldPath[] schemaPaths) {

        /// Asserts that the column chunk found at a touched leaf's ordinal is the
        /// chunk for that leaf, by comparing the chunk's own `path_in_schema`
        /// against the schema path the ordinal was resolved from.
        ///
        /// The two are independent statements of the same fact — the footer's column
        /// list is positionally aligned with the flattened schema leaves — so a
        /// disagreement means the file's metadata is internally inconsistent and any
        /// bytes read for this column would decode under the wrong column's schema.
        /// Writers that omit the (Thrift-required) path leave nothing to compare, and
        /// are left to the type checks alone.
        ///
        /// @throws ParquetReadException if a chunk disagrees with the schema
        public void verify(RowGroup rowGroup, int rowGroupIndex, InputFile inputFile) {
            List<ColumnChunk> chunks = rowGroup.columns();
            int chunkCount = chunks.size();
            for (int i = 0; i < fileOrdinals.length; i++) {
                int fileOrdinal = fileOrdinals[i];
                FieldPath schemaPath = schemaPaths[i];
                if (fileOrdinal >= chunkCount) {
                    throw new ParquetReadException(
                            ExceptionContext.filePrefix(inputFile.name())
                                    + "Row group " + rowGroupIndex + " lists " + chunkCount
                                    + " column chunks, but the schema declares '"
                                    + schemaPath + "' at index " + fileOrdinal);
                }
                FieldPath chunkPath = chunks.get(fileOrdinal).metaData().pathInSchema();
                if (chunkPath == schemaPath || chunkPath.isEmpty()) {
                    continue;
                }
                if (chunkPath.equals(schemaPath)) {
                    // The footer decoder shares paths across row groups. Remember this equal
                    // instance so the next group can match by identity.
                    schemaPaths[i] = chunkPath;
                    continue;
                }
                throw new ParquetReadException(
                        ExceptionContext.filePrefix(inputFile.name())
                                + "Row group " + rowGroupIndex + " lists column '" + chunkPath
                                + "' where the schema declares '" + schemaPath + "'");
            }
        }
    }

    /// Resolves the file-level side of the chunk-path cross-check for one file.
    public ChunkPathCheck chunkPathCheck(FileSchema fileSchema, FileColumnOrdinals columnOrdinals) {
        int touchedCount = touchedColumns.cardinality();
        int[] fileOrdinals = new int[touchedCount];
        FieldPath[] schemaPaths = new FieldPath[touchedCount];
        int touched = 0;
        for (int refOrdinal = touchedColumns.nextSetBit(0); refOrdinal >= 0;
                refOrdinal = touchedColumns.nextSetBit(refOrdinal + 1)) {
            int fileOrdinal = columnOrdinals.fileOrdinal(refOrdinal);
            fileOrdinals[touched] = fileOrdinal;
            schemaPaths[touched] = fileSchema.getColumn(fileOrdinal).fieldPath();
            touched++;
        }
        return new ChunkPathCheck(fileOrdinals, schemaPaths);
    }
}
