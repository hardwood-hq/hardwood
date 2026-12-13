/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.investigation.data;

import java.util.Locale;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;

/// Builds the four canonical Parquet schemas used across dataset generation and benchmarks
/// exclusively via Hardwood's public {@link FileSchema#builder(String)} API.
public final class SchemaFactory {

    public static final int WIDE_INT64_COUNT = 50;
    public static final int WIDE_DOUBLE_COUNT = 50;
    public static final int WIDE_INT32_COUNT = 50;
    public static final int WIDE_STRING_COUNT = 50;
    public static final int WIDE_TOTAL_COLUMNS = WIDE_INT64_COUNT + WIDE_DOUBLE_COUNT + WIDE_INT32_COUNT + WIDE_STRING_COUNT;

    private static final FileSchema NARROW_FLAT_SCHEMA = buildNarrowFlat();
    private static final FileSchema MIXED_RICH_SCHEMA = buildMixedRich();
    private static final FileSchema NESTED_COMPLEX_SCHEMA = buildNestedComplex();
    private static final FileSchema WIDE_200_SCHEMA = buildWide200();

    private SchemaFactory() {
    }

    public static FileSchema schemaFor(DatasetSpec.SchemaKind kind) {
        return switch (kind) {
            case NARROW_FLAT -> NARROW_FLAT_SCHEMA;
            case MIXED_RICH -> MIXED_RICH_SCHEMA;
            case NESTED_COMPLEX -> NESTED_COMPLEX_SCHEMA;
            case WIDE_200 -> WIDE_200_SCHEMA;
        };
    }

    public static FileSchema narrowFlat() {
        return NARROW_FLAT_SCHEMA;
    }

    public static FileSchema mixedRich() {
        return MIXED_RICH_SCHEMA;
    }

    public static FileSchema nestedComplex() {
        return NESTED_COMPLEX_SCHEMA;
    }

    public static FileSchema wide200() {
        return WIDE_200_SCHEMA;
    }

    private static FileSchema buildNarrowFlat() {
        return FileSchema.builder("narrow_flat")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("event_ts", LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.REQUIRED)
                .primitive("category_id", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("amount", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("region", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("tag", LogicalType.string(), RepetitionType.OPTIONAL)
                .build();
    }

    private static FileSchema buildMixedRich() {
        return FileSchema.builder("mixed_rich")
                .primitive("row_id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("active", PhysicalType.BOOLEAN, RepetitionType.REQUIRED)
                .primitive("count32", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("metric64", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("score32", PhysicalType.FLOAT, RepetitionType.OPTIONAL)
                .primitive("event_date", LogicalType.date(), RepetitionType.REQUIRED)
                .primitive("created_ts", LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.REQUIRED)
                .primitive("price_dec", LogicalType.decimal(12, 2), RepetitionType.REQUIRED)
                .primitive("record_uuid", LogicalType.uuid(), RepetitionType.REQUIRED)
                .primitive("dict_code", LogicalType.string(), RepetitionType.REQUIRED)
                .primitive("nullable_note", LogicalType.string(), RepetitionType.OPTIONAL)
                .primitive("payload", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .build();
    }

    private static FileSchema buildNestedComplex() {
        return FileSchema.builder("nested_complex")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .struct("meta", RepetitionType.OPTIONAL, s -> s
                        .primitive("source", LogicalType.string(), RepetitionType.REQUIRED)
                        .primitive("priority", PhysicalType.INT32, RepetitionType.OPTIONAL)
                        .primitive("latency_ms", PhysicalType.DOUBLE, RepetitionType.REQUIRED))
                .list("tags", RepetitionType.OPTIONAL, el -> el
                        .primitive(LogicalType.string(), RepetitionType.REQUIRED))
                .list("readings", RepetitionType.REQUIRED, el -> el
                        .primitive(PhysicalType.DOUBLE, RepetitionType.REQUIRED))
                .map("attrs", RepetitionType.OPTIONAL,
                        k -> k.primitive(LogicalType.string()),
                        v -> v.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))
                .build();
    }

    private static FileSchema buildWide200() {
        FileSchema.Builder builder = FileSchema.builder("wide_200");
        int col = 0;
        for (int i = 0; i < WIDE_INT64_COUNT; i++, col++) {
            builder.primitive(String.format(Locale.ROOT, "col_i64_%03d", col),
                    PhysicalType.INT64, RepetitionType.REQUIRED);
        }
        for (int i = 0; i < WIDE_DOUBLE_COUNT; i++, col++) {
            builder.primitive(String.format(Locale.ROOT, "col_f64_%03d", col),
                    PhysicalType.DOUBLE, RepetitionType.REQUIRED);
        }
        for (int i = 0; i < WIDE_INT32_COUNT; i++, col++) {
            builder.primitive(String.format(Locale.ROOT, "col_i32_%03d", col),
                    PhysicalType.INT32, RepetitionType.OPTIONAL);
        }
        for (int i = 0; i < WIDE_STRING_COUNT; i++, col++) {
            builder.primitive(String.format(Locale.ROOT, "col_str_%03d", col),
                    LogicalType.string(), RepetitionType.OPTIONAL);
        }
        return builder.build();
    }
}
