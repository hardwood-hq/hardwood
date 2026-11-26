/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.io.Serializable;
import java.util.List;

/// A filter Flink pushed into the format, as converted at planning time from Flink's
/// expressions ([FilterExpressions]): independent of any file, and serializable, so that it
/// travels with the format to the task managers. Each split converts it to a Hardwood
/// predicate against its file's schema ([FilterPredicates]).
///
/// Fields are referenced by name, as the format matches a row type's fields to a file's.
public sealed interface Filter extends Serializable {

    /// A comparison operator, `field <op> literal`.
    enum Op {
        EQ, NOT_EQ, LT, LT_EQ, GT, GT_EQ;

        /// The operator for the operands swapped: `literal <op> field` is `field <op.flip()> literal`.
        Op flip() {
            return switch (this) {
                case EQ, NOT_EQ -> this;
                case LT -> GT;
                case LT_EQ -> GT_EQ;
                case GT -> LT;
                case GT_EQ -> LT_EQ;
            };
        }
    }

    /// `field <op> literal`. The literal is the Java value of Flink's literal for the field's
    /// type: `Boolean`, `Byte`, `Short`, `Integer`, `Long`, `Float`, `Double`, `String`,
    /// `BigDecimal`, `LocalDate` or `LocalDateTime`.
    record Comparison(String field, Op op, Serializable literal) implements Filter {
    }

    record IsNull(String field) implements Filter {
    }

    record IsNotNull(String field) implements Filter {
    }

    record And(List<Filter> operands) implements Filter {
        public And {
            operands = List.copyOf(operands);
        }
    }

    record Or(List<Filter> operands) implements Filter {
        public Or {
            operands = List.copyOf(operands);
        }
    }

    record Not(Filter operand) implements Filter {
    }
}
