// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Filters on group columns below a top-n per group or a deduplication
//! (`batch_push_filters_below_group_topn`, `streaming_push_filters_below_group_topn`).
//!
//! The predicate pushdown of `LogicalTopN` and `LogicalDedup` keeps every conjunct above the
//! operator: a filter on the other columns does change which rows a top-n keeps. A conjunct that
//! reads only columns of the group key does not:
//!
//! ```text
//! Filter(k LIKE 'a%')                    TopN(group k, order ts DESC, limit 1)
//! └─TopN(group k, order ts DESC, limit 1)  =>  └─Filter(k LIKE 'a%')
//!   └─x                                        └─x
//! ```
//!
//! and the filter then goes on down with the predicate pushdown (into the branches of a union,
//! below an aggregation on the same key, into a scan).
//!
//! Why the result is the same. Let the conjunct `p` read only columns of the group key `G`, all of
//! types whose equal values are identical (see `is_simple_type`: the integers, `varchar`, the
//! dates and times, `boolean`; not `numeric`, where `1.0 = 1.00` have two text forms, nor
//! `interval`, `jsonb` or floats), and hold no impure function and no `now()`. All the rows of a
//! group are equal on `G`, hence identical on the columns that `p` reads, and `p` (deterministic)
//! has the same value on all of them: below the operator, it keeps all the rows of a group or none
//! of them. The operator computes each group from the rows of that group only, so it outputs the
//! same rows for each group that `p` keeps, and nothing for the others; above it, `p` keeps the
//! output rows of exactly the same groups. `NULL` keys: a group of `NULL` keys is a group like any
//! other, and `p` is `NULL` (not `TRUE`) on all of its rows alike. The output columns of a top-n
//! and of a deduplication are those of their input, at the same index.
//!
//! Errors. Below the operator, `p` is evaluated on every row of the groups, above it on the rows
//! that the operator outputs. A top-n without offset (and with a positive limit) and a
//! deduplication output at least one row of every group, and `p` has the same value, or raises the
//! same error, on all the rows of a group: no new error. A top-n with an offset outputs nothing for
//! a group of at most `offset` rows, where `p` could raise an error that the query does not raise
//! (a cast of the key that fails, for example): then only the conjuncts that cannot fail move
//! (see [`is_infallible`]).
//!
//! In a streaming job the filter becomes stateless and the top-n (or deduplication) keeps the
//! state of the kept groups only: a reduction of the state, data independent.

use risingwave_common::catalog::Schema;
use risingwave_common::types::DataType;

use super::never_true_predicate_rule::is_simple_type;
use crate::expr::{Expr, ExprImpl, ExprType};
use crate::utils::Condition;

/// Splits `predicate`, above a top-n per group or a deduplication grouped by the columns `group`
/// (`schema` being the output of the operator, which is also its input), into the conjuncts that
/// stay above it and those that may move below it. `infallible_only` when the operator may output
/// no row for a group that has rows (a top-n with an offset). See the module documentation.
pub fn split_group_key_conjuncts(
    predicate: Condition,
    group: &[usize],
    schema: &Schema,
    infallible_only: bool,
) -> (Condition, Condition) {
    let (pushed, kept): (Vec<ExprImpl>, Vec<ExprImpl>) =
        predicate.conjunctions.into_iter().partition(|expr| {
            reads_only_group_columns(expr, group, schema)
                && (!infallible_only || is_infallible(expr))
        });
    (
        Condition { conjunctions: kept },
        Condition {
            conjunctions: pushed,
        },
    )
}

fn reads_only_group_columns(expr: &ExprImpl, group: &[usize], schema: &Schema) -> bool {
    let read = expr.collect_input_refs(schema.len());
    read.count_ones(..) > 0
        && read
            .ones()
            .all(|c| group.contains(&c) && is_simple_type(&schema.fields()[c].data_type))
        && !expr.is_impure()
        && expr.count_nows() == 0
}

/// Whether `expr` cannot raise an error: columns, literals, comparisons, `IN` lists, null and
/// boolean tests, `AND`, `OR`, `NOT`, `CASE`, `COALESCE`, and the casts that cannot fail (to
/// `varchar` from a type whose text form does not depend on the session, between integers to a
/// wider one). Conservative: other functions may fail.
fn is_infallible(expr: &ExprImpl) -> bool {
    match expr {
        ExprImpl::InputRef(_) | ExprImpl::Literal(_) => true,
        ExprImpl::FunctionCall(call) => {
            let known = match call.func_type() {
                ExprType::Equal
                | ExprType::NotEqual
                | ExprType::LessThan
                | ExprType::LessThanOrEqual
                | ExprType::GreaterThan
                | ExprType::GreaterThanOrEqual
                | ExprType::IsDistinctFrom
                | ExprType::IsNotDistinctFrom
                | ExprType::In
                | ExprType::IsNull
                | ExprType::IsNotNull
                | ExprType::IsTrue
                | ExprType::IsNotTrue
                | ExprType::IsFalse
                | ExprType::IsNotFalse
                | ExprType::And
                | ExprType::Or
                | ExprType::Not
                | ExprType::Case
                | ExprType::Coalesce => true,
                ExprType::Cast => {
                    is_infallible_cast(&call.inputs()[0].return_type(), &call.return_type())
                }
                _ => false,
            };
            known && call.inputs().iter().all(is_infallible)
        }
        _ => false,
    }
}

fn is_infallible_cast(source: &DataType, target: &DataType) -> bool {
    fn int_rank(data_type: &DataType) -> Option<usize> {
        match data_type {
            DataType::Int16 => Some(0),
            DataType::Int32 => Some(1),
            DataType::Int64 => Some(2),
            _ => None,
        }
    }
    if *target == DataType::Varchar {
        return matches!(
            source,
            DataType::Boolean
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date
                | DataType::Time
                | DataType::Timestamp
                | DataType::Varchar
        );
    }
    matches!((int_rank(source), int_rank(target)), (Some(s), Some(t)) if s <= t)
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::Field;

    use super::*;
    use crate::expr::{FunctionCall, InputRef};

    #[test]
    fn test_offset_pushes_infallible_conjuncts_only() {
        let schema = Schema::new(vec![
            Field::with_name(DataType::Varchar, "k"),
            Field::with_name(DataType::Int64, "ts"),
        ]);
        let k: ExprImpl = InputRef::new(0, DataType::Varchar).into();
        // `k::int > 5`: the cast may fail.
        let cast = FunctionCall::new_unchecked(ExprType::Cast, vec![k.clone()], DataType::Int32);
        let fallible: ExprImpl = FunctionCall::new_unchecked(
            ExprType::GreaterThan,
            vec![cast.into(), ExprImpl::literal_int(5)],
            DataType::Boolean,
        )
        .into();
        // `k > 'a'`: cannot fail.
        let infallible: ExprImpl = FunctionCall::new_unchecked(
            ExprType::GreaterThan,
            vec![k, ExprImpl::literal_varchar("a".into())],
            DataType::Boolean,
        )
        .into();
        let predicate = Condition {
            conjunctions: vec![fallible.clone(), infallible.clone()],
        };

        let (kept, pushed) = split_group_key_conjuncts(predicate.clone(), &[0], &schema, false);
        assert!(kept.conjunctions.is_empty());
        assert_eq!(pushed.conjunctions.len(), 2);

        let (kept, pushed) = split_group_key_conjuncts(predicate, &[0], &schema, true);
        assert_eq!(kept.conjunctions, vec![fallible]);
        assert_eq!(pushed.conjunctions, vec![infallible]);
    }
}
