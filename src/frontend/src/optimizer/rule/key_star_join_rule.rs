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

//! Consecutive left outer joins on the same key of the preserved side: the right sides are joined
//! together on the key first, and the preserved side is joined once. Used on demand, behind
//! `streaming_group_key_star_joins` and `batch_group_key_star_joins`.

use risingwave_common::types::DataType;
use risingwave_pb::plan_common::JoinType;

use super::never_true_predicate_rule::is_simple_type;
use super::prelude::{PlanRef, *};
use super::self_aggregate_join_rule::estimated_width;
use crate::expr::{ExprImpl, ExprType, FunctionCall, InputRef};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{LogicalFilter, LogicalJoin, LogicalProject};
use crate::utils::Condition;

/// Groups the right sides of two consecutive left outer joins on the same key of the preserved
/// side.
///
/// ```text
///   LeftJoin [L.k = R.k]                    LeftJoin [L.k = c]
///   /                 \                     /                \
/// LeftJoin [L.k = X.k]  R        =>        L    Project [X.*, R.*, c = COALESCE(X.k, R.k)]
///   /        \                                    |
///  L          X                                 FullJoin [X.k = R.k]
///                                                /                 \
///                                     Filter [X.k IS NOT NULL]   Filter [R.k IS NOT NULL]
/// ```
///
/// Applied bottom up until a fixed point, a chain of left joins on `L.k` becomes one left join
/// of `L` with the full outer join of all the right sides on the key.
///
/// Equivalence (bag semantics). Let `X(v)` and `R(v)` be the rows of `X` and `R` whose key is
/// `v`. For a row `l` of `L`:
/// - `l.k` is `NULL`: no row of `X` or `R` matches, in either form: `l` padded with `NULL`s;
/// - otherwise, with `v = l.k`: the original gives `l` with each row of `X(v)` (or one padded row
///   if empty), each with each row of `R(v)` (or one padded row if empty): the product. The full
///   join of the rows of `X` and `R` with a key that is not `NULL` gives, for the key `v`, the
///   product `X(v) x R(v)` when both are non-empty, `X(v)` with `NULL`s for `R` when only `X(v)` is,
///   `R(v)` with `NULL`s for `X` when only `R(v)` is, and nothing when both are empty; its rows
///   with `c = v` are exactly the rows above, and when there is none `l` is padded with `NULL`s for
///   both, as in the original. `=` on the simple types is transitive, so `l.k = X.k` and
///   `l.k = R.k` give `X.k = R.k`, and `c` is the common value of the key.
///
/// A row of `X` or `R` whose key is `NULL` matches no row of `L` in the original; it is removed
/// before the full join. Filters above the joins see the same rows. A streaming plan maintains
/// each operator exactly, so the equivalence holds after every change of any input (the outputs
/// are the same multisets at every epoch).
///
/// Conditions: both joins are left outer joins whose condition is one `=` between a column of the
/// preserved side (the same column, through the output of the lower join) and a column of the
/// right side, of the same simple type, and nothing else (an extra conjunct refuses the rewrite).
///
/// Cost: a left join keeps its left side in its state: the original keeps the preserved side once
/// per join, the new form once in all, but the full join keeps both of its sides. The rewrite is
/// done when the preserved side is wider than both right sides together, by the estimates of
/// [`estimated_width`] (a type without a bound counts as [`UNBOUNDED_WIDTH`] bytes): each removed
/// join then removes a copy of rows wider than those the full join adds, assuming the right sides
/// do not hold more rows than the preserved side.
pub struct KeyStarJoinRule;

/// The width that a type without a bound counts for, in the cost of [`KeyStarJoinRule`].
const UNBOUNDED_WIDTH: usize = 256;

impl Rule<Logical> for KeyStarJoinRule {
    fn apply(&self, plan: PlanRef) -> Option<PlanRef> {
        let top = plan.as_logical_join()?;
        if top.join_type() != JoinType::LeftOuter {
            return None;
        }
        let (mid_plan, right, on, _, top_output) = top.clone().decompose();
        let mid = mid_plan.as_logical_join()?;
        if mid.join_type() != JoinType::LeftOuter {
            return None;
        }
        let (left, other, mid_on, _, mid_output) = mid.clone().decompose();
        let left_len = left.schema().len();
        let other_len = other.schema().len();
        let mid_len = mid_output.len();
        let right_len = right.schema().len();

        let (left_key, other_key) = single_key(&mid_on, left_len)?;
        let (mid_key, right_key) = single_key(&on, mid_len)?;
        if mid_output[mid_key] != left_key {
            return None;
        }
        let key_type = left.schema()[left_key].data_type();
        if !is_simple_type(&key_type)
            || other.schema()[other_key].data_type() != key_type
            || right.schema()[right_key].data_type() != key_type
        {
            return None;
        }
        if width(&left) <= width(&other) + width(&right) {
            return None;
        }

        // The rows of each right side whose key is not NULL, joined on the key.
        let not_null = |plan: PlanRef, key: usize| -> PlanRef {
            let test = FunctionCall::new_unchecked(
                ExprType::IsNotNull,
                vec![InputRef::new(key, key_type.clone()).into()],
                DataType::Boolean,
            );
            LogicalFilter::create(plan, Condition::with_expr(test.into()))
        };
        let full: PlanRef = LogicalJoin::new(
            not_null(other, other_key),
            not_null(right, right_key),
            JoinType::FullOuter,
            Condition::with_expr(equal(
                InputRef::new(other_key, key_type.clone()),
                InputRef::new(other_len + right_key, key_type.clone()),
            )),
        )
        .into();
        let mut exprs: Vec<ExprImpl> = (0..other_len + right_len)
            .map(|i| InputRef::new(i, full.schema()[i].data_type()).into())
            .collect();
        exprs.push(
            FunctionCall::new_unchecked(
                ExprType::Coalesce,
                vec![
                    InputRef::new(other_key, key_type.clone()).into(),
                    InputRef::new(other_len + right_key, key_type.clone()).into(),
                ],
                key_type.clone(),
            )
            .into(),
        );
        let grouped: PlanRef = LogicalProject::new(full, exprs).into();
        let grouped_key = other_len + right_len;

        // The output of the top join, on [L, X, R, c].
        let output = top_output
            .iter()
            .map(|&i| {
                if i < mid_len {
                    // `L` then `X`, at the same positions.
                    mid_output[i]
                } else {
                    left_len + other_len + (i - mid_len)
                }
            })
            .collect();
        let on = Condition::with_expr(equal(
            InputRef::new(left_key, key_type.clone()),
            InputRef::new(left_len + grouped_key, key_type),
        ));
        Some(
            LogicalJoin::with_output_indices(left, grouped, JoinType::LeftOuter, on, output).into(),
        )
    }
}

impl KeyStarJoinRule {
    pub fn create() -> BoxedRule {
        Box::new(KeyStarJoinRule)
    }
}

/// The columns `(left, right)` of a condition that is exactly one `=` between a column of the
/// left side and a column of the right side (relative to the right side).
fn single_key(on: &Condition, left_len: usize) -> Option<(usize, usize)> {
    let [ExprImpl::FunctionCall(call)] = &on.conjunctions[..] else {
        return None;
    };
    if call.func_type() != ExprType::Equal {
        return None;
    }
    let [ExprImpl::InputRef(a), ExprImpl::InputRef(b)] = call.inputs() else {
        return None;
    };
    let (a, b) = (a.index(), b.index());
    if a < left_len && b >= left_len {
        Some((a, b - left_len))
    } else if b < left_len && a >= left_len {
        Some((b, a - left_len))
    } else {
        None
    }
}

fn equal(a: InputRef, b: InputRef) -> ExprImpl {
    FunctionCall::new_unchecked(ExprType::Equal, vec![a.into(), b.into()], DataType::Boolean).into()
}

/// The estimated bytes of a row of the plan.
fn width(plan: &PlanRef) -> usize {
    plan.schema()
        .fields()
        .iter()
        .map(|field| estimated_width(&field.data_type()).unwrap_or(UNBOUNDED_WIDTH))
        .sum()
}
