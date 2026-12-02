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

//! Fork: the columns that tell the branches of a `UNION ALL` apart, and the functional
//! dependencies that they make hold on the union. The unique keys themselves are derived by
//! `rule::unique_key_simplify_rule`, which uses [`union_discriminators`] too.
//!
//! Like every key and every functional dependency derived from a key, these hold for the rows of
//! a plan at every barrier of a streaming job, not inside an epoch: an update of a column of the
//! stream key may arrive as a deletion and an insertion in any order, through different actors.
//! They only justify rewrites whose result is the same at every barrier.

use itertools::Itertools;
use risingwave_common::types::Datum;

use crate::expr::{ArgShape, injective_arg_shapes};
use crate::optimizer::plan_node::LogicalPlanRef as PlanRef;
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::property::FunctionalDependencySet;

/// Whether the extended derivations of unique keys and functional dependencies (unions whose
/// branches a column tells apart, outer joins on a unique side, calls of injective functions,
/// proven keys of materialized views) are on: when either `streaming_extended_unique_keys` or
/// `batch_extended_unique_keys` is. A plan node does not know whether it will be part of a batch
/// or a streaming plan.
pub fn extended_keys_enabled(
    plan_ctx: &crate::optimizer::optimizer_context::OptimizerContextRef,
) -> bool {
    if plan_ctx.is_stream_prune_baseline() {
        return false;
    }
    let config = plan_ctx.session_ctx().config();
    config.streaming_extended_unique_keys() || config.batch_extended_unique_keys()
}

/// The id of an injective function and the shapes of the arguments of a call of it, by position.
type InjectiveArgShapes = (i64, Vec<(usize, ArgShape)>);

/// The constant value of column `column` in every row of `branch`: a constant expression of a
/// projection, or a `column = literal` conjunct of a filter.
fn branch_constant(branch: &PlanRef, column: usize) -> Option<Datum> {
    if let Some(project) = branch.as_logical_project() {
        return project.exprs()[column].try_fold_const()?.ok();
    }
    if let Some(filter) = branch.as_logical_filter() {
        for conjunct in &filter.predicate().conjunctions {
            if let Some((input_ref, literal)) = conjunct.as_eq_const()
                && input_ref.index() == column
            {
                return literal.try_fold_const()?.ok();
            }
        }
    }
    None
}

/// The output columns of a `UNION ALL` of `inputs` whose equal values imply the same branch: in
/// every branch a non-`NULL` constant, pairwise distinct across the branches; or in every branch
/// a call of the same injective function with, at some argument position, values that are
/// pairwise disjoint across the branches (different constants, arrays of different lengths or
/// with different constants at one element, see `expr::ArgShape`).
pub fn union_discriminators(inputs: &[PlanRef]) -> Vec<usize> {
    if inputs.len() < 2 {
        return vec![];
    }
    let len = inputs[0].schema().len();
    let pairwise_distinct = |values: &[Datum]| values.iter().all_unique();
    (0..len)
        .filter(|&column| {
            // Constants.
            let constants: Option<Vec<Datum>> = inputs
                .iter()
                .map(|input| branch_constant(input, column).filter(|v| v.is_some()))
                .collect();
            if let Some(constants) = constants
                && pairwise_distinct(&constants)
            {
                return true;
            }
            // Calls of one injective function.
            let calls: Option<Vec<InjectiveArgShapes>> = inputs
                .iter()
                .map(|input| {
                    let project = input.as_logical_project()?;
                    injective_arg_shapes(&project.exprs()[column])
                })
                .collect();
            let Some(calls) = calls else {
                return false;
            };
            if !calls.iter().map(|(id, _)| id).all_equal() {
                return false;
            }
            calls[0].1.iter().any(|(position, _)| {
                let shapes: Option<Vec<&ArgShape>> = calls
                    .iter()
                    .map(|(_, args)| {
                        args.iter()
                            .find(|(p, _)| p == position)
                            .map(|(_, shape)| shape)
                    })
                    .collect();
                shapes.is_some_and(|shapes| {
                    shapes
                        .iter()
                        .tuple_combinations()
                        .all(|(a, b)| a.is_disjoint(b))
                })
            })
        })
        .collect()
}

/// The functional dependencies of a `UNION ALL` of `inputs` given its discriminating columns: a
/// dependency `X -> Y` of every branch gives `X + {d} -> Y` on the union, for each discriminating
/// column `d` (two rows with the same value of `d` come from the same branch).
pub fn union_functional_dependency(
    inputs: &[PlanRef],
    discriminators: &[usize],
) -> FunctionalDependencySet {
    let len = inputs[0].schema().len();
    let mut fd = FunctionalDependencySet::new(len);
    if discriminators.is_empty() {
        return fd;
    }
    let input_fds = inputs
        .iter()
        .map(|input| input.functional_dependency().clone())
        .collect_vec();
    for input_fd in &input_fds {
        for dependency in input_fd.as_dependencies() {
            let mut to = dependency.to().clone();
            for other in &input_fds {
                to.intersect_with(&other.closure(dependency.from()));
            }
            if to.is_clear() {
                continue;
            }
            for &d in discriminators {
                let mut from = dependency.from().clone();
                from.insert(d);
                let mut to = to.clone();
                to.difference_with(&from);
                if !to.is_clear() {
                    fd.add_functional_dependency_by_column_indices(
                        &from.ones().collect_vec(),
                        &to.ones().collect_vec(),
                    );
                }
            }
        }
    }
    fd
}
