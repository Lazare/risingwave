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

use crate::expr::{
    ArgShape, Expr, ExprImpl, ExprRewriter, ExprType, FunctionCall, InputRef, Literal,
    injective_arg_shapes,
};
use crate::optimizer::plan_node::generic::GenericPlanRef;
use crate::optimizer::plan_node::{
    LogicalFilter, LogicalPlanRef as PlanRef, LogicalProject, PlanTreeNodeUnary,
};
use crate::optimizer::property::FunctionalDependencySet;
use crate::utils::Condition;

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

/// Whether the functional dependencies recorded in the catalog of a materialized view are used by
/// the scans of the view: when either `streaming_mv_functional_dependencies` or
/// `batch_mv_functional_dependencies` is.
pub fn mv_functional_dependencies_enabled(
    plan_ctx: &crate::optimizer::optimizer_context::OptimizerContextRef,
) -> bool {
    if plan_ctx.is_stream_prune_baseline() {
        return false;
    }
    let config = plan_ctx.session_ctx().config();
    config.streaming_mv_functional_dependencies() || config.batch_mv_functional_dependencies()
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

/// Whether the branches of an `Expand` are told apart like those of a `UNION ALL`
/// (`streaming_expand_branch_keys`, `batch_expand_branch_keys`): on top of the extended
/// derivations, which do the analysis of the branches.
pub fn expand_branch_keys_enabled(
    plan_ctx: &crate::optimizer::optimizer_context::OptimizerContextRef,
) -> bool {
    if !extended_keys_enabled(plan_ctx) {
        return false;
    }
    let config = plan_ctx.session_ctx().config();
    config.streaming_expand_branch_keys() || config.batch_expand_branch_keys()
}

/// Replaces the input references of an expression.
struct SubstituteInputRef<F>(F);

impl<F: FnMut(&InputRef) -> ExprImpl> ExprRewriter for SubstituteInputRef<F> {
    fn rewrite_input_ref(&mut self, input_ref: InputRef) -> ExprImpl {
        (self.0)(&input_ref)
    }
}

/// Resolves the `CASE` expressions whose conditions are constants: an arm whose condition is
/// `FALSE` or `NULL` is dropped, an arm whose condition is `TRUE` is the result when every arm
/// before it is dropped (it becomes the `ELSE` otherwise). The value is the same for every row.
/// A condition whose evaluation fails is kept as it is, with the arms that follow.
struct ResolveConstantCase;

impl ExprRewriter for ResolveConstantCase {
    fn rewrite_function_call(&mut self, call: FunctionCall) -> ExprImpl {
        let (func_type, inputs, return_type) = call.decompose();
        let inputs: Vec<ExprImpl> = inputs
            .into_iter()
            .map(|input| self.rewrite_expr(input))
            .collect();
        if func_type != ExprType::Case {
            return FunctionCall::new_unchecked(func_type, inputs, return_type).into();
        }
        let mut kept: Vec<ExprImpl> = vec![];
        let mut otherwise: Option<ExprImpl> = None;
        let mut resolved = false;
        let mut arms = inputs.chunks_exact(2);
        for arm in arms.by_ref() {
            let (condition, result) = (&arm[0], &arm[1]);
            if resolved {
                continue;
            }
            match condition.try_fold_const() {
                Some(Ok(Some(value))) if *value.as_bool() => {
                    otherwise = Some(result.clone());
                    resolved = true;
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => {
                    kept.push(condition.clone());
                    kept.push(result.clone());
                }
            }
        }
        if !resolved {
            otherwise = arms.remainder().first().cloned();
        }
        if kept.is_empty() {
            return otherwise.unwrap_or_else(|| Literal::new(None, return_type).into());
        }
        kept.extend(otherwise);
        FunctionCall::new_unchecked(ExprType::Case, kept, return_type).into()
    }
}

/// Fork: the branches that a projection over an `Expand` is the `UNION ALL` of, when
/// `plan` is `Project (Project | Filter)* Expand`.
///
/// An `Expand` outputs one copy of each input row per column subset: the copy of the subset `i`
/// holds the input columns of the subset (`NULL` for the other ones), then all the input columns,
/// then `flag = i`. The rows of `plan` computed from the copies of the subset `i` are therefore
/// the rows of its expressions and filters over the input of the `Expand`, with `flag` replaced
/// by the constant `i` and the columns of the `Expand` by what they hold in that copy; and the
/// rows of `plan` are the `UNION ALL` of these branches. A `CASE` on the flag then picks the same
/// arm for every row of a branch (`UnionScanMergeRule` writes the branches of the union it merged
/// that way): it is replaced by that arm, so that the branch shows the constants, the input
/// columns and the calls of injective functions it outputs.
///
/// The branches are only looked at to derive unique keys and functional dependencies, with the
/// rules of a `UNION ALL` (see [`union_discriminators`]). They are not part of the plan.
pub fn expand_branches(plan: &PlanRef) -> Option<Vec<PlanRef>> {
    let project = plan.as_logical_project()?;
    expand_branches_of(project.exprs(), &project.input())
}

/// [`expand_branches`] of the projection of `exprs` over `input`.
pub fn expand_branches_of(exprs: &[ExprImpl], input: &PlanRef) -> Option<Vec<PlanRef>> {
    if !expand_branch_keys_enabled(&input.ctx()) {
        return None;
    }
    expand_branches_unchecked(exprs, input)
}

/// [`expand_branches_of`], whatever the session variables: the decomposition into branches is a
/// fact about the plan (used by `streaming_reduce_stream_key` too).
pub fn expand_branches_unchecked(exprs: &[ExprImpl], input: &PlanRef) -> Option<Vec<PlanRef>> {
    // The expressions and the conjuncts above the node reached, over its output.
    let mut exprs: Vec<ExprImpl> = exprs.to_vec();
    let mut conjuncts: Vec<ExprImpl> = vec![];
    let mut node = input.clone();
    let expand = loop {
        if let Some(below) = node.as_logical_project() {
            // A reduced stream key is relative to the input of its projection.
            if below.reduced_stream_key().is_some() {
                return None;
            }
            let through = |expr: ExprImpl| {
                SubstituteInputRef(|r: &InputRef| below.exprs()[r.index()].clone())
                    .rewrite_expr(expr)
            };
            exprs = exprs.into_iter().map(&through).collect();
            conjuncts = conjuncts.into_iter().map(&through).collect();
            let next = below.input();
            node = next;
        } else if let Some(filter) = node.as_logical_filter() {
            conjuncts.extend(filter.predicate().conjunctions.iter().cloned());
            let next = filter.input();
            node = next;
        } else {
            break node.as_logical_expand()?.clone();
        }
    };
    let input = expand.input();
    let input_len = input.schema().len();
    let subsets = expand.column_subsets();
    if subsets.len() < 2 {
        return None;
    }
    let branches = subsets
        .iter()
        .enumerate()
        .map(|(flag, subset)| {
            let specialize = |expr: &ExprImpl| -> ExprImpl {
                let substituted = SubstituteInputRef(|r: &InputRef| -> ExprImpl {
                    let index = r.index();
                    if index == 2 * input_len {
                        ExprImpl::literal_bigint(flag as i64)
                    } else if index >= input_len {
                        InputRef::new(index - input_len, r.return_type()).into()
                    } else if subset.contains(&index) {
                        InputRef::new(index, r.return_type()).into()
                    } else {
                        Literal::new(None, r.return_type()).into()
                    }
                })
                .rewrite_expr(expr.clone());
                ResolveConstantCase.rewrite_expr(substituted)
            };
            let conjunctions: Vec<ExprImpl> = conjuncts.iter().map(specialize).collect();
            let filtered = if conjunctions.is_empty() {
                input.clone()
            } else {
                LogicalFilter::create(input.clone(), Condition { conjunctions })
            };
            LogicalProject::create(filtered, exprs.iter().map(specialize).collect())
        })
        .collect();
    Some(branches)
}

/// Fork: the functional dependencies that a projection over an `Expand` gets from its branches
/// (see [`expand_branches`]), as a `UNION ALL` of them would.
pub fn expand_branch_functional_dependency(
    exprs: &[ExprImpl],
    input: &PlanRef,
) -> Option<FunctionalDependencySet> {
    let branches = expand_branches_of(exprs, input)?;
    let discriminators = union_discriminators(&branches);
    if discriminators.is_empty() {
        return None;
    }
    Some(union_functional_dependency(&branches, &discriminators))
}
