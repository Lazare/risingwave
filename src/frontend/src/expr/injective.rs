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

//! Fork: functions declared `WITH (unsafe_assume_injective = true)`.
//!
//! The user asserts that such a function is injective in all its arguments jointly: two calls
//! with different arguments (`NULL` compared as a value) never return the same value, so the value
//! of a call determines its arguments. The planner derives functional dependencies and unique keys
//! from it. A collision gives results that differ from PostgreSQL (two rows that a `GROUP BY` of
//! the value would merge are kept apart, for instance).
//!
//! A SQL function is inlined at bind time: the binder wraps its inlined body in a marker,
//! `InternalInjective(body, function id, arg1, .., argn)`, whose value is `body`. Its arguments
//! are ordinary inputs, so every rewriter of the optimizer keeps them in line with the body; the
//! marker of a nested call is part of the body of the outer one. The marker never reaches a
//! compute node: it is serialized as its body ([`crate::expr::FunctionCall`]). Another scalar
//! function declared injective is recognized from its catalog.

use fixedbitset::FixedBitSet;
use risingwave_common::types::{DataType, Datum, ScalarImpl, ToOwnedDatum};
use risingwave_common::util::iter_util::ZipEqFast;

use super::{Expr, ExprImpl, ExprType, FunctionCall, Literal};

/// Wraps the inlined `body` of a call of an injective SQL function.
pub fn new_injective_marker(body: ExprImpl, function_id: u32, args: Vec<ExprImpl>) -> ExprImpl {
    let return_type = body.return_type();
    let mut inputs = Vec::with_capacity(args.len() + 2);
    inputs.push(body);
    inputs.push(Literal::new(Some(ScalarImpl::Int64(function_id as i64)), DataType::Int64).into());
    inputs.extend(args);
    FunctionCall::new_unchecked(ExprType::InternalInjective, inputs, return_type).into()
}

/// The value of a marker: its body.
pub fn injective_marker_body(call: &FunctionCall) -> &ExprImpl {
    debug_assert_eq!(call.func_type(), ExprType::InternalInjective);
    &call.inputs()[0]
}

/// A call of an injective function: the id of the function and its arguments.
pub struct InjectiveCall<'a> {
    pub function_id: i64,
    pub args: &'a [ExprImpl],
}

/// The call of an injective function that `expr` is, if any: a marker, or a call of a scalar
/// UDF declared injective.
pub fn as_injective_call(expr: &ExprImpl) -> Option<InjectiveCall<'_>> {
    match expr {
        ExprImpl::FunctionCall(call) if call.func_type() == ExprType::InternalInjective => {
            let function_id = match call.inputs()[1].as_literal()?.get_data() {
                Some(ScalarImpl::Int64(id)) => *id,
                _ => return None,
            };
            Some(InjectiveCall {
                function_id,
                args: &call.inputs()[2..],
            })
        }
        ExprImpl::UserDefinedFunction(udf) if udf.catalog.unsafe_assume_injective => {
            Some(InjectiveCall {
                function_id: udf.catalog.id.as_raw_id() as i64,
                args: &udf.args,
            })
        }
        _ => None,
    }
}

/// Whether a cast from `from` to `to` is injective: two different values never give the same
/// result.
fn is_injective_cast(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    match (from, to) {
        (a, b) if a == b => true,
        (Int16, Int32 | Int64 | Decimal) | (Int32, Int64 | Decimal) | (Int64, Decimal) => true,
        (Int16 | Int32 | Int64 | Serial | Decimal | Boolean | Varchar, Varchar) => true,
        (Date | Time | Timestamp | Timestamptz, Varchar) => true,
        _ => false,
    }
}

/// Adds to `columns` the input columns whose values the value of `expr` determines through
/// injective functions: an input reference determines itself; an injective call, an array or row
/// constructor and an injective cast determine what each of their arguments determines. A literal
/// determines nothing (it is constant). Any other expression determines nothing known.
fn add_determined_columns(expr: &ExprImpl, columns: &mut FixedBitSet) {
    if let Some(input_ref) = expr.as_input_ref() {
        columns.grow(input_ref.index() + 1);
        columns.insert(input_ref.index());
        return;
    }
    if let Some(call) = as_injective_call(expr) {
        for arg in call.args {
            add_determined_columns(arg, columns);
        }
        return;
    }
    if let ExprImpl::FunctionCall(call) = expr {
        match call.func_type() {
            ExprType::Array | ExprType::Row => {
                for input in call.inputs() {
                    add_determined_columns(input, columns);
                }
            }
            ExprType::Cast
                if call.inputs().len() == 1
                    && is_injective_cast(&call.inputs()[0].return_type(), &call.return_type()) =>
            {
                add_determined_columns(&call.inputs()[0], columns);
            }
            _ => {}
        }
    }
}

/// The input columns whose values the value of `expr` determines for every row taken alone (see
/// [`add_determined_columns`]): the column itself for an input reference, the columns that the
/// arguments determine for a call of an injective function, an array or row constructor or an
/// injective cast. Empty for any other expression.
pub fn message_determined_columns(expr: &ExprImpl, input_len: usize) -> FixedBitSet {
    let mut columns = FixedBitSet::with_capacity(input_len);
    add_determined_columns(expr, &mut columns);
    columns.grow(input_len);
    columns
}

/// The input columns whose values the value of `expr` determines when `expr` is a call of an
/// injective function (see [`add_determined_columns`]), `None` otherwise.
pub fn injective_determined_columns(expr: &ExprImpl, input_len: usize) -> Option<FixedBitSet> {
    as_injective_call(expr)?;
    let mut columns = FixedBitSet::with_capacity(input_len);
    add_determined_columns(expr, &mut columns);
    columns.grow(input_len);
    Some(columns)
}

/// What is known of the value of an argument: a constant, or an array with a known number of
/// elements, some of which are constants.
#[derive(Debug, Clone, PartialEq)]
pub enum ArgShape {
    Constant(Datum),
    Array(Vec<Option<Datum>>),
}

impl ArgShape {
    fn of(expr: &ExprImpl) -> Option<Self> {
        if let Some(Ok(value)) = expr.try_fold_const() {
            return Some(match &value {
                Some(ScalarImpl::List(list)) => {
                    Self::Array(list.iter().map(|v| Some(v.to_owned_datum())).collect())
                }
                _ => Self::Constant(value),
            });
        }
        match expr {
            ExprImpl::FunctionCall(call) if call.func_type() == ExprType::Array => {
                Some(Self::Array(
                    call.inputs()
                        .iter()
                        .map(|input| input.try_fold_const().and_then(|v| v.ok()))
                        .collect(),
                ))
            }
            _ => None,
        }
    }

    /// Whether no value of this shape is a value of the other one.
    pub fn is_disjoint(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Constant(a), Self::Constant(b)) => a != b,
            (Self::Array(a), Self::Array(b)) => {
                a.len() != b.len()
                    || a.iter()
                        .zip_eq_fast(b)
                        .any(|(x, y)| matches!((x, y), (Some(x), Some(y)) if x != y))
            }
            _ => false,
        }
    }
}

/// When `expr` is a call of an injective function, the id of the function and the shape of each
/// argument whose value is partly known (see [`ArgShape`]), by position: two calls of the same
/// function whose arguments at one position have disjoint shapes never give the same value.
pub fn injective_arg_shapes(expr: &ExprImpl) -> Option<(i64, Vec<(usize, ArgShape)>)> {
    let call = as_injective_call(expr)?;
    let shapes = call
        .args
        .iter()
        .enumerate()
        .filter_map(|(position, arg)| Some((position, ArgShape::of(arg)?)))
        .collect();
    Some((call.function_id, shapes))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::InputRef;

    #[test]
    fn determined_columns_through_nested_markers() {
        let col = |i: usize| -> ExprImpl { InputRef::new(i, DataType::Varchar).into() };
        let lit = |s: &str| -> ExprImpl {
            Literal::new(Some(ScalarImpl::Utf8(s.into())), DataType::Varchar).into()
        };
        // The inner marker determines column 1 and the array of column 2; the outer one adds
        // column 3. Column 0 is only in the body.
        let inner = new_injective_marker(
            col(0),
            7,
            vec![
                lit("ns"),
                col(1),
                FunctionCall::new_unchecked(
                    ExprType::Array,
                    vec![col(2)],
                    DataType::Varchar.list(),
                )
                .into(),
            ],
        );
        let outer = new_injective_marker(inner.clone(), 8, vec![inner, col(3)]);
        let columns = injective_determined_columns(&outer, 5).unwrap();
        assert_eq!(columns.ones().collect::<Vec<_>>(), vec![1, 2, 3]);
        // Not an injective call.
        assert!(injective_determined_columns(&col(0), 5).is_none());
        // A non-injective cast determines nothing.
        let cast = FunctionCall::new_unchecked(
            ExprType::Cast,
            vec![InputRef::new(4, DataType::Varchar).into()],
            DataType::Int32,
        );
        let marker = new_injective_marker(col(0), 9, vec![cast.into()]);
        assert_eq!(
            injective_determined_columns(&marker, 5)
                .unwrap()
                .count_ones(..),
            0
        );
        let (id, shapes) = injective_arg_shapes(&outer).unwrap();
        assert_eq!(id, 8);
        assert!(shapes.is_empty());
        let with_constant = new_injective_marker(col(0), 9, vec![col(1), lit("k1")]);
        let (id, shapes) = injective_arg_shapes(&with_constant).unwrap();
        assert_eq!(id, 9);
        assert_eq!(
            shapes,
            vec![(1, ArgShape::Constant(Some(ScalarImpl::Utf8("k1".into()))))]
        );
        // Arrays of different lengths, or with different constants at one element, are disjoint.
        let array = |inputs: Vec<ExprImpl>| -> ExprImpl {
            FunctionCall::new_unchecked(ExprType::Array, inputs, DataType::Varchar.list()).into()
        };
        let one = ArgShape::of(&array(vec![lit("a")])).unwrap();
        let two = ArgShape::of(&array(vec![lit("b"), col(1)])).unwrap();
        let two_same = ArgShape::of(&array(vec![lit("b"), col(2)])).unwrap();
        let two_other = ArgShape::of(&array(vec![lit("c"), col(2)])).unwrap();
        assert!(one.is_disjoint(&two));
        assert!(!two.is_disjoint(&two_same));
        assert!(two.is_disjoint(&two_other));
    }
}
