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
use risingwave_common::types::{DataType, Datum, ScalarImpl};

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

/// The input columns whose values the value of `expr` determines when `expr` is a call of an
/// injective function (see [`add_determined_columns`]), `None` otherwise.
pub fn injective_determined_columns(expr: &ExprImpl, input_len: usize) -> Option<FixedBitSet> {
    as_injective_call(expr)?;
    let mut columns = FixedBitSet::with_capacity(input_len);
    add_determined_columns(expr, &mut columns);
    columns.grow(input_len);
    Some(columns)
}

/// When `expr` is a call of an injective function, the position and the value of each argument
/// that is a constant (`NULL` included), with the id of the function: two calls of the same
/// function whose constants differ at one position never give the same value.
pub fn injective_constant_args(expr: &ExprImpl) -> Option<(i64, Vec<(usize, Datum)>)> {
    let call = as_injective_call(expr)?;
    let constants = call
        .args
        .iter()
        .enumerate()
        .filter_map(|(position, arg)| Some((position, arg.try_fold_const()?.ok()?)))
        .collect();
    Some((call.function_id, constants))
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
                FunctionCall::new(ExprType::Array, vec![col(2)])
                    .unwrap()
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
        let (id, constants) = injective_constant_args(&outer).unwrap();
        assert_eq!(id, 8);
        assert!(constants.is_empty());
        let with_constant = new_injective_marker(col(0), 9, vec![col(1), lit("k1")]);
        let (id, constants) = injective_constant_args(&with_constant).unwrap();
        assert_eq!(id, 9);
        assert_eq!(constants, vec![(1, Some(ScalarImpl::Utf8("k1".into())))]);
    }
}
