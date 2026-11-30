// Copyright 2024 RisingWave Labs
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

//! This module contains wrappers over `Aggregator` trait that implement `order by`, `filter`,
//! `distinct` and project.

mod distinct;
mod filter;
mod orderby;
mod projection;

use risingwave_expr::Result;
use risingwave_expr::aggregate::{
    AggCall, AggType, BoxedAggregateFunction, PbAggKind, build_append_only,
};

use self::distinct::Distinct;
use self::filter::*;
use self::orderby::{KeptRows, ProjectionOrderBy};
use self::projection::Projection;

/// Build an `BoxedAggregateFunction` from `AggCall`.
pub fn build(agg: &AggCall) -> Result<BoxedAggregateFunction> {
    let mut aggregator = build_append_only(agg)?;

    if agg.distinct {
        aggregator = Box::new(Distinct::new(agg.args.arg_types().to_vec(), aggregator));
    }
    if agg.column_orders.is_empty() {
        aggregator = Box::new(Projection::new(agg.args.val_indices().to_vec(), aggregator));
    } else {
        // `first_value` and `last_value` only read one of the ordered rows, so the other rows do
        // not need to be kept in the state.
        let kept_rows = match agg.agg_type {
            AggType::Builtin(PbAggKind::FirstValue) => KeptRows::First,
            AggType::Builtin(PbAggKind::LastValue) => KeptRows::Last,
            _ => KeptRows::All,
        };
        aggregator = Box::new(ProjectionOrderBy::new(
            agg.args.arg_types().to_vec(),
            agg.args.val_indices().to_vec(),
            agg.column_orders.clone(),
            kept_rows,
            aggregator,
        ));
    }
    if let Some(expr) = &agg.filter {
        aggregator = Box::new(Filter::new(expr.clone(), aggregator));
    }

    Ok(aggregator)
}

#[cfg(test)]
mod tests {
    use risingwave_common::array::{DataChunk, StreamChunk};
    use risingwave_common::row::OwnedRow;
    use risingwave_common::types::{DataType, Datum, ScalarImpl, literal_type_match};
    use risingwave_expr::aggregate::{AggArgs, AggCall, AggregateState};
    use risingwave_expr::expr::LiteralExpression;
    use risingwave_expr::sig::{FUNCTION_REGISTRY, FuncName, SigDataType};

    use super::*;

    /// Encodes and decodes the state as the batch hash aggregation does when it spills, checks
    /// that the encoded state has the declared type and returns the decoded state.
    fn spill_state(
        agg: &BoxedAggregateFunction,
        state: &AggregateState,
        name: &str,
    ) -> AggregateState {
        let encoded = agg
            .encode_state(state)
            .unwrap_or_else(|e| panic!("{name} cannot encode its state: {e}"));
        let encoded_type = agg.encoded_state_type();
        assert!(
            literal_type_match(&encoded_type, encoded.as_ref()),
            "{name}: the encoded state {encoded:?} is not of type {encoded_type}"
        );
        let mut builder = encoded_type.create_array_builder(1);
        builder.append(&encoded);
        agg.decode_state(builder.finish().datum_at(0))
            .unwrap_or_else(|e| panic!("{name} cannot decode its state: {e}"))
    }

    /// A chunk of the given rows, with a column of each type.
    fn chunk(types: &[DataType], rows: &[Vec<Datum>]) -> StreamChunk {
        let rows = rows.iter().cloned().map(OwnedRow::new).collect::<Vec<_>>();
        DataChunk::from_rows(&rows, types).into()
    }

    /// A value of the type parsed from one of the texts, or `NULL`.
    fn sample(data_type: &DataType, texts: &[&str]) -> Datum {
        texts
            .iter()
            .find_map(|text| ScalarImpl::from_text(text, data_type).ok())
    }

    /// Every built-in aggregate function, as the batch hash aggregation builds it, with and
    /// without `DISTINCT`, encodes and decodes its state: the aggregation spills the states to
    /// disk when they do not fit in memory.
    #[tokio::test]
    async fn every_aggregate_function_spills_its_state() {
        let mut checked = vec![];
        for sig in FUNCTION_REGISTRY.iter_aggregates() {
            let FuncName::Aggregate(kind) = sig.name else {
                continue;
            };
            let Some(arg_types) = (sig.inputs_type.iter())
                .map(|ty| match ty {
                    SigDataType::Exact(ty) => Some(ty.clone()),
                    SigDataType::Any => Some(DataType::Int32),
                    SigDataType::AnyArray => Some(DataType::list(DataType::Int32)),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
            else {
                continue;
            };
            let Ok(return_type) = (sig.type_infer)(&arg_types) else {
                continue;
            };
            // The fraction of the percentiles, and the relative error of `approx_percentile`.
            let direct_args = [0.5, 0.01]
                .map(|v| {
                    LiteralExpression::new(DataType::Float64, Some(ScalarImpl::Float64(v.into())))
                })
                .to_vec();
            let row = |texts: &[&str]| -> Vec<Datum> {
                arg_types.iter().map(|ty| sample(ty, texts)).collect()
            };
            let rows = [row(&["1", "{1}"]), row(&["2", "{2}"]), row(&["1", "{1}"])];
            let null_row = vec![None; arg_types.len()];

            for distinct in [false, true] {
                if distinct && arg_types.is_empty() {
                    continue;
                }
                let name = format!("{sig:?} distinct={distinct}");
                let agg_call = AggCall {
                    agg_type: AggType::Builtin(kind),
                    args: AggArgs::from_iter(arg_types.iter().cloned().zip(0..)),
                    return_type: return_type.clone(),
                    column_orders: vec![],
                    filter: None,
                    distinct,
                    direct_args: direct_args.clone(),
                };
                // Functions rewritten by the frontend cannot be built.
                let Ok(agg) = build(&agg_call) else {
                    continue;
                };

                // Some functions refuse a `NULL` argument, such as the key of `jsonb_object_agg`.
                let mut first = chunk(&arg_types, &[rows[0].clone(), null_row.clone()]);
                let mut state = agg.create_state().unwrap();
                if agg.update(&mut state, &first).await.is_err() {
                    first = chunk(&arg_types, &rows[..1]);
                    state = agg.create_state().unwrap();
                    agg.update(&mut state, &first).await.unwrap();
                }
                let second = chunk(&arg_types, &rows[1..]);

                // An empty state.
                let empty = spill_state(&agg, &agg.create_state().unwrap(), &name);
                assert_eq!(
                    agg.get_result(&empty).await.unwrap(),
                    agg.get_result(&agg.create_state().unwrap()).await.unwrap(),
                    "{name}"
                );

                // A state that is updated again after it was decoded.
                let mut decoded = spill_state(&agg, &state, &name);
                agg.update(&mut decoded, &second).await.unwrap();
                agg.update(&mut state, &second).await.unwrap();
                assert_eq!(
                    agg.get_result(&decoded).await.unwrap(),
                    agg.get_result(&state).await.unwrap(),
                    "{name}"
                );
                checked.push(name);
            }
        }
        // Make sure that the functions are registered.
        assert!(checked.len() > 100, "{checked:#?}");
    }
}
