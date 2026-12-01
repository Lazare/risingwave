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

use std::ops::Range;

use risingwave_common::array::{Op, StreamChunk};
use risingwave_common::row::{Row, datum_identical};
use risingwave_common::types::{
    DataType, Datum, DatumRef, ScalarRefImpl, ToDatumRef, ToOwnedDatum,
};
use risingwave_common_estimate_size::EstimateSize;
use risingwave_expr::aggregate::{
    AggCall, AggStateDyn, AggregateFunction, AggregateState, BoxedAggregateFunction,
};
use risingwave_expr::{ExprError, Result, aggregate, build_aggregate};

/// Note that different from `min` and `max`, `first_value` doesn't ignore `NULL` values.
///
/// ```slt
/// statement ok
/// create table t(v1 int, ts int);
///
/// statement ok
/// insert into t values (null, 1), (2, 2), (null, 3);
///
/// query I
/// select first_value(v1 order by ts) from t;
/// ----
/// NULL
///
/// statement ok
/// drop table t;
/// ```
#[aggregate("first_value(any) -> any")]
fn first_value(state: &mut FirstValueState, input: Option<ScalarRefImpl<'_>>) {
    if state.0.is_none() {
        state.0 = Some(input.map(|x| x.into_scalar_impl()));
    }
}

#[derive(Debug, Clone, Default, EstimateSize)]
struct FirstValueState(Option<Datum>);

impl AggStateDyn for FirstValueState {}

impl From<&FirstValueState> for Datum {
    fn from(state: &FirstValueState) -> Self {
        if let Some(state) = &state.0 {
            state.clone()
        } else {
            None
        }
    }
}

/// The state is encoded as a list of the first value, empty when there is no value yet, so that a
/// first value `NULL` is kept.
impl risingwave_expr::aggregate::AggStateEncoding for FirstValueState {
    fn encoded_type(ctx: &risingwave_expr::expr::Context) -> risingwave_common::types::DataType {
        risingwave_common::types::DataType::list(ctx.return_type.clone())
    }

    fn encode(&self, ctx: &risingwave_expr::expr::Context) -> risingwave_expr::Result<Datum> {
        let list = risingwave_common::types::ListValue::from_datum_iter(
            &ctx.return_type,
            self.0.iter().cloned(),
        );
        Ok(Some(list.into()))
    }

    fn decode(datum: Datum, _: &risingwave_expr::expr::Context) -> risingwave_expr::Result<Self> {
        let first = match datum {
            Some(risingwave_common::types::ScalarImpl::List(list)) => list
                .iter()
                .next()
                .map(risingwave_common::types::ToOwnedDatum::to_owned_datum),
            _ => return Err(ExprError::InvalidState("expect a list".into())),
        };
        Ok(Self(first))
    }
}

/// Note that different from `min` and `max`, `last_value` doesn't ignore `NULL` values.
///
/// ```slt
/// statement ok
/// create table t(v1 int, ts int);
///
/// statement ok
/// insert into t values (null, 1), (2, 2), (null, 3);
///
/// query I
/// select last_value(v1 order by ts) from t;
/// ----
/// NULL
///
/// statement ok
/// drop table t;
/// ```
#[aggregate(
    "last_value(*) -> auto",
    state = "ref",
    type_infer = "|args| Ok(args[0].clone())"
)] // TODO(rc): `last_value(any) -> any`
fn last_value<T>(_: Option<T>, input: Option<T>) -> Option<T> {
    input
}

#[build_aggregate("internal_last_seen_value(any) -> any", internal)]
fn build_internal_last_seen_value(agg: &AggCall) -> Result<BoxedAggregateFunction> {
    Ok(Box::new(InternalLastSeenValue {
        return_type: agg.return_type.clone(),
    }))
}

/// The value of a column that the group key determines: the planner uses this aggregate for such
/// a column (`GROUP BY pk, col` becomes `GROUP BY pk`), so every row of a group holds the same
/// value whenever the input is consistent, that is at every barrier.
///
/// Between two barriers it is not: the changes of one update may reach the aggregation through
/// different actors, in any order. An update of `(k, 2)` to `(k, 5)` shuffled by both columns
/// upstream may arrive as `+(k, 5)`, `+(k, 2)`, `-(k, 2)` (an anti join emits the `+(k, 2)` when
/// its right row goes before its left row does). Keeping the last inserted value then leaves `2`.
///
/// The state therefore keeps the value of the last barrier (`base`) and the net number of rows
/// inserted since then for each value (`changes`, identical values only, see
/// [`datum_identical`]). At a barrier the rows of the group all hold the current value `v`: the
/// net count of `v` is positive when the value changed (no row held it at the base) or when rows
/// were added, the net count of any other value is zero or negative. The result is the value with
/// a positive net count, the last inserted one if several (when the input is not consistent, as
/// the last inserted value did before), and `base` otherwise. A `NULL` input is a value like any
/// other (the column may be updated to `NULL`).
///
/// The state is encoded as its result alone, which is everything it holds only when the rows of
/// the group all hold one value at that moment (or the group has no row): the decoded state then
/// starts from a valid base. Encoded at any other moment, the state would be decoded with a base
/// that the group never had and without the net counts. [`LastSeenState::is_uniform`] tells the
/// two apart, see `AggregateFunction::encodes_state_exactly`.
struct InternalLastSeenValue {
    return_type: DataType,
}

#[derive(Debug, Default)]
struct LastSeenState {
    /// The value at the last barrier, when the state was created or decoded.
    base: Datum,
    /// The net number of rows inserted since `base` was set, for each value (no zero count), in
    /// the order of their last insertion.
    changes: Vec<(Datum, i64)>,
}

impl EstimateSize for LastSeenState {
    fn estimated_heap_size(&self) -> usize {
        // The buffer of `changes` is allocated for its capacity (four entries on the first
        // change), not for its length.
        self.base.estimated_heap_size()
            + self.changes.capacity() * std::mem::size_of::<(Datum, i64)>()
            + self
                .changes
                .iter()
                .map(|(datum, _)| datum.estimated_heap_size())
                .sum::<usize>()
    }
}

impl AggStateDyn for LastSeenState {}

impl LastSeenState {
    fn apply(&mut self, op: Op, datum: DatumRef<'_>) {
        let insert = matches!(op, Op::Insert | Op::UpdateInsert);
        let delta = if insert { 1 } else { -1 };
        match (self.changes.iter())
            .position(|(value, _)| datum_identical(value.to_datum_ref(), datum))
        {
            Some(i) => {
                let count = self.changes[i].1 + delta;
                if count == 0 {
                    self.changes.remove(i);
                } else if insert {
                    // Keep the order of the last insertions.
                    let mut entry = self.changes.remove(i);
                    entry.1 = count;
                    self.changes.push(entry);
                } else {
                    self.changes[i].1 = count;
                }
            }
            None => self.changes.push((datum.to_owned_datum(), delta)),
        }
    }

    fn result(&self) -> Datum {
        match self.changes.iter().rev().find(|(_, count)| *count > 0) {
            Some((value, _)) => value.clone(),
            None => self.base.clone(),
        }
    }

    /// Whether the rows of the group all hold the same value now, [`Self::result`], or the group
    /// has no row. `row_count` is the number of rows of the group now.
    ///
    /// With `n` rows holding `base` when `base` was set, the rows now are `n` times `base` plus
    /// `changes`, and `n` is `row_count` minus the sum of `changes`. So the rows all hold `base`
    /// when `changes` has no other value, and they all hold another value `v` when `v` is the
    /// only other value in `changes` and its net count is `row_count` (the net count of `base`
    /// is then `-n`). This is exact whatever the order of the changes received so far.
    fn is_uniform(&self, row_count: i64) -> bool {
        if row_count < 0 {
            return false;
        }
        let mut base_count = 0;
        let mut other_count = None;
        for (value, count) in &self.changes {
            if datum_identical(value.to_datum_ref(), self.base.to_datum_ref()) {
                base_count = *count;
            } else if other_count.replace(*count).is_some() {
                // Two values other than the base.
                return false;
            }
        }
        match other_count {
            None => true,
            Some(count) => count == row_count && base_count <= 0,
        }
    }
}

#[async_trait::async_trait]
impl AggregateFunction for InternalLastSeenValue {
    fn return_type(&self) -> DataType {
        self.return_type.clone()
    }

    fn create_state(&self) -> Result<AggregateState> {
        Ok(AggregateState::Any(Box::<LastSeenState>::default()))
    }

    async fn update(&self, state: &mut AggregateState, input: &StreamChunk) -> Result<()> {
        let state = state.downcast_mut::<LastSeenState>();
        for (op, row) in input.rows() {
            state.apply(op, row.datum_at(0));
        }
        Ok(())
    }

    async fn update_range(
        &self,
        state: &mut AggregateState,
        input: &StreamChunk,
        range: Range<usize>,
    ) -> Result<()> {
        let state = state.downcast_mut::<LastSeenState>();
        for (op, row) in input.rows_in(range) {
            state.apply(op, row.datum_at(0));
        }
        Ok(())
    }

    async fn get_result(&self, state: &AggregateState) -> Result<Datum> {
        Ok(state.downcast_ref::<LastSeenState>().result())
    }

    /// The state is stored as its result, the value itself: the format of the states written
    /// before, so the intermediate state tables of existing streaming jobs are read the same.
    fn encode_state(&self, state: &AggregateState) -> Result<Datum> {
        Ok(state.downcast_ref::<LastSeenState>().result())
    }

    fn decode_state(&self, datum: Datum) -> Result<AggregateState> {
        Ok(AggregateState::Any(Box::new(LastSeenState {
            base: datum,
            changes: vec![],
        })))
    }

    fn encodes_state_exactly(&self, state: &AggregateState, row_count: i64) -> bool {
        state.downcast_ref::<LastSeenState>().is_uniform(row_count)
    }
}

#[aggregate("arg_min(any, any) -> any", rewritten)]
fn _arg_min() {}

#[aggregate("arg_max(any, any) -> any", rewritten)]
fn _arg_max() {}

#[cfg(test)]
mod tests {
    use risingwave_common::array::Op;
    use risingwave_common::types::{ScalarImpl, ScalarRefImpl};

    use super::LastSeenState;

    fn int(v: i32) -> Option<ScalarRefImpl<'static>> {
        Some(ScalarRefImpl::Int32(v))
    }

    fn result(state: &LastSeenState) -> Option<i32> {
        state.result().map(|v| match v {
            ScalarImpl::Int32(v) => v,
            _ => unreachable!(),
        })
    }

    #[test]
    fn test_last_seen_value_out_of_order() {
        // An update of the group from 2 to 5, whose changes arrive as +5, +2, -2.
        let mut state = LastSeenState::default();
        state.apply(Op::Insert, int(2));
        assert_eq!(result(&state), Some(2));
        let mut state = LastSeenState {
            base: Some(ScalarImpl::Int32(2)),
            changes: vec![],
        };
        state.apply(Op::Insert, int(5));
        state.apply(Op::Insert, int(2));
        state.apply(Op::Delete, int(2));
        state.apply(Op::Delete, int(2));
        assert_eq!(result(&state), Some(5));

        // The same value again after rows were deleted: the base.
        let mut state = LastSeenState {
            base: Some(ScalarImpl::Int32(7)),
            changes: vec![],
        };
        state.apply(Op::Insert, int(3));
        state.apply(Op::UpdateDelete, int(7));
        state.apply(Op::Delete, int(3));
        assert_eq!(result(&state), Some(7));

        // NULL is a value.
        let mut state = LastSeenState {
            base: Some(ScalarImpl::Int32(7)),
            changes: vec![],
        };
        state.apply(Op::UpdateDelete, int(7));
        state.apply(Op::UpdateInsert, None);
        assert_eq!(result(&state), None);
    }

    /// Applies the changes to a copy of the state and to its encoded and decoded form, and
    /// checks that both give the same result: what "encoded exactly" promises.
    fn assert_same_after(state: &LastSeenState, changes: &[(Op, Option<i32>)]) {
        let mut kept = LastSeenState {
            base: state.base.clone(),
            changes: state.changes.clone(),
        };
        let mut decoded = LastSeenState {
            base: state.result(),
            changes: vec![],
        };
        for (op, value) in changes {
            kept.apply(*op, value.map(ScalarRefImpl::Int32));
            decoded.apply(*op, value.map(ScalarRefImpl::Int32));
        }
        assert_eq!(result(&kept), result(&decoded));
    }

    #[test]
    fn test_last_seen_value_is_uniform() {
        // The sequence of the reordering bug: one row holding 2 is updated to 5, and the changes
        // arrive as +5, +2, -2, -2 (the row count is 1, 2, 3, 2, 1).
        let mut state = LastSeenState {
            base: Some(ScalarImpl::Int32(2)),
            changes: vec![],
        };
        assert!(state.is_uniform(1));
        state.apply(Op::Insert, int(5));
        assert!(!state.is_uniform(2));
        state.apply(Op::Insert, int(2));
        assert!(!state.is_uniform(3));
        // Encoded here (as 2, the last inserted value), the state would lose the row holding 5.
        assert_eq!(result(&state), Some(2));
        state.apply(Op::Delete, int(2));
        assert!(!state.is_uniform(2));
        state.apply(Op::Delete, int(2));
        assert!(state.is_uniform(1));
        assert_eq!(result(&state), Some(5));
        // From a uniform state, any later update gives the same result with the decoded state.
        assert_same_after(&state, &[(Op::Insert, Some(7)), (Op::Delete, Some(5))]);
        assert_same_after(&state, &[(Op::Insert, Some(2)), (Op::Delete, Some(5))]);
        assert_same_after(&state, &[(Op::Insert, Some(5))]);

        // A new group: uniform as long as it has seen one value.
        let mut state = LastSeenState::default();
        assert!(state.is_uniform(0));
        state.apply(Op::Insert, int(3));
        assert!(state.is_uniform(1));
        state.apply(Op::Insert, int(3));
        assert!(state.is_uniform(2));
        state.apply(Op::Insert, int(4));
        assert!(!state.is_uniform(3));
        state.apply(Op::Delete, int(3));
        assert!(!state.is_uniform(2));
        state.apply(Op::Delete, int(3));
        assert!(state.is_uniform(1));
        assert_eq!(result(&state), Some(4));

        // Rows added and removed with the value of the base.
        let mut state = LastSeenState {
            base: Some(ScalarImpl::Int32(7)),
            changes: vec![],
        };
        state.apply(Op::Insert, int(7));
        assert!(state.is_uniform(3));
        state.apply(Op::Delete, int(7));
        state.apply(Op::Delete, int(7));
        assert!(state.is_uniform(1));
        // The last row goes: the group is empty.
        state.apply(Op::Delete, int(7));
        assert!(state.is_uniform(0));

        // Some rows of the base remain next to the new value: three rows held 7, two were
        // deleted, two rows holding 9 were inserted.
        let mut state = LastSeenState {
            base: Some(ScalarImpl::Int32(7)),
            changes: vec![],
        };
        state.apply(Op::Delete, int(7));
        state.apply(Op::Delete, int(7));
        state.apply(Op::Insert, int(9));
        state.apply(Op::Insert, int(9));
        assert!(!state.is_uniform(3));
        state.apply(Op::Delete, int(7));
        assert!(state.is_uniform(2));

        // No row left, but the changes do not cancel: a delete arrived before its insert.
        let mut state = LastSeenState {
            base: Some(ScalarImpl::Int32(7)),
            changes: vec![],
        };
        state.apply(Op::Insert, int(9));
        state.apply(Op::Delete, int(8));
        assert!(!state.is_uniform(1));
        state.apply(Op::Delete, int(7));
        assert!(!state.is_uniform(0));

        // NULL is a value, and a negative row count is never uniform.
        let mut state = LastSeenState {
            base: None,
            changes: vec![],
        };
        state.apply(Op::Insert, int(1));
        state.apply(Op::Delete, None);
        assert!(state.is_uniform(1));
        assert!(!state.is_uniform(2));
        assert!(!state.is_uniform(-1));
    }

    #[test]
    fn test_last_seen_value_estimated_heap_size() {
        use risingwave_common_estimate_size::EstimateSize;

        let mut state = LastSeenState::default();
        assert_eq!(state.estimated_heap_size(), 0);
        state.apply(Op::Insert, int(2));
        // The whole buffer of the changes, not only the entry in use.
        assert!(state.changes.capacity() >= 1);
        assert_eq!(
            state.estimated_heap_size(),
            state.changes.capacity() * std::mem::size_of::<(Option<ScalarImpl>, i64)>()
        );
    }
}
