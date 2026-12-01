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

//! Flush of the dirty groups before the barrier in an aggregation that has an
//! `internal_last_seen_value` call: the groups whose rows do not all hold one value stay dirty,
//! the others may be written, evicted and read back in the middle of an epoch.
//!
//! The input has two columns, the group key and the column that the group key determines. The
//! aggregation computes `internal_last_seen_value` of the second and the row count.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::{FutureExt, StreamExt};
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use risingwave_common::array::{Op, StreamChunk};
use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
use risingwave_common::hash::SerializedKey;
use risingwave_common::row::{OwnedRow, Row};
use risingwave_common::types::{DataType, ScalarImpl};
use risingwave_common::util::epoch::test_epoch;
use risingwave_common::util::sort_util::OrderType;
use risingwave_expr::aggregate::{AggCall, AggType, PbAggKind};
use risingwave_expr::expr::build_from_pretty;
use risingwave_pb::stream_plan::PbAggNodeVersion;
use risingwave_storage::memory::MemoryStateStore;

use super::{HashAggExecutor, flush_before_barrier};
use crate::common::table::state_table::StateTable;
use crate::common::table::test_utils::gen_pbtable_with_value_indices;
use crate::executor::aggregate::{AggExecutorArgs, AggStateStorage, HashAggExecutorExtraArgs};
use crate::executor::test_utils::agg_executor::{create_agg_state_storage, generate_agg_schema};
use crate::executor::test_utils::{MessageSender, MockSource};
use crate::executor::{ActorContext, BoxedMessageStream, Executor, ExecutorInfo, Message};

const LAST_SEEN: &str = "(internal_last_seen_value:int4 $1:int4)";
const ROW_COUNT: &str = "(count:int8)";
const ROW_COUNT_INDEX: usize = 1;

/// The threshold on the dirty groups of an ordinary node: never reached in these tests.
const NEVER_BEFORE_BARRIER: usize = 64 << 20;
/// A threshold that every chunk reaches.
const AFTER_EVERY_CHUNK: usize = 1;

/// A change of the input: the operation, the group key and the value of the column.
type Change = (Op, i32, Option<i32>);

/// What the downstream holds: for each group, the value and the row count.
type View = BTreeMap<i32, (Option<i32>, i64)>;

fn plain_calls() -> Vec<AggCall> {
    vec![
        AggCall::from_pretty(LAST_SEEN),
        AggCall::from_pretty(ROW_COUNT),
    ]
}

type TestExecutor = HashAggExecutor<SerializedKey, MemoryStateStore>;

async fn new_hash_agg(
    agg_calls: Vec<AggCall>,
    max_dirty_groups_heap_size: usize,
    emit_on_window_close: bool,
    watermark: Arc<AtomicU64>,
) -> (MessageSender, ExecutorInfo, TestExecutor) {
    build_hash_agg(
        2,
        vec![],
        agg_calls,
        ROW_COUNT_INDEX,
        max_dirty_groups_heap_size,
        emit_on_window_close,
        watermark,
    )
    .await
}

/// An aggregation grouped by the first of `input_columns` integer columns. A `max` call gets a
/// materialized input state, as on an input that is not append-only (it needs a stream key); the
/// other calls a value state.
async fn build_hash_agg(
    input_columns: usize,
    stream_key: Vec<usize>,
    agg_calls: Vec<AggCall>,
    row_count_index: usize,
    max_dirty_groups_heap_size: usize,
    emit_on_window_close: bool,
    watermark: Arc<AtomicU64>,
) -> (MessageSender, ExecutorInfo, TestExecutor) {
    let fields = vec![Field::unnamed(DataType::Int32); input_columns];
    let schema = Schema {
        fields: fields.clone(),
    };
    let (tx, source) = MockSource::channel();
    let input = source.into_executor(schema, stream_key.clone());
    let group_key_indices = vec![0];
    let store = MemoryStateStore::new();
    // Like the table that the frontend plans: the group key, then one column per call, and the
    // columns of the calls as its value, which is what a group reads back.
    let column_types = std::iter::once(DataType::Int32)
        .chain(agg_calls.iter().map(|call| call.return_type.clone()));
    let column_descs = column_types
        .enumerate()
        .map(|(i, data_type)| ColumnDesc::unnamed(ColumnId::new(i as i32), data_type))
        .collect();
    let table_catalog = gen_pbtable_with_value_indices(
        TableId::new(0),
        column_descs,
        vec![OrderType::ascending()],
        vec![0],
        0,
        (1..=agg_calls.len()).collect(),
    );
    let intermediate_state_table =
        StateTable::from_table_catalog_inconsistent_op(&table_catalog, store.clone(), None).await;
    let info = ExecutorInfo::for_test(
        generate_agg_schema(&input, &agg_calls, Some(&group_key_indices)),
        vec![],
        "HashAggExecutor".to_owned(),
        1,
    );
    let mut storages = vec![];
    for (i, call) in agg_calls.iter().enumerate() {
        storages.push(match call.agg_type {
            AggType::Builtin(PbAggKind::Max) => {
                create_agg_state_storage(
                    store.clone(),
                    TableId::new(1 + i as u32),
                    call,
                    &group_key_indices,
                    &stream_key,
                    fields.clone(),
                    false,
                )
                .await
            }
            _ => AggStateStorage::Value,
        });
    }
    let executor = HashAggExecutor::new(AggExecutorArgs {
        version: PbAggNodeVersion::LATEST,
        input,
        actor_ctx: ActorContext::for_test(123),
        info: info.clone(),
        extreme_cache_size: 1024,
        agg_calls,
        row_count_index,
        storages,
        intermediate_state_table,
        distinct_dedup_tables: Default::default(),
        watermark_epoch: watermark,
        extra: HashAggExecutorExtraArgs {
            group_key_indices,
            chunk_size: 1024,
            max_dirty_groups_heap_size,
            emit_on_window_close,
        },
    })
    .unwrap();
    (tx, info, executor)
}

/// A running aggregation, the view that its output maintains, and the sequence that makes its
/// group cache evict: every entry when a chunk is sent with `evict`, none otherwise.
struct Run {
    tx: MessageSender,
    stream: BoxedMessageStream,
    watermark: Arc<AtomicU64>,
    view: View,
    epoch: u64,
    /// The rows emitted before the barrier of their epoch.
    rows_before_barrier: usize,
    /// The output column of the row count.
    count_col: usize,
    /// The output column of a `max` call, if any, and its value for each group in the view.
    max_col: Option<usize>,
    max_view: BTreeMap<i32, Option<i32>>,
}

impl Run {
    async fn start(
        mut tx: MessageSender,
        info: ExecutorInfo,
        executor: TestExecutor,
        watermark: Arc<AtomicU64>,
    ) -> Self {
        let executor: Executor = (info, executor).into();
        let mut stream = executor.execute();
        tx.push_barrier(test_epoch(1), false);
        let first = stream.next().await.unwrap().unwrap();
        assert!(matches!(first, Message::Barrier(_)));
        Self {
            tx,
            stream,
            watermark,
            view: View::new(),
            epoch: 1,
            rows_before_barrier: 0,
            count_col: 2,
            max_col: None,
            max_view: BTreeMap::new(),
        }
    }

    /// Applies an output chunk to the view. An output that does not fit what the view holds (a
    /// group inserted twice, a deleted row that is not the one emitted before) is an error.
    fn apply(&mut self, chunk: &StreamChunk) -> Result<(), String> {
        for (op, row) in chunk.rows() {
            let key = row.datum_at(0).unwrap().into_int32();
            let value = row.datum_at(1).map(|value| value.into_int32());
            let count = row.datum_at(self.count_col).unwrap().into_int64();
            if let Some(col) = self.max_col {
                let max = row.datum_at(col).map(|max| max.into_int32());
                let follows = match op {
                    Op::Insert | Op::UpdateInsert => self.max_view.insert(key, max).is_none(),
                    Op::Delete | Op::UpdateDelete => self.max_view.remove(&key) == Some(max),
                };
                if !follows {
                    return Err(format!(
                        "group {key}: the max {max:?} does not follow what was emitted"
                    ));
                }
            }
            match op {
                Op::Insert | Op::UpdateInsert => {
                    if self.view.insert(key, (value, count)).is_some() {
                        return Err(format!("group {key} is inserted twice"));
                    }
                }
                Op::Delete | Op::UpdateDelete => {
                    let held = self.view.remove(&key);
                    if held != Some((value, count)) {
                        return Err(format!(
                            "group {key}: {:?} is deleted, {held:?} was emitted",
                            (value, count)
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// Sends a chunk, lets the aggregation process it, and applies what it emits before the
    /// barrier. Returns the number of rows emitted.
    fn chunk(&mut self, changes: &[Change], evict: bool) -> Result<usize, String> {
        let rows: Vec<_> = (changes.iter())
            .map(|(op, key, value)| {
                let key = Some(ScalarImpl::Int32(*key));
                (*op, OwnedRow::new(vec![key, value.map(ScalarImpl::Int32)]))
            })
            .collect();
        let data_types = [DataType::Int32, DataType::Int32];
        self.send(StreamChunk::from_rows(&rows, &data_types), evict)
    }

    /// Like [`Self::chunk`], with the chunk of any input.
    fn send(&mut self, chunk: StreamChunk, evict: bool) -> Result<usize, String> {
        let sequence = if evict { u64::MAX } else { 0 };
        self.watermark.store(sequence, Ordering::Relaxed);
        self.tx.push_chunk(chunk);
        let mut emitted = 0;
        while let Some(message) = self.stream.next().now_or_never() {
            match message.unwrap().unwrap() {
                Message::Chunk(chunk) => {
                    emitted += chunk.cardinality();
                    self.apply(&chunk)?;
                }
                _ => panic!("only chunks are expected before the barrier"),
            }
        }
        self.rows_before_barrier += emitted;
        Ok(emitted)
    }

    /// Sends a barrier and applies what the aggregation emits until it forwards the barrier.
    async fn barrier(&mut self) -> Result<(), String> {
        self.epoch += 1;
        self.tx.push_barrier(test_epoch(self.epoch), false);
        loop {
            match self.stream.next().await.unwrap().unwrap() {
                Message::Chunk(chunk) => self.apply(&chunk)?,
                Message::Barrier(_) => return Ok(()),
                Message::Watermark(_) => panic!("no watermark is expected"),
            }
        }
    }
}

fn view(groups: &[(i32, Option<i32>, i64)]) -> View {
    (groups.iter())
        .map(|(key, value, count)| (*key, (*value, *count)))
        .collect()
}

/// New groups, whose rows hold one value: they can always be flushed. After a flush that left
/// groups dirty, the next one waits until the dirty groups have doubled: these make them so.
const FILLERS: usize = 4;

fn with_fillers(changes: &[Change], next_filler: &mut i32) -> Vec<Change> {
    let mut changes = changes.to_vec();
    for _ in 0..FILLERS {
        *next_filler += 1;
        changes.push((Op::Insert, *next_filler, Some(0)));
    }
    changes
}

/// The sequence of the correction note `last-seen-value-reordering.md`: the row `(1, 2)` is
/// updated to `(1, 5)` and the changes reach the aggregation as `+(1, 5)`, `+(1, 2)`, `-(1, 2)`,
/// `-(1, 2)`, one chunk each, with a flush after every chunk and every cache entry evicted.
#[tokio::test]
async fn test_last_seen_value_reordering_with_flush_and_eviction() {
    let watermark = Arc::new(AtomicU64::new(0));
    let (tx, info, executor) =
        new_hash_agg(plain_calls(), AFTER_EVERY_CHUNK, false, watermark.clone()).await;
    assert_eq!(
        executor.flush_before_barrier_for_test(),
        (AFTER_EVERY_CHUNK, true)
    );
    let mut run = Run::start(tx, info, executor, watermark).await;
    let mut next_filler = 1000;
    // Sends the changes with new groups, and returns the rows emitted besides those of the new
    // groups, which are always flushed.
    let mut send = |run: &mut Run, changes: &[Change]| {
        let emitted = run.chunk(&with_fillers(changes, &mut next_filler), true);
        emitted.map(|rows| rows - FILLERS)
    };
    let group = |run: &Run, key: i32| run.view.get(&key).copied();

    // A new group whose rows hold one value is flushed (and evicted) at once.
    assert_eq!(send(&mut run, &[(Op::Insert, 1, Some(2))]), Ok(1));
    assert_eq!(group(&run, 1), Some((Some(2), 1)));
    run.barrier().await.unwrap();
    assert_eq!(group(&run, 1), Some((Some(2), 1)));

    // The group is read back from the intermediate state table. Its rows hold two values until
    // the last change: it stays dirty, nothing is written or emitted for it.
    assert_eq!(send(&mut run, &[(Op::Insert, 1, Some(5))]), Ok(0));
    assert_eq!(send(&mut run, &[(Op::Insert, 1, Some(2))]), Ok(0));
    assert_eq!(send(&mut run, &[(Op::Delete, 1, Some(2))]), Ok(0));
    assert_eq!(group(&run, 1), Some((Some(2), 1)));
    // Its only row holds 5: it is flushed with that value before the barrier, and evicted.
    assert_eq!(send(&mut run, &[(Op::Delete, 1, Some(2))]), Ok(2));
    assert_eq!(group(&run, 1), Some((Some(5), 1)));
    run.barrier().await.unwrap();
    assert_eq!(group(&run, 1), Some((Some(5), 1)));

    // Read back again, with 5 as its base: the row goes, then comes back with another value.
    assert_eq!(send(&mut run, &[(Op::Delete, 1, Some(5))]), Ok(1));
    assert_eq!(group(&run, 1), None);
    assert_eq!(send(&mut run, &[(Op::Insert, 1, Some(7))]), Ok(1));
    assert_eq!(group(&run, 1), Some((Some(7), 1)));
    // A second group in flight stays dirty alone.
    let in_flight = [(Op::Insert, 2, Some(1)), (Op::Insert, 2, Some(3))];
    assert_eq!(send(&mut run, &in_flight), Ok(0));
    assert_eq!(send(&mut run, &[(Op::Insert, 1, Some(7))]), Ok(2));
    assert_eq!(group(&run, 1), Some((Some(7), 2)));
    assert_eq!(group(&run, 2), None);
    assert_eq!(send(&mut run, &[(Op::Delete, 2, Some(1))]), Ok(1));
    assert_eq!(group(&run, 2), Some((Some(3), 1)));
    run.barrier().await.unwrap();
    assert_eq!(group(&run, 1), Some((Some(7), 2)));
    assert_eq!(group(&run, 2), Some((Some(3), 1)));
    // The new groups, one row each.
    assert_eq!(run.view.len(), 2 + (next_filler - 1000) as usize);
}

/// The same sequence when every dirty group is flushed after every chunk, as the aggregation did
/// before the correction: the group keeps the stale value.
#[tokio::test]
async fn test_last_seen_value_reordering_is_wrong_when_every_group_is_flushed() {
    let watermark = Arc::new(AtomicU64::new(0));
    let (tx, info, executor) =
        new_hash_agg(plain_calls(), AFTER_EVERY_CHUNK, false, watermark.clone()).await;
    let executor = executor.flush_inexact_groups_for_test(AFTER_EVERY_CHUNK);
    let mut run = Run::start(tx, info, executor, watermark).await;

    run.chunk(&[(Op::Insert, 1, Some(2))], true).unwrap();
    run.barrier().await.unwrap();
    for change in [
        (Op::Insert, 1, Some(5)),
        (Op::Insert, 1, Some(2)),
        (Op::Delete, 1, Some(2)),
        (Op::Delete, 1, Some(2)),
    ] {
        // Flushed and evicted in the middle of the update.
        assert_eq!(run.chunk(&[change], true), Ok(2));
    }
    run.barrier().await.unwrap();
    assert_eq!(run.view, view(&[(1, Some(2), 1)]));
}

/// When the row count of the group does not tell how many rows `internal_last_seen_value` saw,
/// the aggregation keeps its dirty groups until the barrier, whatever the threshold.
#[tokio::test]
async fn test_last_seen_value_fallback_never_flushes_before_barrier() {
    let filter = || build_from_pretty("(greater_than:boolean $1:int4 0:int4)");
    let last_seen = || AggCall::from_pretty(LAST_SEEN);
    let row_count = || AggCall::from_pretty(ROW_COUNT);
    let distinct = |mut call: AggCall| {
        call.distinct = true;
        call
    };
    let value = || AggStateStorage::<MemoryStateStore>::Value;
    let decide = |calls: Vec<AggCall>, emit_on_window_close: bool| {
        let storages: Vec<_> = calls.iter().map(|_| value()).collect();
        flush_before_barrier(
            &calls,
            &storages,
            ROW_COUNT_INDEX,
            emit_on_window_close,
            AFTER_EVERY_CHUNK,
        )
    };
    let never = (usize::MAX, false);

    // The plain calls: the groups that can be encoded exactly are flushed.
    assert_eq!(
        decide(vec![last_seen(), row_count()], false),
        (AFTER_EVERY_CHUNK, true)
    );
    // No `internal_last_seen_value`: every group is flushed, as before.
    assert_eq!(
        decide(
            vec![AggCall::from_pretty("(sum:int8 $1:int4)"), row_count()],
            false
        ),
        (AFTER_EVERY_CHUNK, false)
    );
    // A filter or a deduplication on `internal_last_seen_value` or on the row count call.
    assert_eq!(
        decide(vec![last_seen().with_filter(filter()), row_count()], false),
        never
    );
    assert_eq!(
        decide(vec![distinct(last_seen()), row_count()], false),
        never
    );
    assert_eq!(
        decide(vec![last_seen(), row_count().with_filter(filter())], false),
        never
    );
    assert_eq!(
        decide(vec![last_seen(), distinct(row_count())], false),
        never
    );
    // One plain call does not make up for another.
    assert_eq!(
        decide(
            vec![last_seen(), row_count(), last_seen().with_filter(filter())],
            false
        ),
        never
    );
    // A row count call that counts the non-NULL values of a column, or is not a count.
    assert_eq!(
        decide(
            vec![last_seen(), AggCall::from_pretty("(count:int8 $1:int4)")],
            false
        ),
        never
    );
    assert_eq!(
        decide(
            vec![last_seen(), AggCall::from_pretty("(sum0:int8 $1:int4)")],
            false
        ),
        never
    );
    // Emit on window close.
    assert_eq!(decide(vec![last_seen(), row_count()], true), never);

    // The executor: with a filter on `internal_last_seen_value`, the reordering sequence gives
    // nothing before the barrier, and the right value at the barrier.
    let watermark = Arc::new(AtomicU64::new(0));
    let calls = vec![last_seen().with_filter(filter()), row_count()];
    let (tx, info, executor) =
        new_hash_agg(calls, AFTER_EVERY_CHUNK, false, watermark.clone()).await;
    assert_eq!(executor.flush_before_barrier_for_test(), never);
    let mut run = Run::start(tx, info, executor, watermark).await;
    assert_eq!(run.chunk(&[(Op::Insert, 1, Some(2))], true), Ok(0));
    run.barrier().await.unwrap();
    assert_eq!(run.view, view(&[(1, Some(2), 1)]));
    for change in [
        (Op::Insert, 1, Some(5)),
        (Op::Insert, 1, Some(2)),
        (Op::Delete, 1, Some(2)),
        (Op::Delete, 1, Some(2)),
    ] {
        assert_eq!(run.chunk(&[change], true), Ok(0));
    }
    run.barrier().await.unwrap();
    assert_eq!(run.view, view(&[(1, Some(5), 1)]));
    assert_eq!(run.rows_before_barrier, 0);
}

/// The rows `(group key, value, row id)` of the mixed aggregation below, as a chunk.
fn id_chunk(rows: &[(Op, i32, i32, i32)]) -> StreamChunk {
    let rows: Vec<_> = (rows.iter())
        .map(|(op, key, value, id)| {
            let row = [*key, *value, *id].map(|datum| Some(ScalarImpl::Int32(datum)));
            (*op, OwnedRow::new(row.to_vec()))
        })
        .collect();
    StreamChunk::from_rows(&rows, &[DataType::Int32, DataType::Int32, DataType::Int32])
}

/// `internal_last_seen_value` of the value next to a `max` of the row id, which has a
/// materialized input state, on new groups that arrive in the order of the group key (the output
/// of a locality provider during a backfill), then on updates of every group. Returns the number
/// of rows emitted before a barrier.
async fn replay_mixed_calls(threshold: usize, evict: bool) -> Result<usize, String> {
    const GROUPS: i32 = 60;
    let watermark = Arc::new(AtomicU64::new(0));
    let calls = vec![
        AggCall::from_pretty(LAST_SEEN),
        AggCall::from_pretty("(max:int4 $2:int4)"),
        AggCall::from_pretty(ROW_COUNT),
    ];
    let (tx, info, executor) =
        build_hash_agg(3, vec![2], calls, 2, threshold, false, watermark.clone()).await;
    assert_eq!(executor.flush_before_barrier_for_test(), (threshold, true));
    let mut run = Run::start(tx, info, executor, watermark).await;
    run.count_col = 3;
    run.max_col = Some(2);
    let old = |key: i32| key % 5;
    let new = |key: i32| key % 5 + 10;
    // What the view must hold at a barrier: the value and the two rows of each group, and the
    // largest row id of each group.
    let check = |run: &Run,
                 step: &str,
                 value: &dyn Fn(i32) -> i32,
                 first_id: i32,
                 keys: &mut dyn Iterator<Item = i32>|
     -> Result<(), String> {
        let keys: Vec<i32> = keys.collect();
        let expected: View = (keys.iter())
            .map(|key| (*key, (Some(value(*key)), 2)))
            .collect();
        let expected_max: BTreeMap<i32, Option<i32>> = (keys.iter())
            .map(|key| (*key, Some(first_id + 2 * key + 1)))
            .collect();
        if run.view != expected || run.max_view != expected_max {
            return Err(format!("{step}: {:?} {:?}", run.view, run.max_view));
        }
        Ok(())
    };

    // The backfill: two rows per group, in the order of the group key, in chunks of three rows.
    let mut rows = vec![];
    for key in 0..GROUPS {
        rows.push((Op::Insert, key, old(key), 2 * key));
        rows.push((Op::Insert, key, old(key), 2 * key + 1));
    }
    for chunk in rows.chunks(3) {
        run.send(id_chunk(chunk), evict)?;
    }
    run.barrier().await?;
    check(&run, "after the backfill", &old, 0, &mut (0..GROUPS))?;

    // Every group gets another value: the old rows first for the even groups, the new rows
    // first for the odd ones, whose rows then hold two values for a while.
    let mut rows = vec![];
    for key in 0..GROUPS {
        let deletes = [0, 1].map(|i| (Op::Delete, key, old(key), 2 * key + i));
        let inserts = [0, 1].map(|i| (Op::Insert, key, new(key), 1000 + 2 * key + i));
        if key % 2 == 0 {
            rows.extend(deletes);
            rows.extend(inserts);
        } else {
            rows.extend(inserts);
            rows.extend(deletes);
        }
    }
    for chunk in rows.chunks(3) {
        run.send(id_chunk(chunk), evict)?;
    }
    run.barrier().await?;
    check(&run, "after the updates", &new, 1000, &mut (0..GROUPS))?;

    // The even groups go.
    let mut rows = vec![];
    for key in (0..GROUPS).step_by(2) {
        rows.push((Op::Delete, key, new(key), 1000 + 2 * key));
        rows.push((Op::Delete, key, new(key), 1000 + 2 * key + 1));
    }
    for chunk in rows.chunks(3) {
        run.send(id_chunk(chunk), evict)?;
    }
    run.barrier().await?;
    check(
        &run,
        "after the deletions",
        &new,
        1000,
        &mut (1..GROUPS).step_by(2),
    )?;
    Ok(run.rows_before_barrier)
}

/// The groups of an aggregation that mixes `internal_last_seen_value` with materialized input
/// states are flushed before the barrier like the others, when their rows hold one value.
#[tokio::test]
async fn test_last_seen_value_with_materialized_input_calls() {
    assert_eq!(replay_mixed_calls(NEVER_BEFORE_BARRIER, false).await, Ok(0));
    let rows_before_barrier = replay_mixed_calls(AFTER_EVERY_CHUNK, true).await.unwrap();
    // Most of the groups of the backfill are flushed before its barrier.
    assert!(rows_before_barrier > 30, "{rows_before_barrier}");
}

/// One epoch of a random input: its chunks, each with whether the cache is evicted while the
/// chunk is processed, and what the view must hold at the barrier.
struct Epoch {
    chunks: Vec<(Vec<Change>, bool)>,
    expected: View,
}

const RANDOM_CASES: u64 = 200;
const RANDOM_EPOCHS: usize = 8;
const RANDOM_GROUPS: i32 = 24;
const RANDOM_ACTORS: usize = 3;

fn random_value(rng: &mut SmallRng) -> Option<i32> {
    if rng.random_bool(0.1) {
        None
    } else {
        Some(rng.random_range(0..5))
    }
}

/// A random input. In each epoch about half of the groups are updated once or twice: the rows
/// of a group (one to three, all holding the same value) are deleted, and rows with another
/// value are inserted, or none. Rows that appear and disappear within the epoch are added, like
/// those an anti join emits when its right row goes before its left row. The changes are then
/// delivered by several actors: the changes of one group and one value go through the same
/// actor, in their order (so a row is never deleted before it is inserted), and the actors are
/// interleaved at random and cut into chunks at random. At the end of the epoch the rows of a
/// group all hold one value again: the input is consistent at the barriers only.
fn random_input(seed: u64) -> Vec<Epoch> {
    let mut rng = SmallRng::seed_from_u64(seed);
    let evict_ratio = [1.0, 0.5, 0.1][(seed % 3) as usize];
    let mut groups = View::new();
    let mut epochs = vec![];
    for _ in 0..RANDOM_EPOCHS {
        let mut actors = vec![VecDeque::<Change>::new(); RANDOM_ACTORS];
        for key in 0..RANDOM_GROUPS {
            if !rng.random_bool(0.6) {
                continue;
            }
            for _ in 0..rng.random_range(1..=2) {
                let old = groups.get(&key).copied();
                let new = if rng.random_bool(0.15) {
                    None
                } else {
                    Some((random_value(&mut rng), rng.random_range(1..=3i64)))
                };
                let mut changes: Vec<Change> = vec![];
                if let Some((value, count)) = old {
                    changes.extend((0..count).map(|_| (Op::Delete, key, value)));
                }
                if let Some((value, count)) = new {
                    changes.extend((0..count).map(|_| (Op::Insert, key, value)));
                }
                for _ in 0..rng.random_range(0..=2) {
                    let value = match (rng.random_range(0..3), old, new) {
                        (0, Some((value, _)), _) | (1, _, Some((value, _))) => value,
                        _ => random_value(&mut rng),
                    };
                    let insert_at = rng.random_range(0..=changes.len());
                    changes.insert(insert_at, (Op::Insert, key, value));
                    let delete_at = rng.random_range(insert_at + 1..=changes.len());
                    changes.insert(delete_at, (Op::Delete, key, value));
                }
                for change in changes {
                    let (_, key, value) = change;
                    let actor = key as usize * 31 + value.map_or(7, |value| value as usize + 11);
                    actors[actor % RANDOM_ACTORS].push_back(change);
                }
                match new {
                    Some(rows) => groups.insert(key, rows),
                    None => groups.remove(&key),
                };
            }
        }

        let mut merged = vec![];
        loop {
            let ready: Vec<usize> = (0..RANDOM_ACTORS)
                .filter(|actor| !actors[*actor].is_empty())
                .collect();
            if ready.is_empty() {
                break;
            }
            let actor = ready[rng.random_range(0..ready.len())];
            for _ in 0..rng.random_range(1..=3) {
                merged.extend(actors[actor].pop_front());
            }
        }
        let mut chunks = vec![];
        let mut rest = merged.as_slice();
        while !rest.is_empty() {
            let len = rng.random_range(1..=6).min(rest.len());
            let (chunk, tail) = rest.split_at(len);
            chunks.push((chunk.to_vec(), rng.random_bool(evict_ratio)));
            rest = tail;
        }
        epochs.push(Epoch {
            chunks,
            expected: groups.clone(),
        });
    }
    epochs
}

#[derive(Clone, Copy, PartialEq)]
enum Flush {
    /// At the barrier only, without eviction: the aggregation as it was.
    AtBarrier,
    /// After every chunk, the groups that can be encoded exactly.
    ExactGroups,
    /// After every chunk, every group: what the aggregation must not do.
    EveryGroup,
}

/// Runs the input and checks the view against the input at every barrier. Returns the number of
/// rows emitted before the barrier of their epoch.
async fn replay(epochs: &[Epoch], flush: Flush) -> Result<usize, String> {
    let watermark = Arc::new(AtomicU64::new(0));
    let threshold = match flush {
        Flush::AtBarrier => NEVER_BEFORE_BARRIER,
        Flush::ExactGroups | Flush::EveryGroup => AFTER_EVERY_CHUNK,
    };
    let (tx, info, mut executor) =
        new_hash_agg(plain_calls(), threshold, false, watermark.clone()).await;
    if flush == Flush::EveryGroup {
        executor = executor.flush_inexact_groups_for_test(threshold);
    }
    let mut run = Run::start(tx, info, executor, watermark).await;
    for (i, epoch) in epochs.iter().enumerate() {
        for (changes, evict) in &epoch.chunks {
            run.chunk(changes, *evict && flush != Flush::AtBarrier)?;
        }
        run.barrier().await?;
        if run.view != epoch.expected {
            return Err(format!(
                "epoch {i}: the view holds {:?} instead of {:?}",
                run.view, epoch.expected
            ));
        }
    }
    Ok(run.rows_before_barrier)
}

/// `RANDOM_CASES` random inputs of `RANDOM_EPOCHS` epochs over `RANDOM_GROUPS` groups, each run
/// twice: by an aggregation that only flushes at the barrier and never evicts (the reference),
/// and by one that flushes after every chunk the groups it can, while its cache is evicted
/// during every chunk, every other chunk or one chunk in ten (by thirds of the cases). Both must
/// give the rows of the input at every barrier.
#[tokio::test]
async fn test_last_seen_value_random_flush_and_eviction() {
    let mut rows_before_barrier = 0;
    let mut chunks = 0;
    for seed in 0..RANDOM_CASES {
        let epochs = random_input(seed);
        chunks += epochs.iter().map(|epoch| epoch.chunks.len()).sum::<usize>();
        assert_eq!(
            replay(&epochs, Flush::AtBarrier).await,
            Ok(0),
            "seed {seed}, flush at the barrier"
        );
        match replay(&epochs, Flush::ExactGroups).await {
            Ok(rows) => rows_before_barrier += rows,
            Err(error) => panic!("seed {seed}, flush before the barrier: {error}"),
        }
    }
    println!(
        "{RANDOM_CASES} inputs, {chunks} chunks, {rows_before_barrier} rows emitted before a barrier"
    );
    // The flush before the barrier is exercised: on average at least one row per chunk in ten.
    assert!(rows_before_barrier * 10 > chunks);
}

/// The random inputs do catch an aggregation that flushes every group before the barrier.
#[tokio::test]
async fn test_last_seen_value_random_inputs_catch_inexact_flush() {
    let mut wrong = 0;
    for seed in 0..RANDOM_CASES {
        if replay(&random_input(seed), Flush::EveryGroup)
            .await
            .is_err()
        {
            wrong += 1;
        }
    }
    println!("{wrong} of {RANDOM_CASES} inputs give a wrong view");
    assert!(wrong * 10 > RANDOM_CASES);
}
