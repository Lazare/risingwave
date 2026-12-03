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

//! New groups of a hash aggregation: a group without a row in the intermediate state table has
//! no row in the materialized input tables and in the distinct deduplication tables either, which
//! are then not read for it (`AggGroup::assume_empty_in_storage`).
//!
//! The input has the columns `(k, v, w, id)`, all integers, with the stream key `id`, grouped by
//! `k`. The aggregation computes `count(*)`, `max(v)` and `min(w)` (materialized inputs with a
//! top-N cache), `array_agg(v order by id)` (a materialized input with a cache of every row) and
//! `count(distinct v)` (a deduplication table). Every run is checked against a model of the
//! input, with the new groups read from storage or not.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::{FutureExt, StreamExt};
use itertools::Itertools;
use rand::rngs::SmallRng;
use rand::{Rng, SeedableRng};
use risingwave_common::array::{ListValue, Op, StreamChunk};
use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, Schema, TableId};
use risingwave_common::hash::SerializedKey;
use risingwave_common::row::{OwnedRow, Row};
use risingwave_common::types::{DataType, ScalarImpl};
use risingwave_common::util::epoch::{EpochPair, test_epoch};
use risingwave_common::util::sort_util::{ColumnOrder, OrderType};
use risingwave_expr::aggregate::AggCall;
use risingwave_pb::catalog::PbTable;
use risingwave_pb::stream_plan::PbAggNodeVersion;
use risingwave_storage::memory::MemoryStateStore;

use super::HashAggExecutor;
use crate::common::StateTableColumnMapping;
use crate::common::table::state_table::StateTable;
use crate::common::table::test_utils::gen_pbtable_with_value_indices;
use crate::executor::aggregate::{AggExecutorArgs, AggStateStorage, HashAggExecutorExtraArgs};
use crate::executor::test_utils::agg_executor::generate_agg_schema;
use crate::executor::test_utils::{MessageSender, MockSource};
use crate::executor::{ActorContext, BoxedMessageStream, Executor, ExecutorInfo, Message};

const CALLS: [&str; 5] = [
    "(count:int8)",
    "(max:int4 $1:int4)",
    "(min:int4 $2:int4)",
    "(array_agg:int4[] $1:int4 orderby $3:asc)",
    "(count:int8 $1:int4 distinct)",
];
const INPUT_COLUMNS: usize = 4;
const STREAM_KEY: usize = 3;
const INTERMEDIATE_TABLE: u32 = 100;
const DEDUP_TABLE: u32 = 110;

/// A row of the input: `(k, v, w, id)`.
type InputRow = [i32; 4];

/// A materialized input table: the input columns it holds (the group key first), how many of
/// them form its primary key and in which order, and the order of the call.
struct MinputTable {
    call: usize,
    columns: Vec<usize>,
    pk_orders: Vec<OrderType>,
    order_columns: Vec<ColumnOrder>,
}

/// The tables that the frontend plans for the materialized input calls.
fn minput_tables() -> Vec<MinputTable> {
    let (asc, desc) = (OrderType::ascending(), OrderType::descending());
    vec![
        // max(v): k, v descending, id.
        MinputTable {
            call: 1,
            columns: vec![0, 1, 3],
            pk_orders: vec![asc, desc, asc],
            order_columns: vec![ColumnOrder::new(1, desc), ColumnOrder::new(3, asc)],
        },
        // min(w): k, w ascending, id.
        MinputTable {
            call: 2,
            columns: vec![0, 2, 3],
            pk_orders: vec![asc, asc, asc],
            order_columns: vec![ColumnOrder::new(2, asc), ColumnOrder::new(3, asc)],
        },
        // array_agg(v order by id): k, id, then v outside the primary key.
        MinputTable {
            call: 3,
            columns: vec![0, 3, 1],
            pk_orders: vec![asc, asc],
            order_columns: vec![ColumnOrder::new(3, asc)],
        },
    ]
}

fn int_columns(n: usize) -> Vec<ColumnDesc> {
    (0..n)
        .map(|i| ColumnDesc::unnamed(ColumnId::new(i as i32), DataType::Int32))
        .collect()
}

fn minput_catalog(table: &MinputTable) -> PbTable {
    let n = table.columns.len();
    gen_pbtable_with_value_indices(
        TableId::new(INTERMEDIATE_TABLE + 1 + table.call as u32),
        int_columns(n),
        table.pk_orders.clone(),
        (0..table.pk_orders.len()).collect(),
        1,
        (0..n).collect(),
    )
}

/// The deduplication table of `count(distinct v)`: k, v, then the count of the call.
fn dedup_catalog() -> PbTable {
    let mut columns = int_columns(2);
    columns.push(ColumnDesc::unnamed(ColumnId::new(2), DataType::Int64));
    gen_pbtable_with_value_indices(
        TableId::new(DEDUP_TABLE),
        columns,
        vec![OrderType::ascending(), OrderType::ascending()],
        vec![0, 1],
        1,
        vec![2],
    )
}

fn intermediate_catalog(calls: &[AggCall]) -> PbTable {
    let column_types =
        std::iter::once(DataType::Int32).chain(calls.iter().map(|call| call.return_type.clone()));
    let column_descs = column_types
        .enumerate()
        .map(|(i, data_type)| ColumnDesc::unnamed(ColumnId::new(i as i32), data_type))
        .collect();
    gen_pbtable_with_value_indices(
        TableId::new(INTERMEDIATE_TABLE),
        column_descs,
        vec![OrderType::ascending()],
        vec![0],
        1,
        (1..=calls.len()).collect(),
    )
}

type TestExecutor = HashAggExecutor<SerializedKey, MemoryStateStore>;

/// How the aggregation of a run behaves.
#[derive(Clone, Copy, Debug)]
struct Mode {
    /// Whether the new groups are read from storage, as before `assume_new_groups_empty`.
    read_new_groups: bool,
    /// Whether the dirty groups are flushed after every chunk, so that a group can be written,
    /// evicted and created again from storage within an epoch.
    flush_every_chunk: bool,
    /// The capacity of the top-N caches of `max` and `min`.
    extreme_cache_size: usize,
    /// Whether the deduplication table accepts an insert over a row it holds, which only the
    /// test of the rows that a consistent input never leaves needs.
    lenient_dedup_table: bool,
}

/// An aggregation over the tables of `store`, which may hold the state of an earlier run.
async fn build(
    store: MemoryStateStore,
    mode: Mode,
    watermark: Arc<AtomicU64>,
) -> (MessageSender, ExecutorInfo, TestExecutor) {
    let fields = vec![Field::unnamed(DataType::Int32); INPUT_COLUMNS];
    let (tx, source) = MockSource::channel();
    let input = source.into_executor(Schema::new(fields), vec![STREAM_KEY]);
    let calls = CALLS.iter().map(AggCall::from_pretty).collect_vec();
    let group_key_indices = vec![0];

    let mut storages = (0..calls.len())
        .map(|_| AggStateStorage::Value)
        .collect_vec();
    for table in minput_tables() {
        storages[table.call] = AggStateStorage::MaterializedInput {
            table: StateTable::from_table_catalog(&minput_catalog(&table), store.clone(), None)
                .await,
            mapping: StateTableColumnMapping::new(table.columns.clone(), None),
            order_columns: table.order_columns.clone(),
        };
    }
    let intermediate_state_table =
        StateTable::from_table_catalog(&intermediate_catalog(&calls), store.clone(), None).await;
    let dedup_table = if mode.lenient_dedup_table {
        StateTable::from_table_catalog_inconsistent_op(&dedup_catalog(), store, None).await
    } else {
        StateTable::from_table_catalog(&dedup_catalog(), store, None).await
    };

    let info = ExecutorInfo::for_test(
        generate_agg_schema(&input, &calls, Some(&group_key_indices)),
        vec![0],
        "HashAggExecutor".to_owned(),
        1,
    );
    let mut executor = HashAggExecutor::new(AggExecutorArgs {
        version: PbAggNodeVersion::LATEST,
        input,
        actor_ctx: ActorContext::for_test(123),
        info: info.clone(),
        extreme_cache_size: mode.extreme_cache_size,
        agg_calls: calls,
        row_count_index: 0,
        storages,
        intermediate_state_table,
        distinct_dedup_tables: [(1, dedup_table)].into_iter().collect(),
        watermark_epoch: watermark,
        extra: HashAggExecutorExtraArgs {
            group_key_indices,
            chunk_size: 1024,
            max_dirty_groups_heap_size: 64 << 20,
            emit_on_window_close: false,
        },
    })
    .unwrap();
    if mode.read_new_groups {
        executor = executor.read_new_groups_for_test();
    }
    if mode.flush_every_chunk {
        executor = executor.flush_inexact_groups_for_test(1);
    }
    (tx, info, executor)
}

/// What the downstream holds: the output row of each group.
type View = BTreeMap<i32, OwnedRow>;

/// The input as it is at a barrier: the row of each id.
type Model = BTreeMap<i32, InputRow>;

/// The output rows that `model` gives.
fn expected_view(model: &Model) -> View {
    let mut groups: BTreeMap<i32, Vec<&InputRow>> = BTreeMap::new();
    for row in model.values() {
        groups.entry(row[0]).or_default().push(row);
    }
    (groups.into_iter())
        .map(|(k, rows)| {
            // The rows of the model are in the order of their id.
            let count = rows.len() as i64;
            let max = rows.iter().map(|row| row[1]).max().unwrap();
            let min = rows.iter().map(|row| row[2]).min().unwrap();
            let array = ListValue::from_iter(rows.iter().map(|row| row[1]));
            let distinct = rows.iter().map(|row| row[1]).unique().count() as i64;
            let row = OwnedRow::new(vec![
                Some(ScalarImpl::Int32(k)),
                Some(ScalarImpl::Int64(count)),
                Some(ScalarImpl::Int32(max)),
                Some(ScalarImpl::Int32(min)),
                Some(ScalarImpl::List(array)),
                Some(ScalarImpl::Int64(distinct)),
            ]);
            (k, row)
        })
        .collect()
}

fn chunk_of(changes: &[(Op, InputRow)]) -> StreamChunk {
    let rows = (changes.iter())
        .map(|(op, row)| {
            let row = row.map(|datum| Some(ScalarImpl::Int32(datum)));
            (*op, OwnedRow::new(row.to_vec()))
        })
        .collect_vec();
    StreamChunk::from_rows(&rows, &vec![DataType::Int32; INPUT_COLUMNS])
}

/// A running aggregation and the view that its output maintains. Its group cache (and the cache
/// of its deduplication) evicts every entry while a chunk sent with `evict` is processed.
struct Run {
    tx: MessageSender,
    stream: BoxedMessageStream,
    watermark: Arc<AtomicU64>,
    view: View,
    epoch: u64,
}

impl Run {
    /// Starts an aggregation at the barrier of `epoch`, on the state that `store` holds.
    async fn start(store: MemoryStateStore, mode: Mode, epoch: u64, view: View) -> Self {
        let watermark = Arc::new(AtomicU64::new(0));
        let (mut tx, info, executor) = build(store, mode, watermark.clone()).await;
        let executor: Executor = (info, executor).into();
        let mut stream = executor.execute();
        tx.push_barrier(test_epoch(epoch), false);
        let first = stream.next().await.unwrap().unwrap();
        assert!(matches!(first, Message::Barrier(_)));
        Self {
            tx,
            stream,
            watermark,
            view,
            epoch,
        }
    }

    /// Applies an output chunk to the view. An output that does not fit what the view holds (a
    /// group inserted twice, a deleted row that is not the one emitted before) is an error.
    fn apply(&mut self, chunk: &StreamChunk) -> Result<(), String> {
        for (op, row) in chunk.rows() {
            let row = row.to_owned_row();
            let key = row.datum_at(0).unwrap().into_int32();
            match op {
                Op::Insert | Op::UpdateInsert => {
                    if let Some(held) = self.view.insert(key, row) {
                        return Err(format!("group {key} is inserted twice, it held {held:?}"));
                    }
                }
                Op::Delete | Op::UpdateDelete => {
                    let held = self.view.remove(&key);
                    if held.as_ref() != Some(&row) {
                        return Err(format!(
                            "group {key}: {row:?} is deleted, {held:?} was held"
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    fn send(&mut self, changes: &[(Op, InputRow)], evict: bool) -> Result<(), String> {
        let sequence = if evict { u64::MAX } else { 0 };
        self.watermark.store(sequence, Ordering::Relaxed);
        self.tx.push_chunk(chunk_of(changes));
        while let Some(message) = self.stream.next().now_or_never() {
            match message.unwrap().unwrap() {
                Message::Chunk(chunk) => self.apply(&chunk)?,
                _ => panic!("only chunks are expected before the barrier"),
            }
        }
        Ok(())
    }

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

/// One epoch of input: its chunks, each with whether the caches are evicted while it is
/// processed, the rows of the input at its barrier, and whether the aggregation restarts from
/// its state tables after the barrier (a recovery).
struct Epoch {
    chunks: Vec<(Vec<(Op, InputRow)>, bool)>,
    model: Model,
    restart: bool,
}

/// Runs the epochs and checks the view at every barrier.
async fn replay(epochs: &[Epoch], mode: Mode) -> Result<(), String> {
    let store = MemoryStateStore::new();
    let mut run = Run::start(store.clone(), mode, 1, View::new()).await;
    for (i, epoch) in epochs.iter().enumerate() {
        for (changes, evict) in &epoch.chunks {
            run.send(changes, *evict)?;
        }
        run.barrier().await?;
        let expected = expected_view(&epoch.model);
        if run.view != expected {
            return Err(format!(
                "epoch {i}: the view holds {:?} instead of {expected:?}",
                run.view
            ));
        }
        if epoch.restart {
            let (next_epoch, view) = (run.epoch + 1, std::mem::take(&mut run.view));
            drop(run);
            run = Run::start(store.clone(), mode, next_epoch, view).await;
        }
    }
    Ok(())
}

/// Every mode: new groups read or not, flushed at the barrier or after every chunk, top-N caches
/// that hold every row of a group or two rows.
fn modes() -> Vec<Mode> {
    let mut modes = vec![];
    for read_new_groups in [false, true] {
        for flush_every_chunk in [false, true] {
            for extreme_cache_size in [1024, 2] {
                modes.push(Mode {
                    read_new_groups,
                    flush_every_chunk,
                    extreme_cache_size,
                    lenient_dedup_table: false,
                });
            }
        }
    }
    modes
}

/// Builds the epochs of a scenario from its changes, keeping the model up to date.
struct Scenario {
    model: Model,
    epochs: Vec<Epoch>,
    chunks: Vec<(Vec<(Op, InputRow)>, bool)>,
}

impl Scenario {
    fn new() -> Self {
        Self {
            model: Model::new(),
            epochs: vec![],
            chunks: vec![],
        }
    }

    fn chunk(&mut self, changes: Vec<(Op, InputRow)>, evict: bool) {
        for (op, row) in &changes {
            match op {
                Op::Insert | Op::UpdateInsert => {
                    assert!(self.model.insert(row[STREAM_KEY], *row).is_none());
                }
                Op::Delete | Op::UpdateDelete => {
                    assert_eq!(self.model.remove(&row[STREAM_KEY]), Some(*row));
                }
            }
        }
        self.chunks.push((changes, evict));
    }

    fn barrier(&mut self, restart: bool) {
        self.epochs.push(Epoch {
            chunks: std::mem::take(&mut self.chunks),
            model: self.model.clone(),
            restart,
        });
    }

    /// The changes that delete every row of group `k`.
    fn delete_group(&self, k: i32) -> Vec<(Op, InputRow)> {
        (self.model.values())
            .filter(|row| row[0] == k)
            .map(|row| (Op::Delete, *row))
            .collect()
    }
}

fn inserts(rows: &[InputRow]) -> Vec<(Op, InputRow)> {
    rows.iter().map(|row| (Op::Insert, *row)).collect()
}

/// New groups, groups whose rows all go and come back in the same epoch or in a later one,
/// updates that retract every row of a group, and restarts with groups present and absent.
#[tokio::test]
async fn test_new_groups_deleted_and_created_again() {
    let mut s = Scenario::new();
    // New groups 1 and 2, with duplicate values of `v`.
    s.chunk(
        inserts(&[[1, 5, 50, 1], [1, 7, 40, 2], [1, 5, 60, 3], [2, 3, 30, 4]]),
        false,
    );
    s.chunk(inserts(&[[2, 9, 10, 5]]), true);
    s.barrier(false);

    // Group 1 goes and comes back with other rows in the same epoch, group 2 goes.
    let delete_1 = s.delete_group(1);
    s.chunk(delete_1, true);
    s.chunk(inserts(&[[1, 2, 20, 6], [1, 8, 70, 7]]), true);
    let delete_2 = s.delete_group(2);
    s.chunk(delete_2, true);
    s.barrier(false);

    // Group 2 comes back in a later epoch; every row of group 1 is updated, the largest value
    // first, so that the cache of `max` becomes empty in the middle.
    s.chunk(inserts(&[[2, 4, 15, 8]]), true);
    s.chunk(
        vec![
            (Op::UpdateDelete, [1, 8, 70, 7]),
            (Op::UpdateInsert, [1, 1, 71, 7]),
            (Op::UpdateDelete, [1, 2, 20, 6]),
            (Op::UpdateInsert, [1, 3, 21, 6]),
        ],
        true,
    );
    // A group that comes and goes within one chunk, then comes back in the next one.
    s.chunk(
        vec![(Op::Insert, [3, 6, 6, 9]), (Op::Delete, [3, 6, 6, 9])],
        false,
    );
    s.chunk(inserts(&[[3, 6, 7, 10]]), true);
    s.barrier(true);

    // After the restart: group 1 is present, group 4 is new, group 2 goes and comes back.
    s.chunk(inserts(&[[1, 9, 1, 11], [4, 1, 1, 12]]), true);
    let delete_2 = s.delete_group(2);
    s.chunk(delete_2, true);
    s.chunk(inserts(&[[2, 5, 5, 13], [2, 5, 6, 14]]), false);
    s.barrier(true);

    // After another restart, group 3 goes and group 2 gets a row moved from group 1.
    let delete_3 = s.delete_group(3);
    s.chunk(delete_3, false);
    s.chunk(
        vec![
            (Op::UpdateDelete, [1, 9, 1, 11]),
            (Op::UpdateInsert, [2, 9, 1, 11]),
        ],
        true,
    );
    s.barrier(false);
    let epochs = s.epochs;

    for mode in modes() {
        if let Err(error) = replay(&epochs, mode).await {
            panic!("{mode:?}: {error}");
        }
    }
}

const RANDOM_CASES: u64 = 120;
const RANDOM_EPOCHS: usize = 8;
const RANDOM_GROUPS: i32 = 6;

/// A random input over a few groups: inserts, deletes, updates that may move a row to another
/// group, and deletions of every row of a group, in chunks of one to eight changes, with caches
/// evicted at random and restarts after some barriers.
fn random_input(seed: u64) -> Vec<Epoch> {
    let mut rng = SmallRng::seed_from_u64(seed);
    let mut s = Scenario::new();
    let mut next_id = 0;
    let mut new_row = |rng: &mut SmallRng, k: i32| {
        next_id += 1;
        [k, rng.random_range(0..4), rng.random_range(0..20), next_id]
    };
    for _ in 0..RANDOM_EPOCHS {
        for _ in 0..rng.random_range(1..=5) {
            let mut changes: Vec<(Op, InputRow)> = vec![];
            for _ in 0..rng.random_range(1..=8) {
                // The rows of the model with the changes of this chunk applied.
                let mut current = s.model.clone();
                for (op, row) in &changes {
                    match op {
                        Op::Insert | Op::UpdateInsert => current.insert(row[STREAM_KEY], *row),
                        Op::Delete | Op::UpdateDelete => current.remove(&row[STREAM_KEY]),
                    };
                }
                let existing = current.values().copied().collect_vec();
                let choice = rng.random_range(0..10);
                if existing.is_empty() || choice < 4 {
                    let k = rng.random_range(0..RANDOM_GROUPS);
                    changes.push((Op::Insert, new_row(&mut rng, k)));
                } else if choice < 6 {
                    let row = existing[rng.random_range(0..existing.len())];
                    changes.push((Op::Delete, row));
                } else if choice < 9 {
                    let row = existing[rng.random_range(0..existing.len())];
                    let k = if rng.random_bool(0.2) {
                        rng.random_range(0..RANDOM_GROUPS)
                    } else {
                        row[0]
                    };
                    let new = [k, rng.random_range(0..4), rng.random_range(0..20), row[3]];
                    changes.push((Op::UpdateDelete, row));
                    changes.push((Op::UpdateInsert, new));
                } else {
                    let k = existing[rng.random_range(0..existing.len())][0];
                    (existing.iter())
                        .filter(|row| row[0] == k)
                        .for_each(|row| changes.push((Op::Delete, *row)));
                }
            }
            let evict = rng.random_bool(0.5);
            s.chunk(changes, evict);
        }
        let restart = rng.random_bool(0.2);
        s.barrier(restart);
    }
    s.epochs
}

/// Random inputs in every mode.
#[tokio::test]
async fn test_new_groups_random_inputs() {
    for seed in 0..RANDOM_CASES {
        let epochs = random_input(seed);
        for mode in modes() {
            if let Err(error) = replay(&epochs, mode).await {
                panic!("seed {seed}, {mode:?}: {error}");
            }
        }
    }
}

/// Rows that the state tables hold for a group that is not in the intermediate state table, which
/// a consistent input never leaves: a new group does not see them, unless it reads its tables as
/// before. Shows which tables a new group does not read.
#[tokio::test]
async fn test_new_groups_do_not_read_their_tables() {
    for read_new_groups in [false, true] {
        let mode = Mode {
            read_new_groups,
            flush_every_chunk: false,
            extreme_cache_size: 1024,
            // A new group writes a row of counts 0 over the row of its distinct value.
            lenient_dedup_table: true,
        };
        let store = MemoryStateStore::new();
        // Group 7, in the tables of `max(v)`, `min(w)`, `array_agg(v)` and `count(distinct v)`.
        let mut epoch = EpochPair::new_test_epoch(test_epoch(1));
        let mut tables = vec![];
        for table in minput_tables() {
            let mut state_table =
                StateTable::from_table_catalog(&minput_catalog(&table), store.clone(), None).await;
            state_table.init_epoch(epoch).await.unwrap();
            let row = match table.call {
                1 => [7, 100, 99],
                2 => [7, -100, 99],
                _ => [7, 99, 100],
            };
            state_table.insert(OwnedRow::new(
                row.map(|datum| Some(ScalarImpl::Int32(datum))).to_vec(),
            ));
            tables.push(state_table);
        }
        let mut dedup = StateTable::from_table_catalog(&dedup_catalog(), store.clone(), None).await;
        dedup.init_epoch(epoch).await.unwrap();
        dedup.insert(OwnedRow::new(vec![
            Some(ScalarImpl::Int32(7)),
            Some(ScalarImpl::Int32(1)),
            Some(ScalarImpl::Int64(3)),
        ]));
        epoch.inc_for_test();
        for table in tables.iter_mut().chain([&mut dedup]) {
            table.commit_for_test(epoch).await.unwrap();
        }
        drop((tables, dedup));

        let mut run = Run::start(store, mode, 3, View::new()).await;
        run.send(&inserts(&[[7, 1, 1, 1]]), false).unwrap();
        run.barrier().await.unwrap();
        let held = run.view.get(&7).unwrap().clone();
        let expected = if read_new_groups {
            // The rows of the tables: the maximum 100, the minimum -100, the array holds 100
            // first, and the value 1 was already counted.
            OwnedRow::new(vec![
                Some(ScalarImpl::Int32(7)),
                Some(ScalarImpl::Int64(1)),
                Some(ScalarImpl::Int32(100)),
                Some(ScalarImpl::Int32(-100)),
                Some(ScalarImpl::List(ListValue::from_iter([1, 100]))),
                Some(ScalarImpl::Int64(0)),
            ])
        } else {
            let model: Model = [(1, [7, 1, 1, 1])].into_iter().collect();
            expected_view(&model).remove(&7).unwrap()
        };
        assert_eq!(held, expected, "read_new_groups = {read_new_groups}");
    }
}
