// Copyright 2025 RisingWave Labs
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

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use futures::future::{Either as FutureEither, select};
use futures::{StreamExt, TryStreamExt, pin_mut};
use futures_async_stream::try_stream;
use itertools::Itertools;
use risingwave_common::array::{DataChunk, Op, StreamChunk};
use risingwave_common::catalog::Schema;
use risingwave_common::hash::{VirtualNode, VnodeBitmapExt};
use risingwave_common::log::LogSuppressor;
use risingwave_common::row::{OwnedRow, Row, RowExt};
use risingwave_common::system_param::local_manager::SystemParamsReaderRef;
use risingwave_common::system_param::reader::SystemParamsRead;
use risingwave_common::types::{Datum, ToOwnedDatum};
use risingwave_common::util::chunk_coalesce::DataChunkBuilder;
use risingwave_common::util::sort_util::cmp_datum_iter;
use risingwave_common_estimate_size::EstimateSize;
use risingwave_common_rate_limit::RateLimit;
use risingwave_storage::StateStore;
use risingwave_storage::store::PrefetchOptions;
use tokio::time::Instant;

use crate::common::table::state_table::{FlushedStateTableReader, StateTable};
use crate::executor::backfill::utils::create_builder;
use crate::executor::prelude::*;
use crate::task::{CreateMviewProgressReporter, FragmentId};

type Builders = HashMap<VirtualNode, DataChunkBuilder>;

/// Maximum number of times the upstream buffer is applied before the barrier in an epoch. Each
/// time flushes the state table, and the number of flushes of an epoch is limited (see
/// `StateTable::flush_within_epoch`). Beyond it, the upstream chunks are buffered until the
/// barrier, as without limit.
const MAX_UPSTREAM_BUFFER_APPLICATIONS_PER_EPOCH: usize = 4096;

/// Progress state for tracking backfill per vnode
#[derive(Clone, Debug, PartialEq, Eq)]
enum LocalityBackfillProgress {
    /// Backfill not started for this vnode
    NotStarted,
    /// Backfill in progress, tracking current position
    InProgress {
        /// Current position in the locality-ordered scan
        current_pos: OwnedRow,
        /// Number of rows processed for this vnode
        processed_rows: u64,
    },
    /// Backfill completed for this vnode
    Completed {
        /// Final position reached
        final_pos: OwnedRow,
        /// Total rows processed for this vnode
        total_rows: u64,
    },
}

/// State management for locality provider backfill process
#[derive(Clone, Debug)]
struct LocalityBackfillState {
    /// Progress per vnode
    per_vnode: HashMap<VirtualNode, LocalityBackfillProgress>,
    /// Total snapshot rows read across all vnodes
    total_snapshot_rows: u64,
}

impl LocalityBackfillState {
    fn new(vnodes: impl Iterator<Item = VirtualNode>) -> Self {
        let per_vnode = vnodes
            .map(|vnode| (vnode, LocalityBackfillProgress::NotStarted))
            .collect();
        Self {
            per_vnode,
            total_snapshot_rows: 0,
        }
    }

    fn is_completed(&self) -> bool {
        self.per_vnode
            .values()
            .all(|progress| matches!(progress, LocalityBackfillProgress::Completed { .. }))
    }

    fn vnodes(&self) -> impl Iterator<Item = (VirtualNode, &LocalityBackfillProgress)> {
        self.per_vnode
            .iter()
            .map(|(&vnode, progress)| (vnode, progress))
    }

    /// Like `BackfillState::has_progress` of arrangement backfill.
    fn has_progress(&self) -> bool {
        self.per_vnode
            .values()
            .any(|progress| !matches!(progress, LocalityBackfillProgress::NotStarted))
    }

    fn update_progress(&mut self, vnode: VirtualNode, new_pos: OwnedRow, row_count_delta: u64) {
        let progress = self.per_vnode.get_mut(&vnode).unwrap();
        match progress {
            LocalityBackfillProgress::NotStarted => {
                *progress = LocalityBackfillProgress::InProgress {
                    current_pos: new_pos,
                    processed_rows: row_count_delta,
                };
            }
            LocalityBackfillProgress::InProgress { processed_rows, .. } => {
                *progress = LocalityBackfillProgress::InProgress {
                    current_pos: new_pos,
                    processed_rows: *processed_rows + row_count_delta,
                };
            }
            LocalityBackfillProgress::Completed { .. } => {
                // Already completed, shouldn't update
            }
        }
        self.total_snapshot_rows += row_count_delta;
    }

    fn finish_vnode(&mut self, vnode: VirtualNode, pk_len: usize) {
        let progress = self.per_vnode.get_mut(&vnode).unwrap();
        match progress {
            LocalityBackfillProgress::NotStarted => {
                // Create a final position with pk_len NULL values to indicate completion
                let final_pos = OwnedRow::new(vec![None; pk_len]);
                *progress = LocalityBackfillProgress::Completed {
                    final_pos,
                    total_rows: 0,
                };
            }
            LocalityBackfillProgress::InProgress {
                current_pos,
                processed_rows,
            } => {
                *progress = LocalityBackfillProgress::Completed {
                    final_pos: current_pos.clone(),
                    total_rows: *processed_rows,
                };
            }
            LocalityBackfillProgress::Completed { .. } => {
                // Already completed
            }
        }
    }

    fn get_progress(&self, vnode: &VirtualNode) -> &LocalityBackfillProgress {
        self.per_vnode.get(vnode).unwrap()
    }
}

/// The `LocalityProviderExecutor` provides locality for operators during backfilling.
/// It buffers input data into a state table using locality columns as primary key prefix.
///
/// The executor implements a proper backfill process similar to arrangement backfill:
/// 1. Backfill phase: Buffer incoming data and provide locality-ordered snapshot reads
/// 2. Forward phase: Once backfill is complete, forward upstream messages directly
///
/// Key improvements over the original implementation:
/// - Removes arbitrary barrier buffer limit
/// - Implements proper upstream chunk tracking during backfill
/// - Uses per-vnode progress tracking for better state management
pub struct LocalityProviderExecutor<S: StateStore> {
    /// Upstream input
    upstream: Executor,

    /// Locality columns (indices in input schema)
    #[expect(dead_code)]
    locality_columns: Vec<usize>,

    /// State table for buffering input data
    state_table: StateTable<S>,

    /// Progress table for tracking backfill progress per vnode
    progress_table: StateTable<S>,

    input_schema: Schema,

    /// Progress reporter for materialized view creation
    progress: CreateMviewProgressReporter,

    fragment_id: FragmentId,

    actor_id: ActorId,

    /// Metrics
    metrics: Arc<StreamingMetrics>,

    /// Chunk size for output
    chunk_size: usize,

    /// Size of the upstream chunks buffered during the backfill above which they are applied
    /// without waiting for the barrier (`stream_locality_provider_upstream_buffer_max_bytes`).
    ///
    /// The upstream chunks received during the backfill are buffered in memory, and applied at the
    /// barrier: the rows that the snapshot has passed already are forwarded, and all of them are
    /// written to the state table, where the snapshot reads the other ones. When live data reaches
    /// the locality provider during its backfill (the scans of a job created with arrangement
    /// backfill forward the upstream once they are done), the buffer holds everything the
    /// upstream sends between two barriers, without limit while the barriers of the database are
    /// delayed. With snapshot backfill, the backfill of the locality provider runs before the
    /// replay of the change log, and the buffer stays empty.
    ///
    /// Applying the buffer before the barrier is the same as at the barrier, except that the
    /// state table is flushed within the epoch so that the new snapshot stream reads the written
    /// rows: the writes are committed with the epoch at the barrier, together with the progress,
    /// and discarded with it on recovery. The output differs from the output with the buffer
    /// applied at the barrier only in how the changes of the epoch are split between the snapshot
    /// and the upstream: an upstream change of a row that the snapshot reaches between the two
    /// points is read from the snapshot instead of being forwarded after the old value of the row.
    upstream_buffer_max_bytes: usize,

    /// The barrier interval is read from the system parameters, see below.
    system_params: SystemParamsReaderRef,

    /// The number of barrier intervals during which the backfill may emit snapshot rows without
    /// having received a barrier (`stream_locality_provider_wait_barrier_multiple_times`, `0`:
    /// no bound). After that the snapshot waits, and only the upstream is read, until the next
    /// barrier.
    ///
    /// The backfill emits snapshot rows whenever its upstream has no message, as fast as its
    /// downstream takes them: what it emits in an epoch grows with the time its next barrier
    /// takes to come. A barrier is late when anything upstream is slow, and in particular when
    /// another actor of the downstream fragment is busy with its own barrier (a slow flush of an
    /// aggregation): the upstream actors cannot send it the next barrier, so they cannot send it
    /// to this actor either. An upstream that is blocked sends no data, but the snapshot of the
    /// provider is below the exchange and keeps flowing, so that the epoch of this actor lasts
    /// as long as the flush of the other one, its own flush then lasts longer still, and the
    /// epochs of the two actors grow in turn until the snapshot is exhausted.
    ///
    /// With the bound an epoch carries at most what the provider emits in that number of barrier
    /// intervals, at the speed of the node: a few times what the operators downstream receive
    /// between two barriers that are on time. The rows not emitted stay in the state table of
    /// the provider. Nothing changes while the barriers are on time. Sources do the same with
    /// their connectors (`WAIT_BARRIER_MULTIPLE_TIMES`).
    wait_barrier_multiple_times: u32,
}

impl<S: StateStore> LocalityProviderExecutor<S> {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        upstream: Executor,
        locality_columns: Vec<usize>,
        state_table: StateTable<S>,
        progress_table: StateTable<S>,
        input_schema: Schema,
        progress: CreateMviewProgressReporter,
        metrics: Arc<StreamingMetrics>,
        chunk_size: usize,
        fragment_id: FragmentId,
        upstream_buffer_max_bytes: usize,
        system_params: SystemParamsReaderRef,
        wait_barrier_multiple_times: u32,
    ) -> Self {
        Self {
            upstream,
            locality_columns,
            state_table,
            progress_table,
            input_schema,
            actor_id: progress.actor_id(),
            progress,
            metrics,
            chunk_size,
            fragment_id,
            upstream_buffer_max_bytes,
            system_params,
            wait_barrier_multiple_times,
        }
    }

    /// Creates a snapshot stream that reads from state table in locality order
    #[try_stream(ok = (VirtualNode, OwnedRow), error = StreamExecutorError)]
    async fn make_snapshot_stream(
        reader: FlushedStateTableReader<S>,
        backfill_state: LocalityBackfillState,
    ) {
        // Read from state table per vnode in locality order
        for vnode in reader.vnodes().iter_vnodes() {
            let progress = backfill_state.get_progress(&vnode);

            let current_pos = match progress {
                LocalityBackfillProgress::NotStarted => None,
                LocalityBackfillProgress::Completed { .. } => {
                    // Skip completed vnodes
                    continue;
                }
                LocalityBackfillProgress::InProgress { current_pos, .. } => {
                    Some(current_pos.clone())
                }
            };

            // Compute range bounds for iteration based on current position
            let range_bounds = if let Some(ref pos) = current_pos {
                let start_bound = std::ops::Bound::Excluded(pos.as_inner());
                (start_bound, std::ops::Bound::<&[Datum]>::Unbounded)
            } else {
                (
                    std::ops::Bound::<&[Datum]>::Unbounded,
                    std::ops::Bound::<&[Datum]>::Unbounded,
                )
            };

            // Iterate over rows for this vnode
            let iter = reader
                .iter_with_vnode(
                    vnode,
                    &range_bounds,
                    PrefetchOptions::prefetch_for_small_range_scan(),
                )
                .await?;
            pin_mut!(iter);

            while let Some(row) = iter.try_next().await? {
                yield (vnode, row);
            }
        }
    }

    /// Persist backfill state to progress table
    async fn persist_backfill_state(
        progress_table: &mut StateTable<S>,
        backfill_state: &LocalityBackfillState,
    ) -> StreamExecutorResult<()> {
        for (vnode, progress) in &backfill_state.per_vnode {
            let (is_finished, current_pos, row_count) = match progress {
                LocalityBackfillProgress::NotStarted => continue, // Don't persist NotStarted
                LocalityBackfillProgress::InProgress {
                    current_pos,
                    processed_rows,
                } => (false, current_pos.clone(), *processed_rows),
                LocalityBackfillProgress::Completed {
                    final_pos,
                    total_rows,
                } => (true, final_pos.clone(), *total_rows),
            };

            // Build progress row: vnode + current_pos + is_finished + row_count
            let mut row_data = vec![Some(vnode.to_scalar().into())];
            row_data.extend(current_pos);
            row_data.push(Some(risingwave_common::types::ScalarImpl::Bool(
                is_finished,
            )));
            row_data.push(Some(risingwave_common::types::ScalarImpl::Int64(
                row_count as i64,
            )));

            let new_row = OwnedRow::new(row_data);

            // Check if there's an existing row for this vnode to determine insert vs update
            // This ensures state operation consistency - update existing rows, insert new ones
            let key_data = vec![Some(vnode.to_scalar().into())];
            let key = OwnedRow::new(key_data);

            if let Some(existing_row) = progress_table.get_row(&key).await? {
                // Update existing state - ensures proper state transition for recovery
                progress_table.update(existing_row, new_row);
            } else {
                // Insert new state - first time persisting for this vnode
                progress_table.insert(new_row);
            }
        }
        Ok(())
    }

    /// Load backfill state from progress table
    async fn load_backfill_state(
        progress_table: &StateTable<S>,
    ) -> StreamExecutorResult<LocalityBackfillState> {
        let mut backfill_state = LocalityBackfillState::new(progress_table.vnodes().iter_vnodes());
        let mut total_snapshot_rows = 0;

        // For each vnode, try to get its progress state
        for vnode in progress_table.vnodes().iter_vnodes() {
            // Build key: vnode + NULL values for locality columns (to match progress table schema)
            let key_data = vec![Some(vnode.to_scalar().into())];

            let key = OwnedRow::new(key_data);

            if let Some(row) = progress_table.get_row(&key).await? {
                // Parse is_finished flag (second to last column)
                let finished_col_idx = row.len() - 2;
                let is_finished = row
                    .datum_at(finished_col_idx)
                    .map(|d| d.into_bool())
                    .unwrap_or(false);

                // Parse row count (last column)
                let row_count = row
                    .datum_at(row.len() - 1)
                    .map(|d| d.into_int64() as u64)
                    .unwrap_or(0);

                let current_pos_data: Vec<Datum> = (1..finished_col_idx)
                    .map(|i| row.datum_at(i).to_owned_datum())
                    .collect();
                let current_pos = OwnedRow::new(current_pos_data);

                // Set progress based on is_finished flag
                let progress = if is_finished {
                    LocalityBackfillProgress::Completed {
                        final_pos: current_pos,
                        total_rows: row_count,
                    }
                } else {
                    LocalityBackfillProgress::InProgress {
                        current_pos,
                        processed_rows: row_count,
                    }
                };

                backfill_state.per_vnode.insert(vnode, progress);
                total_snapshot_rows += row_count;
            }
            // If no row found, keep the default NotStarted state
        }

        backfill_state.total_snapshot_rows = total_snapshot_rows;
        Ok(backfill_state)
    }

    /// Mark chunk for forwarding based on backfill progress
    fn mark_chunk(
        chunk: StreamChunk,
        backfill_state: &LocalityBackfillState,
        state_table: &StateTable<S>,
    ) -> StreamExecutorResult<StreamChunk> {
        let chunk = chunk.compact_vis();
        let (data, ops) = chunk.into_parts();
        let mut new_visibility = risingwave_common::bitmap::BitmapBuilder::with_capacity(ops.len());

        let pk_indices = state_table.pk_indices();
        let pk_order = state_table.pk_serde().get_order_types();

        for row in data.rows() {
            // Project to primary key columns for comparison
            let pk = row.project(pk_indices);
            let vnode = state_table.compute_vnode_by_pk(pk);

            let visible = match backfill_state.get_progress(&vnode) {
                LocalityBackfillProgress::Completed { .. } => true,
                LocalityBackfillProgress::NotStarted => false,
                LocalityBackfillProgress::InProgress { current_pos, .. } => {
                    // Compare primary key with current position
                    cmp_datum_iter(pk.iter(), current_pos.iter(), pk_order.iter().copied()).is_le()
                }
            };

            new_visibility.append(visible);
        }

        let (columns, _) = data.into_parts();
        let chunk = StreamChunk::with_visibility(ops, columns, new_visibility.finish());
        Ok(chunk)
    }

    /// Applies an upstream chunk buffered during the backfill: returns the rows that the snapshot
    /// has passed already, to be forwarded, and writes the chunk to the state table, where the
    /// snapshot reads the other rows.
    fn apply_upstream_chunk(
        chunk: StreamChunk,
        backfill_state: &LocalityBackfillState,
        state_table: &mut StateTable<S>,
    ) -> StreamExecutorResult<Option<StreamChunk>> {
        let marked_chunk = if backfill_state.has_progress() {
            Some(Self::mark_chunk(
                chunk.clone(),
                backfill_state,
                state_table,
            )?)
        } else {
            None
        };
        // Persist buffered upstream chunk into state table so subsequent snapshot
        // iterations see the latest writes.
        state_table.write_chunk(chunk);
        Ok(marked_chunk)
    }

    fn handle_snapshot_chunk(
        data_chunk: DataChunk,
        vnode: VirtualNode,
        pk_indices: &[usize],
        backfill_state: &mut LocalityBackfillState,
        cur_barrier_snapshot_processed_rows: &mut u64,
    ) -> StreamExecutorResult<StreamChunk> {
        let chunk = StreamChunk::from_parts(vec![Op::Insert; data_chunk.cardinality()], data_chunk);
        let chunk_cardinality = chunk.cardinality() as u64;

        // Extract primary key from the last row to update progress
        // As snapshot read streams are ordered by pk, we can use the last row to update current_pos
        if let Some(last_row) = chunk.rows().last() {
            let pk = last_row.1.project(pk_indices);
            let pk_owned = pk.into_owned_row();
            backfill_state.update_progress(vnode, pk_owned, chunk_cardinality);
        }

        *cur_barrier_snapshot_processed_rows += chunk_cardinality;
        Ok(chunk)
    }
}

impl<S: StateStore> Execute for LocalityProviderExecutor<S> {
    fn execute(self: Box<Self>) -> BoxedMessageStream {
        self.execute_inner().boxed()
    }
}

impl<S: StateStore> LocalityProviderExecutor<S> {
    #[try_stream(ok = Message, error = StreamExecutorError)]
    async fn execute_inner(mut self) {
        let mut upstream = self.upstream.execute();

        // Wait for first barrier to initialize
        let first_barrier = expect_first_barrier(&mut upstream).await?;
        let first_epoch = first_barrier.epoch;

        // Propagate the first barrier
        yield Message::Barrier(first_barrier);

        let mut state_table = self.state_table;
        let mut progress_table = self.progress_table;

        // Initialize state tables
        state_table.init_epoch(first_epoch).await?;
        progress_table.init_epoch(first_epoch).await?;

        // Load backfill state from progress table
        let mut backfill_state = Self::load_backfill_state(&progress_table).await?;

        // Get pk info from state table
        let pk_indices = state_table.pk_indices().iter().cloned().collect_vec();

        let need_backfill = !backfill_state.is_completed();
        let mut report_finished_on_first_barrier = !need_backfill;

        let need_buffering = backfill_state
            .per_vnode
            .values()
            .all(|progress| matches!(progress, LocalityBackfillProgress::NotStarted));
        // Initial buffering phase before backfill - wait for StartFragmentBackfill mutation (if needed)
        if need_buffering {
            // Enter buffering phase - buffer data until StartFragmentBackfill is received
            let mut start_backfill = false;

            #[for_await]
            for msg in upstream.by_ref() {
                let msg = msg?;

                match msg {
                    Message::Watermark(_) => {
                        // Ignore watermarks during initial buffering
                    }
                    Message::Chunk(chunk) => {
                        state_table.write_chunk(chunk);
                        state_table.try_flush().await?;
                    }
                    Message::Barrier(barrier) => {
                        let epoch = barrier.epoch;

                        // Check for StartFragmentBackfill mutation
                        if let Some(mutation) = barrier.mutation.as_deref() {
                            use crate::executor::Mutation;
                            if let Mutation::StartFragmentBackfill { fragment_ids } = mutation
                                && fragment_ids.contains(&self.fragment_id)
                            {
                                tracing::info!(
                                    "Start backfill of locality provider with fragment id: {:?}",
                                    &self.fragment_id
                                );
                                start_backfill = true;
                            }
                        }

                        // Commit state tables
                        barrier.assume_no_update_vnode_bitmap(self.actor_id)?;
                        state_table
                            .commit_assert_no_update_vnode_bitmap(epoch)
                            .await?;
                        progress_table
                            .commit_assert_no_update_vnode_bitmap(epoch)
                            .await?;

                        yield Message::Barrier(barrier);

                        // Start backfill when StartFragmentBackfill mutation is received
                        if start_backfill {
                            break;
                        }
                    }
                }
            }
        }

        // Locality Provider Backfill Algorithm (adapted from Arrangement Backfill):
        //
        //   backfill_stream
        //  /               \
        // upstream       snapshot (from state_table)
        //
        // We construct a backfill stream with upstream as its left input and locality-ordered
        // snapshot read stream as its right input. When a chunk comes from upstream, we buffer it.
        //
        // When a barrier comes from upstream:
        //  - For each row of the upstream chunk buffer, compute vnode.
        //  - Get the `current_pos` corresponding to the vnode. Forward it to downstream if its
        //    locality key <= `current_pos`, otherwise ignore it.
        //  - Flush all buffered upstream_chunks to state table.
        //  - Persist backfill progress to progress table.
        //  - Reconstruct the snapshot read stream only if buffered upstream chunks changed the
        //    state table. Otherwise, continue the same snapshot read stream across the barrier.
        //
        // When a chunk comes from snapshot, we forward it to the downstream and raise
        // `current_pos`.
        //
        // When we reach the end of the snapshot read stream, it means backfill has been
        // finished.
        //
        // Once the backfill loop ends, we forward the upstream directly to the downstream.

        if need_backfill {
            let mut upstream_chunk_buffer: Vec<StreamChunk> = vec![];
            // Estimated size of `upstream_chunk_buffer`.
            let mut upstream_chunk_buffer_bytes: usize = 0;

            let metrics = self
                .metrics
                .new_backfill_metrics(state_table.table_id(), self.actor_id);

            // Create builders for snapshot data chunks
            let snapshot_data_types = self.input_schema.data_types();
            let mut builders: Builders = state_table
                .vnodes()
                .iter_vnodes()
                .map(|vnode| {
                    let builder = create_builder(
                        RateLimit::Disabled,
                        self.chunk_size,
                        snapshot_data_types.clone(),
                    );
                    (vnode, builder)
                })
                .collect();

            let snapshot_reader = state_table.flushed_snapshot_reader();
            let snapshot_stream =
                Self::make_snapshot_stream(snapshot_reader.clone(), backfill_state.clone());
            pin_mut!(snapshot_stream);

            'backfill_loop: loop {
                // Probe of the scratch branch: where the time of the epoch goes.
                let probe_epoch_start = std::time::Instant::now();
                let mut probe_select_ns: u128 = 0;
                let mut probe_yield_ns: u128 = 0;
                let mut probe_iters: u64 = 0;
                let mut probe_snapshot_chunks: u64 = 0;
                let mut probe_upstream_chunks: u64 = 0;
                let mut probe_wait_start: Option<std::time::Instant> = None;
                let mut cur_barrier_snapshot_processed_rows: u64 = 0;
                let mut cur_barrier_upstream_processed_rows: u64 = 0;
                let mut upstream_buffer_applications: usize = 0;

                // How long the snapshot may be emitted in this epoch, see
                // `wait_barrier_multiple_times`. The barrier interval is read once per epoch: it
                // may be altered.
                let epoch_start = Instant::now();
                let max_snapshot_duration = (self.wait_barrier_multiple_times > 0).then(|| {
                    Duration::from_millis(
                        self.system_params.load().barrier_interval_ms() as u64
                            * self.wait_barrier_multiple_times as u64,
                    )
                });
                let mut snapshot_waits_for_barrier = false;

                // Prefer upstream so a ready barrier can pause snapshot output promptly, while
                // keeping the snapshot stream itself alive across barriers with no upstream data.
                let barrier = loop {
                    // Bound the memory of the upstream buffer: apply it as at the barrier, see
                    // `upstream_buffer_max_bytes`.
                    if upstream_chunk_buffer_bytes > self.upstream_buffer_max_bytes
                        && upstream_buffer_applications < MAX_UPSTREAM_BUFFER_APPLICATIONS_PER_EPOCH
                    {
                        // The rows read from the snapshot so far are forwarded first, so that the
                        // progress covers them.
                        for (vnode, builder) in &mut builders {
                            if let Some(data_chunk) = builder.consume_all() {
                                let chunk = Self::handle_snapshot_chunk(
                                    data_chunk,
                                    *vnode,
                                    &pk_indices,
                                    &mut backfill_state,
                                    &mut cur_barrier_snapshot_processed_rows,
                                )?;
                                yield Message::Chunk(chunk);
                            }
                        }
                        for chunk in upstream_chunk_buffer.drain(..) {
                            cur_barrier_upstream_processed_rows += chunk.cardinality() as u64;
                            if let Some(marked_chunk) = Self::apply_upstream_chunk(
                                chunk,
                                &backfill_state,
                                &mut state_table,
                            )? {
                                yield Message::Chunk(marked_chunk);
                            }
                        }
                        upstream_chunk_buffer_bytes = 0;
                        upstream_buffer_applications += 1;
                        // Make the writes visible to the snapshot reader, and read the snapshot
                        // again from the current progress.
                        state_table.flush_within_epoch().await?;
                        snapshot_stream.set(Self::make_snapshot_stream(
                            snapshot_reader.clone(),
                            backfill_state.clone(),
                        ));
                    }

                    if !snapshot_waits_for_barrier
                        && max_snapshot_duration.is_some_and(|max| epoch_start.elapsed() > max)
                    {
                        snapshot_waits_for_barrier = true;
                        probe_wait_start = Some(std::time::Instant::now());
                        static LOG_SUPPRESSOR: LazyLock<LogSuppressor> =
                            LazyLock::new(|| LogSuppressor::per_minute(1));
                        if let Ok(suppressed_count) = LOG_SUPPRESSOR.check() {
                            tracing::info!(
                                suppressed_count,
                                actor_id = %self.actor_id,
                                fragment_id = %self.fragment_id,
                                snapshot_rows = cur_barrier_snapshot_processed_rows,
                                "the backfill of a locality provider waits for a barrier"
                            );
                        }
                    }

                    let probe_t = std::time::Instant::now();
                    let next = if snapshot_waits_for_barrier {
                        FutureEither::Left(upstream.next().await)
                    } else {
                        let upstream_next = upstream.next();
                        let mut snapshot_stream_ref = snapshot_stream.as_mut();
                        let snapshot_next = snapshot_stream_ref.next();
                        pin_mut!(upstream_next);
                        pin_mut!(snapshot_next);
                        match select(upstream_next, snapshot_next).await {
                            FutureEither::Left((msg, _)) => FutureEither::Left(msg),
                            FutureEither::Right((msg, _)) => FutureEither::Right(msg),
                        }
                    };
                    probe_select_ns += probe_t.elapsed().as_nanos();
                    probe_iters += 1;

                    match next {
                        FutureEither::Left(msg) => match msg.transpose()? {
                            Some(Message::Barrier(barrier)) => {
                                // Process the barrier after draining the snapshot builders.
                                break barrier;
                            }
                            Some(Message::Chunk(chunk)) => {
                                probe_upstream_chunks += 1;
                                // Buffer the upstream chunk.
                                let chunk = chunk.compact_vis();
                                upstream_chunk_buffer_bytes += chunk.estimated_heap_size();
                                upstream_chunk_buffer.push(chunk);
                            }
                            Some(Message::Watermark(_)) => {
                                // Ignore watermark during backfill.
                            }
                            None => {
                                return Err(anyhow::anyhow!(
                                    "locality provider upstream ended unexpectedly during backfill"
                                )
                                .into());
                            }
                        },
                        FutureEither::Right(msg) => match msg.transpose()? {
                            Some((vnode, row)) => {
                                // Use builder to batch rows efficiently
                                let builder = builders.get_mut(&vnode).unwrap();
                                if let Some(data_chunk) = builder.append_one_row(row) {
                                    // Builder is full, handle the chunk
                                    let chunk = Self::handle_snapshot_chunk(
                                        data_chunk,
                                        vnode,
                                        &pk_indices,
                                        &mut backfill_state,
                                        &mut cur_barrier_snapshot_processed_rows,
                                    )?;
                                    let probe_t = std::time::Instant::now();
                                    yield Message::Chunk(chunk);
                                    probe_yield_ns += probe_t.elapsed().as_nanos();
                                    probe_snapshot_chunks += 1;
                                }
                                // If append_one_row returns None, row is buffered but no chunk is produced yet
                                // Progress will be updated when the builder is consumed later
                            }
                            None => {
                                // End of the snapshot read stream.
                                // Consume remaining rows in the builders.
                                for (vnode, builder) in &mut builders {
                                    if let Some(data_chunk) = builder.consume_all() {
                                        let chunk = Self::handle_snapshot_chunk(
                                            data_chunk,
                                            *vnode,
                                            &pk_indices,
                                            &mut backfill_state,
                                            &mut cur_barrier_snapshot_processed_rows,
                                        )?;
                                        yield Message::Chunk(chunk);
                                    }
                                }

                                // Consume remaining rows in the upstream buffer.
                                for chunk in upstream_chunk_buffer.drain(..) {
                                    let chunk_cardinality = chunk.cardinality() as u64;
                                    cur_barrier_upstream_processed_rows += chunk_cardinality;
                                    yield Message::Chunk(chunk);
                                }
                                metrics
                                    .backfill_snapshot_read_row_count
                                    .inc_by(cur_barrier_snapshot_processed_rows);
                                metrics
                                    .backfill_upstream_output_row_count
                                    .inc_by(cur_barrier_upstream_processed_rows);
                                break 'backfill_loop;
                            }
                        },
                    }
                };

                let probe_barrier_recv = std::time::Instant::now();
                tracing::info!(
                    target: "epoch_probe",
                    point = "lp_barrier",
                    actor_id = %self.actor_id,
                    epoch = barrier.epoch.curr >> 16,
                    epoch_ms = probe_epoch_start.elapsed().as_millis() as u64,
                    select_ms = (probe_select_ns / 1_000_000) as u64,
                    yield_ms = (probe_yield_ns / 1_000_000) as u64,
                    iters = probe_iters,
                    snapshot_chunks = probe_snapshot_chunks,
                    upstream_chunks = probe_upstream_chunks,
                    waited = probe_wait_start.is_some(),
                    waited_ms = probe_wait_start.map_or(0, |t| t.elapsed().as_millis() as u64),
                    "probe"
                );
                // Consume remaining rows from builders at barrier
                for (vnode, builder) in &mut builders {
                    if let Some(data_chunk) = builder.consume_all() {
                        let chunk = Self::handle_snapshot_chunk(
                            data_chunk,
                            *vnode,
                            &pk_indices,
                            &mut backfill_state,
                            &mut cur_barrier_snapshot_processed_rows,
                        )?;
                        yield Message::Chunk(chunk);
                    }
                }

                // Process upstream buffer chunks with marking
                let should_refresh_snapshot = !upstream_chunk_buffer.is_empty();
                for chunk in upstream_chunk_buffer.drain(..) {
                    cur_barrier_upstream_processed_rows += chunk.cardinality() as u64;
                    if let Some(marked_chunk) =
                        Self::apply_upstream_chunk(chunk, &backfill_state, &mut state_table)?
                    {
                        yield Message::Chunk(marked_chunk);
                    }
                }
                upstream_chunk_buffer_bytes = 0;

                let barrier_epoch = barrier.epoch;
                barrier.assume_no_update_vnode_bitmap(self.actor_id)?;
                state_table
                    .commit_assert_no_update_vnode_bitmap(barrier_epoch)
                    .await?;

                // Update progress with current epoch and snapshot read count
                // Report both consumed rows and buffered rows separately for precise progress
                let total_snapshot_processed_rows: u64 = backfill_state
                    .vnodes()
                    .map(|(_, progress)| match *progress {
                        LocalityBackfillProgress::InProgress { processed_rows, .. } => {
                            processed_rows
                        }
                        LocalityBackfillProgress::Completed { total_rows, .. } => total_rows,
                        LocalityBackfillProgress::NotStarted => 0,
                    })
                    .sum();

                self.progress.update_with_buffered_rows(
                    barrier.epoch,
                    barrier.epoch.curr, // Use barrier epoch as snapshot read epoch
                    total_snapshot_processed_rows,
                    0,
                );

                // Persist backfill progress
                Self::persist_backfill_state(&mut progress_table, &backfill_state).await?;
                progress_table
                    .commit_assert_no_update_vnode_bitmap(barrier_epoch)
                    .await?;

                metrics
                    .backfill_snapshot_read_row_count
                    .inc_by(cur_barrier_snapshot_processed_rows);
                metrics
                    .backfill_upstream_output_row_count
                    .inc_by(cur_barrier_upstream_processed_rows);

                tracing::info!(
                    target: "epoch_probe",
                    point = "lp_yield_barrier",
                    actor_id = %self.actor_id,
                    epoch = barrier.epoch.curr >> 16,
                    snapshot_rows = cur_barrier_snapshot_processed_rows,
                    upstream_rows = cur_barrier_upstream_processed_rows,
                    after_recv_ms = probe_barrier_recv.elapsed().as_millis() as u64,
                    "probe"
                );
                yield Message::Barrier(barrier);

                if should_refresh_snapshot {
                    snapshot_stream.set(Self::make_snapshot_stream(
                        snapshot_reader.clone(),
                        backfill_state.clone(),
                    ));
                }
            }
        }

        tracing::debug!("Locality provider backfill finished, forwarding upstream directly");

        // Wait for first barrier after backfill completion to mark progress as finished
        if need_backfill && !backfill_state.is_completed() {
            while let Some(Ok(msg)) = upstream.next().await {
                match msg {
                    Message::Barrier(barrier) => {
                        barrier.assume_no_update_vnode_bitmap(self.actor_id)?;

                        // no-op commit state table
                        state_table
                            .commit_assert_no_update_vnode_bitmap(barrier.epoch)
                            .await?;

                        // Mark all vnodes as completed
                        for vnode in state_table.vnodes().iter_vnodes() {
                            backfill_state.finish_vnode(vnode, pk_indices.len());
                        }

                        // Calculate final total processed rows
                        let total_snapshot_processed_rows: u64 = backfill_state
                            .vnodes()
                            .map(|(_, progress)| match *progress {
                                LocalityBackfillProgress::Completed { total_rows, .. } => {
                                    total_rows
                                }
                                LocalityBackfillProgress::InProgress { processed_rows, .. } => {
                                    processed_rows
                                }
                                LocalityBackfillProgress::NotStarted => 0,
                            })
                            .sum();

                        // Finish progress reporting with any remaining buffered rows
                        // At completion, we report `total_snapshot_processed_rows` as buffered rows to make progress accurate.
                        self.progress.finish_with_buffered_rows(
                            barrier.epoch,
                            total_snapshot_processed_rows,
                            total_snapshot_processed_rows,
                        );

                        // Persist final state
                        Self::persist_backfill_state(&mut progress_table, &backfill_state).await?;
                        progress_table
                            .commit_assert_no_update_vnode_bitmap(barrier.epoch)
                            .await?;

                        yield Message::Barrier(barrier);
                        break; // Exit the loop after processing the barrier
                    }
                    Message::Chunk(chunk) => {
                        // Forward chunks directly during completion phase
                        yield Message::Chunk(chunk);
                    }
                    Message::Watermark(watermark) => {
                        // Forward watermarks directly during completion phase
                        yield Message::Watermark(watermark);
                    }
                }
            }
        }

        // After backfill completion, forward messages directly
        #[for_await]
        for msg in upstream {
            let msg = msg?;

            match msg {
                Message::Barrier(barrier) => {
                    barrier.assume_no_update_vnode_bitmap(self.actor_id)?;

                    // Commit state tables but don't modify them
                    state_table
                        .commit_assert_no_update_vnode_bitmap(barrier.epoch)
                        .await?;
                    progress_table
                        .commit_assert_no_update_vnode_bitmap(barrier.epoch)
                        .await?;
                    if report_finished_on_first_barrier {
                        // At completion, we report `total_snapshot_rows` as buffered rows to make progress accurate.
                        self.progress.finish_with_buffered_rows(
                            barrier.epoch,
                            backfill_state.total_snapshot_rows,
                            backfill_state.total_snapshot_rows,
                        );
                        report_finished_on_first_barrier = false;
                    }
                    yield Message::Barrier(barrier);
                }
                _ => {
                    // Forward all other messages directly
                    yield msg;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashSet};
    use std::time::Duration;

    use risingwave_common::catalog::{ColumnDesc, ColumnId, Field, TableId};
    use risingwave_common::system_param::local_manager::LocalSystemParamsManager;
    use risingwave_common::types::{DataType, ScalarImpl};
    use risingwave_common::util::epoch::{EpochExt, test_epoch};
    use risingwave_common::util::sort_util::OrderType;
    use risingwave_hummock_test::test_utils::prepare_hummock_test_env;
    use risingwave_pb::catalog::PbTable;
    use risingwave_storage::memory::MemoryStateStore;
    use tokio::time::timeout;

    use super::*;
    use crate::common::table::test_utils::gen_pbtable;
    use crate::executor::test_utils::{MessageSender, MockSource};
    use crate::task::LocalBarrierManager;

    const STATE_TABLE_ID: TableId = TableId::new(0x2001);
    const PROGRESS_TABLE_ID: TableId = TableId::new(0x2002);
    const CHUNK_SIZE: usize = 4;

    /// Rows `(a, b, c)` of the input of the locality provider by `(a, b)`, its locality column and
    /// stream key.
    type Rows = BTreeMap<(i32, i32), i32>;

    fn fragment_id() -> FragmentId {
        1.into()
    }

    fn data_types() -> Vec<DataType> {
        vec![DataType::Int32; 3]
    }

    fn state_table_pb() -> PbTable {
        gen_pbtable(
            STATE_TABLE_ID,
            (0..3)
                .map(|i| ColumnDesc::unnamed(ColumnId::new(i), DataType::Int32))
                .collect(),
            vec![OrderType::ascending(); 2],
            vec![0, 1],
            0,
        )
    }

    fn progress_table_pb() -> PbTable {
        // vnode + state table pk + completion flag + processed rows.
        gen_pbtable(
            PROGRESS_TABLE_ID,
            vec![
                ColumnDesc::unnamed(ColumnId::new(0), VirtualNode::RW_TYPE),
                ColumnDesc::unnamed(ColumnId::new(1), DataType::Int32),
                ColumnDesc::unnamed(ColumnId::new(2), DataType::Int32),
                ColumnDesc::unnamed(ColumnId::new(3), DataType::Boolean),
                ColumnDesc::unnamed(ColumnId::new(4), DataType::Int64),
            ],
            vec![OrderType::ascending()],
            vec![0],
            1,
        )
    }

    async fn build_executor<S: StateStore>(
        store: S,
        upstream_buffer_max_bytes: usize,
    ) -> (MessageSender, BoxedMessageStream) {
        build_executor_waiting_for_barrier(store, upstream_buffer_max_bytes, 0).await
    }

    async fn build_executor_waiting_for_barrier<S: StateStore>(
        store: S,
        upstream_buffer_max_bytes: usize,
        wait_barrier_multiple_times: u32,
    ) -> (MessageSender, BoxedMessageStream) {
        let state_table =
            StateTable::from_table_catalog(&state_table_pb(), store.clone(), None).await;
        let progress_table =
            StateTable::from_table_catalog(&progress_table_pb(), store, None).await;
        let input_schema = Schema::new(vec![Field::unnamed(DataType::Int32); 3]);
        let (tx, source) = MockSource::channel();
        let executor = LocalityProviderExecutor::new(
            source.into_executor(input_schema.clone(), vec![0, 1]),
            vec![0],
            state_table,
            progress_table,
            input_schema,
            CreateMviewProgressReporter::for_test(LocalBarrierManager::for_test()),
            Arc::new(StreamingMetrics::unused()),
            CHUNK_SIZE,
            fragment_id(),
            upstream_buffer_max_bytes,
            LocalSystemParamsManager::for_test().get_params(),
            wait_barrier_multiple_times,
        )
        .boxed()
        .execute();
        (tx, executor)
    }

    fn start_backfill_barrier(barrier: Barrier) -> Barrier {
        barrier.with_mutation(Mutation::StartFragmentBackfill {
            fragment_ids: [fragment_id()].into(),
        })
    }

    fn row(a: i32, b: i32, c: i32) -> OwnedRow {
        OwnedRow::new(vec![
            Some(ScalarImpl::Int32(a)),
            Some(ScalarImpl::Int32(b)),
            Some(ScalarImpl::Int32(c)),
        ])
    }

    /// 64 rows, inserted before the backfill.
    fn initial_rows() -> (Rows, StreamChunk) {
        let rows: Rows = (0..8)
            .flat_map(|a| (0..8).map(move |b| ((a, b), a * 100 + b)))
            .collect();
        let chunk = StreamChunk::from_rows(
            &rows
                .iter()
                .map(|(&(a, b), &c)| (Op::Insert, row(a, b, c)))
                .collect_vec(),
            &data_types(),
        );
        (rows, chunk)
    }

    /// The `i`-th upstream chunk received during the backfill, applied to `rows`: it updates a row
    /// that the snapshot has passed already (`a = 0`), updates and deletes rows ahead of the
    /// snapshot, and inserts a new row.
    fn upstream_change(rows: &mut Rows, i: i32) -> StreamChunk {
        let mut ops = vec![];
        for key in [(0, i % 8), (7, i % 8)] {
            let old = rows.insert(key, 10_000 + i).unwrap();
            ops.push((Op::UpdateDelete, row(key.0, key.1, old)));
            ops.push((Op::UpdateInsert, row(key.0, key.1, 10_000 + i)));
        }
        if let Some(old) = rows.remove(&(3, i)) {
            ops.push((Op::Delete, row(3, i, old)));
        }
        assert!(rows.insert((4, 100 + i), i).is_none());
        ops.push((Op::Insert, row(4, 100 + i, i)));
        StreamChunk::from_rows(&ops, &data_types())
    }

    /// Applies the output of the executor to the rows of its downstream, checking that each
    /// change is consistent with them.
    fn apply_output(rows: &mut Rows, chunk: &StreamChunk) {
        for (op, r) in chunk.rows() {
            let [a, b, c] = [0, 1, 2].map(|i| r.datum_at(i).expect("not null").into_int32());
            match op {
                Op::Insert | Op::UpdateInsert => {
                    assert!(
                        rows.insert((a, b), c).is_none(),
                        "duplicate row {:?}",
                        (a, b)
                    );
                }
                Op::Delete | Op::UpdateDelete => {
                    assert_eq!(
                        rows.remove(&(a, b)),
                        Some(c),
                        "delete of a missing or different row {:?}",
                        (a, b, c)
                    );
                }
            }
        }
    }

    async fn next_message(executor: &mut BoxedMessageStream) -> Message {
        timeout(Duration::from_secs(10), executor.next())
            .await
            .expect("timed out waiting for the executor")
            .unwrap()
            .unwrap()
    }

    /// Returns the next chunk, which must come before the next barrier.
    async fn next_chunk(executor: &mut BoxedMessageStream, rows: &mut Rows) -> StreamChunk {
        match next_message(executor).await {
            Message::Chunk(chunk) => {
                apply_output(rows, &chunk);
                chunk
            }
            other => panic!("expected a chunk, got {other:?}"),
        }
    }

    async fn output_until_barrier(executor: &mut BoxedMessageStream, rows: &mut Rows) -> Barrier {
        loop {
            match next_message(executor).await {
                Message::Chunk(chunk) => apply_output(rows, &chunk),
                Message::Barrier(barrier) => break barrier,
                Message::Watermark(_) => {}
            }
        }
    }

    /// Applies the output until the executor waits for its upstream.
    async fn output_until_pending(executor: &mut BoxedMessageStream, rows: &mut Rows) {
        while let Ok(message) = timeout(Duration::from_millis(500), executor.next()).await {
            match message.unwrap().unwrap() {
                Message::Chunk(chunk) => apply_output(rows, &chunk),
                other => panic!("unexpected message {other:?}"),
            }
        }
    }

    /// Whether the chunk updates a row that the snapshot had passed when the update was received.
    fn has_update_of_passed_row(chunk: &StreamChunk) -> bool {
        chunk.rows().any(|(op, r)| {
            op == Op::UpdateInsert && r.datum_at(0).expect("not null").into_int32() == 0
        })
    }

    /// Backfills with eight upstream chunks received in the same epoch, with the given limit of
    /// the upstream buffer. Returns the rows of the downstream once the backfill is finished,
    /// the rows of the input, and whether the updates of rows passed by the snapshot were
    /// forwarded before the barrier.
    async fn backfill_with_long_epoch(upstream_buffer_max_bytes: usize) -> (Rows, Rows, bool) {
        let (mut tx, mut executor) =
            build_executor(MemoryStateStore::new(), upstream_buffer_max_bytes).await;
        let (mut input, initial_chunk) = initial_rows();
        let mut downstream = Rows::new();

        tx.push_barrier(test_epoch(1), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        tx.push_chunk(initial_chunk);
        tx.send_barrier(start_backfill_barrier(Barrier::new_test_barrier(
            test_epoch(2),
        )));
        output_until_barrier(&mut executor, &mut downstream).await;
        assert!(downstream.is_empty());

        // A long epoch: the snapshot and the upstream go on without barrier.
        let mut passed_rows_updated_before_barrier = false;
        for i in 0..8 {
            let chunk = next_chunk(&mut executor, &mut downstream).await;
            passed_rows_updated_before_barrier |= has_update_of_passed_row(&chunk);
            tx.push_chunk(upstream_change(&mut input, i));
        }
        for _ in 0..2 {
            let chunk = next_chunk(&mut executor, &mut downstream).await;
            passed_rows_updated_before_barrier |= has_update_of_passed_row(&chunk);
        }
        tx.push_barrier(test_epoch(3), false);
        output_until_barrier(&mut executor, &mut downstream).await;

        // The rest of the snapshot, and the barrier that reports the end of the backfill.
        output_until_pending(&mut executor, &mut downstream).await;
        for epoch in [4, 5] {
            tx.push_barrier(test_epoch(epoch), false);
            output_until_barrier(&mut executor, &mut downstream).await;
        }
        (downstream, input, passed_rows_updated_before_barrier)
    }

    /// Without limit, the upstream chunks of an epoch are buffered until its barrier.
    #[tokio::test]
    async fn test_upstream_buffer_without_limit() {
        let (downstream, input, passed_rows_updated_before_barrier) =
            backfill_with_long_epoch(usize::MAX).await;
        assert_eq!(downstream, input);
        assert!(!passed_rows_updated_before_barrier);
    }

    /// Above its limit, the upstream buffer is applied without waiting for the barrier, with the
    /// same result.
    #[tokio::test]
    async fn test_upstream_buffer_bounded_in_long_epoch() {
        let (downstream, input, passed_rows_updated_before_barrier) =
            backfill_with_long_epoch(1).await;
        assert_eq!(downstream, input);
        assert!(passed_rows_updated_before_barrier);
    }

    /// Without a barrier for more than the allowed number of barrier intervals, the snapshot
    /// waits for the next barrier, while the upstream is still read; the barrier releases it.
    #[tokio::test(start_paused = true)]
    async fn test_snapshot_waits_for_late_barrier() {
        const MULTIPLE: u32 = 2;
        let barrier_interval_ms = LocalSystemParamsManager::for_test()
            .get_params()
            .load()
            .barrier_interval_ms() as u64;
        let (mut tx, mut executor) =
            build_executor_waiting_for_barrier(MemoryStateStore::new(), usize::MAX, MULTIPLE).await;
        let (mut input, initial_chunk) = initial_rows();
        let mut downstream = Rows::new();

        tx.push_barrier(test_epoch(1), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        tx.push_chunk(initial_chunk);
        tx.send_barrier(start_backfill_barrier(Barrier::new_test_barrier(
            test_epoch(2),
        )));
        output_until_barrier(&mut executor, &mut downstream).await;
        assert!(downstream.is_empty());

        // The snapshot flows without barrier: three chunks of four rows.
        for _ in 0..3 {
            next_chunk(&mut executor, &mut downstream).await;
        }
        assert_eq!(downstream.len(), 3 * CHUNK_SIZE);

        // No barrier for more than two barrier intervals: nothing more comes from the snapshot,
        // though the upstream is read (its chunk is buffered until the barrier).
        tokio::time::advance(Duration::from_millis(
            MULTIPLE as u64 * barrier_interval_ms + 1,
        ))
        .await;
        tx.push_chunk(upstream_change(&mut input, 0));
        output_until_pending(&mut executor, &mut downstream).await;
        assert_eq!(downstream.len(), 3 * CHUNK_SIZE);

        // The barrier comes: the buffered upstream chunk is applied, and the snapshot flows again
        // in the next epoch, to its end.
        tx.push_barrier(test_epoch(3), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        next_chunk(&mut executor, &mut downstream).await;
        assert!(downstream.len() > 3 * CHUNK_SIZE);
        tx.push_barrier(test_epoch(4), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        output_until_pending(&mut executor, &mut downstream).await;
        for epoch in [5, 6] {
            tx.push_barrier(test_epoch(epoch), false);
            output_until_barrier(&mut executor, &mut downstream).await;
        }
        assert_eq!(downstream, input);
    }

    /// With the bound, barriers that come on time change nothing: a barrier that is ready passes
    /// before the rest of the snapshot, and the snapshot flows again right after it, also when
    /// the epoch has lasted almost as long as the bound.
    #[tokio::test(start_paused = true)]
    async fn test_barrier_on_time_with_bound() {
        const MULTIPLE: u32 = 2;
        let barrier_interval_ms = LocalSystemParamsManager::for_test()
            .get_params()
            .load()
            .barrier_interval_ms() as u64;
        let (mut tx, mut executor) =
            build_executor_waiting_for_barrier(MemoryStateStore::new(), usize::MAX, MULTIPLE).await;
        let (input, initial_chunk) = initial_rows();
        let mut downstream = Rows::new();

        tx.push_barrier(test_epoch(1), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        tx.push_chunk(initial_chunk);
        tx.send_barrier(start_backfill_barrier(Barrier::new_test_barrier(
            test_epoch(2),
        )));
        output_until_barrier(&mut executor, &mut downstream).await;
        assert!(downstream.is_empty());

        // One snapshot chunk, then a barrier that is ready: it passes at once, with the rows the
        // builders hold, long before the end of the snapshot.
        next_chunk(&mut executor, &mut downstream).await;
        tx.push_barrier(test_epoch(3), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        let after_barrier = downstream.len();
        assert!(after_barrier < input.len());

        // The snapshot flows again in the next epoch, also when it is close to the bound.
        next_chunk(&mut executor, &mut downstream).await;
        tokio::time::advance(Duration::from_millis(
            MULTIPLE as u64 * barrier_interval_ms - 1,
        ))
        .await;
        next_chunk(&mut executor, &mut downstream).await;
        assert_eq!(downstream.len(), after_barrier + 2 * CHUNK_SIZE);

        tx.push_barrier(test_epoch(4), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        output_until_pending(&mut executor, &mut downstream).await;
        for epoch in [5, 6] {
            tx.push_barrier(test_epoch(epoch), false);
            output_until_barrier(&mut executor, &mut downstream).await;
        }
        assert_eq!(downstream, input);
    }

    /// Without the bound (`0`), the snapshot flows however long the barrier takes.
    #[tokio::test(start_paused = true)]
    async fn test_snapshot_without_bound() {
        let (mut tx, mut executor) =
            build_executor_waiting_for_barrier(MemoryStateStore::new(), usize::MAX, 0).await;
        let (input, initial_chunk) = initial_rows();
        let mut downstream = Rows::new();

        tx.push_barrier(test_epoch(1), false);
        output_until_barrier(&mut executor, &mut downstream).await;
        tx.push_chunk(initial_chunk);
        tx.send_barrier(start_backfill_barrier(Barrier::new_test_barrier(
            test_epoch(2),
        )));
        output_until_barrier(&mut executor, &mut downstream).await;

        next_chunk(&mut executor, &mut downstream).await;
        tokio::time::advance(Duration::from_secs(3600)).await;
        // The whole snapshot comes without a barrier.
        output_until_pending(&mut executor, &mut downstream).await;
        assert_eq!(downstream, input);
        for epoch in [3, 4] {
            tx.push_barrier(test_epoch(epoch), false);
            output_until_barrier(&mut executor, &mut downstream).await;
        }
        assert_eq!(downstream, input);
    }

    /// The writes of the upstream buffer applied before the barrier are discarded with the epoch
    /// on recovery, and the backfill resumes from the progress of the last committed epoch.
    #[tokio::test]
    async fn test_upstream_buffer_applied_before_barrier_and_recovery() {
        let env = prepare_hummock_test_env().await;
        env.register_table(state_table_pb()).await;
        env.register_table(progress_table_pb()).await;
        let tables = HashSet::from_iter([STATE_TABLE_ID, PROGRESS_TABLE_ID]);
        let version = env.storage.get_pinned_version();
        let epoch0 = version.table_committed_epoch(STATE_TABLE_ID).unwrap();
        assert_eq!(
            version.table_committed_epoch(PROGRESS_TABLE_ID).unwrap(),
            epoch0
        );
        let epochs: Vec<u64> = (0..6)
            .scan(epoch0, |epoch, _| {
                *epoch = epoch.next_epoch();
                Some(*epoch)
            })
            .collect();
        let [epoch1, epoch2, epoch3, epoch4, epoch5, epoch6] = epochs[..] else {
            unreachable!()
        };
        let barrier = |curr, prev| Barrier::with_prev_epoch_for_test(curr, prev);

        let (mut input, initial_chunk) = initial_rows();
        let mut downstream = Rows::new();

        env.storage.start_epoch(epoch1, tables.clone());
        let (mut tx, mut executor) = build_executor(env.storage.clone(), 1).await;
        tx.send_barrier(barrier(epoch1, epoch0));
        output_until_barrier(&mut executor, &mut downstream).await;
        tx.push_chunk(initial_chunk);
        env.storage.start_epoch(epoch2, tables.clone());
        tx.send_barrier(start_backfill_barrier(barrier(epoch2, epoch1)));
        output_until_barrier(&mut executor, &mut downstream).await;
        env.commit_epoch(epoch1).await;

        // Epoch 2: the upstream buffer is applied before the barrier, and committed.
        for i in 0..3 {
            next_chunk(&mut executor, &mut downstream).await;
            tx.push_chunk(upstream_change(&mut input, i));
        }
        env.storage.start_epoch(epoch3, tables.clone());
        tx.send_barrier(barrier(epoch3, epoch2));
        output_until_barrier(&mut executor, &mut downstream).await;
        env.commit_epoch(epoch2).await;
        let committed_downstream = downstream.clone();

        // Epoch 3: the upstream buffer is applied before the barrier, then the node fails.
        let mut replayed_changes = vec![];
        let mut passed_rows_updated_before_failure = false;
        for i in 3..6 {
            let chunk = next_chunk(&mut executor, &mut downstream).await;
            passed_rows_updated_before_failure |= has_update_of_passed_row(&chunk);
            let change = upstream_change(&mut input, i);
            replayed_changes.push(change.clone());
            tx.push_chunk(change);
        }
        for _ in 0..2 {
            let chunk = next_chunk(&mut executor, &mut downstream).await;
            passed_rows_updated_before_failure |= has_update_of_passed_row(&chunk);
        }
        assert!(passed_rows_updated_before_failure);
        drop(executor);
        drop(tx);
        env.storage.clear_shared_buffer().await;

        // Recovery from epoch 2: the downstream is back to its committed rows, and the upstream
        // sends the changes of epoch 3 again.
        let mut downstream = committed_downstream;
        env.storage.start_epoch(epoch4, tables.clone());
        let (mut tx, mut executor) = build_executor(env.storage.clone(), 1).await;
        tx.send_barrier(barrier(epoch4, epoch2));
        output_until_barrier(&mut executor, &mut downstream).await;
        assert_ne!(downstream, input, "the backfill must resume in the middle");
        for change in replayed_changes {
            tx.push_chunk(change);
        }
        output_until_pending(&mut executor, &mut downstream).await;
        env.storage.start_epoch(epoch5, tables.clone());
        tx.send_barrier(barrier(epoch5, epoch4));
        output_until_barrier(&mut executor, &mut downstream).await;
        env.commit_epoch(epoch4).await;
        env.storage.start_epoch(epoch6, tables.clone());
        tx.send_barrier(barrier(epoch6, epoch5));
        output_until_barrier(&mut executor, &mut downstream).await;
        env.commit_epoch(epoch5).await;
        assert_eq!(downstream, input);
    }
}
