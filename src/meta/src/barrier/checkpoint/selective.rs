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

//! Selective barrier injection: deliver periodic barriers only to the fragments whose inputs may
//! have changed. See `docs/dev/src/design/selective-barriers.md` for the rules and the proof of
//! consistency. This module only decides which fragments receive a barrier.

use std::collections::{HashMap, HashSet};

use risingwave_common::catalog::FragmentTypeFlag;
use risingwave_common::types::DataType;
use risingwave_common::util::stream_graph_visitor::visit_stream_node;
use risingwave_common::util::value_encoding::deserialize_datum;
use risingwave_pb::expr::ExprNode;
use risingwave_pb::expr::expr_node::{RexNode, Type as ExprType};
use risingwave_pb::id::{ActorId, FragmentId, TableId, WorkerId};
use risingwave_pb::stream_plan::now_node::Mode as NowNodeMode;
use risingwave_pb::stream_plan::stream_node::NodeBody;
use risingwave_pb::stream_plan::{PbCdcRoute, PbSelectiveBarrierInfo, StreamNode};

use crate::controller::fragment::InflightFragmentInfo;

/// Deliver a barrier to every fragment at least every this many barriers, so that a lost ring
/// cannot delay data forever. Such a barrier is always a checkpoint, so that fragments can fall
/// asleep again right after it: with `checkpoint_frequency > 1` it is the first checkpoint once
/// this many barriers have passed.
const FULL_BARRIER_INTERVAL: u32 = 30;

/// Per-database state of the selective barrier scheduler. A fresh state is created on recovery,
/// so the first barriers after a recovery are delivered to every fragment.
#[derive(Debug, Default)]
pub(super) struct SelectiveBarrierState {
    /// Origins that rang since the last injected barrier.
    pending_rings: HashSet<FragmentId>,
    /// Origins released by the previous barrier (`R_{t-1}`): their descendants must receive the
    /// next barrier, which closes the epoch the released data belongs to.
    prev_released: HashSet<FragmentId>,
    /// Fragments that received the previous barrier. `None` until the first selective barrier,
    /// which is delivered to every fragment.
    prev_woken: Option<HashSet<FragmentId>>,
    /// Whether the previous barrier was a checkpoint. A fragment may fall asleep only at the
    /// barrier that follows a checkpoint, when everything its tables wrote is synced: with
    /// `checkpoint_frequency > 1`, compute nodes only sync tables at checkpoints, and a table
    /// that stopped receiving barriers in between would be committed without its unsynced data.
    prev_checkpoint: bool,
    barriers_since_full: u32,
    /// For each `Now` fragment with a rounding granularity, the time bucket in which it was last
    /// released.
    now_buckets: HashMap<FragmentId, u64>,
}

/// Which fragments, actors and tables take part in a barrier.
pub(super) struct SelectiveBarrierPlan {
    pub info: PbSelectiveBarrierInfo,
    /// Every fragment receives the barrier: the caller keeps its own actor and table sets.
    pub full: bool,
    /// Actors to collect, per worker. Every worker of the graph is present, possibly with no
    /// actor, so that its epoch chain stays contiguous.
    pub node_actors: HashMap<WorkerId, HashSet<ActorId>>,
    /// Tables of the woken fragments, which start the new epoch.
    pub table_ids_to_sync: HashSet<TableId>,
}

/// Static view of the fragment graph needed by the scheduler.
struct GraphView {
    downstreams: HashMap<FragmentId, Vec<FragmentId>>,
    /// Fragments that receive every barrier but only emit data during an epoch opened by a
    /// barrier that releases them, after ringing: `CdcFilter` with a state table (design D4).
    awake_gated: HashSet<FragmentId>,
    /// Origins whose output only goes to fragments that receive every barrier (the shared CDC
    /// source followed by `CdcFilter` fragments): they receive every barrier but never need to
    /// wake their descendants.
    silent_roots: HashSet<FragmentId>,
    /// Routes of shared CDC sources (design D1): `CdcFilter` fragments whose rows are held by
    /// their source while they sleep. Such a fragment sleeps like a gated origin and is released
    /// when its source rings for it.
    cdc_routes: Vec<PbCdcRoute>,
    /// Fragments whose rings are taken into account: gated origins, awake gated fragments and
    /// any fragment with a DML executor, whose gate holds DML data until a barrier releases it.
    ringing: HashSet<FragmentId>,
    /// Fragments that must receive every barrier: other origins (connector sources, `Now`,
    /// values, ...) and sinks.
    always_awake: HashSet<FragmentId>,
    /// `Now` fragments, with the period (ms) at which their output may change; 0 means that it
    /// may change at every barrier. They receive every barrier but are only released (and so
    /// only advance and wake their descendants) when their output may change.
    now_periods: HashMap<FragmentId, u64>,
    /// Whether the graph contains operators not supported by selective barriers yet.
    unsupported: bool,
}

impl GraphView {
    fn new<'a>(fragments: impl Iterator<Item = &'a InflightFragmentInfo>) -> Self {
        let mut downstreams: HashMap<FragmentId, Vec<FragmentId>> = HashMap::new();
        let mut upstream_count: HashMap<FragmentId, usize> = HashMap::new();
        let mut gated_origins = HashSet::new();
        let mut awake_gated = HashSet::new();
        let mut cdc_filters: HashMap<FragmentId, Option<String>> = HashMap::new();
        let mut connector_sources = HashSet::new();
        let mut ringing = HashSet::new();
        let mut always_awake = HashSet::new();
        let mut now_periods = HashMap::new();
        let mut spontaneous_fragments = HashSet::new();
        let mut unsupported = false;
        for fragment in fragments {
            let fragment_id = fragment.fragment_id;
            let mask = fragment.fragment_type_mask;
            upstream_count.entry(fragment_id).or_default();
            let mut connector_source = false;
            let mut gated_cdc_filter = false;
            let mut cdc_table_name = None;
            // Whether an operator of the fragment may emit data or write state on its own.
            let mut spontaneous = false;
            visit_stream_node(&fragment.nodes, |node| {
                if let Some(body) = &node.node_body
                    && !is_input_driven(body)
                {
                    spontaneous = true;
                }
            });
            visit_stream_node(&fragment.nodes, |node| match &node.node_body {
                Some(NodeBody::Merge(merge)) => {
                    downstreams
                        .entry(merge.upstream_fragment_id)
                        .or_default()
                        .push(fragment_id);
                    *upstream_count.entry(fragment_id).or_default() += 1;
                }
                Some(NodeBody::Source(source)) if source.source_inner.is_some() => {
                    connector_source = true;
                }
                Some(NodeBody::CdcFilter(filter)) => {
                    gated_cdc_filter = filter.state_table.is_some();
                    cdc_table_name = filter
                        .search_condition
                        .as_ref()
                        .and_then(routable_cdc_table_name);
                }
                // Every table has this operator to receive sinks into the table. It reads the
                // fragments of these sinks without a merge node: they are upstreams of the
                // table like the others. The operator does not support a sleeping upstream, so
                // these fragments receive every barrier (as every sink fragment does), and so
                // do the table and its descendants.
                Some(NodeBody::UpstreamSinkUnion(union)) => {
                    for upstream in &union.init_upstreams {
                        always_awake.insert(upstream.upstream_fragment_id);
                        downstreams
                            .entry(upstream.upstream_fragment_id)
                            .or_default()
                            .push(fragment_id);
                        *upstream_count.entry(fragment_id).or_default() += 1;
                    }
                }
                _ => {}
            });
            // Cross-database snapshot backfill follows the barriers of another database.
            if mask.contains(FragmentTypeFlag::CrossDbSnapshotBackfillStreamScan) {
                unsupported = true;
            }
            let is_dml_table = mask.contains(FragmentTypeFlag::Dml)
                && !connector_source
                && !mask.contains_any([
                    FragmentTypeFlag::Now,
                    FragmentTypeFlag::Values,
                    FragmentTypeFlag::SourceScan,
                    FragmentTypeFlag::FsFetch,
                    FragmentTypeFlag::StreamCdcScan,
                    FragmentTypeFlag::CdcFilter,
                ]);
            if spontaneous {
                // Safe by default: such a fragment receives and is released by every barrier,
                // so that its descendants receive every barrier too.
                always_awake.insert(fragment_id);
                spontaneous_fragments.insert(fragment_id);
            } else if is_dml_table {
                gated_origins.insert(fragment_id);
            }
            if connector_source {
                connector_sources.insert(fragment_id);
                // A connector source reads its external system at any time. The planner gives it
                // a fragment of its own, without upstream, which is always awake as a root; do
                // not rely on it: with an upstream fragment, the fragment would otherwise sleep
                // with it while the source keeps emitting.
                always_awake.insert(fragment_id);
            }
            if mask.contains(FragmentTypeFlag::Dml) {
                ringing.insert(fragment_id);
            }
            // A CDC backfill reads the snapshot of the upstream table on its own, long after the
            // table is created. It rings at every barrier until the snapshot is read entirely.
            if mask.contains(FragmentTypeFlag::StreamCdcScan) {
                ringing.insert(fragment_id);
            }
            if mask.contains(FragmentTypeFlag::CdcFilter) {
                // A `CdcFilter` receives data from the shared CDC source at any time, so it never
                // sleeps. Without a state table, it cannot hold rows and must always be released.
                always_awake.insert(fragment_id);
                cdc_filters.insert(fragment_id, cdc_table_name);
                if gated_cdc_filter && !spontaneous {
                    awake_gated.insert(fragment_id);
                    ringing.insert(fragment_id);
                }
            }
            if mask.contains(FragmentTypeFlag::Sink) {
                always_awake.insert(fragment_id);
            }
            if mask.contains(FragmentTypeFlag::Now) {
                always_awake.insert(fragment_id);
                if !spontaneous {
                    now_periods.insert(fragment_id, now_fragment_period_ms(&fragment.nodes));
                }
            }
        }
        let mut silent_roots = HashSet::new();
        for (fragment_id, count) in upstream_count {
            if count == 0 && !gated_origins.contains(&fragment_id) {
                always_awake.insert(fragment_id);
                // Its downstream fragments receive every barrier anyway, and each decides itself
                // when its own descendants must wake up.
                if !spontaneous_fragments.contains(&fragment_id)
                    && downstreams.get(&fragment_id).is_some_and(|downstreams| {
                        downstreams
                            .iter()
                            .all(|downstream| cdc_filters.contains_key(downstream))
                    })
                {
                    silent_roots.insert(fragment_id);
                }
            }
        }
        // A shared CDC source routes the rows of each table and holds them for a sleeping
        // `CdcFilter` (design D1), which then no longer needs to receive every barrier.
        let mut cdc_routes = vec![];
        for source_fragment_id in silent_roots.intersection(&connector_sources) {
            // The source holds the rows of a table for one `CdcFilter` only, and broadcasts the
            // rows it emits to all of them: two `CdcFilter` of the same upstream table (two
            // tables created from it) are not routed and keep receiving every barrier.
            let mut filters_per_table: HashMap<&str, usize> = HashMap::new();
            for fragment_id in &downstreams[source_fragment_id] {
                if let Some(table_name) = &cdc_filters[fragment_id] {
                    *filters_per_table.entry(table_name.as_str()).or_default() += 1;
                }
            }
            for fragment_id in &downstreams[source_fragment_id] {
                let Some(table_name) = &cdc_filters[fragment_id] else {
                    continue;
                };
                if spontaneous_fragments.contains(fragment_id)
                    || filters_per_table[table_name.as_str()] > 1
                {
                    continue;
                }
                always_awake.remove(fragment_id);
                awake_gated.remove(fragment_id);
                ringing.insert(*fragment_id);
                cdc_routes.push(PbCdcRoute {
                    source_fragment_id: source_fragment_id.as_raw_id(),
                    fragment_id: fragment_id.as_raw_id(),
                    table_name: table_name.clone(),
                });
            }
        }
        // A gated origin cannot also be a fragment that every barrier releases.
        if gated_origins
            .iter()
            .any(|fragment_id| always_awake.contains(fragment_id))
        {
            unsupported = true;
        }
        Self {
            downstreams,
            awake_gated,
            silent_roots,
            cdc_routes,
            ringing,
            always_awake,
            now_periods,
            unsupported,
        }
    }

    /// Fragments released by every barrier: always awake fragments other than `Now`, gated
    /// `CdcFilter` and silent roots (connector sources, values, `CdcFilter` without state, ...).
    /// Sinks have no descendant to wake.
    fn always_released(&self) -> impl Iterator<Item = FragmentId> + '_ {
        self.always_awake
            .iter()
            .filter(|fragment_id| {
                !self.now_periods.contains_key(*fragment_id)
                    && !self.awake_gated.contains(*fragment_id)
                    && !self.silent_roots.contains(*fragment_id)
            })
            .copied()
    }

    fn descendants(&self, seeds: impl IntoIterator<Item = FragmentId>) -> HashSet<FragmentId> {
        let mut seen: HashSet<FragmentId> = HashSet::new();
        let mut stack: Vec<FragmentId> = seeds.into_iter().collect();
        while let Some(fragment_id) = stack.pop() {
            if seen.insert(fragment_id)
                && let Some(downstreams) = self.downstreams.get(&fragment_id)
            {
                stack.extend(downstreams.iter().copied());
            }
        }
        seen
    }
}

impl SelectiveBarrierState {
    /// Returns whether one of the fragments was not released by the previous barrier, i.e. it
    /// holds data until the next barrier, while a released fragment only rings to stay released.
    pub(super) fn on_ring(&mut self, fragment_ids: impl IntoIterator<Item = FragmentId>) -> bool {
        let mut holds_data = false;
        for fragment_id in fragment_ids {
            holds_data |= self.prev_woken.is_some() && !self.prev_released.contains(&fragment_id);
            self.pending_rings.insert(fragment_id);
        }
        holds_data
    }

    /// Plan the next barrier.
    ///
    /// `may_sleep` is false when the barrier must be delivered to every fragment: it carries a
    /// command or the database is not eligible (e.g. a job is being created). Such a barrier
    /// still carries selective information so that fragments that were asleep know that they
    /// wake up.
    ///
    /// `is_checkpoint` tells whether this barrier is a checkpoint. Fragments wake up at any
    /// barrier, but fall asleep only at the barrier that follows a checkpoint: until the next
    /// checkpoint, the woken set can only grow.
    pub(super) fn plan(
        &mut self,
        fragments: &[&InflightFragmentInfo],
        may_sleep: bool,
        is_checkpoint: bool,
        barrier_time_ms: u64,
    ) -> SelectiveBarrierPlan {
        let view = GraphView::new(fragments.iter().copied());
        let all: HashSet<FragmentId> = fragments.iter().map(|f| f.fragment_id).collect();

        // `Now` fragments are released when their output may change: at every barrier without a
        // known rounding granularity, otherwise when the rounded time changes.
        let now_buckets = &mut self.now_buckets;
        now_buckets.retain(|fragment_id, _| view.now_periods.contains_key(fragment_id));
        let released_now: Vec<FragmentId> = view
            .now_periods
            .iter()
            .filter(|(fragment_id, period)| {
                if **period == 0 {
                    return true;
                }
                let bucket = barrier_time_ms / **period;
                now_buckets.insert(**fragment_id, bucket) != Some(bucket)
            })
            .map(|(fragment_id, _)| *fragment_id)
            .collect();

        // Fragments released by this barrier: fragments that rang, `Now` fragments whose output
        // may change, and all other origins.
        let released: HashSet<FragmentId> = self
            .pending_rings
            .drain()
            .filter(|fragment_id| view.ringing.contains(fragment_id))
            .chain(view.always_released())
            .chain(released_now)
            .collect();

        // Sources keep the last routes they received: send them after each reset (recovery or
        // command), the only times the graph may change.
        let cdc_routes = if self.prev_woken.is_none() {
            view.cdc_routes.clone()
        } else {
            vec![]
        };
        let full = !may_sleep
            || view.unsupported
            || self.prev_woken.is_none()
            || (is_checkpoint && self.barriers_since_full + 1 >= FULL_BARRIER_INTERVAL);
        let woken: HashSet<FragmentId> = if full {
            all.clone()
        } else {
            // Fragments woken by the previous barrier stay awake unless it was a checkpoint.
            let kept_awake = self
                .prev_woken
                .iter()
                .filter(|_| !self.prev_checkpoint)
                .flatten()
                .copied();
            view.descendants(released.iter().chain(self.prev_released.iter()).copied())
                .into_iter()
                .chain(view.always_awake.iter().copied())
                .chain(kept_awake)
                .filter(|fragment_id| all.contains(fragment_id))
                .collect()
        };

        let waking: Vec<FragmentId> = match &self.prev_woken {
            Some(prev_woken) => woken.difference(prev_woken).copied().collect(),
            // No fragment slept before the first selective barrier.
            None => vec![],
        };
        let sleeping: Vec<FragmentId> = all.difference(&woken).copied().collect();
        tracing::debug!(
            full,
            may_sleep,
            is_checkpoint,
            prev_checkpoint = self.prev_checkpoint,
            unsupported = view.unsupported,
            first = self.prev_woken.is_none(),
            woken = woken.len(),
            sleeping = sleeping.len(),
            waking = waking.len(),
            released = ?released,
            "selective barrier plan"
        );

        let mut node_actors: HashMap<WorkerId, HashSet<ActorId>> = HashMap::new();
        let mut table_ids_to_sync = HashSet::new();
        for fragment in fragments {
            let is_woken = woken.contains(&fragment.fragment_id);
            for (actor_id, actor) in &fragment.actors {
                let actors = node_actors.entry(actor.worker_id).or_default();
                if is_woken {
                    actors.insert(*actor_id);
                }
            }
            if is_woken {
                table_ids_to_sync.extend(fragment.state_table_ids.iter().copied());
            }
        }

        self.barriers_since_full = if full {
            0
        } else {
            self.barriers_since_full + 1
        };
        let released_fragment_ids = released.iter().map(|id| id.as_raw_id()).collect();
        self.prev_released = released;
        self.prev_woken = Some(woken);
        self.prev_checkpoint = is_checkpoint;

        SelectiveBarrierPlan {
            info: PbSelectiveBarrierInfo {
                sleeping_fragment_ids: sleeping.into_iter().map(|id| id.as_raw_id()).collect(),
                waking_fragment_ids: waking.into_iter().map(|id| id.as_raw_id()).collect(),
                released_fragment_ids,
                cdc_routes,
            },
            full,
            node_actors,
            table_ids_to_sync,
        }
    }

    /// Selective information for a barrier that carries a command. Such a barrier is delivered
    /// to every fragment with the actor and table sets of the command; it only tells fragments
    /// that were asleep that they wake up. Afterwards every fragment is awake, so the scheduler
    /// restarts as after its first selective barrier.
    pub(super) fn plan_command<'a>(
        &mut self,
        fragments: impl Iterator<Item = &'a InflightFragmentInfo>,
        is_checkpoint: bool,
    ) -> PbSelectiveBarrierInfo {
        let waking: Vec<u32> = match &self.prev_woken {
            Some(prev_woken) => fragments
                .map(|fragment| fragment.fragment_id)
                .filter(|fragment_id| !prev_woken.contains(fragment_id))
                .map(|fragment_id| fragment_id.as_raw_id())
                .collect(),
            None => vec![],
        };
        tracing::debug!(waking = waking.len(), "selective barrier plan for command");
        // Held data of origins that rang is released by this barrier, which every fragment
        // receives; the next barrier is full again and closes the epoch.
        self.pending_rings.clear();
        self.prev_released.clear();
        self.prev_woken = None;
        self.prev_checkpoint = is_checkpoint;
        self.barriers_since_full = 0;
        // `Now` fragments are not released by a command barrier: they do not advance at it.
        PbSelectiveBarrierInfo {
            sleeping_fragment_ids: vec![],
            waking_fragment_ids: waking,
            released_fragment_ids: vec![],
            cdc_routes: vec![],
        }
    }
}

/// Whether an operator only emits data, emits watermarks and writes its state as a consequence
/// of the messages it received from its input during the current epoch. Only fragments made of
/// such operators may sleep: an operator that acts on its own (timer, background read, buffer
/// emitted in a later epoch, output or state write at every barrier) would write into an epoch
/// that its sleeping tables abandon, or before the epoch jump of a wake-up.
///
/// The match is exhaustive on purpose: a new operator must be classified here, and must be
/// classified as not input driven until it has been checked.
fn is_input_driven(body: &NodeBody) -> bool {
    match body {
        // Stateless or stateful operators that only react to their input.
        NodeBody::Project(_)
        | NodeBody::Filter(_)
        | NodeBody::StatelessSimpleAgg(_)
        | NodeBody::HashAgg(_)
        | NodeBody::AppendOnlyTopN(_)
        | NodeBody::HashJoin(_)
        | NodeBody::TopN(_)
        | NodeBody::HopWindow(_)
        | NodeBody::Merge(_)
        | NodeBody::Exchange(_)
        | NodeBody::BatchPlan(_)
        | NodeBody::LookupUnion(_)
        | NodeBody::Union(_)
        | NodeBody::Expand(_)
        | NodeBody::DynamicFilter(_)
        | NodeBody::ProjectSet(_)
        | NodeBody::GroupTopN(_)
        | NodeBody::Sort(_)
        | NodeBody::RowIdGen(_)
        | NodeBody::AppendOnlyGroupTopN(_)
        | NodeBody::TemporalJoin(_)
        | NodeBody::AppendOnlyDedup(_)
        | NodeBody::NoOp(_)
        | NodeBody::EowcOverWindow(_)
        | NodeBody::OverWindow(_)
        | NodeBody::Changelog(_)
        | NodeBody::LocalApproxPercentile(_)
        | NodeBody::AsOfJoin(_)
        | NodeBody::MaterializedExprs(_)
        | NodeBody::EowcGapFill(_)
        | NodeBody::GapFill(_) => true,
        // A refreshable table rewrites itself from a background stream during a refresh.
        NodeBody::Materialize(materialize) => materialize.refresh_progress_table.is_none(),
        // Emits its current output at every barrier when asked to.
        NodeBody::SimpleAgg(agg) => !agg.must_output_per_barrier,
        // A backfill only works while its job is being created, when barriers are full.
        NodeBody::StreamScan(_) => true,
        // The backfill of a CDC table goes on after the table is created: it only reads the
        // snapshot in an epoch opened by a barrier that releases its fragment, and rings.
        NodeBody::StreamCdcScan(_) => true,
        // Origins and operators with dedicated rules in `GraphView::new`.
        NodeBody::Source(_)
        | NodeBody::Dml(_)
        | NodeBody::Now(_)
        | NodeBody::Values(_)
        | NodeBody::BarrierRecv(_)
        | NodeBody::CdcFilter(_)
        | NodeBody::Sink(_)
        | NodeBody::UpstreamSinkUnion(_) => true,
        // Refreshes the global watermark in the background while idle, then emits and persists it.
        NodeBody::WatermarkFilter(_) => false,
        // Delta join: the lookup writes the arrangement of an epoch after the barrier that ends
        // it.
        NodeBody::Lookup(_) | NodeBody::Arrange(_) | NodeBody::DeltaIndexJoin(_) => false,
        // Emits its output and rewrites its row count at every barrier.
        NodeBody::GlobalApproxPercentile(_) | NodeBody::RowMerge(_) => false,
        // Emits the rows read back from its log store whenever its downstream is ready.
        NodeBody::SyncLogStore(_) => false,
        // Read external systems or a snapshot on their own, or not checked yet.
        NodeBody::StreamFsFetch(_)
        | NodeBody::SourceBackfill(_)
        | NodeBody::LocalityProvider(_)
        | NodeBody::VectorIndexWrite(_)
        | NodeBody::VectorIndexLookupJoin(_)
        | NodeBody::IcebergWithPkIndexWriter(_)
        | NodeBody::IcebergWithPkIndexPositionDeleteMerger(_)
        | NodeBody::CompactionResolver(_) => false,
    }
}

/// Value of `_rw_table_name` matched by a `CdcFilter`, if its condition is `_rw_table_name =
/// '<literal>'`. Must agree with the `CdcFilter` executor: literals of the form `a.b.c` are
/// rewritten by it for legacy SQL Server tables, so they are not routed (the `CdcFilter` then
/// stays awake and released, as without routing).
fn routable_cdc_table_name(condition: &ExprNode) -> Option<String> {
    /// Column index of `_rw_table_name` in the rows of a shared CDC source.
    const RW_TABLE_NAME_COLUMN_IDX: u32 = 2;
    if condition.function_type() != ExprType::Equal {
        return None;
    }
    let Some(RexNode::FuncCall(call)) = &condition.rex_node else {
        return None;
    };
    let [lhs, rhs] = call.children.as_slice() else {
        return None;
    };
    let literal = match (&lhs.rex_node, &rhs.rex_node) {
        (Some(RexNode::InputRef(RW_TABLE_NAME_COLUMN_IDX)), _) => rhs,
        (_, Some(RexNode::InputRef(RW_TABLE_NAME_COLUMN_IDX))) => lhs,
        _ => return None,
    };
    let Some(RexNode::Constant(datum)) = &literal.rex_node else {
        return None;
    };
    let name = deserialize_datum(datum.body.as_slice(), &DataType::Varchar).ok()??;
    let name = name.as_utf8().to_string();
    (name.split('.').count() != 3).then_some(name)
}

/// Upper bound of the release period derived from `date_trunc`. Time zone offsets are multiples
/// of 15 minutes, so a coarser unit in a time zone may change at any 15-minute boundary in UTC.
const MAX_NOW_PERIOD_MS: u64 = 15 * 60 * 1000;

/// Period (ms) at which the output of a `Now` fragment may change, or 0 if it may change at every
/// barrier. Recognized projections are `date_trunc(unit, now)`, whose value only changes at
/// multiples of the unit, and deterministic expressions over it and constants, such as
/// `date_trunc('hour', now) - interval '2 days'`, which only change when it does.
fn now_fragment_period_ms(nodes: &StreamNode) -> u64 {
    let mut update_current = false;
    let mut period: Option<u64> = None;
    let mut every_barrier = false;
    visit_stream_node(nodes, |node| match &node.node_body {
        Some(NodeBody::Now(now)) => {
            update_current = matches!(now.mode, Some(NowNodeMode::UpdateCurrent(_)));
        }
        Some(NodeBody::Project(project)) => {
            for expr in &project.select_list {
                match rounded_expr_period_ms(expr) {
                    // A constant never changes: it does not constrain the period.
                    Some(CONSTANT_PERIOD_MS) => {}
                    Some(p) => period = Some(period.map_or(p, |q: u64| q.min(p))),
                    None => every_barrier = true,
                }
            }
        }
        _ => {}
    });
    if !update_current || every_barrier {
        return 0;
    }
    period.unwrap_or(0)
}

/// Period of an expression that never changes.
const CONSTANT_PERIOD_MS: u64 = u64::MAX;

/// Period (ms) at which the value of an expression over the output of `Now` may change:
/// [`CONSTANT_PERIOD_MS`] for a constant, the period of the unit for `date_trunc(unit, now)`, and
/// the lowest period of the arguments for the deterministic functions listed below. `None` when
/// the expression may change at every barrier, in particular when it reads `now` without rounding
/// it, or is not recognized.
fn rounded_expr_period_ms(expr: &ExprNode) -> Option<u64> {
    match &expr.rex_node {
        Some(RexNode::Constant(_)) => Some(CONSTANT_PERIOD_MS),
        Some(RexNode::FuncCall(call)) => {
            if let Some(period_ms) = date_trunc_period_ms(expr) {
                return Some(period_ms);
            }
            // Deterministic functions of their arguments only (the time zone, when any, is an
            // explicit argument).
            if !matches!(
                expr.function_type(),
                ExprType::Add
                    | ExprType::Subtract
                    | ExprType::AddWithTimeZone
                    | ExprType::SubtractWithTimeZone
                    | ExprType::Multiply
                    | ExprType::Divide
                    | ExprType::Neg
                    | ExprType::Cast
                    | ExprType::CastWithTimeZone
                    | ExprType::AtTimeZone
                    | ExprType::Extract
                    | ExprType::DatePart
                    | ExprType::Greatest
                    | ExprType::Least
                    | ExprType::Coalesce
            ) {
                return None;
            }
            call.children
                .iter()
                .map(rounded_expr_period_ms)
                .try_fold(CONSTANT_PERIOD_MS, |period, child| Some(period.min(child?)))
        }
        _ => None,
    }
}

/// `date_trunc('<unit>', now[, <tz>])` with a constant unit: the period of the unit (capped).
/// The rounded input must be `now` itself: the rounding of a shifted time, such as
/// `date_trunc('day', now - interval '10 seconds')`, does not change at multiples of the unit.
fn date_trunc_period_ms(expr: &ExprNode) -> Option<u64> {
    if expr.function_type() != ExprType::DateTrunc {
        return None;
    }
    let Some(RexNode::FuncCall(call)) = &expr.rex_node else {
        return None;
    };
    if !matches!(
        call.children
            .get(1)
            .and_then(|input| input.rex_node.as_ref()),
        Some(RexNode::InputRef(_))
    ) {
        return None;
    }
    let unit = call.children.first()?;
    let Some(RexNode::Constant(datum)) = &unit.rex_node else {
        return None;
    };
    let unit = deserialize_datum(datum.body.as_slice(), &DataType::Varchar).ok()??;
    let period_ms = match unit.as_utf8().to_lowercase().as_str() {
        "second" | "seconds" => 1000,
        "minute" | "minutes" => 60 * 1000,
        "hour" | "hours" | "day" | "days" | "week" | "weeks" | "month" | "months" | "quarter"
        | "quarters" | "year" | "years" | "decade" | "decades" | "century" | "centuries"
        | "millennium" | "millennia" => MAX_NOW_PERIOD_MS,
        _ => return None,
    };
    Some(period_ms.min(MAX_NOW_PERIOD_MS))
}

#[cfg(test)]
mod tests {
    use risingwave_common::catalog::FragmentTypeMask;
    use risingwave_meta_model::fragment::DistributionType;
    use risingwave_pb::stream_plan::{
        MergeNode, SourceNode, StreamNode, UpstreamSinkInfo, UpstreamSinkUnionNode,
    };

    use super::*;
    use crate::controller::fragment::InflightActorInfo;

    fn merge(upstream: u32) -> StreamNode {
        StreamNode {
            node_body: Some(NodeBody::Merge(Box::new(MergeNode {
                upstream_fragment_id: upstream.into(),
                ..Default::default()
            }))),
            ..Default::default()
        }
    }

    fn fragment(
        id: u32,
        flags: &[FragmentTypeFlag],
        inputs: Vec<StreamNode>,
        actor: u32,
        worker: u32,
        table: u32,
    ) -> InflightFragmentInfo {
        let mut mask = FragmentTypeMask::empty();
        for flag in flags {
            mask.add(*flag);
        }
        let nodes = if inputs.is_empty() {
            // A table without connector: a source node without source inner.
            StreamNode {
                node_body: Some(NodeBody::Source(Box::new(SourceNode {
                    source_inner: None,
                }))),
                ..Default::default()
            }
        } else {
            StreamNode {
                input: inputs,
                ..Default::default()
            }
        };
        InflightFragmentInfo {
            fragment_id: id.into(),
            distribution_type: DistributionType::Hash,
            fragment_type_mask: mask,
            vnode_count: 1,
            nodes,
            actors: HashMap::from([(
                actor.into(),
                InflightActorInfo {
                    worker_id: worker.into(),
                    vnode_bitmap: None,
                    splits: vec![],
                },
            )]),
            state_table_ids: HashSet::from([table.into()]),
        }
    }

    /// Two DML tables (1, 2), a `Now` fragment (5), a view on table 1 (3), a join of the two
    /// tables (4) and a temporal filter on table 2 (6).
    fn graph() -> Vec<InflightFragmentInfo> {
        use FragmentTypeFlag::*;
        vec![
            fragment(1, &[Source, Dml, Mview], vec![], 1, 1, 11),
            fragment(2, &[Source, Dml, Mview], vec![], 2, 1, 12),
            fragment(3, &[Mview], vec![merge(1)], 3, 1, 13),
            fragment(4, &[Mview], vec![merge(1), merge(2)], 4, 2, 14),
            fragment(5, &[Now], vec![merge(99)], 5, 2, 15),
            fragment(6, &[Mview], vec![merge(5), merge(2)], 6, 2, 16),
        ]
    }

    fn ids(ids: &[u32]) -> HashSet<u32> {
        ids.iter().copied().collect()
    }

    fn woken(plan: &SelectiveBarrierPlan, all: &[u32]) -> HashSet<u32> {
        let sleeping: HashSet<u32> = plan.info.sleeping_fragment_ids.iter().copied().collect();
        all.iter()
            .copied()
            .filter(|id| !sleeping.contains(id))
            .collect()
    }

    const ALL: [u32; 6] = [1, 2, 3, 4, 5, 6];

    #[test]
    fn test_sleep_ring_and_closing_barrier() {
        let mut graph = graph();
        // `Now` has no upstream fragment in practice: make it a root.
        graph[4].nodes = StreamNode::default();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();

        // The first selective barrier is delivered to every fragment.
        let plan = state.plan(&fragments, true, true, 0);
        assert!(plan.full);
        assert!(plan.info.sleeping_fragment_ids.is_empty());
        assert!(plan.info.waking_fragment_ids.is_empty());

        // Nothing rang: only `Now` and its descendant receive the barrier.
        let plan = state.plan(&fragments, true, true, 0);
        assert!(!plan.full);
        assert_eq!(woken(&plan, &ALL), ids(&[5, 6]));
        assert!(plan.info.waking_fragment_ids.is_empty());
        // Worker 1 has no woken actor but still receives the barrier.
        assert_eq!(
            plan.node_actors.get(&WorkerId::from(1)),
            Some(&HashSet::new())
        );
        assert_eq!(
            plan.node_actors.get(&WorkerId::from(2)),
            Some(&HashSet::from([5.into(), 6.into()]))
        );
        assert_eq!(
            plan.table_ids_to_sync,
            HashSet::from([15.into(), 16.into()])
        );

        // Table 1 rings: it wakes up with its descendants.
        state.on_ring([1.into()]);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[1, 3, 4, 5, 6]));
        assert_eq!(
            plan.info
                .waking_fragment_ids
                .iter()
                .copied()
                .collect::<HashSet<_>>(),
            ids(&[1, 3, 4])
        );

        // Closing barrier: the data released by the previous barrier must be sealed.
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[1, 3, 4, 5, 6]));
        assert!(plan.info.waking_fragment_ids.is_empty());

        // Then they sleep again.
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[5, 6]));
    }

    /// A connector source in a fragment that also has an upstream fragment (not a root): the
    /// fragment and its descendants receive every barrier, even while the upstream sleeps.
    #[test]
    fn test_connector_source_with_upstream_stays_awake() {
        use FragmentTypeFlag::*;
        let connector_source = StreamNode {
            node_body: Some(NodeBody::Source(Box::new(SourceNode {
                source_inner: Some(Default::default()),
            }))),
            ..Default::default()
        };
        let graph = [
            fragment(1, &[Source, Dml, Mview], vec![], 1, 1, 11),
            fragment(
                2,
                &[Source, Mview],
                vec![merge(1), connector_source],
                2,
                1,
                12,
            ),
            fragment(3, &[Mview], vec![merge(2)], 3, 1, 13),
            fragment(4, &[Mview], vec![merge(1)], 4, 1, 14),
        ];
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        let plan = state.plan(&fragments, true, true, 0);
        assert!(plan.full);
        for _ in 0..3 {
            let plan = state.plan(&fragments, true, true, 0);
            assert!(!plan.full);
            assert_eq!(woken(&plan, &[1, 2, 3, 4]), ids(&[2, 3]));
            assert_eq!(
                plan.info
                    .released_fragment_ids
                    .iter()
                    .copied()
                    .collect::<HashSet<_>>(),
                ids(&[2])
            );
        }
    }

    #[test]
    fn test_ring_of_non_gated_fragment_is_ignored() {
        let mut graph = graph();
        graph[4].nodes = StreamNode::default();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        state.plan(&fragments, true, true, 0);
        state.plan(&fragments, true, true, 0);
        // Fragment 3 is not an origin: its ring does not wake it.
        state.on_ring([3.into()]);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[5, 6]));
    }

    /// A ring tells whether the fragment holds data: it was not released by the previous barrier.
    #[test]
    fn test_ring_of_a_fragment_that_holds_data() {
        let graph = graph();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        // Before the first selective barrier, nothing is held.
        assert!(!state.on_ring([1.into()]));
        state.plan(&fragments, true, true, 0);
        state.plan(&fragments, true, true, 0);

        // Table 1 sleeps: its data waits for the next barrier.
        assert!(state.on_ring([1.into()]));
        state.plan(&fragments, true, true, 0);
        // Released: it rings to stay released, its data flows.
        assert!(!state.on_ring([1.into()]));
        // Table 2 still sleeps.
        assert!(state.on_ring([1.into(), 2.into()]));
    }

    #[test]
    fn test_command_and_full_barriers() {
        let mut graph = graph();
        graph[4].nodes = StreamNode::default();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        state.plan(&fragments, true, true, 0);
        state.plan(&fragments, true, true, 0);

        // A barrier that may not sleep is delivered to every fragment and wakes the sleepers.
        let plan = state.plan(&fragments, false, true, 0);
        assert!(plan.full);
        assert!(plan.info.sleeping_fragment_ids.is_empty());
        assert_eq!(
            plan.info
                .waking_fragment_ids
                .iter()
                .copied()
                .collect::<HashSet<_>>(),
            ids(&[1, 2, 3, 4])
        );

        // A command barrier wakes the sleepers, then the scheduler restarts with a full barrier.
        state.plan(&fragments, true, true, 0);
        let info = state.plan_command(fragments.iter().copied(), true);
        assert!(info.sleeping_fragment_ids.is_empty());
        assert_eq!(
            info.waking_fragment_ids
                .iter()
                .copied()
                .collect::<HashSet<_>>(),
            ids(&[1, 2, 3, 4])
        );
        let plan = state.plan(&fragments, true, true, 0);
        assert!(plan.full);
        assert!(plan.info.waking_fragment_ids.is_empty());
    }

    #[test]
    fn test_periodic_full_barrier() {
        let mut graph = graph();
        graph[4].nodes = StreamNode::default();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        assert!(state.plan(&fragments, true, true, 0).full);
        for _ in 1..FULL_BARRIER_INTERVAL {
            assert!(!state.plan(&fragments, true, true, 0).full);
        }
        assert!(state.plan(&fragments, true, true, 0).full);
    }

    /// With `checkpoint_frequency > 1`, a fragment wakes up at any barrier but falls asleep only
    /// at the barrier that follows a checkpoint.
    #[test]
    fn test_sleep_only_after_checkpoint() {
        let mut graph = graph();
        graph[4].nodes = StreamNode::default();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();

        // The first selective barrier is delivered to every fragment.
        assert!(state.plan(&fragments, true, false, 0).full);
        // Nothing rang, but the tables may hold unsynced data: nobody falls asleep before the
        // barrier that follows the next checkpoint.
        let plan = state.plan(&fragments, true, false, 0);
        assert!(!plan.full);
        assert_eq!(woken(&plan, &ALL), ids(&ALL));
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&ALL));
        let plan = state.plan(&fragments, true, false, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[5, 6]));

        // Table 1 rings: it wakes up with its descendants at a non-checkpoint barrier.
        state.on_ring([1.into()]);
        let plan = state.plan(&fragments, true, false, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[1, 3, 4, 5, 6]));
        assert_eq!(
            plan.info
                .waking_fragment_ids
                .iter()
                .copied()
                .collect::<HashSet<_>>(),
            ids(&[1, 3, 4])
        );
        assert_eq!(
            plan.table_ids_to_sync,
            HashSet::from([11.into(), 13.into(), 14.into(), 15.into(), 16.into()])
        );

        // It stays awake without ringing until the checkpoint, included.
        for is_checkpoint in [false, false, true] {
            let plan = state.plan(&fragments, true, is_checkpoint, 0);
            assert_eq!(woken(&plan, &ALL), ids(&[1, 3, 4, 5, 6]));
            assert!(plan.info.waking_fragment_ids.is_empty());
        }

        // Table 2 rings and is released by the barrier that follows the checkpoint, at which
        // table 1 falls asleep.
        state.on_ring([2.into()]);
        let plan = state.plan(&fragments, true, false, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[2, 4, 5, 6]));
    }

    /// With `checkpoint_frequency > 1`, the periodic full barrier is a checkpoint, so that
    /// fragments can fall asleep again right after it.
    #[test]
    fn test_periodic_full_barrier_is_a_checkpoint() {
        let graph = graph();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();

        assert!(state.plan(&fragments, true, true, 0).full);
        for _ in 0..FULL_BARRIER_INTERVAL + 5 {
            assert!(!state.plan(&fragments, true, false, 0).full);
        }
        assert!(state.plan(&fragments, true, true, 0).full);
        let plan = state.plan(&fragments, true, false, 0);
        assert!(!plan.full);
        assert!(!plan.info.sleeping_fragment_ids.is_empty());
    }

    /// A command barrier wakes every fragment. Fragments fall asleep again after the full barrier
    /// that follows it only if that barrier is a checkpoint.
    #[test]
    fn test_sleep_after_command_waits_for_checkpoint() {
        let mut graph = graph();
        graph[4].nodes = StreamNode::default();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();

        state.plan(&fragments, true, true, 0);
        state.plan(&fragments, true, false, 0);
        state.plan_command(fragments.iter().copied(), true);
        assert!(state.plan(&fragments, true, false, 0).full);
        let plan = state.plan(&fragments, true, false, 0);
        assert_eq!(woken(&plan, &ALL), ids(&ALL));
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&ALL));
        let plan = state.plan(&fragments, true, false, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[5, 6]));
    }

    #[test]
    fn test_unsupported_graph_is_always_full() {
        let mut graph = graph();
        graph[4].nodes = StreamNode::default();
        graph[2]
            .fragment_type_mask
            .add(FragmentTypeFlag::CrossDbSnapshotBackfillStreamScan);
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        for _ in 0..3 {
            assert!(state.plan(&fragments, true, true, 0).full);
        }
    }

    /// A table (3, with its DML fragment 4) fed by a sink (2) that reads another table (1): the
    /// sink is an upstream of the table although no merge node says so. The table and its
    /// descendant (5) receive every barrier with the sink, the rest of the graph sleeps.
    #[test]
    fn test_sink_into_table() {
        use FragmentTypeFlag::*;
        let sink_union = |upstreams: &[u32]| StreamNode {
            node_body: Some(NodeBody::UpstreamSinkUnion(Box::new(
                UpstreamSinkUnionNode {
                    init_upstreams: upstreams
                        .iter()
                        .map(|upstream| UpstreamSinkInfo {
                            upstream_fragment_id: (*upstream).into(),
                            ..Default::default()
                        })
                        .collect(),
                },
            ))),
            ..Default::default()
        };
        const ALL: [u32; 7] = [1, 2, 3, 4, 5, 6, 7];
        let graph = |upstreams: &[u32]| {
            vec![
                fragment(1, &[Source, Dml, Mview], vec![], 1, 1, 11),
                fragment(2, &[Sink], vec![merge(1)], 2, 1, 12),
                fragment(3, &[Mview], vec![merge(4), sink_union(upstreams)], 3, 1, 13),
                fragment(4, &[Source, Dml], vec![], 4, 1, 14),
                fragment(5, &[Mview], vec![merge(3)], 5, 1, 15),
                fragment(6, &[Source, Dml, Mview], vec![], 6, 1, 16),
                fragment(7, &[Mview], vec![merge(6)], 7, 1, 17),
            ]
        };

        let with_sink = graph(&[2]);
        let fragments: Vec<_> = with_sink.iter().collect();
        let mut state = SelectiveBarrierState::default();
        assert!(state.plan(&fragments, true, true, 0).full);
        for _ in 0..3 {
            let plan = state.plan(&fragments, true, true, 0);
            assert!(!plan.full);
            assert_eq!(woken(&plan, &ALL), ids(&[2, 3, 5]));
        }
        // DML on the target table: only its DML fragment wakes up in addition.
        state.on_ring([4.into()]);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[2, 3, 4, 5]));
        // The source table of the sink rings: the sink is already awake.
        state.on_ring([1.into()]);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[1, 2, 3, 4, 5]));

        // The fragment that feeds the table stays awake even without the sink flag.
        let mut unflagged = graph(&[2]);
        unflagged[1].fragment_type_mask = FragmentTypeMask::empty();
        let fragments: Vec<_> = unflagged.iter().collect();
        let mut state = SelectiveBarrierState::default();
        assert!(state.plan(&fragments, true, true, 0).full);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[2, 3, 5]));

        // Once the sink is dropped, the table sleeps like any other table.
        let without_sink = graph(&[]);
        let fragments: Vec<_> = without_sink.iter().collect();
        let mut state = SelectiveBarrierState::default();
        assert!(state.plan(&fragments, true, true, 0).full);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &ALL), ids(&[2]));
    }

    fn cdc_filter(upstream: u32, gated: bool) -> StreamNode {
        StreamNode {
            node_body: Some(NodeBody::CdcFilter(Box::new(
                risingwave_pb::stream_plan::CdcFilterNode {
                    state_table: gated.then(Default::default),
                    ..Default::default()
                },
            ))),
            input: vec![merge(upstream)],
            ..Default::default()
        }
    }

    /// A shared CDC source (10) with a gated `CdcFilter` (11) and a `CdcFilter` without state
    /// (12), their tables (13, 14), and a view on table 13 (15).
    fn cdc_graph() -> Vec<InflightFragmentInfo> {
        use FragmentTypeFlag::*;
        let mut graph = vec![
            fragment(10, &[Source], vec![], 10, 1, 20),
            fragment(11, &[CdcFilter], vec![cdc_filter(10, true)], 11, 1, 21),
            fragment(12, &[CdcFilter], vec![cdc_filter(10, false)], 12, 1, 22),
            fragment(13, &[StreamCdcScan, Dml, Mview], vec![merge(11)], 13, 1, 23),
            fragment(14, &[StreamCdcScan, Dml, Mview], vec![merge(12)], 14, 2, 24),
            fragment(15, &[Mview], vec![merge(13)], 15, 2, 25),
        ];
        graph[0].nodes = StreamNode {
            node_body: Some(NodeBody::Source(Box::new(SourceNode {
                source_inner: Some(Default::default()),
            }))),
            ..Default::default()
        };
        // `fragment` puts the inputs under an empty root: use the `CdcFilter` node as the root.
        for fragment in &mut graph[1..3] {
            fragment.nodes = fragment.nodes.input.pop().unwrap();
        }
        graph
    }

    const CDC_ALL: [u32; 6] = [10, 11, 12, 13, 14, 15];

    #[test]
    fn test_cdc_filter_gate() {
        let graph = cdc_graph();
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        state.plan(&fragments, true, true, 0);

        // The source and the `CdcFilter` fragments receive every barrier. Only the table behind
        // the `CdcFilter` without state stays awake; the source releases nothing itself.
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 11, 12, 14]));
        assert_eq!(ids(&plan.info.released_fragment_ids), ids(&[12]));

        // The gated `CdcFilter` rings: it is released, and its table wakes up with its view for
        // this barrier and the next one, which closes the epoch of the released rows.
        state.on_ring([11.into()]);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&CDC_ALL));
        assert_eq!(ids(&plan.info.waking_fragment_ids), ids(&[13, 15]));
        assert!(plan.info.released_fragment_ids.contains(&11));
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&CDC_ALL));
        assert!(!plan.info.released_fragment_ids.contains(&11));
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 11, 12, 14]));

        // DML on the CDC table: the table fragment is not an origin, but its DML gate rings.
        state.on_ring([13.into()]);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&CDC_ALL));
        assert_eq!(ids(&plan.info.waking_fragment_ids), ids(&[13, 15]));
    }

    /// `_rw_table_name = '<name>'`, as planned for a CDC table.
    fn table_name_condition(name: &str) -> ExprNode {
        use risingwave_common::types::ScalarImpl;
        use risingwave_common::util::value_encoding::serialize_datum;
        use risingwave_pb::data::PbDatum;
        use risingwave_pb::expr::FunctionCall;
        let input_ref = ExprNode {
            rex_node: Some(RexNode::InputRef(2)),
            ..Default::default()
        };
        let literal = ExprNode {
            rex_node: Some(RexNode::Constant(PbDatum {
                body: serialize_datum(Some(&ScalarImpl::Utf8(name.into()))),
            })),
            ..Default::default()
        };
        ExprNode {
            function_type: ExprType::Equal as i32,
            rex_node: Some(RexNode::FuncCall(FunctionCall {
                children: vec![input_ref, literal],
            })),
            ..Default::default()
        }
    }

    #[test]
    fn test_cdc_routes() {
        let mut graph = cdc_graph();
        // 11 is routable; 12 has a three-part name, rewritten by the executor: not routed.
        for (fragment, name) in [(1, "public.a"), (2, "db.dbo.b")] {
            let NodeBody::CdcFilter(filter) = graph[fragment].nodes.node_body.as_mut().unwrap()
            else {
                unreachable!()
            };
            filter.search_condition = Some(table_name_condition(name));
        }
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();

        // Routes are sent with the first selective barrier only.
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(
            plan.info.cdc_routes,
            vec![PbCdcRoute {
                source_fragment_id: 10,
                fragment_id: 11,
                table_name: "public.a".to_owned(),
            }]
        );
        // The routed `CdcFilter` sleeps with its table; the other one stays awake and released.
        let plan = state.plan(&fragments, true, true, 0);
        assert!(plan.info.cdc_routes.is_empty());
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 12, 14]));

        // The source rings for the routed `CdcFilter`: it wakes up with its descendants.
        state.on_ring([11.into()]);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&CDC_ALL));
        assert_eq!(ids(&plan.info.waking_fragment_ids), ids(&[11, 13, 15]));
        assert!(plan.info.released_fragment_ids.contains(&11));

        // After a command, routes are sent again.
        state.plan_command(fragments.iter().copied(), true);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(plan.info.cdc_routes.len(), 1);
    }

    /// Two tables created from the same upstream table: the source can hold rows for one
    /// `CdcFilter` only, so none of them is routed and both tables stay awake.
    #[test]
    fn test_cdc_routes_of_a_table_consumed_twice() {
        let mut graph = cdc_graph();
        for fragment in [1, 2] {
            let NodeBody::CdcFilter(filter) = graph[fragment].nodes.node_body.as_mut().unwrap()
            else {
                unreachable!()
            };
            filter.search_condition = Some(table_name_condition("public.a"));
        }
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        let plan = state.plan(&fragments, true, true, 0);
        assert!(plan.info.cdc_routes.is_empty());
        let plan = state.plan(&fragments, true, true, 0);
        assert!(woken(&plan, &CDC_ALL).is_superset(&ids(&[10, 11, 12])));
    }

    /// A fragment with an operator that acts on its own never sleeps, and neither do its
    /// descendants; the rest of the graph still sleeps.
    #[test]
    fn test_spontaneous_operator_stays_awake() {
        let with_node = |fragment: &mut InflightFragmentInfo, body: NodeBody| {
            let inner = std::mem::take(&mut fragment.nodes);
            fragment.nodes = StreamNode {
                node_body: Some(body),
                input: vec![inner],
                ..Default::default()
            };
        };

        // A DML table with a watermark filter (1): the view on it (3) and the join (4) stay
        // awake, the other table (2) and its temporal filter (6) sleep.
        let mut graph = graph();
        with_node(&mut graph[0], NodeBody::WatermarkFilter(Box::default()));
        let fragments: Vec<_> = graph.iter().collect();
        let all: Vec<u32> = graph.iter().map(|f| f.fragment_id.as_raw_id()).collect();
        let mut state = SelectiveBarrierState::default();
        let plan = state.plan(&fragments, true, true, 0);
        assert!(plan.full);
        let plan = state.plan(&fragments, true, true, 0);
        assert!(!plan.full);
        let woken_ids = woken(&plan, &all);
        assert!(woken_ids.is_superset(&ids(&[1, 3, 4])));
        assert!(!woken_ids.contains(&2));
        assert!(plan.info.released_fragment_ids.contains(&1));
    }

    /// A CDC backfill reads the snapshot on its own while its `CdcFilter` sleeps: its ring keeps
    /// its fragment and the descendants awake, without waking the `CdcFilter`.
    #[test]
    fn test_cdc_backfill_ring() {
        let mut graph = cdc_graph();
        let NodeBody::CdcFilter(filter) = graph[1].nodes.node_body.as_mut().unwrap() else {
            unreachable!()
        };
        filter.search_condition = Some(table_name_condition("public.a"));
        // The backfill is in a fragment of its own, without DML executor.
        let mut mask = FragmentTypeMask::empty();
        mask.add(FragmentTypeFlag::StreamCdcScan);
        graph[3].fragment_type_mask = mask;
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();

        state.plan(&fragments, true, true, 0);
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 12, 14]));

        // Not released yet: the backfill holds its snapshot.
        assert!(state.on_ring([13.into()]));
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 12, 13, 14, 15]));
        assert!(plan.info.released_fragment_ids.contains(&13));

        // It rings at every barrier while the snapshot is read, and stays released.
        assert!(!state.on_ring([13.into()]));
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 12, 13, 14, 15]));
        assert!(plan.info.released_fragment_ids.contains(&13));

        // Once the snapshot is read it stops ringing: it stays awake for the barrier that
        // closes its last released epoch, then falls asleep.
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 12, 13, 14, 15]));
        let plan = state.plan(&fragments, true, true, 0);
        assert_eq!(woken(&plan, &CDC_ALL), ids(&[10, 12, 14]));
    }

    /// The ring of a CDC backfill is sent when its actor handles a barrier. On a node that lags
    /// by more than a barrier interval, it reaches meta after the next barriers were planned:
    /// the fragment is not released by them, is left out after a checkpoint, and is woken up
    /// later by a barrier that skips epochs for it. The backfill executor has to cope with such
    /// a barrier while the snapshot is not read entirely.
    #[test]
    fn test_cdc_backfill_ring_arriving_late() {
        let mut graph = cdc_graph();
        let NodeBody::CdcFilter(filter) = graph[1].nodes.node_body.as_mut().unwrap() else {
            unreachable!()
        };
        filter.search_condition = Some(table_name_condition("public.a"));
        let mut mask = FragmentTypeMask::empty();
        mask.add(FragmentTypeFlag::StreamCdcScan);
        graph[3].fragment_type_mask = mask;
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        state.plan(&fragments, true, true, 0);

        // The backfill rang: it is released and reads the snapshot.
        state.on_ring([13.into()]);
        let plan = state.plan(&fragments, true, false, 0);
        assert!(woken(&plan, &CDC_ALL).contains(&13));
        assert!(plan.info.released_fragment_ids.contains(&13));

        // The node lags: the rings of the barriers that the actor has not handled yet are
        // missing. The fragment receives the barrier that closes its released epoch and stays
        // awake until the checkpoint, without being released.
        let plan = state.plan(&fragments, true, false, 0);
        assert!(woken(&plan, &CDC_ALL).contains(&13));
        assert!(!plan.info.released_fragment_ids.contains(&13));
        let plan = state.plan(&fragments, true, true, 0);
        assert!(woken(&plan, &CDC_ALL).contains(&13));
        assert!(!plan.info.released_fragment_ids.contains(&13));

        // It is left out after the checkpoint, although its snapshot is not read entirely.
        let plan = state.plan(&fragments, true, false, 0);
        assert!(!woken(&plan, &CDC_ALL).contains(&13));
        let plan = state.plan(&fragments, true, false, 0);
        assert!(!woken(&plan, &CDC_ALL).contains(&13));

        // The late rings arrive: the next barrier wakes the fragment up, two barriers after the
        // last one it received.
        state.on_ring([13.into()]);
        let plan = state.plan(&fragments, true, false, 0);
        assert!(plan.info.waking_fragment_ids.contains(&13));
        assert!(plan.info.released_fragment_ids.contains(&13));
    }

    #[test]
    fn test_source_with_other_consumers_releases_descendants() {
        use FragmentTypeFlag::*;
        let mut graph = cdc_graph();
        // Another consumer of the source, e.g. a source backfill: the source must be released.
        graph.push(fragment(16, &[SourceScan], vec![merge(10)], 16, 1, 26));
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        state.plan(&fragments, true, true, 0);
        let plan = state.plan(&fragments, true, true, 0);
        assert!(plan.info.sleeping_fragment_ids.is_empty());
    }

    fn date_trunc(unit: &str) -> ExprNode {
        use risingwave_common::types::ScalarImpl;
        use risingwave_common::util::value_encoding::serialize_datum;
        use risingwave_pb::data::PbDatum;
        use risingwave_pb::expr::FunctionCall;
        let constant = ExprNode {
            rex_node: Some(RexNode::Constant(PbDatum {
                body: serialize_datum(Some(ScalarImpl::Utf8(unit.into()))),
            })),
            ..Default::default()
        };
        let input = ExprNode {
            rex_node: Some(RexNode::InputRef(0)),
            ..Default::default()
        };
        ExprNode {
            function_type: ExprType::DateTrunc as i32,
            rex_node: Some(RexNode::FuncCall(FunctionCall {
                children: vec![constant, input],
            })),
            ..Default::default()
        }
    }

    fn now_fragment(select_list: Vec<ExprNode>) -> StreamNode {
        use risingwave_pb::stream_plan::{NowModeUpdateCurrent, NowNode, ProjectNode};
        StreamNode {
            node_body: Some(NodeBody::Project(Box::new(ProjectNode {
                select_list,
                ..Default::default()
            }))),
            input: vec![StreamNode {
                node_body: Some(NodeBody::Now(Box::new(NowNode {
                    state_table: None,
                    mode: Some(NowNodeMode::UpdateCurrent(NowModeUpdateCurrent {})),
                    ..Default::default()
                }))),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn test_now_period() {
        assert_eq!(
            now_fragment_period_ms(&now_fragment(vec![date_trunc("minute")])),
            60_000
        );
        assert_eq!(
            now_fragment_period_ms(&now_fragment(vec![date_trunc("second")])),
            1_000
        );
        assert_eq!(
            now_fragment_period_ms(&now_fragment(vec![date_trunc("day")])),
            MAX_NOW_PERIOD_MS
        );
        // An expression that is not rounded may change at every barrier.
        let raw = ExprNode {
            rex_node: Some(RexNode::InputRef(0)),
            ..Default::default()
        };
        assert_eq!(
            now_fragment_period_ms(&now_fragment(vec![date_trunc("minute"), raw])),
            0
        );
        assert_eq!(now_fragment_period_ms(&now_fragment(vec![])), 0);
    }

    #[test]
    fn test_now_period_of_derived_expressions() {
        use risingwave_pb::data::PbDatum;
        use risingwave_pb::expr::FunctionCall;
        let constant = || ExprNode {
            rex_node: Some(RexNode::Constant(PbDatum { body: vec![] })),
            ..Default::default()
        };
        let raw = || ExprNode {
            rex_node: Some(RexNode::InputRef(0)),
            ..Default::default()
        };
        let call = |function_type: ExprType, children: Vec<ExprNode>| ExprNode {
            function_type: function_type as i32,
            rex_node: Some(RexNode::FuncCall(FunctionCall { children })),
            ..Default::default()
        };
        let period = |expr: ExprNode| now_fragment_period_ms(&now_fragment(vec![expr]));

        // `date_trunc('minute', now) - interval`: changes when the rounded time changes.
        assert_eq!(
            period(call(
                ExprType::SubtractWithTimeZone,
                vec![date_trunc("minute"), constant(), constant()]
            )),
            60_000
        );
        // Nested, with two roundings: the finest one wins.
        assert_eq!(
            period(call(
                ExprType::Least,
                vec![
                    call(ExprType::Add, vec![date_trunc("day"), constant()]),
                    date_trunc("second"),
                ]
            )),
            1_000
        );
        // `now` read without rounding somewhere in the expression.
        assert_eq!(
            period(call(ExprType::Least, vec![date_trunc("minute"), raw()])),
            0
        );
        assert_eq!(period(call(ExprType::Subtract, vec![raw(), constant()])), 0);
        // The rounding of a shifted time does not change at multiples of the unit.
        let unit = date_trunc("minute");
        let Some(RexNode::FuncCall(unit_call)) = &unit.rex_node else {
            unreachable!()
        };
        let shifted = call(
            ExprType::DateTrunc,
            vec![
                unit_call.children[0].clone(),
                call(ExprType::Subtract, vec![raw(), constant()]),
            ],
        );
        assert_eq!(period(shifted), 0);
        // A function that is not known to be deterministic.
        assert_eq!(
            period(call(ExprType::Proctime, vec![date_trunc("minute")])),
            0
        );
        // A constant column next to a rounded one does not constrain the period.
        assert_eq!(
            now_fragment_period_ms(&now_fragment(vec![date_trunc("minute"), constant()])),
            60_000
        );
    }

    #[test]
    fn test_now_released_when_rounded_time_changes() {
        let mut graph = graph();
        graph[4].nodes = now_fragment(vec![date_trunc("minute")]);
        let fragments: Vec<_> = graph.iter().collect();
        let mut state = SelectiveBarrierState::default();
        let released = |plan: &SelectiveBarrierPlan| -> HashSet<u32> {
            plan.info.released_fragment_ids.iter().copied().collect()
        };

        // First barrier: full, `Now` is released (first bucket).
        let plan = state.plan(&fragments, true, true, 60_000);
        assert!(released(&plan).contains(&5));
        // Closing barrier for its descendant, then only `Now` itself stays awake.
        let plan = state.plan(&fragments, true, true, 61_000);
        assert!(!released(&plan).contains(&5));
        assert_eq!(woken(&plan, &ALL), ids(&[5, 6]));
        let plan = state.plan(&fragments, true, true, 62_000);
        assert_eq!(woken(&plan, &ALL), ids(&[5]));
        assert!(released(&plan).is_empty());
        // The next minute releases `Now` and wakes its descendant.
        let plan = state.plan(&fragments, true, true, 120_000);
        assert!(released(&plan).contains(&5));
        assert_eq!(woken(&plan, &ALL), ids(&[5, 6]));
        assert_eq!(
            plan.info
                .waking_fragment_ids
                .iter()
                .copied()
                .collect::<HashSet<_>>(),
            ids(&[6])
        );
    }
}
