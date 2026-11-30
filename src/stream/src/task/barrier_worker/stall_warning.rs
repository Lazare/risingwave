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

//! Warning about barriers that stay uncollected on a compute node.
//!
//! A stalled partial graph is silent: nothing fails, and by the time someone looks, the state
//! that explains the stall is gone. The barrier worker checks periodically the oldest
//! uncollected barrier of each partial graph and, past a threshold
//! (`streaming.developer.barrier_stall_warn_threshold_secs`), writes a warning that names the
//! actors of this node that have not collected it and where the first ones wait.
//!
//! The warnings only contain ids, epochs, durations, counters and await-tree span names. The
//! root span of an actor contains the definition of its streaming job, which may contain values
//! (literals of the query), so it is replaced by the actor id. See [`render_await_tree`].

use std::collections::HashMap;
use std::fmt::Write;
use std::time::{Duration, Instant};

use thiserror_ext::AsReport;

use crate::task::{ActorId, PartialGraphId};

/// The number of actor ids printed in a warning. The warning also prints their total count.
pub(super) const MAX_PRINTED_ACTORS: usize = 16;

/// The number of actors whose await tree is printed in a warning.
pub(super) const MAX_PRINTED_AWAIT_TREES: usize = 3;

/// The number of spans printed per await tree.
const MAX_PRINTED_SPANS: usize = 48;

/// The maximum length, in characters, of a printed span name.
const MAX_SPAN_NAME_LEN: usize = 120;

/// The interval between two warnings about the same barrier doubles from the threshold, up to
/// this interval.
const MAX_WARNING_INTERVAL: Duration = Duration::from_secs(30 * 60);

/// The barriers are checked at least this often, so that the first warning comes at most this
/// long after the threshold.
const MAX_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// A barrier that has been reported as stalled.
#[derive(Debug)]
struct Stall {
    prev_epoch: u64,
    issued_at: Instant,
    /// The number of warnings written about it.
    warnings: u32,
    /// The time since `issued_at` at which the next warning is due.
    next_warning_at: Duration,
}

/// The state of the barrier stall warnings of a barrier worker: when to warn, and which barriers
/// have been reported, so that a line is written when they are finally collected.
#[derive(Debug)]
pub(super) struct BarrierStallWarner {
    /// `None` when the warnings are disabled.
    threshold: Option<Duration>,
    stalls: HashMap<PartialGraphId, Stall>,
}

/// A barrier whose stall has ended, see [`BarrierStallWarner::on_collected`] and
/// [`BarrierStallWarner::forget_ended`].
#[derive(Debug, PartialEq)]
pub(super) struct EndedStall {
    pub partial_graph_id: PartialGraphId,
    pub prev_epoch: u64,
    /// How long the barrier stayed uncollected, since it was issued on this node.
    pub duration: Duration,
    /// The number of warnings written about it.
    pub warnings: u32,
}

impl BarrierStallWarner {
    /// `threshold_secs` of 0 disables the warnings.
    pub(super) fn new(threshold_secs: u64) -> Self {
        Self {
            threshold: (threshold_secs > 0).then(|| Duration::from_secs(threshold_secs)),
            stalls: HashMap::new(),
        }
    }

    /// How often the barrier worker should check its barriers, or `None` if the warnings are
    /// disabled.
    pub(super) fn check_interval(&self) -> Option<Duration> {
        self.threshold
            .map(|threshold| threshold.min(MAX_CHECK_INTERVAL))
    }

    /// Called at each check with the oldest uncollected barrier of a partial graph. Returns the
    /// number of the warning to write about it now (1 for the first one), or `None` when no
    /// warning is due: the barrier is younger than the threshold, or it was reported recently.
    pub(super) fn warning_due(
        &mut self,
        partial_graph_id: PartialGraphId,
        prev_epoch: u64,
        issued_at: Instant,
        now: Instant,
    ) -> Option<u32> {
        let threshold = self.threshold?;
        let elapsed = now.saturating_duration_since(issued_at);
        if elapsed < threshold {
            return None;
        }
        let stall = self.stalls.entry(partial_graph_id).or_insert(Stall {
            prev_epoch,
            issued_at,
            warnings: 0,
            next_warning_at: threshold,
        });
        if stall.prev_epoch != prev_epoch {
            // The barrier reported before is no longer the oldest uncollected one without having
            // been seen collected: the partial graph has been reset and created again.
            *stall = Stall {
                prev_epoch,
                issued_at,
                warnings: 0,
                next_warning_at: threshold,
            };
        }
        if elapsed < stall.next_warning_at {
            return None;
        }
        stall.warnings += 1;
        // Skip the warnings that were due while the barrier worker could not check, e.g. when it
        // was busy: a single warning is written.
        while stall.next_warning_at <= elapsed {
            stall.next_warning_at += stall.next_warning_at.min(MAX_WARNING_INTERVAL);
        }
        Some(stall.warnings)
    }

    /// Called when a barrier is collected by all the actors of this node. Returns the stall that
    /// ends if the barrier had been reported as stalled.
    pub(super) fn on_collected(
        &mut self,
        partial_graph_id: PartialGraphId,
        prev_epoch: u64,
        now: Instant,
    ) -> Option<EndedStall> {
        if self.stalls.get(&partial_graph_id)?.prev_epoch != prev_epoch {
            return None;
        }
        let stall = self
            .stalls
            .remove(&partial_graph_id)
            .expect("checked above");
        Some(EndedStall {
            partial_graph_id,
            prev_epoch,
            duration: now.saturating_duration_since(stall.issued_at),
            warnings: stall.warnings,
        })
    }

    /// Called at the end of each check: forgets and returns the reported barriers that are no
    /// longer the oldest uncollected barrier of a running partial graph without having been
    /// collected, i.e. whose partial graph has failed, been reset or removed.
    pub(super) fn forget_ended(
        &mut self,
        is_still_oldest: impl Fn(PartialGraphId, u64) -> bool,
        now: Instant,
    ) -> Vec<EndedStall> {
        let mut ended = vec![];
        self.stalls.retain(|partial_graph_id, stall| {
            if is_still_oldest(*partial_graph_id, stall.prev_epoch) {
                return true;
            }
            ended.push(EndedStall {
                partial_graph_id: *partial_graph_id,
                prev_epoch: stall.prev_epoch,
                duration: now.saturating_duration_since(stall.issued_at),
                warnings: stall.warnings,
            });
            false
        });
        ended
    }
}

/// Renders the await tree of an actor for a warning, without the name of its root span: the
/// root span of an actor is `Actor <id>: <definition of the streaming job>`, and the definition
/// may contain values. It is replaced by `Actor <id>`.
///
/// The other spans are named by the code with ids, epochs and executor names. As a second line
/// of defense, a span name is cut at the first quote or backtick (a quoted identifier or value
/// that a future span might carry) and its length is bounded. At most [`MAX_PRINTED_SPANS`]
/// spans are printed.
pub(super) fn render_await_tree(actor_id: ActorId, tree: &await_tree::Tree) -> String {
    match serde_json::to_value(tree) {
        Ok(tree) => render_await_tree_json(actor_id, &tree),
        Err(e) => format!(
            "Actor {actor_id}: await tree unavailable: {}\n",
            e.as_report()
        ),
    }
}

/// See [`render_await_tree`]. `tree` is the serialization of an [`await_tree::Tree`]:
/// `{"current": id, "tree": span, "detached": [span]}` where a span is
/// `{"id": id, "span": {"name": ..}, "elapsed_ns": ns, "children": [span]}`.
fn render_await_tree_json(actor_id: ActorId, tree: &serde_json::Value) -> String {
    struct Renderer {
        out: String,
        current: Option<u64>,
        printed: usize,
        skipped: usize,
    }

    impl Renderer {
        fn span(&mut self, span: &serde_json::Value, depth: usize, root_name: Option<&str>) {
            if self.printed >= MAX_PRINTED_SPANS {
                self.skipped += 1;
            } else {
                self.printed += 1;
                let name = match root_name {
                    Some(root_name) => root_name.to_owned(),
                    None => sanitize_span_name(span["span"]["name"].as_str().unwrap_or("?")),
                };
                let elapsed = Duration::from_nanos(span["elapsed_ns"].as_u64().unwrap_or(0));
                let _ = write!(
                    self.out,
                    "{:indent$}{name} [{elapsed:.3?}]",
                    "",
                    indent = depth * 2
                );
                if depth > 0 && span["id"].as_u64().is_some() && span["id"].as_u64() == self.current
                {
                    self.out.push_str("  <== current");
                }
                self.out.push('\n');
            }
            if let Some(children) = span["children"].as_array() {
                for child in children {
                    self.span(child, depth + 1, None);
                }
            }
        }
    }

    let mut renderer = Renderer {
        out: String::new(),
        current: tree["current"].as_u64(),
        printed: 0,
        skipped: 0,
    };
    renderer.span(&tree["tree"], 0, Some(&format!("Actor {actor_id}")));
    if let Some(detached) = tree["detached"].as_array() {
        for span in detached {
            if renderer.printed < MAX_PRINTED_SPANS {
                renderer.out.push_str("  [Detached]\n");
            }
            renderer.span(span, 1, None);
        }
    }
    if renderer.skipped > 0 {
        let _ = writeln!(renderer.out, "  ... {} more spans", renderer.skipped);
    }
    renderer.out
}

/// See [`render_await_tree`].
fn sanitize_span_name(name: &str) -> String {
    let mut cut = false;
    let mut sanitized = String::new();
    for (i, c) in name.chars().enumerate() {
        if matches!(c, '`' | '\'' | '"') || i >= MAX_SPAN_NAME_LEN {
            cut = true;
            break;
        }
        sanitized.push(if c.is_control() { ' ' } else { c });
    }
    if cut {
        sanitized.push_str("...");
    }
    sanitized
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::pin::pin;

    use await_tree::InstrumentAwait;
    use futures::FutureExt;

    use super::*;
    use crate::task::await_tree_key;

    const SECOND: Duration = Duration::from_secs(1);

    fn graph(id: u64) -> PartialGraphId {
        PartialGraphId::new(id)
    }

    /// The times, in seconds since the barrier was issued, at which a warning is written when
    /// the barriers are checked every `check_secs` until `until_secs`.
    fn warning_times(
        warner: &mut BarrierStallWarner,
        check_secs: u64,
        until_secs: u64,
    ) -> Vec<u64> {
        let issued_at = Instant::now();
        let mut times = vec![];
        for t in (0..=until_secs).step_by(check_secs as usize) {
            if let Some(warning) =
                warner.warning_due(graph(1), 100, issued_at, issued_at + Duration::from_secs(t))
            {
                assert_eq!(warning as usize, times.len() + 1);
                times.push(t);
            }
        }
        times
    }

    #[test]
    fn test_warnings_at_growing_intervals() {
        let mut warner = BarrierStallWarner::new(120);
        assert_eq!(warner.check_interval(), Some(10 * SECOND));
        // The interval doubles from the threshold, up to 30 minutes.
        assert_eq!(
            warning_times(&mut warner, 10, 3 * 3600),
            vec![120, 240, 480, 960, 1920, 3720, 5520, 7320, 9120]
        );
    }

    #[test]
    fn test_missed_warnings_are_not_repeated() {
        let mut warner = BarrierStallWarner::new(120);
        let issued_at = Instant::now();
        let at = |secs: u64| issued_at + Duration::from_secs(secs);
        assert_eq!(warner.warning_due(graph(1), 100, issued_at, at(119)), None);
        assert_eq!(
            warner.warning_due(graph(1), 100, issued_at, at(125)),
            Some(1)
        );
        // The checks stopped for a while: the warnings due at 240 and 480 seconds give one.
        assert_eq!(
            warner.warning_due(graph(1), 100, issued_at, at(500)),
            Some(2)
        );
        assert_eq!(warner.warning_due(graph(1), 100, issued_at, at(900)), None);
        assert_eq!(
            warner.warning_due(graph(1), 100, issued_at, at(960)),
            Some(3)
        );
    }

    #[test]
    fn test_disabled() {
        let mut warner = BarrierStallWarner::new(0);
        assert_eq!(warner.check_interval(), None);
        let issued_at = Instant::now();
        assert_eq!(
            warner.warning_due(graph(1), 100, issued_at, issued_at + 3600 * SECOND),
            None
        );
    }

    #[test]
    fn test_small_threshold_is_checked_more_often() {
        let warner = BarrierStallWarner::new(3);
        assert_eq!(warner.check_interval(), Some(3 * SECOND));
    }

    #[test]
    fn test_collected_after_stall() {
        let mut warner = BarrierStallWarner::new(120);
        let issued_at = Instant::now();
        let at = |secs: u64| issued_at + Duration::from_secs(secs);

        // A barrier collected before the threshold is not reported.
        assert_eq!(warner.warning_due(graph(1), 100, issued_at, at(60)), None);
        assert_eq!(warner.on_collected(graph(1), 100, at(61)), None);

        assert_eq!(
            warner.warning_due(graph(1), 200, issued_at, at(130)),
            Some(1)
        );
        assert_eq!(
            warner.warning_due(graph(2), 300, issued_at, at(130)),
            Some(1)
        );
        // Another barrier of the graph is collected: the stall goes on.
        assert_eq!(warner.on_collected(graph(1), 100, at(135)), None);
        assert_eq!(
            warner.on_collected(graph(1), 200, at(140)),
            Some(EndedStall {
                partial_graph_id: graph(1),
                prev_epoch: 200,
                duration: 140 * SECOND,
                warnings: 1,
            })
        );
        assert_eq!(warner.on_collected(graph(1), 200, at(141)), None);

        // The next barrier of the graph stalls in turn: it is reported from its first warning.
        let issued_at_2 = at(140);
        assert_eq!(
            warner.warning_due(graph(1), 210, issued_at_2, at(140 + 120)),
            Some(1)
        );

        // Graph 2 is reset: its stall ends without being collected.
        let ended =
            warner.forget_ended(|partial_graph_id, _| partial_graph_id == graph(1), at(400));
        assert_eq!(
            ended,
            vec![EndedStall {
                partial_graph_id: graph(2),
                prev_epoch: 300,
                duration: 400 * SECOND,
                warnings: 1,
            }]
        );
        assert!(warner.forget_ended(|_, _| true, at(401)).is_empty());
    }

    #[test]
    fn test_graph_recreated_with_new_barrier() {
        let mut warner = BarrierStallWarner::new(120);
        let issued_at = Instant::now();
        let at = |secs: u64| issued_at + Duration::from_secs(secs);
        assert_eq!(
            warner.warning_due(graph(1), 100, issued_at, at(130)),
            Some(1)
        );
        assert_eq!(
            warner.warning_due(graph(1), 100, issued_at, at(250)),
            Some(2)
        );
        // A barrier of another epoch is now the oldest: it is reported as a new stall.
        assert_eq!(warner.warning_due(graph(1), 500, at(200), at(330)), Some(1));
    }

    #[test]
    fn test_sanitize_span_name() {
        assert_eq!(
            sanitize_span_name("LocalInput (actor 12)"),
            "LocalInput (actor 12)"
        );
        assert_eq!(sanitize_span_name("a `b` c"), "a ...");
        assert_eq!(sanitize_span_name("key = 'v'"), "key = ...");
        assert_eq!(sanitize_span_name("line\nbreak"), "line break");
        let long = "x".repeat(500);
        assert_eq!(
            sanitize_span_name(&long),
            format!("{}...", "x".repeat(MAX_SPAN_NAME_LEN))
        );
    }

    /// The await tree printed for an actor names its spans but not the definition of its job.
    #[test]
    fn test_render_await_tree_hides_job_definition() {
        let registry = await_tree::Registry::new(await_tree::Config::default());
        let actor_id = ActorId::new(42);
        let actor = registry
            .register(
                await_tree_key::Actor(actor_id),
                "Actor 42: `CREATE MATERIALIZED VIEW v AS SELECT * FROM t WHERE k = 'secret'\nAND c = 7`",
            )
            .instrument(async {
                pending::<()>()
                    .instrument_await("HashJoin 2A00000003")
                    .await
            });
        let mut actor = pin!(actor);
        assert!(actor.as_mut().now_or_never().is_none());

        let tree = registry.get(await_tree_key::Actor(actor_id)).unwrap();
        let rendered = render_await_tree(actor_id, &tree);
        assert!(!rendered.contains("secret"), "{rendered}");
        assert!(!rendered.contains("SELECT"), "{rendered}");
        let lines: Vec<_> = rendered.lines().collect();
        assert_eq!(lines.len(), 2, "{rendered}");
        assert!(lines[0].starts_with("Actor 42 ["), "{rendered}");
        assert!(
            lines[1].starts_with("  HashJoin 2A00000003 ["),
            "{rendered}"
        );
    }

    #[test]
    fn test_render_await_tree_bounded() {
        fn chain(depth: u64) -> serde_json::Value {
            serde_json::json!({
                "id": depth,
                "span": {"name": format!("span {depth}")},
                "elapsed_ns": 1_000_000_000u64,
                "children": if depth < 100 { vec![chain(depth + 1)] } else { vec![] },
            })
        }
        let tree = serde_json::json!({"current": 0, "tree": chain(0), "detached": []});
        let rendered = render_await_tree_json(ActorId::new(1), &tree);
        let lines: Vec<_> = rendered.lines().collect();
        assert_eq!(lines.len(), MAX_PRINTED_SPANS + 1);
        assert_eq!(lines[0], "Actor 1 [1.000s]");
        assert_eq!(lines[1], "  span 1 [1.000s]");
        assert_eq!(
            lines[MAX_PRINTED_SPANS].trim(),
            format!("... {} more spans", 101 - MAX_PRINTED_SPANS)
        );
    }
}
