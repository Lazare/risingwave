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

//! Warning about a memory manager that has nothing left to evict.
//!
//! The only lever of the memory manager is the LRU watermark of the streaming caches. With the
//! aggressive policy, the watermark closes at every tick a large part of its distance to the
//! latest sequence (at least a quarter of it with the default thresholds and factors), so after
//! a few seconds the caches only keep the entries accessed during the last ticks. If the memory
//! still stays above the aggressive threshold, it is held outside the caches and the manager
//! cannot bring it down: nothing says so, and the node may be killed for lack of memory. The
//! manager now writes a warning when this lasts longer than
//! `streaming.developer.memory_manager_exhausted_warn_threshold_secs`, repeats it at growing
//! intervals while it lasts, and writes one line when it ends.

use std::time::{Duration, Instant};

/// The interval between two warnings doubles from twice the threshold, up to this interval.
const MAX_WARNING_INTERVAL: Duration = Duration::from_secs(30 * 60);

/// The state ends once the manager has left the aggressive policy for this long without
/// interruption, so that memory oscillating around the threshold does not end and start it
/// again at every tick.
const END_AFTER: Duration = Duration::from_secs(10);

/// A line to write about the state of the memory manager.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum ExhaustedLine {
    /// The manager has been at the aggressive policy for `exhausted_for`.
    Exhausted {
        warning: u32,
        exhausted_for: Duration,
    },
    /// The manager has left the aggressive policy for [`END_AFTER`], `exhausted_for` after it
    /// entered it, and `warnings` warnings were written.
    Ended {
        warnings: u32,
        exhausted_for: Duration,
    },
}

#[derive(Debug)]
struct Episode {
    since: Instant,
    /// When the manager last left the aggressive policy, if it has not entered it again since.
    left_at: Option<Instant>,
    warnings: u32,
    /// The time since `since` at which the next warning is due.
    next_warning_at: Duration,
    /// The interval before the warning after the next one.
    interval: Duration,
}

/// When to warn: first after `threshold` at the aggressive policy, then at intervals that double
/// from twice the threshold up to [`MAX_WARNING_INTERVAL`] (with 60 s: at 1, 3, 7, 15, 31, 61,
/// 91... minutes), and one line when the state ends after a warning.
#[derive(Debug)]
pub(super) struct ExhaustedWarner {
    /// `None` when the warnings are disabled.
    threshold: Option<Duration>,
    episode: Option<Episode>,
}

impl ExhaustedWarner {
    /// `threshold_secs` of 0 disables the warnings.
    pub(super) fn new(threshold_secs: u64) -> Self {
        Self {
            threshold: (threshold_secs > 0).then(|| Duration::from_secs(threshold_secs)),
            episode: None,
        }
    }

    /// Whether [`Self::observe`] needs to be called at this tick: the manager is at the
    /// aggressive policy, or it was recently. Lets the caller skip reading the clock otherwise.
    #[inline]
    pub(super) fn needs_observe(&self, aggressive: bool) -> bool {
        self.threshold.is_some() && (aggressive || self.episode.is_some())
    }

    /// Records the policy of the manager at a tick. Returns the line to write, if any.
    pub(super) fn observe(&mut self, aggressive: bool, now: Instant) -> Option<ExhaustedLine> {
        let threshold = self.threshold?;
        if !aggressive {
            let episode = self.episode.as_mut()?;
            let left_at = *episode.left_at.get_or_insert(now);
            if now.saturating_duration_since(left_at) < END_AFTER {
                return None;
            }
            let episode = self.episode.take().expect("checked above");
            return (episode.warnings > 0).then(|| ExhaustedLine::Ended {
                warnings: episode.warnings,
                exhausted_for: left_at.saturating_duration_since(episode.since),
            });
        }
        let episode = self.episode.get_or_insert(Episode {
            since: now,
            left_at: None,
            warnings: 0,
            next_warning_at: threshold,
            interval: threshold,
        });
        episode.left_at = None;
        let exhausted_for = now.saturating_duration_since(episode.since);
        if exhausted_for < episode.next_warning_at {
            return None;
        }
        episode.warnings += 1;
        // The next warning is due one interval after this one, also when warnings were missed
        // while the manager could not tick: they give a single line.
        episode.interval = (episode.interval * 2).min(MAX_WARNING_INTERVAL);
        episode.next_warning_at = exhausted_for + episode.interval;
        Some(ExhaustedLine::Exhausted {
            warning: episode.warnings,
            exhausted_for,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: Duration = Duration::from_millis(100);

    /// Ticks every 100 ms from `from` for `duration` with the given policy, and returns the
    /// lines with their time since `start`.
    fn run(
        warner: &mut ExhaustedWarner,
        start: Instant,
        from: Duration,
        duration: Duration,
        aggressive: bool,
        lines: &mut Vec<(Duration, ExhaustedLine)>,
    ) {
        let mut t = from;
        while t < from + duration {
            if warner.needs_observe(aggressive)
                && let Some(line) = warner.observe(aggressive, start + t)
            {
                lines.push((t, line));
            }
            t += TICK;
        }
    }

    fn secs(s: u64) -> Duration {
        Duration::from_secs(s)
    }

    #[test]
    fn test_schedule() {
        let start = Instant::now();
        let mut warner = ExhaustedWarner::new(60);
        let mut lines = vec![];
        run(
            &mut warner,
            start,
            secs(0),
            secs(3 * 3600),
            true,
            &mut lines,
        );
        let at: Vec<u64> = lines.iter().map(|(t, _)| t.as_secs()).collect();
        // 60 s, then intervals of 120, 240, 480, 960 s, then 30 minutes.
        assert_eq!(at, vec![60, 180, 420, 900, 1860, 3660, 5460, 7260, 9060]);
        for (i, (t, line)) in lines.iter().enumerate() {
            assert_eq!(
                line,
                &ExhaustedLine::Exhausted {
                    warning: i as u32 + 1,
                    exhausted_for: *t,
                }
            );
        }
    }

    #[test]
    fn test_short_episodes_are_silent() {
        let start = Instant::now();
        let mut warner = ExhaustedWarner::new(60);
        let mut lines = vec![];
        // 50 s at the aggressive policy, 20 s below, again 50 s: never 60 s in a row.
        run(&mut warner, start, secs(0), secs(50), true, &mut lines);
        run(&mut warner, start, secs(50), secs(20), false, &mut lines);
        run(&mut warner, start, secs(70), secs(50), true, &mut lines);
        run(&mut warner, start, secs(120), secs(60), false, &mut lines);
        assert_eq!(lines, vec![]);
        assert!(warner.episode.is_none());
        assert!(!warner.needs_observe(false));
    }

    #[test]
    fn test_end_line_and_short_dips() {
        let start = Instant::now();
        let mut warner = ExhaustedWarner::new(60);
        let mut lines = vec![];
        run(&mut warner, start, secs(0), secs(100), true, &mut lines);
        // Dips shorter than 10 s below the threshold do not end the state.
        run(&mut warner, start, secs(100), secs(5), false, &mut lines);
        run(&mut warner, start, secs(105), secs(100), true, &mut lines);
        run(&mut warner, start, secs(205), secs(30), false, &mut lines);
        assert_eq!(
            lines,
            vec![
                (
                    secs(60),
                    ExhaustedLine::Exhausted {
                        warning: 1,
                        exhausted_for: secs(60),
                    }
                ),
                (
                    secs(180),
                    ExhaustedLine::Exhausted {
                        warning: 2,
                        exhausted_for: secs(180),
                    }
                ),
                // Ends 10 s after it left the aggressive policy, which it did at 205 s.
                (
                    secs(215),
                    ExhaustedLine::Ended {
                        warnings: 2,
                        exhausted_for: secs(205),
                    }
                ),
            ]
        );
        // A new episode starts from scratch.
        lines.clear();
        run(&mut warner, start, secs(300), secs(61), true, &mut lines);
        assert_eq!(
            lines,
            vec![(
                secs(360),
                ExhaustedLine::Exhausted {
                    warning: 1,
                    exhausted_for: secs(60),
                }
            )]
        );
    }

    #[test]
    fn test_missed_ticks_give_one_line() {
        let start = Instant::now();
        let mut warner = ExhaustedWarner::new(60);
        assert_eq!(warner.observe(true, start), None);
        // The next tick comes 1000 s later: one warning, the next one is due 120 s later.
        assert_eq!(
            warner.observe(true, start + secs(1000)),
            Some(ExhaustedLine::Exhausted {
                warning: 1,
                exhausted_for: secs(1000),
            })
        );
        assert_eq!(warner.observe(true, start + secs(1119)), None);
        assert_eq!(
            warner.observe(true, start + secs(1120)),
            Some(ExhaustedLine::Exhausted {
                warning: 2,
                exhausted_for: secs(1120),
            })
        );
    }

    #[test]
    fn test_disabled() {
        let start = Instant::now();
        let mut warner = ExhaustedWarner::new(0);
        assert!(!warner.needs_observe(true));
        let mut lines = vec![];
        for i in 0..36_000u32 {
            if let Some(line) = warner.observe(true, start + TICK * i) {
                lines.push(line);
            }
        }
        assert_eq!(lines, vec![]);
    }
}
