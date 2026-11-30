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

//! The lag of a job being created with snapshot backfill while it replays the change log of its
//! upstream on its own partial graph (log store phase), and its trend.
//!
//! The lag is the number of upstream barriers that the job has not processed yet: the barriers of
//! its change log not injected into its partial graph yet, plus the injected barriers that its
//! actors have not collected. It is sampled at each upstream barrier.
//!
//! The trend decides two things:
//! - when the job is connected to its upstream (see `CreatingStreamingJobControl`): a job whose
//!   lag keeps decreasing waits until it is caught up, a job whose lag no longer decreases is not
//!   going to catch up by waiting;
//! - a warning on the meta node when the lag of a job has not decreased for a long time
//!   ([`LagWarner`]).

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// Detects whether a lag decreases: a lag decreases when it is lower than every lag observed
/// during the last `window`. A lag that oscillates around a constant value does not decrease, a
/// lag that goes down after having gone up decreases as soon as it is below the lags of the last
/// window.
#[derive(Debug)]
pub(super) struct LagTrend {
    /// The lags of the last window with the time they were observed, increasing in both: the
    /// front is the minimum of the window (monotonic queue).
    recent: VecDeque<(Instant, usize)>,
    /// When the lag last decreased, or when the observation started.
    last_decrease_at: Instant,
}

impl LagTrend {
    pub(super) fn new(now: Instant) -> Self {
        Self {
            recent: VecDeque::new(),
            last_decrease_at: now,
        }
    }

    /// Records a lag. Returns whether it decreased, i.e. is lower than every lag observed during
    /// the last `window`.
    pub(super) fn observe(&mut self, lag: usize, now: Instant, window: Duration) -> bool {
        while let Some(&(observed_at, _)) = self.recent.front() {
            if now.saturating_duration_since(observed_at) <= window {
                break;
            }
            self.recent.pop_front();
        }
        let decreased = self
            .recent
            .front()
            .is_some_and(|&(_, min_lag)| lag < min_lag);
        while let Some(&(_, last_lag)) = self.recent.back() {
            if last_lag < lag {
                break;
            }
            self.recent.pop_back();
        }
        self.recent.push_back((now, lag));
        if decreased {
            self.last_decrease_at = now;
        }
        decreased
    }

    /// How long the lag has not decreased, since the observation started if it never did.
    pub(super) fn not_decreasing_for(&self, now: Instant) -> Duration {
        now.saturating_duration_since(self.last_decrease_at)
    }
}

/// The lag of a job as printed in a warning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct LagSample {
    /// The epoch lag behind the upstream, in milliseconds: the time of the upstream barrier minus
    /// the time of the last epoch committed by the job (what `snapshot_backfill_lag` measures).
    pub epoch_lag_ms: u64,
    /// The upstream barriers that the job has not processed yet (not injected or not collected).
    pub barriers: usize,
}

/// A line to write about the lag of a job.
#[derive(Debug, PartialEq)]
pub(super) enum LagWarning {
    /// The lag has not decreased for `not_decreasing_for`. `previous` is the lag of the previous
    /// warning, or, for the first warning, the lag when it last decreased.
    NotDecreasing {
        warning: u32,
        not_decreasing_for: Duration,
        lag: LagSample,
        previous: LagSample,
    },
    /// The lag decreases again after `warnings` warnings. `previous` is the lag of the last one.
    DecreasingAgain {
        warnings: u32,
        not_decreasing_for: Duration,
        lag: LagSample,
        previous: LagSample,
    },
    /// The job has left the log store phase after `warnings` warnings in total, `behind_for` after
    /// it entered it. `lag` is its last observed lag, `previous` the lag of the last line.
    Ended {
        warnings: u32,
        behind_for: Duration,
        lag: LagSample,
        previous: LagSample,
    },
}

#[derive(Debug)]
struct WarnerState {
    trend: LagTrend,
    started_at: Instant,
    last: LagSample,
    /// The lag printed in the last line, or the lag when it last decreased before any warning.
    reference: LagSample,
    /// The lag printed in the last line.
    last_line: Option<LagSample>,
    /// Warnings since the lag last decreased.
    warnings: u32,
    total_warnings: u32,
    /// The time without decrease at which the next warning is due.
    next_warning_at: Duration,
    /// The interval before the warning after the next one.
    interval: Duration,
}

/// When to warn about the lag of a job: first when it has not decreased for `threshold`, then at
/// intervals that double from twice the threshold up to `max_interval` (with 5 and 30 minutes: at
/// 5, 15, 35, 65, 95... minutes), one line when it decreases again after a warning, and one when
/// the job leaves the log store phase after having been warned about.
#[derive(Debug)]
pub(super) struct LagWarner {
    /// `None` when the warnings are disabled.
    threshold: Option<Duration>,
    max_interval: Duration,
    state: Option<WarnerState>,
}

impl LagWarner {
    /// `threshold_secs` of 0 disables the warnings.
    pub(super) fn new(threshold_secs: u64, max_interval_secs: u64) -> Self {
        Self {
            threshold: (threshold_secs > 0).then(|| Duration::from_secs(threshold_secs)),
            max_interval: Duration::from_secs(max_interval_secs.max(1)),
            state: None,
        }
    }

    /// Records the lag of the job at an upstream barrier of the log store phase. Returns the line
    /// to write, if any.
    pub(super) fn observe(&mut self, lag: LagSample, now: Instant) -> Option<LagWarning> {
        let threshold = self.threshold?;
        let state = self.state.get_or_insert_with(|| WarnerState {
            trend: LagTrend::new(now),
            started_at: now,
            last: lag,
            reference: lag,
            last_line: None,
            warnings: 0,
            total_warnings: 0,
            next_warning_at: threshold,
            interval: threshold,
        });
        state.last = lag;
        let not_decreasing_for = state.trend.not_decreasing_for(now);
        if state.trend.observe(lag.barriers, now, threshold) {
            let line = (state.warnings > 0).then_some(LagWarning::DecreasingAgain {
                warnings: state.warnings,
                not_decreasing_for,
                lag,
                previous: state.reference,
            });
            if line.is_some() {
                state.last_line = Some(lag);
            }
            state.reference = lag;
            state.warnings = 0;
            state.next_warning_at = threshold;
            state.interval = threshold;
            return line;
        }
        if not_decreasing_for < state.next_warning_at {
            return None;
        }
        state.warnings += 1;
        state.total_warnings += 1;
        let line = LagWarning::NotDecreasing {
            warning: state.warnings,
            not_decreasing_for,
            lag,
            previous: state.reference,
        };
        state.reference = lag;
        state.last_line = Some(lag);
        // Warnings missed while no barrier was observed give a single line.
        state.interval = (state.interval * 2).min(self.max_interval);
        while state.next_warning_at <= not_decreasing_for {
            state.next_warning_at += state.interval;
        }
        Some(line)
    }

    /// Called when the job leaves the log store phase (connected to its upstream, or dropped).
    /// Returns the last line to write if the job has been warned about.
    pub(super) fn end(&mut self, now: Instant) -> Option<LagWarning> {
        let state = self.state.take()?;
        (state.total_warnings > 0).then(|| LagWarning::Ended {
            warnings: state.total_warnings,
            behind_for: now.saturating_duration_since(state.started_at),
            lag: state.last,
            previous: state.last_line.unwrap_or(state.reference),
        })
    }
}

/// The window over which the lag of a job must decrease to be considered converging is at least
/// this many times the longest interval between two barriers collected by the job, so that a job
/// whose barriers are slow to process is not judged on fewer than a few of them.
const CONVERGING_WINDOW_COLLECT_INTERVALS: u32 = 3;

/// The lag of a job in the log store phase: its trend for the hand-off decision and the warnings.
#[derive(Debug)]
pub(super) struct JobLagTracker {
    /// `snapshot_backfill_finish_wait_converging_secs`; zero disables the wait.
    wait_converging: Duration,
    /// Set at the first lag observed in the log store phase.
    trend: Option<LagTrend>,
    warner: LagWarner,
    last_collected_at: Option<Instant>,
    /// The longest interval between two barriers collected by the job in the log store phase.
    max_collect_interval: Duration,
}

impl JobLagTracker {
    pub(super) fn new(
        wait_converging_secs: u64,
        warn_threshold_secs: u64,
        warn_max_interval_secs: u64,
    ) -> Self {
        Self {
            wait_converging: Duration::from_secs(wait_converging_secs),
            trend: None,
            warner: LagWarner::new(warn_threshold_secs, warn_max_interval_secs),
            last_collected_at: None,
            max_collect_interval: Duration::ZERO,
        }
    }

    /// Called when the job collects a barrier in the log store phase.
    pub(super) fn on_collected(&mut self, now: Instant) {
        if let Some(last_collected_at) = self.last_collected_at.replace(now) {
            self.max_collect_interval = self
                .max_collect_interval
                .max(now.saturating_duration_since(last_collected_at));
        }
    }

    /// How long the lag must have stopped decreasing before the job is handed off with lagged
    /// barriers, or zero if it does not have to.
    pub(super) fn converging_window(&self) -> Duration {
        if self.wait_converging.is_zero() {
            return Duration::ZERO;
        }
        self.wait_converging
            .max(self.max_collect_interval * CONVERGING_WINDOW_COLLECT_INTERVALS)
    }

    /// Records the lag at an upstream barrier of the log store phase. Returns the warning line to
    /// write, if any.
    pub(super) fn observe(&mut self, lag: LagSample, now: Instant) -> Option<LagWarning> {
        let window = self.converging_window();
        self.trend
            .get_or_insert_with(|| LagTrend::new(now))
            .observe(lag.barriers, now, window);
        self.warner.observe(lag, now)
    }

    /// Whether the job may be handed off with lagged barriers: its lag has not decreased during
    /// the converging window (waiting would not make it catch up), or the wait is disabled. A job
    /// whose lag has not been observed yet in the log store phase is presumed converging.
    pub(super) fn may_hand_off_lagging(&self, now: Instant) -> bool {
        let window = self.converging_window();
        window.is_zero()
            || self
                .trend
                .as_ref()
                .is_some_and(|trend| trend.not_decreasing_for(now) >= window)
    }

    /// Called when the job leaves the log store phase. Returns the last warning line to write, if
    /// the job has been warned about.
    pub(super) fn end(&mut self, now: Instant) -> Option<LagWarning> {
        self.trend = None;
        self.last_collected_at = None;
        self.warner.end(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: Duration = Duration::from_secs(1);

    fn sample(barriers: usize) -> LagSample {
        LagSample {
            epoch_lag_ms: barriers as u64 * 1000,
            barriers,
        }
    }

    #[test]
    fn test_trend_decreasing_and_constant() {
        let start = Instant::now();
        let mut trend = LagTrend::new(start);
        let window = 10 * SEC;
        // A first lag is not a decrease.
        assert!(!trend.observe(100, start, window));
        // Going down is.
        for i in 1..=20 {
            assert!(trend.observe(100 - i, start + i as u32 * SEC, window));
        }
        assert_eq!(trend.not_decreasing_for(start + 20 * SEC), Duration::ZERO);
        // Oscillating around a constant value is not.
        for i in 21..=60 {
            assert!(!trend.observe(80 + (i % 3), start + i as u32 * SEC, window));
        }
        assert_eq!(trend.not_decreasing_for(start + 60 * SEC), 40 * SEC);
    }

    #[test]
    fn test_trend_decreasing_after_a_rise() {
        let start = Instant::now();
        let mut trend = LagTrend::new(start);
        let window = 10 * SEC;
        assert!(!trend.observe(10, start, window));
        // It rises for 30 s.
        for i in 1..=30 {
            assert!(!trend.observe(10 + i, start + i as u32 * SEC, window));
        }
        // Then goes down: it decreases as soon as it is below the lags of the last window, long
        // before it is back below 10.
        assert!(trend.observe(29, start + 31 * SEC, window));
        assert_eq!(trend.not_decreasing_for(start + 31 * SEC), Duration::ZERO);
    }

    #[test]
    fn test_trend_increasing() {
        let start = Instant::now();
        let mut trend = LagTrend::new(start);
        for i in 0..100 {
            assert!(!trend.observe(i, start + i as u32 * SEC, 10 * SEC));
        }
        assert_eq!(trend.not_decreasing_for(start + 99 * SEC), 99 * SEC);
    }

    /// Feeds a lag that grows by one barrier per second for `secs` seconds from `from`, and
    /// returns the times (since `start`) of the warnings.
    fn growing(
        warner: &mut LagWarner,
        start: Instant,
        from: u64,
        secs: u64,
        lines: &mut Vec<(u64, LagWarning)>,
    ) {
        for t in from..from + secs {
            if let Some(line) = warner.observe(sample(t as usize), start + Duration::from_secs(t)) {
                lines.push((t, line));
            }
        }
    }

    #[test]
    fn test_warnings_at_growing_intervals() {
        let start = Instant::now();
        let mut warner = LagWarner::new(300, 1800);
        let mut lines = vec![];
        growing(&mut warner, start, 0, 4 * 3600, &mut lines);
        let times: Vec<_> = lines.iter().map(|(t, _)| *t).collect();
        // 5 min, then 10, 20 and 30 min apart.
        assert_eq!(
            times,
            vec![300, 900, 2100, 3900, 5700, 7500, 9300, 11100, 12900]
        );
        let (_, first) = &lines[0];
        assert_eq!(
            first,
            &LagWarning::NotDecreasing {
                warning: 1,
                not_decreasing_for: 300 * SEC,
                lag: sample(300),
                previous: sample(0),
            }
        );
        let (_, second) = &lines[1];
        assert_eq!(
            second,
            &LagWarning::NotDecreasing {
                warning: 2,
                not_decreasing_for: 900 * SEC,
                lag: sample(900),
                previous: sample(300),
            }
        );
    }

    #[test]
    fn test_silent_while_decreasing() {
        let start = Instant::now();
        let mut warner = LagWarner::new(300, 1800);
        for t in 0..3600u64 {
            assert_eq!(
                warner.observe(sample(10_000 - t as usize), start + t as u32 * SEC),
                None
            );
        }
        assert_eq!(warner.end(start + 3600 * SEC), None);
    }

    #[test]
    fn test_decreasing_again_and_end() {
        let start = Instant::now();
        let mut warner = LagWarner::new(300, 1800);
        let mut lines = vec![];
        growing(&mut warner, start, 0, 1000, &mut lines);
        assert_eq!(lines.len(), 2);
        // It goes down: one line.
        assert_eq!(
            warner.observe(sample(500), start + 1000 * SEC),
            Some(LagWarning::DecreasingAgain {
                warnings: 2,
                not_decreasing_for: 1000 * SEC,
                lag: sample(500),
                previous: sample(900),
            })
        );
        // And keeps going down silently.
        for t in 1001..1400u64 {
            assert_eq!(
                warner.observe(sample(1500 - t as usize), start + t as u32 * SEC),
                None
            );
        }
        // Then stops decreasing: the warnings start again from the threshold.
        let mut lines = vec![];
        for t in 1400..2000u64 {
            if let Some(line) = warner.observe(sample(100), start + t as u32 * SEC) {
                lines.push((t, line));
            }
        }
        // The lag last decreased at 1400 s (from 101 to 100).
        assert_eq!(lines.len(), 1);
        assert_eq!(lines[0].0, 1400 + 300);
        // The job is connected to its upstream: one last line with the total time.
        assert_eq!(
            warner.end(start + 2000 * SEC),
            Some(LagWarning::Ended {
                warnings: 3,
                behind_for: 2000 * SEC,
                lag: sample(100),
                previous: sample(100),
            })
        );
        assert_eq!(warner.end(start + 2001 * SEC), None);
    }

    #[test]
    fn test_end_after_decreasing_again() {
        let start = Instant::now();
        let mut warner = LagWarner::new(300, 1800);
        let mut lines = vec![];
        growing(&mut warner, start, 0, 400, &mut lines);
        assert_eq!(lines.len(), 1);
        assert!(matches!(
            warner.observe(sample(50), start + 400 * SEC),
            Some(LagWarning::DecreasingAgain { .. })
        ));
        // Silent decreases, then the end: the change is since the last line.
        for t in 401..450u64 {
            assert_eq!(
                warner.observe(sample(450 - t as usize), start + t as u32 * SEC),
                None
            );
        }
        assert_eq!(
            warner.end(start + 450 * SEC),
            Some(LagWarning::Ended {
                warnings: 1,
                behind_for: 450 * SEC,
                lag: sample(1),
                previous: sample(50),
            })
        );
    }

    #[test]
    fn test_missed_warnings_are_not_repeated() {
        let start = Instant::now();
        let mut warner = LagWarner::new(300, 1800);
        assert_eq!(warner.observe(sample(10), start), None);
        // No barrier for an hour (e.g. the barrier loop was blocked): a single warning.
        assert!(matches!(
            warner.observe(sample(10), start + 3600 * SEC),
            Some(LagWarning::NotDecreasing { warning: 1, .. })
        ));
        assert_eq!(warner.observe(sample(10), start + 3601 * SEC), None);
    }

    #[test]
    fn test_disabled() {
        let start = Instant::now();
        let mut warner = LagWarner::new(0, 1800);
        for t in 0..10_000u64 {
            assert_eq!(
                warner.observe(sample(t as usize), start + t as u32 * SEC),
                None
            );
        }
        assert_eq!(warner.end(start + 10_000 * SEC), None);
    }
}
