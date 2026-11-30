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
//! The trend decides when the job is connected to its upstream (see `can_hand_off`): a job whose
//! lag keeps decreasing waits until it is caught up, a job whose lag no longer decreases is not
//! going to catch up by waiting.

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

/// The window over which the lag of a job must decrease to be considered converging is at least
/// this many times the longest interval between two barriers collected by the job, so that a job
/// whose barriers are slow to process is not judged on fewer than a few of them.
const CONVERGING_WINDOW_COLLECT_INTERVALS: u32 = 3;

/// The lag of a job in the log store phase and its trend, for the hand-off decision.
#[derive(Debug)]
pub(super) struct JobLagTracker {
    /// `snapshot_backfill_finish_wait_converging_secs`; zero disables the wait.
    wait_converging: Duration,
    /// Set at the first lag observed in the log store phase.
    trend: Option<LagTrend>,
    last_collected_at: Option<Instant>,
    /// The longest interval between two barriers collected by the job in the log store phase.
    max_collect_interval: Duration,
}

impl JobLagTracker {
    pub(super) fn new(wait_converging_secs: u64) -> Self {
        Self {
            wait_converging: Duration::from_secs(wait_converging_secs),
            trend: None,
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

    /// Records the number of lagged barriers at an upstream barrier of the log store phase.
    pub(super) fn observe(&mut self, lagged_barrier_num: usize, now: Instant) {
        let window = self.converging_window();
        self.trend
            .get_or_insert_with(|| LagTrend::new(now))
            .observe(lagged_barrier_num, now, window);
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
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: Duration = Duration::from_secs(1);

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
}
