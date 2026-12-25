//! Zero-dependency `#![no_std]` + `alloc`, `#![forbid(unsafe_code)]` sans-IO
//! event-time watermark and incremental windowing engine.
//!
//! Provides Flink / Apache Beam style event-time stream aggregation decoupled
//! from any actor framework or async runtime:
//!
//! - [`WindowAssigner`][]: Fixed [`Tumbling`](WindowAssigner::Tumbling),
//!   overlapping [`Sliding`](WindowAssigner::Sliding) (bounded against hostile
//!   slide ratios), and per-key merging [`Session`](WindowAssigner::Session)
//!   windows.
//! - [`WatermarkStrategy`][]: Automatic
//!   [`BoundedOutOfOrderness`](WatermarkStrategy::BoundedOutOfOrderness)
//!   extraction or [`UpstreamOnly`](WatermarkStrategy::UpstreamOnly) multi-branch
//!   alignment.
//! - [`WindowAggregator`][]: Incremental O(1)-state aggregation (`add` / `merge` /
//!   `result`) avoiding raw event buffering across session merges and
//!   allowed-lateness re-firings.
//! - [`WindowEngine`][]: Pure sans-IO state machine returning late/dropped items
//!   for side-output routing and queuing [`WindowEvent`]s in deterministic
//!   `(end_ms, start_ms, key)` firing order.

#![cfg_attr(not(feature = "std"), no_std)]
#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(doc, deny(rustdoc::broken_intra_doc_links))]

extern crate alloc;

#[cfg(test)]
extern crate std;

use alloc::{
    collections::{BTreeMap, VecDeque},
    vec::Vec,
};
use core::fmt;

/// Default upper cap on concurrently open `(key, window)` accumulators per shard.
pub const DEFAULT_MAX_ACTIVE_WINDOWS: usize = 65_536;

/// Upper bound on overlapping sliding windows assigned to a single event (prevents OOM on
/// hostile `size_ms / slide_ms` configurations).
pub const MAX_SLIDING_WINDOWS_PER_ITEM: usize = 1_024;

/// Half-open event-time interval `[start_ms, end_ms)` in milliseconds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WindowBounds {
    /// Inclusive window start timestamp in milliseconds.
    pub start_ms: u64,
    /// Exclusive window end timestamp in milliseconds (fires when `watermark_ms >= end_ms`).
    pub end_ms: u64,
}

impl WindowBounds {
    /// Constructs a `[start_ms, end_ms)` [`WindowBounds`].
    #[inline]
    #[must_use]
    pub const fn new(start_ms: u64, end_ms: u64) -> Self {
        Self { start_ms, end_ms }
    }

    /// Returns `true` if `self` and `other` overlap or touch at their boundaries.
    #[inline]
    #[must_use]
    pub const fn overlaps_or_touches(self, other: Self) -> bool {
        self.start_ms <= other.end_ms && other.start_ms <= self.end_ms
    }

    /// Returns the smallest interval covering both `self` and `other`.
    #[inline]
    #[must_use]
    pub fn union(self, other: Self) -> Self {
        Self {
            start_ms: self.start_ms.min(other.start_ms),
            end_ms: self.end_ms.max(other.end_ms),
        }
    }
}

impl fmt::Display for WindowBounds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "[{}, {})", self.start_ms, self.end_ms)
    }
}

/// Strategy assigning event timestamps into event-time windows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowAssigner {
    /// Fixed disjoint windows of `size_ms` milliseconds: `[k * size, (k + 1) * size)`.
    Tumbling {
        /// Window length in milliseconds (clamped `>= 1`).
        size_ms: u64,
    },
    /// Fixed overlapping windows of length `size_ms` advancing every `slide_ms` milliseconds.
    Sliding {
        /// Window length in milliseconds (clamped `>= 1`).
        size_ms: u64,
        /// Slide step in milliseconds (clamped `>= 1`).
        slide_ms: u64,
    },
    /// Per-key dynamic inactivity-gap session windows merging overlapping/touching sessions.
    Session {
        /// Inactivity gap in milliseconds after the last event before closing a session (`>= 1`).
        gap_ms: u64,
    },
}

impl WindowAssigner {
    /// Assigns `ts_ms` to deterministic ascending [`WindowBounds`] for tumbling or sliding modes
    /// (for [`Self::Session`], returns the single initial candidate `[ts_ms, ts_ms + gap_ms)`).
    #[must_use]
    pub fn assign(&self, ts_ms: u64) -> Vec<WindowBounds> {
        match *self {
            Self::Tumbling { size_ms } => {
                let size = size_ms.max(1);
                let start = (ts_ms / size).saturating_mul(size);
                let end = start.saturating_add(size);
                alloc::vec![WindowBounds::new(start, end)]
            }
            Self::Sliding { size_ms, slide_ms } => {
                let size = size_ms.max(1);
                let slide = slide_ms.max(1);
                let last_start = (ts_ms / slide).saturating_mul(slide);
                let mut windows = Vec::new();
                let mut start = last_start;
                loop {
                    let end = start.saturating_add(size);
                    if end <= ts_ms {
                        break;
                    }
                    windows.push(WindowBounds::new(start, end));
                    if windows.len() >= MAX_SLIDING_WINDOWS_PER_ITEM || start < slide {
                        break;
                    }
                    start -= slide;
                }
                windows.reverse();
                windows
            }
            Self::Session { gap_ms } => {
                let gap = gap_ms.max(1);
                alloc::vec![WindowBounds::new(ts_ms, ts_ms.saturating_add(gap))]
            }
        }
    }
}

/// Strategy governing how [`WindowEngine`] advances its event-time watermark.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatermarkStrategy {
    /// Tracks `max_seen_event_time_ms.saturating_sub(max_out_of_orderness_ms)` from incoming
    /// items while also honoring any higher explicit upstream watermark.
    BoundedOutOfOrderness {
        /// Allowed out-of-orderness slack in milliseconds before closing windows.
        max_out_of_orderness_ms: u64,
    },
    /// Advances watermark strictly from explicit external watermark markers.
    UpstreamOnly,
}

impl Default for WatermarkStrategy {
    fn default() -> Self {
        Self::BoundedOutOfOrderness {
            max_out_of_orderness_ms: 0,
        }
    }
}

/// Configuration for [`WindowEngine`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WindowEngineConfig {
    /// Windowing semantics (`Tumbling`, `Sliding`, or merging `Session`).
    pub assigner: WindowAssigner,
    /// Watermark advancement strategy.
    pub watermark: WatermarkStrategy,
    /// Grace window in milliseconds after `window.end_ms` during which late events still
    /// update the window and trigger an updated firing (`is_late_firing = true`).
    pub allowed_lateness_ms: u64,
    /// Maximum concurrently tracked `(key, window)` accumulators before rejecting excess entries.
    pub max_active_windows: usize,
}

impl WindowEngineConfig {
    /// Creates a [`WindowEngineConfig`] with `assigner` and default settings.
    #[must_use]
    pub const fn new(assigner: WindowAssigner) -> Self {
        Self {
            assigner,
            watermark: WatermarkStrategy::BoundedOutOfOrderness {
                max_out_of_orderness_ms: 0,
            },
            allowed_lateness_ms: 0,
            max_active_windows: DEFAULT_MAX_ACTIVE_WINDOWS,
        }
    }

    /// Sets the [`WatermarkStrategy`].
    #[must_use]
    pub const fn with_watermark(mut self, watermark: WatermarkStrategy) -> Self {
        self.watermark = watermark;
        self
    }

    /// Sets `allowed_lateness_ms` for late-event window updates before GC / side-output.
    #[must_use]
    pub const fn with_allowed_lateness_ms(mut self, ms: u64) -> Self {
        self.allowed_lateness_ms = ms;
        self
    }

    /// Caps the maximum number of concurrently active `(key, window)` states (`>= 1`).
    #[must_use]
    pub fn with_max_active_windows(mut self, cap: usize) -> Self {
        self.max_active_windows = cap.max(1);
        self
    }
}

/// Incremental per-key window aggregation trait (Flink `AggregateFunction` analogue).
///
/// Maintains O(1) memory per `(Key, WindowBounds)` and supports session window merging and
/// allowed-lateness re-firings without cloning accumulators or storing raw event lists.
pub trait WindowAggregator: 'static {
    /// Input event payload type.
    type Item: 'static;
    /// Grouping key type.
    type Key: Ord + Clone + 'static;
    /// Incremental accumulator state stored per active `(Key, WindowBounds)`.
    type Acc: 'static;
    /// Output aggregate type emitted inside [`WindowedOutput`].
    type Out: 'static;

    /// Extracts the partition/grouping key from `item`.
    fn key_of(&self, item: &Self::Item) -> Self::Key;

    /// Creates an empty initial accumulator for a new window.
    fn create_accumulator(&self) -> Self::Acc;

    /// Incorporates one event into `acc`.
    fn add(&self, acc: &mut Self::Acc, item: &Self::Item);

    /// Merges `other` into `acc` when two overlapping session windows coalesce.
    fn merge(&self, acc: &mut Self::Acc, other: Self::Acc);

    /// Projects the current aggregate output for `(key, window)` without consuming `acc`.
    fn result(&self, key: &Self::Key, window: WindowBounds, acc: &Self::Acc) -> Self::Out;
}

/// Emitted aggregate result for one closed (or late-updated) event-time window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WindowedOutput<K, Out> {
    /// Grouping key of this window.
    pub key: K,
    /// Event-time interval `[start_ms, end_ms)` of this window.
    pub window: WindowBounds,
    /// Aggregated window result.
    pub value: Out,
    /// `false` on the initial watermark firing; `true` on allowed-lateness update firings.
    pub is_late_firing: bool,
}

/// Ordered output event produced by [`WindowEngine`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WindowEvent<K, Out> {
    /// A closed or late-updated window aggregate ready to emit downstream.
    Output(WindowedOutput<K, Out>),
    /// A monotonic event-time watermark marker ready to forward downstream.
    Watermark(u64),
}

struct WindowSlot<Acc> {
    acc: Acc,
    fired: bool,
}

/// Pure sans-IO event-time windowing state machine supporting tumbling, sliding,
/// and merging session windows, bounded-out-of-orderness watermarks, allowed
/// lateness re-firings, active-window caps, and late-event side-output detection.
pub struct WindowEngine<Agg: WindowAggregator> {
    aggregator: Agg,
    config: WindowEngineConfig,
    max_event_time_ms: Option<u64>,
    current_watermark_ms: Option<u64>,
    active_windows_count: usize,
    windows: BTreeMap<Agg::Key, BTreeMap<WindowBounds, WindowSlot<Agg::Acc>>>,
    out_buffer: VecDeque<WindowEvent<Agg::Key, Agg::Out>>,
    buffered_outputs: usize,
    late_dropped: u64,
}

impl<Agg: WindowAggregator> fmt::Debug for WindowEngine<Agg> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WindowEngine")
            .field("active_windows", &self.active_windows_count)
            .field("current_watermark_ms", &self.current_watermark_ms)
            .field("buffered_outputs", &self.buffered_outputs)
            .field("late_dropped", &self.late_dropped)
            .finish()
    }
}

impl<Agg: WindowAggregator> WindowEngine<Agg> {
    /// Creates a new empty [`WindowEngine`] with `aggregator` and `config`.
    #[must_use]
    pub fn new(aggregator: Agg, config: WindowEngineConfig) -> Self {
        Self {
            aggregator,
            config,
            max_event_time_ms: None,
            current_watermark_ms: None,
            active_windows_count: 0,
            windows: BTreeMap::new(),
            out_buffer: VecDeque::new(),
            buffered_outputs: 0,
            late_dropped: 0,
        }
    }

    /// Borrows the configured [`WindowEngineConfig`].
    #[inline]
    #[must_use]
    pub const fn config(&self) -> &WindowEngineConfig {
        &self.config
    }

    /// Number of currently open `(key, window)` accumulators held in memory.
    #[inline]
    #[must_use]
    pub const fn active_windows(&self) -> usize {
        self.active_windows_count
    }

    /// Current monotonic event-time watermark in milliseconds, if established.
    #[inline]
    #[must_use]
    pub const fn current_watermark_ms(&self) -> Option<u64> {
        self.current_watermark_ms
    }

    /// Number of queued [`WindowEvent::Output`] items awaiting consumption.
    #[inline]
    #[must_use]
    pub const fn buffered_outputs(&self) -> usize {
        self.buffered_outputs
    }

    /// Returns `true` if no pending [`WindowEvent`]s remain in the output queue.
    #[inline]
    #[must_use]
    pub fn is_out_empty(&self) -> bool {
        self.out_buffer.is_empty()
    }

    /// Total number of truly late or capacity-dropped input items rejected.
    #[inline]
    #[must_use]
    pub const fn late_dropped(&self) -> u64 {
        self.late_dropped
    }

    /// Peeks at the next queued [`WindowEvent`] without removing it.
    #[inline]
    #[must_use]
    pub fn peek_event(&self) -> Option<&WindowEvent<Agg::Key, Agg::Out>> {
        self.out_buffer.front()
    }

    /// Pops the next queued [`WindowEvent`] in strict deterministic emission order.
    pub fn pop_event(&mut self) -> Option<WindowEvent<Agg::Key, Agg::Out>> {
        let ev = self.out_buffer.pop_front()?;
        if matches!(ev, WindowEvent::Output(_)) {
            self.buffered_outputs = self.buffered_outputs.saturating_sub(1);
        }
        Some(ev)
    }

    /// Drains all queued [`WindowEvent`]s into a `Vec`.
    pub fn drain_events(&mut self) -> Vec<WindowEvent<Agg::Key, Agg::Out>> {
        let mut out = Vec::with_capacity(self.out_buffer.len());
        while let Some(ev) = self.pop_event() {
            out.push(ev);
        }
        out
    }

    fn push_output(
        &mut self,
        key: Agg::Key,
        window: WindowBounds,
        value: Agg::Out,
        is_late_firing: bool,
    ) {
        self.buffered_outputs = self.buffered_outputs.saturating_add(1);
        self.out_buffer
            .push_back(WindowEvent::Output(WindowedOutput {
                key,
                window,
                value,
                is_late_firing,
            }));
    }

    fn is_truly_late(&self, window_end_ms: u64) -> bool {
        let Some(wm) = self.current_watermark_ms else {
            return false;
        };
        let cutoff = window_end_ms.saturating_add(self.config.allowed_lateness_ms);
        wm >= cutoff
    }

    fn is_within_allowed_lateness(&self, window_end_ms: u64) -> bool {
        let Some(wm) = self.current_watermark_ms else {
            return false;
        };
        wm >= window_end_ms && wm < window_end_ms.saturating_add(self.config.allowed_lateness_ms)
    }

    /// Ingests one `item` with optional `event_time_ms`.
    ///
    /// Returns `true` if `item` updated at least one active window, or `false`
    /// if `item` was truly late (beyond `window.end_ms + allowed_lateness_ms`)
    /// or rejected due to `max_active_windows` (in which case the caller may
    /// route `item` to a late-data side output).
    pub fn ingest(&mut self, item: &Agg::Item, event_time_ms: Option<u64>) -> bool {
        let ts = event_time_ms.unwrap_or_else(|| self.current_watermark_ms.unwrap_or(0));
        let key = self.aggregator.key_of(item);
        let max_cap = self.config.max_active_windows.max(1);
        let mut accepted = false;

        match self.config.assigner {
            WindowAssigner::Tumbling { .. } | WindowAssigner::Sliding { .. } => {
                let assigned = self.config.assigner.assign(ts);
                let mut late_firings = Vec::new();

                for bounds in assigned {
                    if self.is_truly_late(bounds.end_ms) {
                        continue;
                    }
                    let is_late_update = self.is_within_allowed_lateness(bounds.end_ms);
                    let key_map = self.windows.entry(key.clone()).or_default();
                    if let Some(slot) = key_map.get_mut(&bounds) {
                        self.aggregator.add(&mut slot.acc, item);
                        accepted = true;
                        if is_late_update {
                            slot.fired = true;
                            let val = self.aggregator.result(&key, bounds, &slot.acc);
                            late_firings.push((bounds, val));
                        }
                    } else if self.active_windows_count < max_cap {
                        let mut acc = self.aggregator.create_accumulator();
                        self.aggregator.add(&mut acc, item);
                        let val_opt =
                            is_late_update.then(|| self.aggregator.result(&key, bounds, &acc));
                        key_map.insert(
                            bounds,
                            WindowSlot {
                                acc,
                                fired: is_late_update,
                            },
                        );
                        self.active_windows_count = self.active_windows_count.saturating_add(1);
                        accepted = true;
                        if let Some(val) = val_opt {
                            late_firings.push((bounds, val));
                        }
                    }
                    if key_map.is_empty() {
                        self.windows.remove(&key);
                    }
                }

                for (bounds, val) in late_firings {
                    self.push_output(key.clone(), bounds, val, true);
                }
            }
            WindowAssigner::Session { gap_ms } => {
                let gap = gap_ms.max(1);
                let cand = WindowBounds::new(ts, ts.saturating_add(gap));

                let overlapping_keys: Vec<WindowBounds> = self
                    .windows
                    .get(&key)
                    .map(|m| {
                        m.keys()
                            .copied()
                            .filter(|w| w.overlaps_or_touches(cand))
                            .collect()
                    })
                    .unwrap_or_default();

                if !(overlapping_keys.is_empty()
                    && (self.is_truly_late(cand.end_ms) || self.active_windows_count >= max_cap))
                {
                    let mut merged_bounds = cand;
                    let mut merged_acc = self.aggregator.create_accumulator();
                    let mut any_previously_fired = false;

                    if let Some(key_map) = self.windows.get_mut(&key) {
                        for old_b in overlapping_keys {
                            if let Some(slot) = key_map.remove(&old_b) {
                                self.active_windows_count =
                                    self.active_windows_count.saturating_sub(1);
                                merged_bounds = merged_bounds.union(old_b);
                                self.aggregator.merge(&mut merged_acc, slot.acc);
                                any_previously_fired |= slot.fired;
                            }
                        }
                    }
                    self.aggregator.add(&mut merged_acc, item);
                    accepted = true;

                    let late_update = self.is_within_allowed_lateness(merged_bounds.end_ms);
                    let emit_now = if late_update
                        || (any_previously_fired && self.is_truly_late(merged_bounds.end_ms))
                    {
                        Some(self.aggregator.result(&key, merged_bounds, &merged_acc))
                    } else {
                        None
                    };

                    if !self.is_truly_late(merged_bounds.end_ms) {
                        let key_map = self.windows.entry(key.clone()).or_default();
                        key_map.insert(
                            merged_bounds,
                            WindowSlot {
                                acc: merged_acc,
                                fired: emit_now.is_some(),
                            },
                        );
                        self.active_windows_count = self.active_windows_count.saturating_add(1);
                    }

                    if let Some(val) = emit_now {
                        self.push_output(key, merged_bounds, val, true);
                    }
                }
            }
        }

        if !accepted {
            self.late_dropped = self.late_dropped.saturating_add(1);
            return false;
        }

        if let WatermarkStrategy::BoundedOutOfOrderness {
            max_out_of_orderness_ms,
        } = self.config.watermark
        {
            self.max_event_time_ms = Some(self.max_event_time_ms.map_or(ts, |prev| prev.max(ts)));
            if let Some(max_ts) = self.max_event_time_ms {
                let candidate_wm = max_ts.saturating_sub(max_out_of_orderness_ms);
                self.advance_watermark(candidate_wm, true);
            }
        }
        true
    }

    /// Advances the event-time watermark monotonically to `wm`, firing all newly
    /// closed windows in deterministic `(end_ms, start_ms, key)` order and GCing
    /// windows past `end_ms + allowed_lateness_ms`.
    pub fn advance_watermark(&mut self, wm: u64, forward_marker: bool) {
        if self.current_watermark_ms.is_some_and(|prev| wm <= prev) {
            return;
        }
        self.current_watermark_ms = Some(wm);

        let allowed = self.config.allowed_lateness_ms;
        let mut to_fire: Vec<(u64, u64, Agg::Key, Agg::Out)> = Vec::new();
        let mut empty_keys: Vec<Agg::Key> = Vec::new();

        for (key, key_map) in &mut self.windows {
            let mut to_gc = Vec::new();
            for (&bounds, slot) in key_map.iter_mut() {
                if !slot.fired && bounds.end_ms <= wm {
                    slot.fired = true;
                    let val = self.aggregator.result(key, bounds, &slot.acc);
                    to_fire.push((bounds.end_ms, bounds.start_ms, key.clone(), val));
                }
                if bounds.end_ms.saturating_add(allowed) <= wm {
                    to_gc.push(bounds);
                }
            }
            for b in to_gc {
                if key_map.remove(&b).is_some() {
                    self.active_windows_count = self.active_windows_count.saturating_sub(1);
                }
            }
            if key_map.is_empty() {
                empty_keys.push(key.clone());
            }
        }
        for k in empty_keys {
            self.windows.remove(&k);
        }

        to_fire.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        for (end_ms, start_ms, key, val) in to_fire {
            self.push_output(key, WindowBounds::new(start_ms, end_ms), val, false);
        }
        if forward_marker {
            self.out_buffer.push_back(WindowEvent::Watermark(wm));
        }
    }

    /// Flushes all remaining open windows at stream EOF (`watermark = u64::MAX`)
    /// without emitting a redundant watermark marker.
    pub fn flush_eof(&mut self) {
        self.advance_watermark(u64::MAX, false);
    }
}
