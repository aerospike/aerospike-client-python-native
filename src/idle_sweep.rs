//! Returns the runtime workers' free allocator memory once a client goes idle.
//!
//! mimalloc returns a thread's free memory only while that thread allocates.
//! After a burst the runtime workers stop allocating, so they keep what the
//! burst left in their heaps for as long as the client stays idle.
//!
//! Each runtime has an activity flag that operations set and one task that
//! watches it. Once no operation has started for `AEROSPIKE_PNC_IDLE_SWEEP_MS`
//! (default 2000; 0 turns the sweep off) the task makes every worker collect
//! once, and once more 28 s later for memory freed late. It then does nothing
//! until operations resume. Sweeps that follow new activity are at least 30 s
//! apart, so traffic with gaps of a few seconds is not swept after every gap.
//!
//! Limits, by design:
//!
//! - The flag records operations starting, so steady traffic with no gap of
//!   the configured length is never swept.
//! - A single call that blocks for longer than the configured time reads as
//!   idle. A sweep then holds each worker for up to [`SWEEP_HOLD`] on each of
//!   two attempts, which can delay that call's response by about 40 ms.
//! - Only runtime workers are swept. Threads that call the blocking API keep
//!   their own heaps, as do clients that run on a per-thread runtime.

use std::collections::HashSet;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

use libmimalloc_sys::mi_collect;
use log::warn;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::gen_stub_pyfunction;
use tokio::runtime::Handle;

const ENV_VAR: &str = "AEROSPIKE_PNC_IDLE_SWEEP_MS";
const DEFAULT_IDLE: Duration = Duration::from_millis(2000);
const TICK: Duration = Duration::from_millis(500);
/// Time after the first sweep of a quiet period at which the second runs.
/// Measured from the first sweep rather than from the start of the quiet
/// period: the spacing can delay the first sweep, and the second is only
/// useful some time after it.
const AGAIN: Duration = Duration::from_secs(28);
/// Least time between the first sweeps of two quiet periods.
const SPACING: Duration = Duration::from_secs(30);
/// Longest a sweep task holds its worker while the others check in.
const SWEEP_HOLD: Duration = Duration::from_millis(20);

static IDLE_AFTER: OnceLock<Option<Duration>> = OnceLock::new();
static SWEEPS: AtomicU64 = AtomicU64::new(0);
static SWEEPS_PER_CLIENT: AtomicU64 = AtomicU64::new(0);
static SWEEPS_SHORT: AtomicU64 = AtomicU64::new(0);

/// Idle time before the first sweep, or `None` when the sweep is off.
fn parse_idle_after(raw: Option<&str>) -> Option<Duration> {
    let Some(raw) = raw else { return Some(DEFAULT_IDLE) };
    match raw.trim().parse::<u64>() {
        Ok(0) => None,
        Ok(ms) => Some(Duration::from_millis(ms)),
        Err(_) => {
            warn!("{ENV_VAR}={raw:?} is not a number of milliseconds, using the default");
            Some(DEFAULT_IDLE)
        }
    }
}

fn idle_after() -> Option<Duration> {
    *IDLE_AFTER.get_or_init(|| parse_idle_after(std::env::var(ENV_VAR).ok().as_deref()))
}

/// Per-runtime activity state.
pub(crate) struct Idle {
    /// Set by operations, cleared by the idle task each tick. Operations read
    /// it before writing, so under load the cache line stays shared.
    active: AtomicBool,
    started: AtomicBool,
}

impl Idle {
    pub(crate) const fn new() -> Self {
        Idle { active: AtomicBool::new(false), started: AtomicBool::new(false) }
    }

    /// Record that an operation is starting on this runtime.
    #[inline]
    pub(crate) fn touch(&self) {
        if !self.active.load(Ordering::Relaxed) {
            self.active.store(true, Ordering::Relaxed);
        }
    }
}

static GLOBAL: Idle = Idle::new();

/// Record an operation on the shared runtime, starting its idle task on first use.
///
/// The task starts here and not at module import so that importing the
/// module does not build the runtime.
#[inline]
pub(crate) fn touch_global() {
    GLOBAL.touch();
    if !GLOBAL.started.load(Ordering::Relaxed) {
        start_global();
    }
}

#[cold]
fn start_global() {
    if GLOBAL.started.swap(true, Ordering::AcqRel) {
        return;
    }
    if let Some(after) = idle_after() {
        let rt = pyo3_async_runtimes::tokio::get_runtime();
        rt.spawn(idle_task(&GLOBAL, rt.handle().clone(), after, false));
    }
}

/// Start the idle task for a per-client runtime.
pub(crate) fn start(idle: Arc<Idle>, handle: &Handle) {
    if let Some(after) = idle_after() {
        handle.spawn(idle_task(idle, handle.clone(), after, true));
    }
}

/// Decides, tick by tick, when a runtime is swept. Holds no clock of its own
/// so the timing can be tested without waiting.
struct Schedule {
    after: Duration,
    /// Operations have run since the last completed pair of sweeps.
    pending: bool,
    quiet_since: Option<Instant>,
    swept_once: bool,
    last_first: Option<Instant>,
}

impl Schedule {
    fn new(after: Duration) -> Self {
        Schedule { after, pending: false, quiet_since: None, swept_once: false, last_first: None }
    }

    /// Advance one tick. `active` says whether an operation started since the
    /// previous tick. Returns whether to sweep now.
    fn tick(&mut self, active: bool, now: Instant) -> bool {
        if active {
            self.pending = true;
            self.quiet_since = None;
            self.swept_once = false;
            return false;
        }
        if !self.pending {
            return false;
        }
        let quiet = now.duration_since(*self.quiet_since.get_or_insert(now));
        if !self.swept_once {
            let spaced = self.last_first.is_none_or(|t| now.duration_since(t) >= SPACING);
            if quiet >= self.after && spaced {
                self.swept_once = true;
                self.last_first = Some(now);
                return true;
            }
            false
        } else if self.last_first.is_some_and(|t| now.duration_since(t) >= AGAIN) {
            self.pending = false;
            self.quiet_since = None;
            self.swept_once = false;
            true
        } else {
            false
        }
    }
}

async fn idle_task<I>(idle: I, handle: Handle, after: Duration, per_client: bool)
where
    I: Deref<Target = Idle> + Send + Sync + 'static,
{
    let workers = handle.metrics().num_workers();
    let mut schedule = Schedule::new(after);
    loop {
        tokio::time::sleep(TICK).await;
        let active = idle.active.swap(false, Ordering::Relaxed);
        if schedule.tick(active, Instant::now()) {
            sweep(&handle, workers, per_client).await;
        }
    }
}

/// Make every worker of the runtime collect once.
///
/// One task per worker. A task that has collected holds its worker until
/// all have checked in, so the remaining tasks can only run on workers that
/// have not collected yet.
async fn sweep(handle: &Handle, workers: usize, per_client: bool) {
    let mut reached = 0;
    for _ in 0..2 {
        let checked = Arc::new(AtomicUsize::new(0));
        let seen: Arc<Mutex<HashSet<ThreadId>>> = Arc::new(Mutex::new(HashSet::with_capacity(workers)));
        let deadline = Instant::now() + SWEEP_HOLD;
        let mut tasks = Vec::with_capacity(workers);
        for _ in 0..workers {
            let checked = Arc::clone(&checked);
            let seen = Arc::clone(&seen);
            tasks.push(handle.spawn(async move {
                // SAFETY: mimalloc is the global allocator and the call takes no pointers.
                unsafe { mi_collect(true) };
                if let Ok(mut seen) = seen.lock() {
                    seen.insert(std::thread::current().id());
                }
                checked.fetch_add(1, Ordering::Release);
                while checked.load(Ordering::Acquire) < workers && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_micros(100));
                }
            }));
        }
        for task in tasks {
            let _ = task.await;
        }
        reached = reached.max(seen.lock().map(|seen| seen.len()).unwrap_or(0));
        if reached >= workers {
            break;
        }
    }
    SWEEPS.fetch_add(1, Ordering::Relaxed);
    if per_client {
        SWEEPS_PER_CLIENT.fetch_add(1, Ordering::Relaxed);
    }
    if reached < workers {
        SWEEPS_SHORT.fetch_add(1, Ordering::Relaxed);
    }
}

/// Internal: idle-sweep counters since import, as ``(sweeps,
/// per_client_runtime_sweeps, short_sweeps)``. A short sweep reached fewer
/// than all of its runtime's workers. Not part of the public API; the test
/// suite reads it.
#[pyfunction]
#[gen_stub_pyfunction]
pub(crate) fn _idle_sweep_counts() -> (u64, u64, u64) {
    (
        SWEEPS.load(Ordering::Relaxed),
        SWEEPS_PER_CLIENT.load(Ordering::Relaxed),
        SWEEPS_SHORT.load(Ordering::Relaxed),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const AFTER: Duration = Duration::from_secs(2);

    /// Runs ticks from `from` to `to` seconds (inclusive) with no activity
    /// and returns the seconds, relative to `base`, at which a sweep ran.
    fn quiet_ticks(schedule: &mut Schedule, base: Instant, from: f64, to: f64) -> Vec<f64> {
        let mut swept = Vec::new();
        let mut at = from;
        while at <= to {
            if schedule.tick(false, base + Duration::from_secs_f64(at)) {
                swept.push(at);
            }
            at += 0.5;
        }
        swept
    }

    #[test]
    fn never_sweeps_before_any_operation() {
        let base = Instant::now();
        let mut schedule = Schedule::new(AFTER);
        assert!(quiet_ticks(&mut schedule, base, 0.5, 120.0).is_empty());
    }

    #[test]
    fn never_sweeps_while_operations_keep_starting() {
        let base = Instant::now();
        let mut schedule = Schedule::new(AFTER);
        for tick in 1..=240 {
            assert!(!schedule.tick(true, base + Duration::from_millis(500 * tick)));
        }
    }

    #[test]
    fn sweeps_after_the_idle_time_then_once_more_then_stops() {
        let base = Instant::now();
        let mut schedule = Schedule::new(AFTER);
        schedule.tick(true, base);
        // Quiet is counted from the first quiet tick (0.5 s), so the first
        // sweep lands at 2.5 s and the second 28 s after it.
        assert_eq!(quiet_ticks(&mut schedule, base, 0.5, 300.0), vec![2.5, 30.5]);
    }

    #[test]
    fn a_gap_shorter_than_the_idle_time_is_not_swept() {
        let base = Instant::now();
        let mut schedule = Schedule::new(AFTER);
        for start in [0.0, 2.0, 4.0, 6.0] {
            schedule.tick(true, base + Duration::from_secs_f64(start));
            assert!(quiet_ticks(&mut schedule, base, start + 0.5, start + 1.5).is_empty());
        }
    }

    #[test]
    fn sweeps_after_new_activity_are_spaced() {
        let base = Instant::now();
        let mut schedule = Schedule::new(AFTER);
        schedule.tick(true, base);
        assert_eq!(quiet_ticks(&mut schedule, base, 0.5, 2.5), vec![2.5]);
        // Activity at 3 s, then quiet: the next first sweep waits for the
        // spacing (30 s after 2.5 s), not for 2 s of quiet.
        schedule.tick(true, base + Duration::from_secs(3));
        assert_eq!(quiet_ticks(&mut schedule, base, 3.5, 40.0), vec![32.5]);
    }

    #[test]
    fn second_sweep_follows_a_delayed_first_sweep_by_the_full_interval() {
        let base = Instant::now();
        let mut schedule = Schedule::new(AFTER);
        schedule.tick(true, base);
        assert_eq!(quiet_ticks(&mut schedule, base, 0.5, 2.5), vec![2.5]);
        schedule.tick(true, base + Duration::from_secs(3));
        // The delayed first sweep is at 32.5 s; the second must come 28 s
        // after it, not as soon as the quiet period itself is 28 s old.
        assert_eq!(quiet_ticks(&mut schedule, base, 3.5, 120.0), vec![32.5, 60.5]);
    }

    #[test]
    fn activity_between_the_two_sweeps_restarts_the_cycle() {
        let base = Instant::now();
        let mut schedule = Schedule::new(AFTER);
        schedule.tick(true, base);
        assert_eq!(quiet_ticks(&mut schedule, base, 0.5, 10.0), vec![2.5]);
        schedule.tick(true, base + Duration::from_secs_f64(10.5));
        assert_eq!(quiet_ticks(&mut schedule, base, 11.0, 120.0), vec![32.5, 60.5]);
    }

    #[test]
    fn idle_time_comes_from_the_setting() {
        assert_eq!(parse_idle_after(None), Some(DEFAULT_IDLE));
        assert_eq!(parse_idle_after(Some("0")), None);
        assert_eq!(parse_idle_after(Some("0000")), None);
        assert_eq!(parse_idle_after(Some(" 750 ")), Some(Duration::from_millis(750)));
        assert_eq!(parse_idle_after(Some("soon")), Some(DEFAULT_IDLE));
    }

    #[test]
    fn touch_sets_the_flag_once() {
        let idle = Idle::new();
        assert!(!idle.active.load(Ordering::Relaxed));
        idle.touch();
        idle.touch();
        assert!(idle.active.swap(false, Ordering::Relaxed));
        assert!(!idle.active.load(Ordering::Relaxed));
    }
}
