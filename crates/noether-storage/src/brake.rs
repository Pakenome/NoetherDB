//! Slows writes down while the log is close to its limit.
//!
//! A write is held only after its record is in the log, so what is late is its
//! confirmation. No page or lock is held meanwhile, and reads never wait for this.
//! Clients that wait for confirmations write less, which gives the checkpoint time to
//! finish before the log is full and everything stops.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::pager::lock;

/// Size of the log from which writes are held, and checkpoints do not pause.
pub(crate) fn start(max_log_size: u64) -> u64 {
    max_log_size / 4 * 3
}

/// How long to hold a write. Grows from zero, slowly at first, up to `longest` at the
/// limit of the log.
fn delay(size: u64, max_log_size: u64, longest: Duration) -> Duration {
    let start = start(max_log_size);
    let range = max_log_size - start;
    let part = size.saturating_sub(start).min(range) as f64 / range as f64;
    longest.mul_f64(part * part)
}

type Done = Box<dyn FnOnce() + Send>;

/// Until when a write is held.
#[derive(Clone, Copy)]
pub(crate) struct Hold {
    until: Instant,
    /// Releases before it. Another one ends it early.
    releases: u64,
}

pub(crate) struct Brake {
    max_log_size: u64,
    longest: Duration,
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    /// What to call, by time. The number tells apart those with the same time.
    held: BTreeMap<(Instant, u64), Done>,
    next: u64,
    releases: u64,
    /// The ones in `held` came before the last release.
    released: bool,
    closed: bool,
}

impl State {
    fn is_over(&self, hold: Hold) -> bool {
        self.closed || self.releases != hold.releases || hold.until <= Instant::now()
    }
}

impl Brake {
    pub fn new(max_log_size: u64, longest: Duration) -> Self {
        Brake {
            max_log_size,
            longest,
            state: Mutex::default(),
            changed: Condvar::new(),
        }
    }

    /// For a write that was just added to a log of this size.
    pub fn hold(&self, size: u64) -> Option<Hold> {
        let delay = delay(size, self.max_log_size, self.longest);
        if delay.is_zero() {
            return None;
        }
        Some(Hold {
            until: Instant::now() + delay,
            releases: lock(&self.state).releases,
        })
    }

    pub fn is_over(&self, hold: Hold) -> bool {
        lock(&self.state).is_over(hold)
    }

    pub fn wait(&self, hold: Hold) {
        let mut state = lock(&self.state);
        while !state.is_over(hold) {
            let left = hold.until.saturating_duration_since(Instant::now());
            let wait = self.changed.wait_timeout(state, left);
            state = wait.unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    /// Calls `done` when the hold is over, here if it already is.
    pub fn then(&self, hold: Hold, done: impl FnOnce() + Send + 'static) {
        let mut state = lock(&self.state);
        if state.is_over(hold) {
            drop(state);
            return done();
        }
        let key = (hold.until, state.next);
        state.next += 1;
        state.held.insert(key, Box::new(done));
        let is_first = state.held.first_key_value().map(|(first, _)| *first) == Some(key);
        drop(state);
        if is_first {
            self.changed.notify_all();
        }
    }

    /// Lets go of every write held so far.
    pub fn release(&self) {
        let mut state = lock(&self.state);
        state.releases += 1;
        state.released = true;
        drop(state);
        self.changed.notify_all();
    }

    /// Releases every write if the log is far from its limit again.
    pub fn check(&self, size: u64) {
        if size <= start(self.max_log_size) {
            self.release();
        }
    }

    /// Lets go of every write, now and from here on.
    pub fn close(&self) {
        lock(&self.state).closed = true;
        self.changed.notify_all();
    }

    /// Calls what is held, each at its time, until this is closed.
    pub fn run(&self) {
        let mut state = lock(&self.state);
        loop {
            let ready = if state.closed || state.released {
                state.released = false;
                std::mem::take(&mut state.held)
            } else {
                let later = state.held.split_off(&(Instant::now(), u64::MAX));
                std::mem::replace(&mut state.held, later)
            };
            if !ready.is_empty() {
                drop(state);
                for done in ready.into_values() {
                    // A panic in one must not keep the others waiting.
                    let _ = catch_unwind(AssertUnwindSafe(done));
                }
                state = lock(&self.state);
                continue;
            }
            if state.closed {
                return;
            }
            state = match state.held.first_key_value() {
                Some((&(until, _), _)) => {
                    let left = until.saturating_duration_since(Instant::now());
                    let wait = self.changed.wait_timeout(state, left);
                    wait.unwrap_or_else(PoisonError::into_inner).0
                }
                None => {
                    let wait = self.changed.wait(state);
                    wait.unwrap_or_else(PoisonError::into_inner)
                }
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_delay_grows_from_zero_without_jumps() {
        const MAX: u64 = 1 << 30;
        const STEPS: u64 = 1000;
        let longest = Duration::from_millis(100);
        let delay = |size| delay(size, MAX, longest);
        assert_eq!(delay(0), Duration::ZERO);
        assert_eq!(delay(start(MAX)), Duration::ZERO);
        let mut last = Duration::ZERO;
        for step in 1..=STEPS {
            let now = delay(start(MAX) + (MAX - start(MAX)) / STEPS * step);
            assert!(now > last, "step {step}");
            assert!(now - last < longest / 400, "step {step}");
            last = now;
        }
        assert!(last > longest * 99 / 100);
        // The log can pass its limit by a few batches.
        assert_eq!(delay(MAX), longest);
        assert_eq!(delay(u64::MAX), longest);
    }
}
