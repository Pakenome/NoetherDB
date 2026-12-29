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

use crate::env::Env;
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
    env: Env,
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
    fn is_over(&self, hold: Hold, now: Instant) -> bool {
        self.closed || self.releases != hold.releases || hold.until <= now
    }
}

impl Brake {
    pub fn new(max_log_size: u64, longest: Duration, env: Env) -> Self {
        Brake {
            max_log_size,
            longest,
            env,
            state: Mutex::default(),
            changed: Condvar::new(),
        }
    }

    /// For a write that was just added to a log of this size.
    pub fn hold(&self, size: impl Fn() -> u64) -> Option<Hold> {
        let delay = || delay(size(), self.max_log_size, self.longest);
        // Far from the limit, writes do not need the lock.
        if delay().is_zero() {
            return None;
        }
        // Before the size, or a release between the two would be missed.
        let releases = lock(&self.state).releases;
        let delay = delay();
        if delay.is_zero() {
            return None;
        }
        Some(Hold {
            until: self.env.now() + delay,
            releases,
        })
    }

    pub fn is_over(&self, hold: Hold) -> bool {
        lock(&self.state).is_over(hold, self.env.now())
    }

    pub fn wait(&self, hold: Hold) {
        let mut state = lock(&self.state);
        loop {
            let now = self.env.now();
            if state.is_over(hold, now) {
                return;
            }
            let left = hold.until.saturating_duration_since(now);
            if self.env.is_simulated() {
                self.env.sleep(left);
                continue;
            }
            let wait = self.changed.wait_timeout(state, left);
            state = wait.unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    /// Calls `done` when the hold is over, here if it already is.
    pub fn then(&self, hold: Hold, done: impl FnOnce() + Send + 'static) {
        let mut state = lock(&self.state);
        if state.is_over(hold, self.env.now()) {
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

    /// Lets go of every write, now and from here on. Also after a failure, when holding
    /// them would not help anymore.
    pub fn close(&self) {
        lock(&self.state).closed = true;
        self.changed.notify_all();
    }

    fn take_ready(&self, state: &mut State) -> BTreeMap<(Instant, u64), Done> {
        if state.closed || state.released {
            state.released = false;
            return std::mem::take(&mut state.held);
        }
        let later = state.held.split_off(&(self.env.now(), u64::MAX));
        std::mem::replace(&mut state.held, later)
    }

    /// Calls what is held and ready now.
    pub fn run_once(&self) {
        let ready = self.take_ready(&mut lock(&self.state));
        call(ready);
    }

    /// Calls what is held, each at its time, until this is closed.
    pub fn run(&self) {
        let mut state = lock(&self.state);
        loop {
            let ready = self.take_ready(&mut state);
            if !ready.is_empty() {
                drop(state);
                call(ready);
                state = lock(&self.state);
                continue;
            }
            if state.closed {
                return;
            }
            state = match state.held.first_key_value() {
                Some((&(until, _), _)) => {
                    let left = until.saturating_duration_since(self.env.now());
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

fn call(ready: BTreeMap<(Instant, u64), Done>) {
    for done in ready.into_values() {
        // A panic in one must not keep the others waiting.
        let _ = catch_unwind(AssertUnwindSafe(done));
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

    #[test]
    fn the_delay_is_right_at_every_limit() {
        for max in [1 << 20, (1 << 20) + 3, 1 << 40, u64::MAX] {
            for longest in [1, 100_000_000, 3_600_000_000_000].map(Duration::from_nanos) {
                let first = start(max);
                assert_eq!(delay(0, max, longest), Duration::ZERO);
                assert_eq!(delay(first, max, longest), Duration::ZERO);
                let mut last = Duration::ZERO;
                for step in 0..=1000 {
                    let now = delay(first + (max - first) / 1000 * step, max, longest);
                    assert!(last <= now && now <= longest, "{max} {longest:?} {step}");
                    last = now;
                }
                assert_eq!(delay(max, max, longest), longest);
                assert_eq!(delay(u64::MAX, max, longest), longest);
            }
        }
        // A quarter of the longest in the middle.
        let middle = delay(7 << 27, 1 << 30, Duration::from_millis(100));
        assert_eq!(middle, Duration::from_millis(25));
    }

    /// Everything given is called once, whatever releases it, and whenever.
    #[test]
    fn each_write_is_let_go_exactly_once() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        const THREADS: usize = 4;
        const EACH: usize = 2000;
        for longest in [Duration::from_micros(200), Duration::from_secs(3600)] {
            let brake = Brake::new(1 << 20, longest, Env::default());
            let calls: std::sync::Arc<Vec<_>> =
                std::sync::Arc::new((0..THREADS * EACH).map(|_| AtomicUsize::new(0)).collect());
            std::thread::scope(|scope| {
                let writers: Vec<_> = (0..THREADS)
                    .map(|t| {
                        let (brake, calls) = (&brake, &calls);
                        scope.spawn(move || {
                            for i in t * EACH..(t + 1) * EACH {
                                let hold = brake.hold(|| (1 << 20) - i as u64).unwrap();
                                let calls = std::sync::Arc::clone(calls);
                                let done = move || {
                                    calls[i].fetch_add(1, SeqCst);
                                    // A quiet one, without a message.
                                    if i.is_multiple_of(50) {
                                        std::panic::resume_unwind(Box::new(()));
                                    }
                                };
                                let _ = catch_unwind(AssertUnwindSafe(|| brake.then(hold, done)));
                            }
                        })
                    })
                    .collect();
                scope.spawn(|| brake.run());
                for _ in 0..200 {
                    brake.release();
                    std::thread::yield_now();
                }
                for writer in writers {
                    writer.join().unwrap();
                }
                brake.close();
            });
            assert!(calls.iter().all(|n| n.load(SeqCst) == 1));
            // Nothing is left behind, and nothing is held anymore.
            assert!(lock(&brake.state).held.is_empty());
            let hold = brake.hold(|| u64::MAX).unwrap();
            assert!(brake.is_over(hold));
            brake.wait(hold);
        }
    }

    /// A checkpoint can end just after the size of the log is read.
    #[test]
    fn a_release_while_a_write_starts_to_be_held_is_not_missed() {
        let brake = Brake::new(1 << 20, Duration::from_secs(3600), Env::default());
        let hold = brake.hold(|| {
            brake.release();
            1 << 20
        });
        assert!(brake.is_over(hold.unwrap()));
        let hold = brake.hold(|| 1 << 20);
        assert!(!brake.is_over(hold.unwrap()));
    }

    /// The thread is already waiting for a write when one that ends earlier comes.
    #[test]
    fn a_write_that_ends_first_does_not_wait_for_an_earlier_one() {
        let brake = Brake::new(1 << 20, Duration::from_secs(3600), Env::default());
        let (tell, told) = std::sync::mpsc::channel();
        let give = |name, after| {
            let hold = Hold {
                until: Instant::now() + after,
                releases: 0,
            };
            let tell = tell.clone();
            brake.then(hold, move || tell.send(name).unwrap());
        };
        std::thread::scope(|scope| {
            scope.spawn(|| brake.run());
            give("last", Duration::from_secs(3600));
            std::thread::sleep(Duration::from_millis(50));
            give("first", Duration::from_millis(50));
            let patience = Duration::from_secs(30);
            let first = told.recv_timeout(patience);
            let early = told.try_recv();
            brake.close();
            assert_eq!(first, Ok("first"));
            assert!(early.is_err());
            assert_eq!(told.recv_timeout(patience), Ok("last"));
        });
    }

    /// All of them are already over when the thread starts, so no time is involved.
    #[test]
    fn writes_are_let_go_in_the_order_of_their_ends() {
        let brake = Brake::new(1 << 20, Duration::from_secs(3600), Env::default());
        let (tell, told) = std::sync::mpsc::channel();
        let now = Instant::now();
        for (n, end) in [3, 1, 2].into_iter().enumerate() {
            let tell = tell.clone();
            let done = Box::new(move || tell.send(end).unwrap());
            let key = (now + Duration::from_nanos(end), n as u64);
            lock(&brake.state).held.insert(key, done);
        }
        std::thread::scope(|scope| {
            scope.spawn(|| brake.run());
            let order = [(); 3].map(|()| told.recv_timeout(Duration::from_secs(30)));
            brake.close();
            assert_eq!(order, [Ok(1), Ok(2), Ok(3)]);
        });
    }

    /// A release is only for what came before it, and only when the log is small again.
    #[test]
    fn writes_are_held_again_after_a_release() {
        let brake = Brake::new(1 << 20, Duration::from_secs(3600), Env::default());
        let (tell, told) = std::sync::mpsc::channel();
        let until = Instant::now() + Duration::from_secs(3600);
        std::thread::scope(|scope| {
            scope.spawn(|| brake.run());
            let mut results = Vec::new();
            for round in 0..3 {
                let releases = lock(&brake.state).releases;
                // Two that end at the same time are still two.
                for n in 0..2 {
                    let tell = tell.clone();
                    let done = move || tell.send((round, n)).unwrap();
                    brake.then(Hold { until, releases }, done);
                }
                brake.check(start(1 << 20) + 1);
                std::thread::sleep(Duration::from_millis(50));
                let early = told.try_recv().is_ok();
                brake.check(start(1 << 20));
                let patience = Duration::from_secs(10);
                let answers = [0, 1].map(|_| told.recv_timeout(patience));
                results.push((early, answers));
            }
            brake.close();
            for (round, (early, answers)) in results.into_iter().enumerate() {
                assert!(!early, "round {round}");
                assert_eq!(answers, [Ok((round, 0)), Ok((round, 1))]);
            }
        });
    }
}
