//! Constant-rate (open-loop) load generator, to measure the latency of NoetherDB.
//!
//! [`run`] works with any operation. The program `noether-bench` uses it to measure the
//! storage, without the server.
//!
//! Each operation has a planned time, set by the rate alone. Its latency counts from
//! that time, not from when a thread was free to start it. So if the database stops
//! for a second, every operation planned for that second shows the delay. A
//! generator that waited for each answer before sending more would hide it.

use std::sync::{Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

/// How long before the planned time to stop sleeping, which is not precise.
const SPIN: Duration = Duration::from_millis(1);

/// Load to generate.
#[derive(Clone, Copy, Debug)]
pub struct Load {
    /// Operations per second.
    pub rate: u64,
    /// Operations that can be in progress at once.
    pub threads: usize,
    /// Time at the start that is not measured.
    pub warmup: Duration,
    /// Measured time.
    pub duration: Duration,
    /// When everything has been planned, how long to wait for what is late.
    pub grace: Duration,
}

/// Latencies of one run, in nanoseconds.
#[derive(Debug)]
pub struct Outcome {
    /// From the planned time to the answer, for each kind of operation.
    pub latency: Vec<Histogram<u64>>,
    /// From the planned time to the start. It grows when every thread is busy, and
    /// shows how precise the generator is when they are not.
    pub delay: Histogram<u64>,
    /// Operations planned for the measured time.
    pub planned: u64,
    /// Those that were finished.
    pub finished: u64,
    /// From the start of the measured time to the last answer.
    pub elapsed: Duration,
}

impl Outcome {
    /// Operations finished per second.
    pub fn rate(&self) -> f64 {
        self.finished as f64 / self.elapsed.as_secs_f64()
    }

    /// Whether the planned rate was reached. If not, the latencies only say that
    /// the rate is too high.
    pub fn is_sustained(&self, load: &Load) -> bool {
        self.finished == self.planned && self.rate() >= 0.99 * load.rate as f64
    }
}

/// Runs `operation` at the planned times. It gets the number of the operation, and
/// returns its kind, from 0 to `kinds - 1`. The first error stops the run.
pub fn run<E: Send>(
    load: &Load,
    kinds: usize,
    operation: impl Fn(u64) -> Result<usize, E> + Sync,
) -> Result<Outcome, E> {
    let planned_in = |time: Duration| (time.as_secs_f64() * load.rate as f64).round() as u64;
    let first = planned_in(load.warmup);
    let total = first + planned_in(load.duration);
    let time_of = |n: u64| {
        let nanos = u128::from(n) * 1_000_000_000 / u128::from(load.rate.max(1));
        Duration::from_nanos(nanos as u64)
    };
    let start = Instant::now() + Duration::from_millis(10);
    let limit = start + time_of(total) + load.grace;

    // One thread at a time holds this while it waits for the next planned time. The
    // others sleep, so that only one processor is spent on being on time.
    let next = Mutex::new(0);
    let claim = || {
        let mut next = next.lock().unwrap_or_else(PoisonError::into_inner);
        let n = *next;
        if n >= total || Instant::now() > limit {
            *next = total;
            return None;
        }
        let planned = start + time_of(n);
        wait_until(planned);
        *next += 1;
        Some((n, planned))
    };
    let work = || {
        let mut part = Part::new(kinds);
        while let Some((n, planned)) = claim() {
            let begin = Instant::now();
            let kind = operation(n).inspect_err(|_| {
                *next.lock().unwrap_or_else(PoisonError::into_inner) = total;
            })?;
            let end = Instant::now();
            if n >= first {
                part.delay.saturating_record(nanos(begin - planned));
                part.latency[kind].saturating_record(nanos(end - planned));
                part.last = part.last.max(Some(end));
            }
        }
        Ok(part)
    };

    let mut all = Part::new(kinds);
    thread::scope(|scope| {
        let threads: Vec<_> = (0..load.threads).map(|_| scope.spawn(work)).collect();
        // Every thread is waited for, even after an error.
        let parts: Vec<_> = threads.into_iter().map(|thread| thread.join()).collect();
        for part in parts {
            all.add(part.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?);
        }
        Ok(())
    })?;
    // The last operation takes the time until the one that would come after it.
    let end = start + time_of(total);
    let last = all.last.map_or(end, |last| last.max(end));
    Ok(Outcome {
        finished: all.delay.len(),
        latency: all.latency,
        delay: all.delay,
        planned: total - first,
        elapsed: last - (start + time_of(first)),
    })
}

/// What one thread measured.
struct Part {
    latency: Vec<Histogram<u64>>,
    delay: Histogram<u64>,
    last: Option<Instant>,
}

impl Part {
    fn new(kinds: usize) -> Self {
        Part {
            latency: (0..kinds).map(|_| histogram()).collect(),
            delay: histogram(),
            last: None,
        }
    }

    fn add(&mut self, other: Part) {
        let expect = "every histogram has the same limits";
        for (all, part) in self.latency.iter_mut().zip(other.latency) {
            all.add(part).expect(expect);
        }
        self.delay.add(other.delay).expect(expect);
        self.last = self.last.max(other.last);
    }
}

/// Up to 10 minutes, with three significant digits.
fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 600_000_000_000, 3).expect("the limits are valid")
}

fn nanos(time: Duration) -> u64 {
    time.as_nanos() as u64
}

fn wait_until(time: Instant) {
    loop {
        let left = time.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        if left > SPIN {
            thread::sleep(left - SPIN);
        } else {
            std::hint::spin_loop();
        }
    }
}

/// Difference between the largest and the smallest value, over their mean.
pub fn variation(values: &[f64]) -> f64 {
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let max = values.iter().copied().fold(f64::MIN, f64::max);
    let min = values.iter().copied().fold(f64::MAX, f64::min);
    if mean == 0.0 { 0.0 } else { (max - min) / mean }
}
