//! The generator has to tell the truth when what it measures does not keep up.
//!
//! The computer can be busy with something else, and stop these tests at any moment.
//! So they never expect anything to be quick.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, sleep};
use std::time::{Duration, Instant};

use noether_bench::{Load, run, variation};

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Enough for every operation to finish, however busy the computer is.
const PATIENCE: Duration = Duration::from_secs(60);

fn load(rate: u64, threads: usize, duration: Duration) -> Load {
    Load {
        rate,
        threads,
        warmup: Duration::ZERO,
        duration,
        grace: ms(500),
    }
}

#[test]
fn a_pause_delays_everything_planned_during_it() {
    let mut load = load(1000, 1, ms(1000));
    load.grace = PATIENCE;
    let begins = Mutex::new(Vec::new());
    let before = Instant::now();
    let outcome = run(&load, 1, |n| {
        begins.lock().unwrap().push(Instant::now());
        if n == 200 {
            sleep(ms(300));
        }
        Ok::<_, ()>(0)
    })
    .unwrap();
    // The operation at 200 + i ms waits 300 - i ms.
    let latency = &outcome.latency[0];
    let late = latency.len() - latency.count_between(0, 100_000_000);
    assert!(late >= 150, "{late} operations over 100 ms");
    // No other is late, unless the computer made it so: with a single thread, each one
    // ended before the next began. The first was planned for 10 ms after `run` started.
    let mut ends = begins.into_inner().unwrap().split_off(1);
    ends.push(Instant::now());
    let may_be_late = |&(n, end): &(u64, Instant)| end > before + ms(10 + n + 99);
    let most = (0..).zip(ends).filter(may_be_late).count() as u64;
    assert!(late <= most, "{late} operations over 100 ms, not {most}");
    assert!(latency.max() >= 300_000_000);
    assert_eq!((outcome.planned, outcome.finished), (1000, 1000));
}

/// The generator itself must not be what is late. The computer can delay some runs, but
/// not all of them.
#[test]
fn keeps_up_with_what_is_quick() {
    let load = load(1000, 1, ms(200));
    let keeps_up = || {
        let outcome = run(&load, 1, |_| Ok::<_, ()>(0)).unwrap();
        outcome.is_sustained(&load) && outcome.latency[0].max() < 50_000_000
    };
    assert!((0..100).any(|_| keeps_up()), "always late");
}

#[test]
fn reports_a_rate_that_was_not_reached() {
    let begins = Mutex::new(HashMap::<_, Vec<_>>::new());
    let slow = |_| {
        let now = Instant::now();
        let thread = thread::current().id();
        begins.lock().unwrap().entry(thread).or_default().push(now);
        sleep(ms(10));
        Ok::<_, ()>(0)
    };
    let too_much = load(1000, 2, ms(1000));
    let before = Instant::now();
    let outcome = run(&too_much, 1, slow).unwrap();
    assert!(outcome.elapsed <= before.elapsed());
    assert!(!outcome.is_sustained(&too_much));
    assert!(outcome.finished < outcome.planned);
    assert!(outcome.rate() < 250.0, "{}", outcome.rate());
    // It gives up instead of taking the 5 seconds that all of them need.
    // After the limit, a thread does not start another one. It may have decided to
    // start its last one just before.
    let begins = begins.into_inner().unwrap();
    let first = *begins.values().flatten().min().unwrap();
    for begins in begins.values() {
        if let [.., begin, _] = begins[..] {
            let after = begin - first;
            assert!(after <= too_much.duration + too_much.grace, "{after:?}");
        }
    }
}

#[test]
fn warmup_is_run_but_not_measured() {
    let mut load = load(1000, 4, ms(300));
    load.warmup = ms(200);
    // The operations of the warmup are late, and the generator must not give up.
    load.grace = PATIENCE;
    let done = AtomicU64::new(0);
    let outcome = run(&load, 2, |n| {
        done.fetch_add(1, Ordering::Relaxed);
        if n < 100 {
            sleep(ms(20));
        }
        Ok::<_, ()>(n as usize % 2)
    })
    .unwrap();
    assert_eq!(done.into_inner(), 500);
    assert_eq!((outcome.planned, outcome.finished), (300, 300));
    assert_eq!(outcome.latency.iter().map(|h| h.len()).sum::<u64>(), 300);
    assert_eq!(outcome.latency[0].len(), 150);
}

#[test]
fn an_error_stops_the_run() {
    let load = load(1000, 4, ms(60_000));
    let result = run(&load, 1, |n| if n == 50 { Err("broken") } else { Ok(0) });
    assert_eq!(result.unwrap_err(), "broken");
}

#[test]
fn variation_is_relative_to_the_mean() {
    assert_eq!(variation(&[2.0, 2.0, 2.0]), 0.0);
    assert_eq!(variation(&[1.0, 2.0, 3.0]), 1.0);
}
