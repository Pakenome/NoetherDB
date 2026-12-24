//! The generator has to tell the truth when what it measures does not keep up.

use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::sleep;
use std::time::Duration;

use noether_bench::{Load, run, variation};

const fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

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
    let load = load(1000, 1, ms(1000));
    let outcome = run(&load, 1, |n| {
        if n == 200 {
            sleep(ms(300));
        }
        Ok::<_, ()>(0)
    })
    .unwrap();
    // The operation at 200 + i ms waits 300 - i ms.
    let latency = &outcome.latency[0];
    let late = latency.len() - latency.count_between(0, 100_000_000);
    assert!((150..=300).contains(&late), "{late} operations over 100 ms");
    assert!(latency.max() >= 300_000_000);
    assert_eq!((outcome.planned, outcome.finished), (1000, 1000));
}

#[test]
fn reports_a_rate_that_was_not_reached() {
    let slow = |_| {
        sleep(ms(10));
        Ok::<_, ()>(0)
    };
    let too_much = load(1000, 2, ms(1000));
    let outcome = run(&too_much, 1, slow).unwrap();
    assert!(!outcome.is_sustained(&too_much));
    assert!(outcome.finished < outcome.planned);
    assert!(outcome.rate() < 250.0, "{}", outcome.rate());
    // It gives up instead of taking the 5 seconds that all of them need.
    assert!(outcome.elapsed < ms(2500), "{:?}", outcome.elapsed);
}

#[test]
fn warmup_is_run_but_not_measured() {
    let mut load = load(1000, 4, ms(300));
    load.warmup = ms(200);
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
