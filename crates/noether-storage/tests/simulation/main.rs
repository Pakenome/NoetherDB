//! Deterministic simulation: one number decides the operations, the failures of the
//! disk, the time, and when the background work happens. A judge compares everything
//! that the database answers with a simple model.
//!
//! - `NOETHER_SIM_SEED=n` repeats one round.
//! - `NOETHER_SIM_ROUNDS=n` runs that many, instead of 300.
//!
//! The output is one JSON object per line: each violation, and then a summary.

mod background;
#[path = "../../../noether-wal/tests/common/mod.rs"]
mod common;
mod judge;
mod later;
mod plan;
mod report;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

use judge::{Outcome, Violation};
use plan::Plan;
use report::Summary;

const ROUNDS: u64 = 300;

fn number(name: &str) -> Option<u64> {
    let text = std::env::var(name).ok()?;
    Some(
        text.parse()
            .unwrap_or_else(|_| panic!("{name} is not a number")),
    )
}

/// Runs a plan. A panic in the database is a violation too.
fn play(plan: &Plan) -> Outcome {
    let run = catch_unwind(AssertUnwindSafe(|| judge::run(plan)));
    run.unwrap_or_else(|panic| {
        let text = panic.downcast_ref::<String>().map(String::as_str);
        let text = text.or_else(|| panic.downcast_ref::<&str>().copied());
        Outcome {
            violation: Some(Violation {
                rule: "no_panic",
                details: text.unwrap_or("panic").into(),
            }),
            ..Outcome::default()
        }
    })
}

/// Runs a round twice, which must change the disks in the same way.
fn check(plan: &Plan) -> Outcome {
    let mut first = play(plan);
    if first.violation.is_none() {
        let second = play(plan);
        if (first.trace, &first.counts) != (second.trace, &second.counts) {
            first.violation = Some(Violation {
                rule: "deterministic",
                details: "the same seed wrote something else".into(),
            });
        }
    }
    first
}

/// The fewest steps that still break the same rule: without any one of them, it holds.
fn shrink(plan: &Plan, rule: &str) -> Plan {
    let breaks = |plan: &Plan| check(plan).violation.is_some_and(|v| v.rule == rule);
    let mut least = plan.clone();
    let mut size = least.steps.len().div_ceil(2);
    while size > 0 {
        let mut at = 0;
        let mut removed = false;
        while at < least.steps.len() {
            let mut fewer = least.clone();
            let end = (at + size).min(least.steps.len());
            fewer.steps.drain(at..end);
            if breaks(&fewer) {
                least = fewer;
                removed = true;
            } else {
                at += size;
            }
        }
        if size == 1 && !removed {
            break;
        }
        size = if size == 1 { 1 } else { size.div_ceil(2) };
        if least.steps.is_empty() {
            break;
        }
    }
    least
}

#[test]
fn the_database_keeps_its_promises() {
    let one = number("NOETHER_SIM_SEED");
    let seeds = match one {
        Some(seed) => seed..seed.checked_add(1).expect("the seed is too large"),
        None => 0..number("NOETHER_SIM_ROUNDS").unwrap_or(ROUNDS),
    };
    // What a panic says goes in the report.
    std::panic::set_hook(Box::new(|_| {}));
    let next = AtomicU64::new(seeds.start);
    let summary = Mutex::new(Summary::default());
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get().min(4));
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, SeqCst);
                    if !seeds.contains(&seed) {
                        return;
                    }
                    let plan = Plan::new(seed);
                    let outcome = check(&plan);
                    summary.lock().unwrap().add(&outcome);
                    if let Some(violation) = outcome.violation {
                        let least = shrink(&plan, violation.rule);
                        let last = check(&least).violation.unwrap_or(violation);
                        report::violation(&least, &last, plan.steps.len());
                    }
                }
            });
        }
    });
    drop(std::panic::take_hook());
    let summary = summary.into_inner().unwrap();
    report::summary(&summary);
    assert_eq!(summary.violations, 0, "see the lines above");
    if one.is_none() && summary.rounds >= ROUNDS {
        summary.assert_that_it_tried_everything();
    }
}
