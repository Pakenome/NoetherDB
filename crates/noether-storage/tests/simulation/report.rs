//! Lines of JSON. Written straight to the output, so that they show even when the test
//! passes.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;

use crate::judge::{Outcome, Violation};
use crate::plan::Plan;

#[derive(Default)]
pub struct Summary {
    pub rounds: u64,
    pub violations: u64,
    operations: u64,
    counts: BTreeMap<&'static str, u64>,
}

impl Summary {
    pub fn add(&mut self, outcome: &Outcome) {
        self.rounds += 1;
        self.violations += u64::from(outcome.violation.is_some());
        self.operations += outcome.operations;
        for (what, count) in &outcome.counts {
            *self.counts.entry(what).or_default() += count;
        }
    }

    /// A judge that never sees some case cannot be trusted about it.
    pub fn assert_that_it_tried_everything(&self) {
        for what in crate::judge::EXPECTED {
            assert!(self.counts.contains_key(what), "{what} never happened");
        }
    }
}

fn quoted(text: &str) -> String {
    let mut quoted = String::from("\"");
    for c in text.chars() {
        match c {
            '"' | '\\' => quoted.extend(['\\', c]),
            c if c < ' ' => _ = write!(quoted, "\\u{:04x}", c as u32),
            c => quoted.push(c),
        }
    }
    quoted + "\""
}

fn print(line: &str) {
    let _ = writeln!(std::io::stdout().lock(), "{line}");
}

pub fn summary(summary: &Summary) {
    let counts = summary.counts.iter();
    let counts: Vec<_> = counts
        .map(|(what, n)| format!("{}:{n}", quoted(what)))
        .collect();
    print(&format!(
        "{{\"type\":\"summary\",\"rounds\":{},\"operations\":{},\"violations\":{},\"counts\":{{{}}}}}",
        summary.rounds,
        summary.operations,
        summary.violations,
        counts.join(",")
    ));
}

pub fn violation(plan: &Plan, violation: &Violation, steps_before: usize) {
    let steps: Vec<_> = plan
        .steps
        .iter()
        .map(|step| quoted(&format!("{step:?}")))
        .collect();
    let p = &plan.params;
    print(&format!(
        "{{\"type\":\"violation\",\"rule\":{},\"details\":{},\"seed\":{},\"params\":{{\
         \"cache_pages\":{},\"max_log_size\":{},\"max_write_delay_ms\":{},\"judge_every\":{},\
         \"spaces\":{},\"keys\":{},\"sizes\":{}}},\"steps_before\":{steps_before},\"steps\":[{}]}}",
        quoted(violation.rule),
        quoted(&violation.details),
        plan.seed,
        p.cache_pages,
        p.max_log_size,
        p.max_write_delay_ms,
        p.judge_every,
        p.spaces,
        p.keys,
        p.sizes,
        steps.join(",")
    ));
}
