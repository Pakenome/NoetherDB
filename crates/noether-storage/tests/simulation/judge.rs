//! Runs a plan and compares the database with a model after each step.
//!
//! The rules, by the name that a violation has in the output:
//!
//! - `opens`: after any failure without damage, the database opens again.
//! - `durable`: after opening, it has every confirmed write. The ones without an answer
//!   are there up to some point, in order, and never by halves.
//! - `reads`: what it reads is what was written. A refused operation changes nothing.
//! - `answers`: it accepts what is valid, and refuses the rest with the right error.
//! - `failures`: it only fails if the disk did.
//! - `verify`: without damage, `verify` finds nothing, not even a lost page.
//! - `damage`: with damage, it refuses to open, or tells which read is damaged, or tells
//!   that the log was cut, and then only the last batch may be missing (D8).
//! - `quotas`: the limit of a namespace is as durable as a write, and its count of pages is
//!   the real one, also right after a recovery. A write is refused only if it needs more
//!   pages than there are left, and then changes nothing. The count goes over the limit
//!   only when the limit was set below it, and then it does not grow. A delete is never
//!   refused.
//! - `versions`: with something of a later version that it needs, it refuses to open with
//!   an error of its own, and changes no file. Without that, `opens` and `durable` hold.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, RangeBounds};
use std::time::Duration;

use noether_storage::{Db, Error, MAX_KEY, MAX_VALUE, Namespace, Options, PAGE_SIZE, Quota};

use crate::common::{Disk, Rng};
use crate::later;
use crate::plan::{
    Before, Damage, Failure, Key, Later, Limit, Plan, RESERVE, Range, Space, Step, Target, Value,
    Which, Write,
};

/// Cases that a full run has to go through.
pub const EXPECTED: &[&str] = &[
    "damage_harmless",
    "damage_refused",
    "damage_told_on_read",
    "damage_tail_lost",
    "disk_full",
    "later_batch",
    "later_control",
    "later_record",
    "later_record_and_cut_tail",
    "later_record_not_needed",
    "later_unfinished_batch",
    "namespace_exists",
    "opening_failed",
    "power_cut_at_sync",
    "power_cut_at_write",
    "power_cut_between_operations",
    "quota_change_kept",
    "quota_change_lost",
    "quota_changed",
    "quota_counted_after_opening",
    "quota_over_the_limit",
    "quota_refused",
    "quota_refused_in_empty_namespace",
    "quota_set",
    "quota_taken_away",
    "quota_used_again",
    "read_failed",
    "refused_key",
    "refused_value",
    "sync_failed",
    "tail_cut",
    "unanswered_write_lost",
    "unanswered_write_kept",
    "write_failed",
];

/// Disk operations of a round. A normal one needs far fewer.
const BUDGET: u64 = 20_000_000;

#[derive(Debug)]
pub struct Violation {
    pub rule: &'static str,
    pub details: String,
}

fn broken<T>(rule: &'static str, details: impl Into<String>) -> Result<T, Stop> {
    Err(Stop::Violation(Violation {
        rule,
        details: details.into(),
    }))
}

#[derive(Default)]
pub struct Outcome {
    pub operations: u64,
    pub counts: BTreeMap<&'static str, u64>,
    /// Of every change to the disks.
    pub trace: Option<u64>,
    pub violation: Option<Violation>,
}

enum Stop {
    Violation(Violation),
    /// The database gave this error, which can be right.
    Error(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        Stop::Error(e)
    }
}

/// What a namespace has.
#[derive(Clone)]
struct Held {
    keys: BTreeMap<Vec<u8>, Value>,
    /// Of its quota.
    limit: Option<u64>,
    /// The most pages that it can have in use with that limit.
    most: u64,
}

impl Held {
    fn new() -> Held {
        Held {
            keys: BTreeMap::new(),
            limit: None,
            most: u64::MAX,
        }
    }

    /// Pages of the large values. The rest depends on how the tree was split.
    fn large_pages(&self) -> u64 {
        self.keys.iter().map(|(k, v)| large_pages(k, v.len)).sum()
    }

    fn set_limit(&mut self, limit: Option<u64>) {
        self.most = match (self.limit, limit) {
            // What was over the old limit can stay.
            (Some(_), Some(limit)) => self.most.max(limit),
            _ => u64::MAX,
        };
        self.limit = limit;
    }

    /// Whether it can have this many pages in use. From now on, it can only go down to
    /// the limit.
    fn check_use(&mut self, used: u64) -> Result<(), Stop> {
        let least = 1 + self.large_pages();
        let is_wrong = used < least || (self.keys.is_empty() && used != least);
        if is_wrong {
            return broken("quotas", format!("it counts {used} pages, not {least}"));
        }
        if used > self.most {
            let most = self.most;
            return broken("quotas", format!("{used} pages in use, and not {most}"));
        }
        if let Some(limit) = self.limit {
            self.most = used.max(limit);
        }
        Ok(())
    }
}

/// Pages that only this value uses, as in the format of the data file.
fn large_pages(key: &[u8], len: usize) -> u64 {
    // Up to here, it is with the keys.
    if 6 + key.len() + len <= 1000 {
        return 0;
    }
    let room = PAGE_SIZE - 40 - 16;
    1 + len.saturating_sub(room).div_ceil(room - 8) as u64
}

/// A write can also split a page of each level, and add one.
const SPLITS: u64 = 6;

/// Namespaces, with their keys and values.
type Contents = BTreeMap<u8, Held>;
/// The same, as read.
type Found = BTreeMap<u8, FoundSpace>;

#[derive(Default)]
struct FoundSpace {
    keys: BTreeMap<Vec<u8>, Vec<u8>>,
    quota: Option<Quota>,
}

fn is_same(found: &Found, contents: &Contents) -> bool {
    found.len() == contents.len()
        && found.iter().zip(contents).all(|(found, expected)| {
            found.0 == expected.0
                && found.1.quota.map(|quota| quota.limit) == expected.1.limit
                && found.1.keys.len() == expected.1.keys.len()
                && found.1.keys.iter().zip(&expected.1.keys).all(is_same_item)
        })
}

/// The keys that are not as expected, or some of them.
fn difference(found: &Found, contents: &Contents) -> String {
    let mut all = Vec::new();
    let names: BTreeSet<_> = found.keys().chain(contents.keys()).collect();
    for name in names {
        let (Some(found), Some(keys)) = (found.get(name), contents.get(name)) else {
            let what = if found.contains_key(name) {
                "is extra"
            } else {
                "is missing"
            };
            all.push(format!("namespace {name} {what}"));
            continue;
        };
        if found.quota.map(|quota| quota.limit) != keys.limit {
            let (found, limit) = (found.quota, keys.limit);
            all.push(format!("{name}: found {found:?}, expected {limit:?}"));
        }
        let (found, keys) = (&found.keys, &keys.keys);
        for key in found.keys().chain(keys.keys()).collect::<BTreeSet<_>>() {
            let (found, expected) = (found.get(key), keys.get(key));
            if found.cloned() != expected.map(|value| value.bytes()) {
                let found = found.map(|value| (value.len(), &value[..value.len().min(4)]));
                let key = Key(key.clone());
                all.push(format!(
                    "{name} {key:?}: found {found:?}, expected {expected:?}"
                ));
            }
        }
    }
    all.truncate(8);
    all.join("; ")
}

type Item<'a, V> = (&'a Vec<u8>, &'a V);

fn is_same_item((found, expected): (Item<'_, Vec<u8>>, Item<'_, Value>)) -> bool {
    found.0 == expected.0 && *found.1 == expected.1.bytes()
}

fn as_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    bound.as_ref().map(|key| &key[..])
}

/// Everything in a namespace, in pieces.
fn read_space(
    space: &Namespace<'_, Disk>,
    limit: usize,
    all: &mut BTreeMap<Vec<u8>, Vec<u8>>,
) -> Result<(), Stop> {
    let mut from = Bound::Unbounded;
    loop {
        let scan = space.range_scan(as_slice(&from), Bound::Unbounded, limit, 1 << 20)?;
        let Some((last, _)) = scan.items.last().cloned() else {
            return match scan.more {
                true => broken("reads", "a scan with nothing says that there is more"),
                false => Ok(()),
            };
        };
        for (key, value) in scan.items {
            if all.last_key_value().is_some_and(|(last, _)| *last >= key) {
                return broken("reads", "a scan is out of order");
            }
            all.insert(key, value);
        }
        if !scan.more {
            return Ok(());
        }
        from = Bound::Excluded(last);
    }
}

fn read_names(db: &Db<Disk>) -> Result<BTreeSet<u8>, Stop> {
    let mut all = BTreeSet::new();
    let mut from = Bound::Unbounded;
    loop {
        let list = db.list_namespaces(as_slice(&from), 2)?;
        for name in &list.names {
            match name[..] {
                [name] if all.last().is_none_or(|last| *last < name) => all.insert(name),
                _ => return broken("reads", "the list of namespaces is wrong"),
            };
        }
        match list.names.into_iter().next_back() {
            Some(last) if list.more => from = Bound::Excluded(last),
            _ => return Ok(all),
        }
    }
}

fn read_all(db: &Db<Disk>, limit: usize) -> Result<Found, Stop> {
    let mut found = Found::new();
    for name in read_names(db)? {
        let Some(space) = db.namespace(&[name])? else {
            return broken("reads", "a namespace of the list does not exist");
        };
        let found = found.entry(name).or_default();
        read_space(&space, limit, &mut found.keys)?;
        found.quota = space.quota()?;
    }
    Ok(found)
}

fn is_damage(e: &Error) -> bool {
    matches!(e, Error::Corrupt { .. } | Error::UnsupportedVersion)
}

pub fn run(plan: &Plan) -> Outcome {
    let disks = <(Disk, Disk)>::default();
    disks.1.join(&disks.0);
    disks.0.start_trace();
    disks.0.set_budget(BUDGET);
    let mut world = World {
        plan,
        disks,
        db: None,
        openings: 0,
        rng: Rng(plan.seed ^ 0x5bd1_e995),
        possible: vec![Contents::new()],
        history: vec![(0, Contents::new())],
        batches: 0,
        syncs_at_opening: 0,
        is_hurt: false,
        armed: Vec::new(),
        for_opening: None,
        space: (Space::Enough, 0),
        counts: BTreeMap::new(),
        operations: 0,
        refusals: 0,
    };
    let violation = match world.run() {
        Ok(()) => None,
        Err(Stop::Violation(violation)) => Some(violation),
        Err(Stop::Error(e)) => Some(Violation {
            rule: "failures",
            details: e.to_string(),
        }),
    };
    Outcome {
        operations: world.operations,
        trace: world.disks.0.trace(),
        counts: world.counts,
        violation,
    }
}

struct World<'p> {
    plan: &'p Plan,
    disks: (Disk, Disk),
    db: Option<Db<Disk>>,
    openings: u64,
    rng: Rng,
    /// What the database can have after a crash now, from the last state that is known
    /// to be durable to the one that it shows.
    possible: Vec<Contents>,
    /// Every durable state so far, and a batch of the log that had all of it: maybe not
    /// the first one, but never an earlier one than that.
    history: Vec<(u64, Contents)>,
    /// Batches written before the last opening.
    batches: u64,
    syncs_at_opening: usize,
    /// Some operation of the disk failed since the last opening.
    is_hurt: bool,
    armed: Vec<Failure>,
    for_opening: Option<Failure>,
    space: (Space, u64),
    counts: BTreeMap<&'static str, u64>,
    operations: u64,
    /// Writes that a quota refused.
    refusals: u64,
}

impl World<'_> {
    fn count(&mut self, what: &'static str) {
        *self.counts.entry(what).or_default() += 1;
    }

    fn model(&self) -> &Contents {
        &self.possible[self.possible.len() - 1]
    }

    fn value(&self, write: &Write) -> Option<Value> {
        let held = self.model().get(&write.space)?;
        held.keys.get(&write.key.0).copied()
    }

    fn batch(&self) -> u64 {
        self.batches + (self.disks.1.syncs() - self.syncs_at_opening) as u64
    }

    /// The state at this position of `possible` is durable, and so are the ones before.
    fn settle(&mut self, at: usize) {
        let batch = self.batch();
        for state in &self.possible[1..=at] {
            self.history.push((batch, state.clone()));
        }
        self.possible.drain(..at);
    }

    fn settle_all(&mut self) {
        self.settle(self.possible.len() - 1);
    }

    /// Something happened, but without an answer.
    fn may_have(&mut self, change: impl FnOnce(&mut Contents)) {
        let mut next = self.model().clone();
        change(&mut next);
        self.possible.push(next);
    }

    fn is_off(&self) -> bool {
        self.disks.0.is_off()
    }

    fn note_failures(&mut self) {
        let failed = self.disks.0.failures() + self.disks.1.failures() > 0;
        self.is_hurt |= failed || self.is_off();
        for failure in std::mem::take(&mut self.armed) {
            match failure {
                Failure::Read(..) if failed => self.count("read_failed"),
                Failure::Write(..) if failed => self.count("write_failed"),
                Failure::Sync(..) if failed => self.count("sync_failed"),
                Failure::CutAtWrite(_) if self.is_off() => self.count("power_cut_at_write"),
                Failure::CutAtSync(_) if self.is_off() => self.count("power_cut_at_sync"),
                _ => {}
            }
        }
    }

    fn heal(&mut self) {
        self.note_failures();
        self.disks.0.heal();
        self.disks.1.heal();
    }

    fn arm(&mut self, failure: Failure) {
        let disk = |which| match which {
            Which::Data => &self.disks.0,
            Which::Log => &self.disks.1,
        };
        match failure {
            Failure::Read(which, after) => disk(which).fail_read_after(after),
            Failure::Write(which, after) => disk(which).fail_write_after(after),
            Failure::Sync(which, after) => disk(which).fail_sync_after(after),
            Failure::CutAtWrite(after) => self.disks.0.cut_power_at_write(after),
            Failure::CutAtSync(after) => self.disks.0.cut_power_at_sync(after),
        }
        self.armed.push(failure);
    }

    fn set_space(&mut self, space: Space, seed: u64) {
        self.space = (space, seed);
        for (disk, seed) in [(&self.disks.0, seed), (&self.disks.1, seed ^ 1)] {
            match space {
                Space::Enough => disk.set_free_space(None),
                Space::Fixed(free) => disk.set_free_space(Some(free)),
                Space::Changing(least, most) => disk.change_free_space(seed, least, most),
            }
        }
    }

    /// The database gave this error. Is there a reason for it?
    fn excuse(&mut self, e: Error) -> Result<(), Stop> {
        let failed = self.disks.0.failures() + self.disks.1.failures() > 0;
        self.is_hurt |= failed || self.is_off();
        match e {
            Error::DiskFull if !matches!(self.space.0, Space::Enough) => {
                self.count("disk_full");
                Ok(())
            }
            Error::Io(_) | Error::Failed(_) if self.is_hurt => Ok(()),
            e => broken("failures", format!("without a reason: {e}")),
        }
    }

    /// Continues with what is left after the power goes out now.
    fn lose_power(&mut self) {
        self.note_failures();
        let after = self.disks.0.crash_both(&self.disks.1, &mut self.rng);
        after.0.continue_from(&self.disks.0);
        after.1.join(&after.0);
        self.replace_disks(after);
    }

    fn replace_disks(&mut self, disks: (Disk, Disk)) {
        self.batches = self.batch();
        // The old database can still write to the old ones.
        self.disks = disks;
        self.syncs_at_opening = 0;
        self.db = None;
        let (space, seed) = self.space;
        self.set_space(space, seed);
    }

    /// Stops the database without closing it, and opens it again.
    fn restart(&mut self, cut: bool) -> Result<(), Stop> {
        if cut || self.is_off() {
            self.lose_power();
        } else {
            // Only the program ends.
            self.db = None;
            self.batches = self.batch();
        }
        self.open()
    }

    fn try_open(&mut self) -> Result<Db<Disk>, Error> {
        self.openings += 1;
        let mut seed = Rng(self.plan.seed ^ self.openings << 48);
        let mut options = Options::default();
        options.cache_pages = self.plan.params.cache_pages;
        options.max_log_size = self.plan.params.max_log_size;
        options.max_write_delay = Duration::from_millis(self.plan.params.max_write_delay_ms);
        options.reserve = RESERVE;
        let (data, log) = self.disks.clone();
        Db::open_simulated(data, log, options, seed.next())
    }

    /// Opens the database, which is not open, and finds out which of the possible
    /// states it has.
    fn open(&mut self) -> Result<(), Stop> {
        loop {
            self.heal();
            self.is_hurt = false;
            let failure = self.for_opening.take();
            if let Some(failure) = failure {
                self.arm(failure);
            }
            let error = match self.try_open() {
                Ok(db) => {
                    self.syncs_at_opening = self.disks.1.syncs();
                    let cut = db.discarded().is_some();
                    let limit = 1 + self.rng.below(50);
                    let found = read_all(&db, limit).and_then(|found| {
                        // Before anything else can change the counts.
                        if found.values().any(|space| space.quota.is_some()) {
                            match db.verify_shared() {
                                Err(e) if is_damage(&e) => {
                                    return broken("quotas", format!("after opening: {e}"));
                                }
                                report => _ = report?,
                            }
                        }
                        Ok(found)
                    });
                    self.db = Some(db);
                    if cut {
                        self.count("tail_cut");
                    }
                    match found {
                        Ok(found) => return self.recognize(&found),
                        Err(Stop::Error(e)) => e,
                        Err(stop) => return Err(stop),
                    }
                }
                Err(e) => e,
            };
            if let Err(Stop::Violation(violation)) = self.excuse(error) {
                return broken("opens", violation.details);
            }
            self.count("opening_failed");
            self.set_space(Space::Enough, 0);
            self.db = None;
            if self.is_off() {
                self.lose_power();
            }
        }
    }

    fn recognize(&mut self, found: &Found) -> Result<(), Stop> {
        let last = self.possible.len() - 1;
        let Some(at) = self
            .possible
            .iter()
            .rposition(|state| is_same(found, state))
        else {
            let details = format!(
                "none of the {} possible states; from the last one: {}",
                last + 1,
                difference(found, self.model())
            );
            return broken("durable", details);
        };
        if last > 0 {
            self.count(match at == last {
                true => "unanswered_write_kept",
                false => "unanswered_write_lost",
            });
        }
        // From now on it is durable, since it was read.
        // Of the namespaces that are in both.
        let has_other_limits = |one: usize, other: usize| {
            let other = &self.possible[other];
            let mut one = self.possible[one].iter();
            one.any(|(name, held)| {
                other
                    .get(name)
                    .is_some_and(|other| other.limit != held.limit)
            })
        };
        let (is_lost, is_kept) = (has_other_limits(at, last), has_other_limits(0, at));
        if is_lost {
            self.count("quota_change_lost");
        }
        if is_kept {
            self.count("quota_change_kept");
        }
        self.settle(at);
        self.possible.truncate(1);
        for (name, found) in found {
            if let (Some(quota), Some(held)) = (found.quota, self.possible[0].get_mut(name)) {
                held.check_use(quota.used)?;
                self.count("quota_counted_after_opening");
            }
        }
        Ok(())
    }

    fn run(&mut self) -> Result<(), Stop> {
        let mut steps = &self.plan.steps[..];
        if let [Step::FailOpening(failure), rest @ ..] = steps {
            self.for_opening = Some(*failure);
            steps = rest;
        }
        self.open()?;
        for (i, step) in steps.iter().enumerate() {
            self.step(step)?;
            if self.is_off() {
                self.restart(true)?;
            }
            if i % self.plan.params.judge_every == 0 {
                self.judge()?;
            }
        }
        self.heal();
        self.set_space(Space::Enough, 0);
        self.judge()?;
        self.close(false)?;
        self.judge()
    }

    /// Reads and checks everything.
    fn judge(&mut self) -> Result<(), Stop> {
        loop {
            let db = self.db.take().expect("it is open");
            let checked = self.check(&db);
            self.db = Some(db);
            match checked {
                Ok(()) => {
                    // Whatever was read is durable (D5).
                    self.settle_all();
                    return Ok(());
                }
                Err(Stop::Error(e)) => {
                    let has_stopped = matches!(e, Error::Failed(_));
                    self.excuse(e)?;
                    if has_stopped || self.is_off() {
                        self.restart(false)?;
                    } else {
                        // Reads work again as soon as the disk does.
                        self.heal();
                    }
                }
                Err(stop) => return Err(stop),
            }
        }
    }

    fn check(&mut self, db: &Db<Disk>) -> Result<(), Stop> {
        let limit = 1 + self.rng.below(50);
        let found = read_all(db, limit)?;
        if !is_same(&found, self.model()) {
            return broken("reads", "the contents are not the ones that were written");
        }
        for (name, held) in self.model() {
            let Some(space) = db.namespace(&[*name])? else {
                return broken("reads", "a namespace is missing");
            };
            for (key, value) in &held.keys {
                if space.get(key)? != Some(value.bytes()) {
                    return broken("reads", "a value is not the one that was written");
                }
            }
        }
        let report = match db.verify_shared() {
            Err(e) if is_damage(&e) => return broken("verify", e.to_string()),
            report => report?,
        };
        let keys: usize = self.model().values().map(|held| held.keys.len()).sum();
        if (report.keys, report.leaked, report.orphan_quotas) != (keys as u64, 0, 0) {
            return broken("verify", format!("{keys} keys, but {report:?}"));
        }
        for (name, found) in &found {
            if let Some(quota) = found.quota {
                self.check_use(*name, quota)?;
            }
        }
        Ok(())
    }

    fn check_use(&mut self, name: u8, quota: Quota) -> Result<(), Stop> {
        if quota.used > quota.limit {
            self.count("quota_over_the_limit");
        }
        let last = self.possible.last_mut().expect("there is always one");
        let held = last.get_mut(&name).expect("it was read");
        held.check_use(quota.used)
    }

    fn step(&mut self, step: &Step) -> Result<(), Stop> {
        self.operations += 1;
        let db = self.db.take().expect("it is open");
        let result = match step {
            Step::Write(writes, left) => self.write(&db, writes, *left),
            Step::Create(name) => self.create(&db, *name),
            Step::Remove(name) => self.remove(&db, *name),
            Step::Quota(name, limit) => self.set_quota(&db, *name, *limit),
            Step::Fill(writes, empties) => self.fill(&db, writes, *empties),
            Step::Get(name, key) => self.get(&db, *name, &key.0),
            Step::Scan(name, range, limit) => self.scan(&db, *name, range, *limit),
            Step::Checkpoint => db
                .checkpoint()
                .map_err(Stop::Error)
                .map(|()| self.settle_all()),
            Step::Fail(failure) => {
                self.arm(*failure);
                Ok(())
            }
            Step::FailOpening(failure) => {
                self.for_opening = Some(*failure);
                Ok(())
            }
            Step::Space(space, seed) => {
                self.set_space(*space, *seed);
                Ok(())
            }
            Step::Close | Step::Cut(_) | Step::Damage(_) | Step::Later(..) => Ok(()),
        };
        self.db = Some(db);
        match result {
            Err(Stop::Error(e)) => {
                let has_stopped = matches!(e, Error::Failed(_));
                self.excuse(e)?;
                // Without a stop, it goes on, and nothing may have changed.
                if has_stopped || self.is_off() {
                    let cut = self.rng.coin();
                    self.restart(cut)?;
                }
            }
            result => result?,
        }
        match step {
            Step::Close => {
                let cut = self.rng.coin();
                self.close(cut)
            }
            Step::Cut(seed) => {
                self.rng = Rng(*seed);
                self.count("power_cut_between_operations");
                self.restart(true)
            }
            Step::Damage(damage) => self.damage(damage),
            Step::Later(later, before, seed) => self.later(*later, before, *seed),
            _ => Ok(()),
        }
    }

    fn close(&mut self, cut: bool) -> Result<(), Stop> {
        let closed = self.db.take().expect("it is open").close();
        match closed {
            Ok(()) => self.settle_all(),
            Err(e) => self.excuse(e)?,
        }
        self.restart(cut)
    }

    fn write(&mut self, db: &Db<Disk>, writes: &[Write], left: usize) -> Result<(), Stop> {
        self.operations += writes.len() as u64 - 1;
        // With the position of its state in `possible`.
        let mut started = Vec::new();
        let mut refused = Vec::new();
        let mut result = Ok(());
        for write in writes {
            let space = match db.namespace(&[write.space]) {
                Ok(space) => space,
                Err(e) => {
                    result = Err(e.into());
                    break;
                }
            };
            if space.is_some() != self.model().contains_key(&write.space) {
                return broken("reads", "a namespace is missing, or came back");
            }
            let Some(space) = space else { continue };
            let (pending, is_large) = match write.value {
                Some(value) => (
                    space.start_put(&write.key.0, &value.bytes()),
                    value.len > MAX_VALUE,
                ),
                None => (space.start_delete(&write.key.0), false),
            };
            // The answer has to wait, but it is already decided.
            let mut is_made = false;
            let pending = pending.map(|pending| pending.map(|()| is_made = true));
            let is_bad_key = !(1..=MAX_KEY).contains(&write.key.0.len());
            let change = |contents: &mut Contents| {
                let held = contents.entry(write.space).or_insert_with(Held::new);
                let keys = &mut held.keys;
                match write.value {
                    Some(value) => keys.insert(write.key.0.clone(), value),
                    None => keys.remove(&write.key.0),
                };
            };
            match pending {
                Err(Error::InvalidKey) if is_bad_key => self.count("refused_key"),
                Err(Error::ValueTooLarge) if is_large && !is_bad_key => {
                    self.count("refused_value");
                }
                Ok(_) if is_bad_key || is_large => {
                    return broken("answers", "it accepted a key or value of the wrong size");
                }
                Ok(pending) if !is_made => {
                    self.may_refuse(write)?;
                    refused.push((self.last_growth(write.space), pending));
                }
                // Nothing to delete, so nothing is written: the answer only tells that
                // the key is durably absent, and nothing about the other writes.
                Ok(pending) if write.value.is_none() && self.value(write).is_none() => {
                    let has_key = |state: &Contents| {
                        let keys = state.get(&write.space);
                        keys.is_some_and(|held| held.keys.contains_key(&write.key.0))
                    };
                    let last = self.possible.iter().rposition(has_key);
                    started.push((last.map_or(0, |at| at + 1), pending));
                }
                Ok(pending) => {
                    self.may_accept(write)?;
                    self.may_have(change);
                    started.push((self.possible.len() - 1, pending));
                }
                // It says that this one had no effect.
                Err(Error::DiskFull) => self.excuse(Error::DiskFull)?,
                Err(e) => {
                    if let Error::Failed(_) = e {
                        self.may_have(change);
                    }
                    result = Err(e.into());
                    break;
                }
            }
        }
        started.truncate(started.len().saturating_sub(left));
        let mut durable = 0;
        // First, so that what they depend on was not waited for.
        for (at, pending) in refused {
            match pending.wait() {
                Err(Error::QuotaExceeded) => {
                    self.refusals += 1;
                    self.count("quota_refused");
                    durable = durable.max(at);
                }
                Ok(()) => return broken("quotas", "a write that was not made is confirmed"),
                Err(e) => {
                    self.settle(durable);
                    return Err(e.into());
                }
            }
        }
        for (at, pending) in started {
            match pending.wait() {
                Ok(()) => durable = durable.max(at),
                Err(e) => {
                    result = Err(e.into());
                    break;
                }
            }
        }
        self.settle(durable);
        result
    }

    /// Whether a quota can refuse this write.
    fn may_refuse(&mut self, write: &Write) -> Result<(), Stop> {
        let held = &self.model()[&write.space];
        let Some(new) = write.value else {
            return broken("quotas", "it refused a delete");
        };
        let Some(limit) = held.limit else {
            return broken("quotas", "it refused a write without a quota");
        };
        let key = &write.key.0;
        let (needed, len) = (large_pages(key, new.len), new.len);
        let old = held
            .keys
            .get(key)
            .map(|old| (large_pages(key, old.len), old.len));
        // An empty namespace has one page.
        let fits = match old {
            // In the same place, or the same pages.
            Some((0, old)) => needed == 0 && len <= old,
            Some((old, _)) => needed > 0 && needed <= old,
            None => held.keys.is_empty() && (needed == 0 || needed < limit),
        };
        if fits {
            return broken(
                "quotas",
                "it refused a write that needs no more than it has",
            );
        }
        if held.keys.is_empty() {
            self.count("quota_refused_in_empty_namespace");
        }
        Ok(())
    }

    fn may_accept(&mut self, write: &Write) -> Result<(), Stop> {
        let held = &self.model()[&write.space];
        let (Some(limit), Some(new)) = (held.limit, write.value) else {
            return Ok(());
        };
        let needed = large_pages(&write.key.0, new.len);
        if held.keys.is_empty() && needed > 0 && needed >= limit {
            return broken("quotas", "it made a write that is over the limit");
        }
        Ok(())
    }

    /// The last state that certainly took pages for this namespace, or gave them back. A
    /// refusal depends on it (D5).
    fn last_growth(&self, name: u8) -> usize {
        let size = |state: &Contents| {
            let held = state.get(&name);
            held.map(|held| (held.keys.len(), held.large_pages()))
        };
        let changed = self.possible.windows(2).rposition(|pair| {
            let (Some(old), Some(new)) = (size(&pair[0]), size(&pair[1])) else {
                return false;
            };
            // One that replaces a value by a smaller one can also need a page.
            new.1 > old.1 || (new.0 < old.0 && new.1 < old.1)
        });
        changed.map_or(0, |at| at + 1)
    }

    fn set_quota(&mut self, db: &Db<Disk>, name: u8, limit: Option<Limit>) -> Result<(), Stop> {
        let (Some(space), Some(held)) = (db.namespace(&[name])?, self.model().get(&name)) else {
            return Ok(());
        };
        let inline = held.keys.iter().map(|(key, value)| match value.len {
            len if large_pages(key, len) > 0 => key.len() + 32,
            len => key.len() + len + 8,
        });
        let needed = 1 + held.large_pages() + inline.sum::<usize>() as u64 / 3000;
        let limit = limit.map(|limit| match limit {
            Limit::Exactly(pages) => pages,
            Limit::Near(more) => needed.saturating_add_signed(more),
        });
        let what = match (held.limit, limit) {
            (_, None) => "quota_taken_away",
            (None, _) => "quota_set",
            _ => "quota_changed",
        };
        let change = |contents: &mut Contents| {
            contents
                .entry(name)
                .and_modify(|held| held.set_limit(limit));
        };
        match space.set_quota(limit) {
            Ok(()) => {
                self.may_have(change);
                self.settle_all();
                self.count(what);
                self.look_at_quota(&space, name).map(drop)
            }
            Err(e) => self.unanswered(e, change),
        }
    }

    /// Pages in use, if it has a quota.
    fn look_at_quota(
        &mut self,
        space: &Namespace<'_, Disk>,
        name: u8,
    ) -> Result<Option<u64>, Stop> {
        let quota = space.quota()?;
        if quota.map(|quota| quota.limit) != self.model()[&name].limit {
            return broken("quotas", format!("the limit is not the one set: {quota:?}"));
        }
        if let Some(quota) = quota {
            self.check_use(name, quota)?;
        }
        Ok(quota.map(|quota| quota.used))
    }

    fn fill(&mut self, db: &Db<Disk>, writes: &[Write], empties: bool) -> Result<(), Stop> {
        let mut last = None;
        for write in writes {
            if self.fill_one(db, write)? {
                last = Some(write);
            }
        }
        let Some(last) = last.filter(|_| empties) else {
            return Ok(());
        };
        let keys: Vec<_> = self.model()[&last.space].keys.keys().cloned().collect();
        for key in keys {
            let delete = Write {
                key: Key(key),
                value: None,
                ..*last
            };
            self.fill_one(db, &delete)?;
        }
        // Whether it fits now is known exactly.
        if !self.fill_one(db, last)? && self.value(last).is_some() {
            self.count("quota_used_again");
        }
        Ok(())
    }

    /// Returns whether it was refused.
    fn fill_one(&mut self, db: &Db<Disk>, write: &Write) -> Result<bool, Stop> {
        let name = write.space;
        let (Some(space), true) = (db.namespace(&[name])?, self.model().contains_key(&name)) else {
            return Ok(false);
        };
        let before = self.look_at_quota(&space, name)?;
        let old = self.value(write);
        let refusals = self.refusals;
        self.write(db, std::slice::from_ref(write), 0)?;
        let after = self.look_at_quota(&space, name)?;
        let is_refused = self.refusals > refusals;
        let (Some(before), Some(after)) = (before, after) else {
            return Ok(is_refused);
        };
        if write.value.is_none() && after > before {
            return broken("quotas", "a delete took pages");
        }
        if is_refused {
            let key = &write.key.0;
            let pages = |value: Option<Value>| value.map_or(0, |v| large_pages(key, v.len));
            let most = (before + pages(write.value) + SPLITS).saturating_sub(pages(old));
            let limit = self.model()[&name].limit;
            if after != before || limit.is_some_and(|limit| most <= limit) {
                let details = format!("refused with {before} of {limit:?}, and then {after}");
                return broken("quotas", details);
            }
            if space.get(key)? != old.map(Value::bytes) {
                return broken("quotas", "a refused write changed the value");
            }
        }
        Ok(is_refused)
    }

    fn create(&mut self, db: &Db<Disk>, name: u8) -> Result<(), Stop> {
        let exists = self.model().contains_key(&name);
        let create = |contents: &mut Contents| _ = contents.insert(name, Held::new());
        match db.create_namespace(&[name]) {
            Ok(_) if !exists => {
                self.may_have(create);
                self.settle_all();
                Ok(())
            }
            Err(Error::NamespaceExists) if exists => {
                self.count("namespace_exists");
                Ok(())
            }
            Ok(_) | Err(Error::NamespaceExists) => {
                broken("answers", "wrong about whether a namespace exists")
            }
            Err(e) => self.unanswered(e, create),
        }
    }

    fn remove(&mut self, db: &Db<Disk>, name: u8) -> Result<(), Stop> {
        let exists = self.model().contains_key(&name);
        let remove = |contents: &mut Contents| _ = contents.remove(&name);
        match db.remove_namespace(&[name]) {
            Ok(existed) if existed == exists => {
                if exists {
                    self.may_have(remove);
                    self.settle_all();
                }
                Ok(())
            }
            Ok(_) => broken("answers", "wrong about whether a namespace existed"),
            Err(e) => self.unanswered(e, remove),
        }
    }

    /// An operation of several parts that failed. If the disk was full, it had no
    /// effect. Otherwise nothing is known, and the next opening tells.
    fn unanswered(&mut self, e: Error, change: impl FnOnce(&mut Contents)) -> Result<(), Stop> {
        if !matches!(e, Error::DiskFull) {
            self.may_have(change);
        }
        // Handled as if the program ended after the error.
        match e {
            Error::Io(e) if self.is_injected() => Err(Error::Failed(e.kind()).into()),
            e => Err(e.into()),
        }
    }

    fn is_injected(&self) -> bool {
        self.is_hurt || self.is_off() || self.disks.0.failures() + self.disks.1.failures() > 0
    }

    fn get(&mut self, db: &Db<Disk>, name: u8, key: &[u8]) -> Result<(), Stop> {
        let space = db.namespace(&[name])?;
        let expected = self.model().get(&name);
        let (Some(space), Some(held)) = (&space, expected) else {
            return match space.is_some() == expected.is_some() {
                true => Ok(()),
                false => broken("reads", "a namespace is missing, or came back"),
            };
        };
        if !(1..=MAX_KEY).contains(&key.len()) {
            return match space.get(key) {
                Err(Error::InvalidKey) => {
                    self.count("refused_key");
                    Ok(())
                }
                _ => broken("answers", "it accepted a key of the wrong size"),
            };
        }
        if space.get(key)? != held.keys.get(key).map(|value| value.bytes()) {
            return broken("reads", "a value is not the one that was written");
        }
        Ok(())
    }

    fn scan(&mut self, db: &Db<Disk>, name: u8, range: &Range, limit: usize) -> Result<(), Stop> {
        let (Some(space), Some(held)) = (db.namespace(&[name])?, self.model().get(&name)) else {
            return Ok(());
        };
        let (start, end) = (range.0.as_ref(), range.1.as_ref());
        let range = (start.map(|key| &key.0[..]), end.map(|key| &key.0[..]));
        let is_long = |bound: Bound<&[u8]>| match bound {
            Bound::Included(key) | Bound::Excluded(key) => key.len() > MAX_KEY,
            Bound::Unbounded => false,
        };
        let scan = match space.range_scan(range.0, range.1, limit, usize::MAX) {
            Err(Error::InvalidKey) if is_long(range.0) || is_long(range.1) => return Ok(()),
            scan => scan?,
        };
        let mut expected = held.keys.iter().filter(|(key, _)| range.contains(&key[..]));
        let is_right = scan.items.len() <= limit
            && scan.items.iter().all(|(key, value)| {
                let expected = expected.next();
                expected.is_some_and(|expected| is_same_item(((key, value), expected)))
            })
            && expected.next().is_some() == scan.more;
        if !is_right {
            return broken("reads", "a scan is not what was written");
        }
        Ok(())
    }

    /// Stops the database, whose files can then be changed. `false` if it could not be
    /// closed.
    fn stop(&mut self, before: &Before) -> Result<bool, Stop> {
        let db = self.db.take().expect("it is open");
        if let Before::Closed = before {
            if let Err(e) = db.close() {
                self.excuse(e)?;
                return Ok(false);
            }
            self.settle_all();
            self.batches = self.batch();
            self.syncs_at_opening = self.disks.1.syncs();
        } else {
            let result = match before {
                Before::CutInCheckpoint(cut) => {
                    self.arm(*cut);
                    db.checkpoint().map_err(Stop::Error)
                }
                Before::CutInWrite(cut, writes) => {
                    self.arm(*cut);
                    self.write(&db, writes, 0)
                }
                Before::Closed | Before::Cut => Ok(()),
            };
            match result {
                Err(Stop::Error(e)) => self.excuse(e)?,
                result => result?,
            }
            self.db = Some(db);
            self.lose_power();
        }
        Ok(true)
    }

    /// Raises a version in the files, which must be refused as they are. Then goes on
    /// with the same files, without that.
    fn later(&mut self, later: Later, before: &Before, seed: u64) -> Result<(), Stop> {
        self.heal();
        self.set_space(Space::Enough, 0);
        self.for_opening = None;
        if !self.stop(before)? {
            return self.restart(false);
        }
        let Some(raised) = later::raise(&self.disks, later, seed) else {
            return self.open();
        };
        self.count(raised.what);
        if !raised.is_refused {
            // It is never read, so it can stay.
            return self.open();
        }
        let mut expected = later::all_contents(&self.disks);
        if let Some((name, end)) = &raised.cut {
            let file = expected[1].iter_mut().find(|file| file.0 == *name);
            file.expect("it is in the log").1.truncate(*end);
        }
        match self.try_open() {
            Err(Error::UnsupportedVersion) => {}
            Err(e) => return broken("versions", format!("{}: {e}", raised.what)),
            Ok(_) => return broken("versions", format!("{}: it opened", raised.what)),
        }
        if later::all_contents(&self.disks) != expected {
            return broken("versions", format!("{}: the files changed", raised.what));
        }
        let disk = match raised.in_log {
            true => &self.disks.1,
            false => &self.disks.0,
        };
        let len = disk.contents(&raised.name).len();
        disk.set_contents(&raised.name, raised.before[..len].to_vec());
        self.open()
    }

    /// Changes bytes of a copy of the files, opens it, and looks at everything. Then
    /// goes on with the files as they were.
    fn damage(&mut self, damage: &Damage) -> Result<(), Stop> {
        self.heal();
        self.set_space(Space::Enough, 0);
        self.for_opening = None;
        self.judge()?;
        if !self.stop(&damage.before)? {
            return self.restart(false);
        }
        let good = self.disks.clone();
        let copy = (good.0.snapshot(), good.1.snapshot());
        copy.0.continue_from(&good.0);
        copy.1.join(&copy.0);
        self.disks = copy;
        self.syncs_at_opening = 0;
        let is_changed = self.change_bytes(damage);
        self.is_hurt = false;
        let result = if is_changed {
            self.look_at_damage()
        } else {
            Ok(())
        };
        good.0.continue_from(&self.disks.0);
        self.disks = good;
        result?;
        self.syncs_at_opening = self.disks.1.syncs();
        self.open()
    }

    fn change_bytes(&mut self, damage: &Damage) -> bool {
        let mut rng = Rng(damage.seed);
        let (disk, name) = match damage.target {
            Target::Data => (&self.disks.0, "data".into()),
            Target::Control => (&self.disks.0, "control".into()),
            Target::Log(from_last) => {
                let mut names = self.disks.1.names();
                names.retain(|name| name.ends_with(".wal"));
                let last = names.len() - 1;
                (&self.disks.1, names[last - from_last.min(last)].clone())
            }
        };
        let bytes = disk.contents(&name);
        if bytes.is_empty() {
            return false;
        }
        let mut offset = rng.below(bytes.len());
        if matches!(damage.target, Target::Log(_)) && rng.coin() {
            offset = bytes.len() - 1 - rng.below(bytes.len().min(16 << 10));
        }
        // Most of a new data file is still empty.
        for _ in 0..20 {
            if bytes[offset] != 0 {
                break;
            }
            offset = rng.below(bytes.len());
        }
        // Within one block, and so within one batch of the log.
        let len = damage.len.unwrap_or(1).min(4096 - offset % 4096);
        let mask = match damage.len {
            None => 1 << rng.below(8),
            Some(_) => 1 + rng.below(255) as u8,
        };
        disk.damage(&name, offset, |byte| byte ^ mask, len);
        true
    }

    fn look_at_damage(&mut self) -> Result<(), Stop> {
        // Opening syncs the log too, but adds no batch.
        let last = self.batch();
        let db = match self.try_open() {
            Ok(db) => db,
            Err(e) if is_damage(&e) => {
                self.count("damage_refused");
                return Ok(());
            }
            Err(e) => return broken("damage", format!("not told as damage: {e}")),
        };
        // Oldest first. Without a warning, only the last one is right. With one, what
        // came in the last batch can be missing.
        let mut allowed = vec![self.model().clone()];
        if db.discarded().is_some() {
            for pair in self.history.windows(2).rev() {
                if pair[1].0 < last {
                    break;
                }
                allowed.insert(0, pair[0].1.clone());
            }
        }
        let seen = Seen::new(&db, &allowed)?;
        let what = match allowed.iter().rposition(|contents| seen.fits(contents)) {
            None => return broken("damage", "wrong or missing data without a warning"),
            Some(at) if at + 1 < allowed.len() => "damage_tail_lost",
            Some(_) if seen.is_told => "damage_told_on_read",
            Some(_) => "damage_harmless",
        };
        self.count(what);
        Ok(())
    }
}

/// What a damaged database answers. Everything that it says is damaged is left out.
struct Seen {
    is_told: bool,
    names: Option<BTreeSet<u8>>,
    spaces: BTreeMap<u8, Option<SeenSpace>>,
}

#[derive(Default)]
struct SeenSpace {
    values: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// From the first key on.
    scanned: BTreeMap<Vec<u8>, Vec<u8>>,
    is_whole: bool,
    /// The limit, if it was told.
    limit: Option<Option<u64>>,
}

impl Seen {
    /// `None` if it is told as damage.
    fn ask<T>(&mut self, answer: Result<T, Stop>) -> Result<Option<T>, Stop> {
        match answer {
            Ok(answer) => Ok(Some(answer)),
            Err(Stop::Error(e)) if is_damage(&e) => {
                self.is_told = true;
                Ok(None)
            }
            Err(Stop::Error(e)) => broken("damage", format!("not told as damage: {e}")),
            Err(Stop::Violation(violation)) => broken("damage", violation.details),
        }
    }

    fn new(db: &Db<Disk>, allowed: &[Contents]) -> Result<Seen, Stop> {
        let mut seen = Seen {
            is_told: false,
            names: None,
            spaces: BTreeMap::new(),
        };
        seen.names = seen.ask(read_names(db))?;
        for name in 0..4 {
            let Some(space) = seen.ask(db.namespace(&[name]).map_err(Stop::Error))? else {
                continue;
            };
            let Some(space) = space else {
                seen.spaces.insert(name, None);
                continue;
            };
            let mut found = SeenSpace::default();
            let keys = allowed.iter().filter_map(|contents| contents.get(&name));
            let keys: BTreeSet<_> = keys.flat_map(|held| held.keys.keys()).collect();
            for key in keys {
                if let Some(value) = seen.ask(space.get(key).map_err(Stop::Error))? {
                    found.values.insert(key.clone(), value);
                }
            }
            let scan = read_space(&space, 5, &mut found.scanned);
            found.is_whole = seen.ask(scan)?.is_some();
            let quota = seen.ask(space.quota().map_err(Stop::Error))?;
            found.limit = quota.map(|quota| quota.map(|quota| quota.limit));
            seen.spaces.insert(name, Some(found));
        }
        seen.ask(db.verify_shared().map_err(Stop::Error))?;
        Ok(seen)
    }

    fn fits(&self, contents: &Contents) -> bool {
        let is_right_name = |names: &BTreeSet<u8>| names.iter().eq(contents.keys());
        self.names.as_ref().is_none_or(is_right_name)
            && self.spaces.iter().all(|(name, found)| {
                let (Some(found), Some(held)) = (found, contents.get(name)) else {
                    return found.is_none() && !contents.contains_key(name);
                };
                let keys = &held.keys;
                let is_right = |(key, value): (&Vec<u8>, &Option<Vec<u8>>)| {
                    *value == keys.get(key).map(|value| value.bytes())
                };
                found.values.iter().all(is_right)
                    && found.limit.is_none_or(|limit| limit == held.limit)
                    && found.scanned.len() <= keys.len()
                    && (!found.is_whole || found.scanned.len() == keys.len())
                    && found.scanned.iter().zip(keys).all(is_same_item)
            })
    }
}
