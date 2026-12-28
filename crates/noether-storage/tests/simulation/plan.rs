//! What happens in a round. All of it is known before it starts, so that steps can be
//! taken out to find which ones matter.

use std::fmt;
use std::ops::Bound;

use noether_storage::{MAX_KEY, MAX_VALUE};

use crate::common::Rng;

pub const MIB: u64 = 1 << 20;
pub const RESERVE: u64 = 64 * MIB;

/// A value, by its length and by what tells it apart from the others.
#[derive(Clone, Copy, Debug)]
pub struct Value {
    pub tag: u32,
    pub len: usize,
}

impl Value {
    pub fn bytes(self) -> Vec<u8> {
        let tag = self.tag.to_le_bytes();
        let byte = |at: usize| tag[at % 4] ^ (at / 4) as u8;
        (0..self.len).map(byte).collect()
    }
}

/// Its bytes are all the same, but maybe the first.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key(pub Vec<u8>);

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (first, last) = (self.0.first(), self.0.last());
        let (first, last) = (first.unwrap_or(&0), last.unwrap_or(&0));
        write!(f, "Key({first} {last} x{})", self.0.len())
    }
}

#[derive(Clone, Debug)]
pub struct Write {
    pub space: u8,
    pub key: Key,
    /// Without one, the key is deleted.
    pub value: Option<Value>,
}

/// Bounds of a scan, by name and key.
pub type Range = (Bound<Key>, Bound<Key>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Which {
    Data,
    Log,
}

#[derive(Clone, Copy, Debug)]
pub enum Failure {
    /// Each one happens after this many operations of that kind.
    Read(Which, usize),
    Write(Which, usize),
    Sync(Which, usize),
    CutAtWrite(usize),
    CutAtSync(usize),
}

#[derive(Clone, Copy, Debug)]
pub enum Space {
    Enough,
    Fixed(u64),
    /// Between the two, another one each time.
    Changing(u64, u64),
}

#[derive(Clone, Copy, Debug)]
pub enum Target {
    Data,
    Control,
    /// Counted from the last segment.
    Log(usize),
}

/// How the database stopped before its files change.
#[derive(Clone, Debug)]
pub enum Before {
    Closed,
    Cut,
    /// The power went out in a checkpoint, so that some pages are newer than the redo
    /// point.
    CutInCheckpoint(Failure),
    /// The power went out in one of these, so that the log can have an incomplete end.
    CutInWrite(Failure, Vec<Write>),
}

#[derive(Clone, Debug)]
pub struct Damage {
    pub target: Target,
    /// Chooses the place.
    pub seed: u64,
    /// One changed bit, or this many bytes of something else.
    pub len: Option<usize>,
    pub before: Before,
}

/// What a later version of the format has changed.
#[derive(Clone, Copy, Debug)]
pub enum Later {
    Control,
    Batch,
    Record,
}

/// Limit of a quota, in pages.
#[derive(Clone, Copy, Debug)]
pub enum Limit {
    Exactly(u64),
    /// This many more, or fewer, than the namespace needs.
    Near(i64),
}

#[derive(Clone, Debug)]
pub enum Step {
    Create(u8),
    Remove(u8),
    /// Sets or changes the quota of a namespace, or takes it away.
    Quota(u8, Option<Limit>),
    /// One write at a time, looking at the quota after each one. In the end, it can
    /// delete everything, and write once more.
    Fill(Vec<Write>, bool),
    /// All of them start before any is waited for. The last ones may not be waited for.
    Write(Vec<Write>, usize),
    Get(u8, Key),
    Scan(u8, Range, usize),
    Checkpoint,
    Close,
    /// The power goes out between two operations.
    Cut(u64),
    /// Something of the disk will fail.
    Fail(Failure),
    /// The same, but during the next opening.
    FailOpening(Failure),
    Space(Space, u64),
    Damage(Damage),
    /// A file has a later version for a while. The number chooses the place.
    Later(Later, Before, u64),
}

#[derive(Clone, Debug)]
pub struct Params {
    pub cache_pages: usize,
    pub max_log_size: u64,
    pub max_write_delay_ms: u64,
    /// Every how many steps everything is read and compared.
    pub judge_every: usize,
    pub spaces: usize,
    pub keys: usize,
    /// How large the values are: from 0, almost all small, to 2.
    pub sizes: usize,
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub seed: u64,
    pub params: Params,
    pub steps: Vec<Step>,
}

impl Plan {
    pub fn new(seed: u64) -> Plan {
        // Seeds next to each other must not give the same numbers later on.
        let mut rng = Rng(Rng(seed).next());
        let params = Params {
            cache_pages: 256 + rng.below(3) * 200,
            max_log_size: MIB + rng.below(3) as u64 * MIB / 2,
            max_write_delay_ms: [1, 100, 60_000][rng.below(3)],
            // In some rounds less often, so that not everything is always in the cache
            // and durable.
            judge_every: [1, 1, 1, 7][rng.below(4)],
            spaces: 1 + rng.below(3),
            keys: [8, 30, 90][rng.below(3)],
            sizes: rng.below(3),
        };
        // Of every hundred steps. Some rounds have no failures at all.
        let failures = [0, 6, 12, 25][rng.below(4)];
        let count = 20 + rng.below(80);
        let mut maker = Maker {
            rng,
            params,
            tag: 0,
        };
        let mut steps: Vec<_> = (0..maker.params.spaces as u8).map(Step::Create).collect();
        if maker.rng.below(8) == 0 {
            let failure = maker.failure(6);
            steps.insert(0, Step::FailOpening(failure));
        }
        for _ in 0..count {
            let step = if maker.rng.below(100) < failures {
                maker.disaster()
            } else {
                maker.step()
            };
            steps.push(step);
        }
        // With numbers of its own, so that the other steps do not depend on it.
        maker.rng = Rng(Rng(!seed).next());
        for _ in 0..[0, 0, 1, 3][maker.rng.below(4)] {
            let at = maker.params.spaces + 1 + maker.rng.below(count);
            let step = maker.later();
            steps.insert(at.min(steps.len()), step);
        }
        // The same here.
        maker.rng = Rng(Rng(seed ^ QUOTAS).next());
        for _ in 0..[0, 0, 1, 2][maker.rng.below(4)] {
            let at = maker.params.spaces + 1 + maker.rng.below(count);
            let at = at.min(steps.len());
            steps.splice(at..at, maker.quotas());
        }
        Plan {
            seed,
            params: maker.params,
            steps,
        }
    }
}

/// Tells its random numbers apart.
const QUOTAS: u64 = 0x7175_6f74_6173;

struct Maker {
    rng: Rng,
    params: Params,
    tag: u32,
}

impl Maker {
    fn space(&mut self) -> u8 {
        self.rng.below(self.params.spaces) as u8
    }

    fn key(&mut self) -> Key {
        let n = self.rng.below(self.params.keys);
        // The length depends on the key, so that they repeat.
        let len = match n % 10 {
            0 => MAX_KEY,
            1 => 400,
            2 => 2,
            _ => 2 + n % 60,
        };
        let mut key = vec![(n % 7) as u8, n as u8];
        key.resize(len, n as u8);
        match self.rng.below(60) {
            0 => key = vec![1; MAX_KEY + 1],
            1 => key.clear(),
            _ => {}
        }
        Key(key)
    }

    fn value(&mut self) -> Value {
        self.tag += 1;
        let len = match (self.rng.below(12), self.params.sizes) {
            (0, _) => MAX_VALUE,
            (1, _) => [0, 1, MAX_VALUE + 1][self.rng.below(3)],
            (2..=4, 1) | (2..=9, 2) => self.rng.below(MAX_VALUE),
            (2..=6, _) => self.rng.below(4000),
            _ => self.rng.below(300),
        };
        Value { tag: self.tag, len }
    }

    fn write(&mut self) -> Write {
        Write {
            space: self.space(),
            key: self.key(),
            value: (self.rng.below(4) > 0).then(|| self.value()),
        }
    }

    fn bound(&mut self) -> Bound<Key> {
        match self.rng.below(3) {
            0 => Bound::Unbounded,
            1 => Bound::Included(self.key()),
            _ => Bound::Excluded(self.key()),
        }
    }

    fn step(&mut self) -> Step {
        match self.rng.below(40) {
            0 => Step::Create(self.space()),
            1 => Step::Remove(self.space()),
            2 => Step::Checkpoint,
            3 => Step::Close,
            4..=7 => Step::Get(self.space(), self.key()),
            8..=11 => {
                let range = (self.bound(), self.bound());
                Step::Scan(self.space(), range, 1 + self.rng.below(40))
            }
            12..=25 => Step::Write(vec![self.write()], 0),
            _ => {
                let count = 2 + self.rng.below(30);
                let writes = (0..count).map(|_| self.write()).collect();
                let left = [0, 0, 1, 5][self.rng.below(4)];
                Step::Write(writes, left)
            }
        }
    }

    fn failure(&mut self, most: usize) -> Failure {
        let after = self.rng.below(most);
        let which = [Which::Data, Which::Log][self.rng.below(2)];
        match self.rng.below(6) {
            0 => Failure::Read(which, after),
            1 => Failure::Write(which, after),
            2 => Failure::Sync(which, after),
            3 | 4 => Failure::CutAtWrite(after),
            _ => Failure::CutAtSync(after),
        }
    }

    fn free(&mut self) -> u64 {
        let quarter = RESERVE / 4;
        let limit = [0, quarter, 2 * quarter, 4 * quarter][self.rng.below(4)];
        (limit + self.rng.below(6 * MIB as usize) as u64).saturating_sub(3 * MIB)
    }

    fn disaster(&mut self) -> Step {
        match self.rng.below(12) {
            0..=2 => Step::Cut(self.rng.next()),
            3..=5 => {
                let most = [3, 15, 80][self.rng.below(3)];
                Step::Fail(self.failure(most))
            }
            6 => {
                let most = [6, 30][self.rng.below(2)];
                Step::FailOpening(self.failure(most))
            }
            7..=8 => {
                let (one, other) = (self.free(), self.free());
                let space = match self.rng.below(4) {
                    0 => Space::Enough,
                    1 => Space::Fixed(one),
                    _ => Space::Changing(one.min(other), one.max(other)),
                };
                Step::Space(space, self.rng.next())
            }
            _ => {
                let target = match self.rng.below(8) {
                    0 | 1 => Target::Control,
                    2 | 3 => Target::Data,
                    // Mostly near the end, where the rules are the hardest.
                    _ => Target::Log([0, 0, 0, 1, 5][self.rng.below(5)]),
                };
                let len = (self.rng.below(2) == 0).then(|| 1 + self.rng.below(512));
                Step::Damage(Damage {
                    target,
                    seed: self.rng.next(),
                    len,
                    before: self.before(),
                })
            }
        }
    }

    fn before(&mut self) -> Before {
        match self.rng.below(4) {
            0 | 1 => Before::Closed,
            2 => Before::Cut,
            // Mostly when the pages are durable and the redo point is not.
            _ => Before::CutInCheckpoint(match self.rng.below(3) {
                0 => Failure::CutAtWrite(self.rng.below(12)),
                _ => Failure::CutAtSync(1),
            }),
        }
    }

    fn limit(&mut self) -> Limit {
        match self.rng.below(4) {
            0 => Limit::Exactly(self.rng.below(40) as u64),
            _ => Limit::Near(self.rng.below(40) as i64 - 10),
        }
    }

    /// Writes to one namespace, large enough to use up a quota.
    fn filling(&mut self, space: u8) -> Vec<Write> {
        let mut writes = Vec::new();
        for _ in 0..3 + self.rng.below(20) {
            let len = match self.rng.below(8) {
                0 => MAX_VALUE,
                1 | 2 => self.rng.below(300),
                3 => 900 + self.rng.below(150),
                _ => self.rng.below(16_000),
            };
            self.tag += 1;
            let tag = self.tag;
            let key = self.key();
            let value = (self.rng.below(5) > 0).then_some(Value { tag, len });
            writes.push(Write { space, key, value });
        }
        writes
    }

    /// A namespace gets a quota, and several things happen to it.
    fn quotas(&mut self) -> Vec<Step> {
        let space = self.space();
        let mut steps = vec![Step::Create(space), Step::Quota(space, Some(self.limit()))];
        for _ in 0..2 + self.rng.below(7) {
            if self.rng.below(4) == 0 {
                let after = self.rng.below(8);
                steps.push(Step::Fail(match self.rng.below(5) {
                    0 | 1 => Failure::CutAtWrite(after),
                    2 | 3 => Failure::CutAtSync(after),
                    _ => self.failure(8),
                }));
            }
            match self.rng.below(16) {
                0..=4 => {
                    let writes = self.filling(space);
                    steps.push(Step::Fill(writes, self.rng.below(3) == 0));
                }
                5..=8 => {
                    let left = [0, 1, 5][self.rng.below(3)];
                    steps.push(Step::Write(self.filling(space), left));
                }
                9..=11 => steps.push(Step::Quota(space, Some(self.limit()))),
                12 => steps.push(Step::Quota(space, None)),
                13 => steps.push(Step::Close),
                14 => steps.push(Step::Cut(self.rng.next())),
                _ => steps.extend([Step::Remove(space), Step::Create(space)]),
            }
        }
        steps
    }

    fn later(&mut self) -> Step {
        let later = [Later::Control, Later::Batch, Later::Record][self.rng.below(3)];
        // Batches more often, since the incomplete ones are the rarest.
        let most = if let Later::Batch = later { 8 } else { 2 };
        let before = match self.rng.below(most) {
            0 => self.before(),
            _ => {
                let cut = match self.rng.coin() {
                    true => Failure::CutAtWrite(self.rng.below(2)),
                    false => Failure::CutAtSync(0),
                };
                let count = 1 + self.rng.below(30);
                Before::CutInWrite(cut, (0..count).map(|_| self.write()).collect())
            }
        };
        Step::Later(later, before, self.rng.next())
    }
}
