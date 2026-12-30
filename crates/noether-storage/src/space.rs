//! Free space on the disks of the data and the log.
//!
//! Asking the system can take milliseconds, so a thread does it in the background,
//! and writes use its last answer, minus what was expected since. A write only asks
//! when that answer is too old or would refuse it.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use noether_wal::{Dir, Wal};

use crate::env::Env;
use crate::error::{Result, from_log};
use crate::line::{Line, Waited};
use crate::pager::lock;

/// How often to ask in the background.
pub(crate) const INTERVAL: Duration = Duration::from_millis(100);
/// Other programs also use the disk, so an answer does not last long.
const MAX_AGE: Duration = Duration::from_millis(500);
/// After this long without writes, nobody needs the answer.
const IDLE: Duration = Duration::from_secs(10);

pub(crate) struct Space<D> {
    data: D,
    env: Env,
    /// Only one asks at a time, so that writes can share one answer, and in the order they
    /// came, so that none is passed over. A turn, and the lock inside, come before `state`.
    asking: Line,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Bytes of the writes that are not in the log yet, nor in the data file.
    expected: u64,
    /// Bytes that the data file grew by.
    grown: u64,
    last_write: Option<Instant>,
    /// Bytes left after the expected writes, and when the system was asked.
    last: Option<(u64, Instant)>,
}

/// Space set aside for a write, until this is dropped.
pub(crate) struct Expected<'a> {
    state: &'a Mutex<State>,
    bytes: u64,
}

impl<D: Dir> Space<D> {
    pub fn new(data: D, env: Env) -> Self {
        Space {
            data,
            env,
            asking: Line::default(),
            state: Mutex::default(),
        }
    }

    /// Counts a write before it is made. Drop the result only once it is in the log,
    /// which counts it from there on, or in the file.
    pub fn expect(&self, bytes: u64) -> Expected<'_> {
        let now = self.env.now();
        let mut state = lock(&self.state);
        state.expected += bytes;
        state.last_write = Some(now);
        if let Some((left, _)) = &mut state.last {
            *left = left.saturating_sub(bytes);
        }
        Expected {
            state: &self.state,
            bytes,
        }
    }

    /// Counts what the data file grew by.
    pub fn grew(&self, bytes: u64) {
        lock(&self.state).grown += bytes;
    }

    /// Bytes left after every expected write, by the last answer, if it is recent and at
    /// least `floor`. Never asks.
    pub fn known(&self, floor: u64) -> Option<u64> {
        let (left, asked) = lock(&self.state).last?;
        let is_recent = self.env.now().saturating_duration_since(asked) < MAX_AGE;
        (left >= floor && is_recent).then_some(left)
    }

    /// Bytes left after every expected write, on the fuller of the two disks.
    ///
    /// If this is less than `floor`, this thread asked the system during the call. A
    /// refusal depends on this: whatever came to an end before the call is in the answer.
    pub fn left(&self, floor: u64, wal: &Wal<D>) -> Result<u64> {
        if let Some(left) = self.known(floor) {
            return Ok(left);
        }
        // Only an answer of its own refuses a write, since the others count more than what
        // was really written. One that is enough lets it go on without its turn.
        match self.asking.wait(floor, self.env.now()) {
            Waited::Enough(left) => Ok(left),
            Waited::Turn(_turn) => self.ask(wal),
        }
    }

    /// Asks the system, unless there were no writes lately.
    pub fn refresh(&self, wal: &Wal<D>) {
        let last_write = lock(&self.state).last_write;
        if last_write.is_some_and(|time| self.env.now().saturating_duration_since(time) < IDLE) {
            // Its answers spare other writes from the line, so it does not go to the end.
            let _turn = self.asking.wait_ahead(self.env.now());
            // After an error, the answer gets old, and the next write asks and
            // reports it.
            let _ = self.ask(wal);
        }
    }

    /// The caller has the turn in `asking`, but not `state`, so that writes do not wait.
    fn ask(&self, wal: &Wal<D>) -> Result<u64> {
        let grown = lock(&self.state).grown;
        let written = wal.written();
        let now = self.env.now();
        let free = self
            .data
            .free_space()?
            .min(wal.free_space().map_err(from_log)?);
        let answering = self.asking.answer();
        let mut state = lock(&self.state);
        // What was written meanwhile may be missing from the answer. A write leaves
        // `expected` only after it is counted in one of the others, and `unwritten`
        // only after it is in `written`. So, in this order, none is missed.
        let unwritten = wal.unwritten();
        let meanwhile = (state.grown - grown) + (wal.written() - written);
        let left = free.saturating_sub(state.expected + unwritten + meanwhile);
        state.last = Some((left, now));
        // Before other writes take from it. It already counts all those in line.
        answering.is(left, now);
        Ok(left)
    }
}

impl Drop for Expected<'_> {
    fn drop(&mut self) {
        lock(self.state).expected -= self.bytes;
    }
}
