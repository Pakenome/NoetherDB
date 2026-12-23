//! Free space on the disks of the data and the log.
//!
//! Asking the system on every write would be wasteful, so the last answer is
//! reused for a moment, minus what was expected since. It is asked again before
//! refusing anything.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use shannon_wal::{Dir, Wal};

use crate::error::Result;
use crate::pager::lock;

/// Other programs also use the disk, so an answer does not last long.
const MAX_AGE: Duration = Duration::from_millis(100);

pub(crate) struct Space<D> {
    data: D,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Bytes of the writes in progress. The system may not know about them yet.
    expected: u64,
    /// Bytes left after those writes, and when the system was asked.
    last: Option<(u64, Instant)>,
}

/// Space set aside for a write, until this is dropped.
pub(crate) struct Expected<'a> {
    state: &'a Mutex<State>,
    bytes: u64,
}

impl<D: Dir> Space<D> {
    pub fn new(data: D) -> Self {
        Space {
            data,
            state: Mutex::default(),
        }
    }

    /// Counts a write before it is made. Drop the result only once it is on disk.
    pub fn expect(&self, bytes: u64) -> Expected<'_> {
        let mut state = lock(&self.state);
        state.expected += bytes;
        if let Some((left, _)) = &mut state.last {
            *left = left.saturating_sub(bytes);
        }
        Expected {
            state: &self.state,
            bytes,
        }
    }

    /// Bytes left after every expected write, on the fuller of the two disks. If
    /// this is less than `floor`, the answer is recent.
    pub fn left(&self, floor: u64, wal: &Wal<D>) -> Result<u64> {
        let mut state = lock(&self.state);
        if let Some((left, asked)) = state.last
            && left >= floor
            && asked.elapsed() < MAX_AGE
        {
            return Ok(left);
        }
        let now = Instant::now();
        let free = self.data.free_space()?.min(wal.free_space()?);
        let left = free.saturating_sub(state.expected);
        state.last = Some((left, now));
        Ok(left)
    }
}

impl Drop for Expected<'_> {
    fn drop(&mut self) {
        lock(self.state).expected -= self.bytes;
    }
}
