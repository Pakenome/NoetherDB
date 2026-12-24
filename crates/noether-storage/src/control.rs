//! Control file: identity of the database and where recovery starts.
//!
//! It has two 4 KiB slots, written in turns, so that a torn write never destroys
//! the previous state.
//!
//! ```text
//! 0  magic "NTRCTL"     24  redo point
//! 6  version            32  turn, higher in the newer slot
//! 8  database           40  1 if closed cleanly, else 0
//!                       44  CRC32 of the bytes before
//! ```

use noether_wal::LogFile;

use crate::error::{Error, Result};
use crate::page::PAGE_SIZE;

const MAGIC: &[u8; 6] = b"NTRCTL";
const VERSION: u16 = 1;
const LEN: usize = 48;

#[derive(Clone, Copy)]
pub(crate) struct State {
    pub database: [u8; 16],
    pub redo: u64,
    pub clean: bool,
    turn: u64,
}

impl State {
    pub fn new(database: [u8; 16]) -> Self {
        State {
            database,
            redo: 1,
            clean: false,
            turn: 0,
        }
    }

    fn encode(&self) -> Vec<u8> {
        let mut b = vec![0; PAGE_SIZE];
        b[0..6].copy_from_slice(MAGIC);
        b[6..8].copy_from_slice(&VERSION.to_le_bytes());
        b[8..24].copy_from_slice(&self.database);
        b[24..32].copy_from_slice(&self.redo.to_le_bytes());
        b[32..40].copy_from_slice(&self.turn.to_le_bytes());
        b[40] = self.clean.into();
        let crc = crc32fast::hash(&b[..44]);
        b[44..48].copy_from_slice(&crc.to_le_bytes());
        b
    }

    fn decode(b: &[u8; LEN]) -> Result<Option<Self>> {
        let u64_at = |at: usize| u64::from_le_bytes(std::array::from_fn(|i| b[at + i]));
        if &b[0..6] != MAGIC || crc32fast::hash(&b[..44]).to_le_bytes() != b[44..48] {
            return Ok(None);
        }
        if b[6..8] != VERSION.to_le_bytes() {
            return Err(Error::UnsupportedVersion);
        }
        Ok(Some(State {
            database: std::array::from_fn(|i| b[8 + i]),
            redo: u64_at(24),
            turn: u64_at(32),
            clean: b[40] == 1,
        }))
    }

    /// Tag that ties the data file to this database, without revealing its
    /// identifier.
    pub fn tag(&self) -> u32 {
        crc32fast::hash(&self.database)
    }

    /// Records that the database is open.
    pub fn start(&mut self, file: &impl LogFile) -> std::io::Result<()> {
        // After a failed sync, what was read may be only in the system's cache. It
        // has to be durable before the other slot, the last good one, is replaced.
        self.write(file)?;
        self.save(file, self.redo, false)
    }

    /// Writes the next state durably. An error leaves it unknown which one is there.
    pub fn save(&mut self, file: &impl LogFile, redo: u64, clean: bool) -> std::io::Result<()> {
        self.turn += 1;
        self.redo = redo;
        self.clean = clean;
        self.write(file)
    }

    fn write(&self, file: &impl LogFile) -> std::io::Result<()> {
        file.write_all_at(&self.encode(), self.turn % 2 * PAGE_SIZE as u64)?;
        file.sync()
    }
}

/// Newest valid state, or `None` if there is none.
pub(crate) fn load(file: &impl LogFile) -> Result<Option<State>> {
    let size = file.size()?;
    let mut newest: Option<State> = None;
    for slot in 0..2 {
        let offset = slot * PAGE_SIZE as u64;
        if size < offset + LEN as u64 {
            continue;
        }
        let mut b = [0; LEN];
        file.read_exact_at(&mut b, offset)?;
        if let Some(state) = State::decode(&b)?
            && newest.is_none_or(|n| n.turn < state.turn)
        {
            newest = Some(state);
        }
    }
    Ok(newest)
}
