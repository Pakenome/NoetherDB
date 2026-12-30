//! Write-ahead log of NoetherDB, with CRC32 checksums and batched fsync.
//!
//! It keeps the changes that the storage makes, so that the confirmed ones can be
//! recovered after a crash. It is an internal part of `noether-storage`, which is what
//! programs should use: this interface can change in any version.
//!
//! A record is durable once [`Wal::wait_durable`] returns for its [`Lsn`], or
//! [`Wal::on_durable`] tells so without a waiting thread.
//! Records that arrive while a batch is being synced go together in the next
//! one. The format and the reasons behind it are in `docs/design.md` (D6 to D9).
//!
//! Records hold user data. Nothing in this crate prints or logs their contents.

mod disk;
mod error;
mod format;
mod recovery;
mod wal;

pub use disk::{Dir, LogFile, StdDir, StdFile};
pub use error::{Error, Result};
pub use format::{ALIGNMENT, MAX_RECORD, is_segment};
pub use recovery::{Discarded, check_names};
pub use wal::{Options, Wal};

/// Position of a record in the log. The first record of a database is 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Lsn(pub u64);

impl Lsn {
    /// Position of the first record of a new database.
    pub const FIRST: Lsn = Lsn(1);
}
