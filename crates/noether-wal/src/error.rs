use std::{fmt, io};

use crate::Lsn;

/// Result of a log operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a log operation failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The operating system reported a failure outside the commit path.
    Io(io::Error),
    /// A write or sync failed. The log accepts nothing else until it is reopened.
    Failed(io::ErrorKind),
    /// Acknowledged data is damaged or missing. Nothing was changed on disk.
    Corrupt {
        /// Segment where the damage starts.
        segment: u64,
        /// Offset in the segment where the damage starts.
        offset: u64,
        /// What is wrong.
        reason: &'static str,
    },
    /// The log belongs to another database. Nothing was changed on disk.
    WrongDatabase,
    /// A file of the directory ends with `.wal`, but the log never gives it this name. It
    /// can be a segment that was renamed. Nothing was changed on disk.
    UnexpectedName(String),
    /// The log has a batch in a format this version does not know. Nothing was changed
    /// on disk.
    UnsupportedVersion,
    /// The record is empty or larger than [`crate::MAX_RECORD`].
    InvalidRecordSize(usize),
    /// The position was never assigned to a record.
    UnknownLsn(Lsn),
    /// The option value is not allowed.
    InvalidOption(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "log I/O error: {e}"),
            Error::Failed(kind) => {
                write!(
                    f,
                    "the log stopped after a disk failure ({kind}); reopen it"
                )
            }
            Error::Corrupt {
                segment,
                offset,
                reason,
            } => write!(
                f,
                "log corrupted at segment {segment}, offset {offset}: {reason}"
            ),
            Error::WrongDatabase => f.write_str("the log belongs to another database"),
            // The name can have any character, so it is escaped.
            Error::UnexpectedName(name) => write!(
                f,
                "the log does not give names like {name:?}, and this file can have confirmed \
                 data; was it renamed or copied?"
            ),
            Error::UnsupportedVersion => f.write_str("unsupported log format version"),
            Error::InvalidRecordSize(n) => write!(f, "invalid record size: {n} bytes"),
            Error::UnknownLsn(lsn) => write!(f, "position {} does not exist", lsn.0),
            Error::InvalidOption(what) => write!(f, "invalid option: {what}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}
