use std::{fmt, io};

/// Result of a storage operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a storage operation failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The operating system reported a failure. Nothing was acknowledged.
    Io(io::Error),
    /// A write or sync failed. The database accepts nothing until it is reopened.
    ///
    /// A write that ends with this error may or may not appear after reopening.
    Failed(io::ErrorKind),
    /// There is too little free space on the disk for this write, which had no
    /// effect. Reads still work, and so do writes once there is space again.
    DiskFull,
    /// The write needs more pages than the quota of the namespace has left, and had no
    /// effect. Reads and deletes still work.
    QuotaExceeded,
    /// The log refused an operation.
    Log(noether_wal::Error),
    /// Stored data is damaged or missing.
    Corrupt {
        /// Page with the damage, if it is in one.
        page: Option<u64>,
        /// What is wrong.
        reason: &'static str,
    },
    /// The files were written in a format this version does not know.
    UnsupportedVersion,
    /// The key is empty or larger than [`crate::MAX_KEY`].
    InvalidKey,
    /// The value is larger than [`crate::MAX_VALUE`].
    ValueTooLarge,
    /// The scan limit is zero or above [`crate::MAX_SCAN`].
    InvalidLimit,
    /// The name is empty or larger than [`crate::MAX_NAME`].
    InvalidName,
    /// There is already a namespace with this name.
    NamespaceExists,
    /// The namespace was removed after this reference to it was obtained. There may be
    /// a new one with the same name.
    NamespaceRemoved,
    /// The option value is not allowed.
    InvalidOption(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "storage I/O error: {e}"),
            Error::Failed(kind) => write!(
                f,
                "the database stopped after a disk failure ({kind}); reopen it"
            ),
            Error::DiskFull => f.write_str("too little free space on the disk"),
            Error::QuotaExceeded => f.write_str("the quota of the namespace is used up"),
            Error::Log(e) => e.fmt(f),
            Error::Corrupt {
                page: Some(page),
                reason,
            } => write!(f, "data corrupted at page {page}: {reason}"),
            Error::Corrupt { page: None, reason } => write!(f, "data corrupted: {reason}"),
            Error::UnsupportedVersion => f.write_str("unsupported data format version"),
            Error::InvalidKey => f.write_str("the key is empty or too large"),
            Error::ValueTooLarge => f.write_str("the value is too large"),
            Error::InvalidLimit => f.write_str("the scan limit is zero or too large"),
            Error::InvalidName => f.write_str("the namespace name is empty or too large"),
            Error::NamespaceExists => f.write_str("the namespace already exists"),
            Error::NamespaceRemoved => f.write_str("the namespace was removed"),
            Error::InvalidOption(what) => write!(f, "invalid option: {what}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Log(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<noether_wal::Error> for Error {
    fn from(e: noether_wal::Error) -> Self {
        match e {
            noether_wal::Error::Failed(kind) => Error::Failed(kind),
            noether_wal::Error::Io(e) => Error::Io(e),
            e => Error::Log(e),
        }
    }
}

pub(crate) fn corrupt(page: u64, reason: &'static str) -> Error {
    Error::Corrupt {
        page: Some(page),
        reason,
    }
}
