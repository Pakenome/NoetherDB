use std::{fmt, io};

/// Result of a storage operation.
pub type Result<T> = std::result::Result<T, Error>;

/// Why a storage operation failed.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The operating system reported a failure. Nothing was acknowledged.
    Io(io::Error),
    /// Another program, or this one, already has the database open.
    InUse,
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
    /// Stored data is damaged or missing.
    #[non_exhaustive]
    Corrupt {
        /// Page with the damage, if it is in one.
        page: Option<u64>,
        /// What is wrong.
        reason: &'static str,
        /// More about it, if the damage is in the log.
        cause: Option<Cause>,
    },
    /// The files were written in a format this version does not know.
    UnsupportedVersion,
    /// The key is empty or larger than [`crate::MAX_KEY`].
    InvalidKey,
    /// The value is larger than [`crate::MAX_VALUE`].
    ValueTooLarge,
    /// The limit of a scan or of a list of namespaces is zero or above
    /// [`crate::MAX_SCAN`].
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
    /// Something that should never happen: a mistake in this crate.
    Internal(Cause),
}

/// What is behind an [`Error`]. It can only be shown, because the parts of the storage
/// that it comes from can change.
#[derive(Debug)]
pub struct Cause(Box<dyn std::error::Error + Send + Sync>);

impl fmt::Display for Cause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl std::error::Error for Cause {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "storage I/O error: {e}"),
            Error::InUse => f.write_str("the database is already open"),
            Error::Failed(kind) => write!(
                f,
                "the database stopped after a disk failure ({kind}); reopen it"
            ),
            Error::DiskFull => f.write_str("too little free space on the disk"),
            Error::QuotaExceeded => f.write_str("the quota of the namespace is used up"),
            Error::Corrupt {
                cause: Some(cause), ..
            } => write!(f, "data corrupted: {cause}"),
            Error::Corrupt {
                page: Some(page),
                reason,
                ..
            } => write!(f, "data corrupted at page {page}: {reason}"),
            Error::Corrupt { reason, .. } => write!(f, "data corrupted: {reason}"),
            Error::UnsupportedVersion => f.write_str("unsupported data format version"),
            Error::InvalidKey => f.write_str("the key is empty or too large"),
            Error::ValueTooLarge => f.write_str("the value is too large"),
            Error::InvalidLimit => {
                f.write_str("the limit of the scan or list is zero or too large")
            }
            Error::InvalidName => f.write_str("the namespace name is empty or too large"),
            Error::NamespaceExists => f.write_str("the namespace already exists"),
            Error::NamespaceRemoved => f.write_str("the namespace was removed"),
            Error::InvalidOption(what) => write!(f, "invalid option: {what}"),
            Error::Internal(cause) => write!(f, "internal storage error: {cause}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            Error::Corrupt { cause, .. } => cause.as_ref().map(|cause| cause as _),
            Error::Internal(cause) => Some(cause),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        Error::Io(e)
    }
}

/// Not a `From`, which would put the errors of the log in the public interface.
pub(crate) fn from_log(e: noether_wal::Error) -> Error {
    use noether_wal::Error as Log;
    let reason = match e {
        Log::Failed(kind) => return Error::Failed(kind),
        Log::Io(e) => return Error::Io(e),
        Log::UnsupportedVersion => return Error::UnsupportedVersion,
        Log::Corrupt { reason, .. } => reason,
        Log::UnexpectedName(_) => "a file of the log has an unexpected name",
        Log::WrongDatabase => "the log belongs to another database",
        e => return Error::Internal(Cause(Box::new(e))),
    };
    Error::Corrupt {
        page: None,
        reason,
        cause: Some(Cause(Box::new(e))),
    }
}

pub(crate) fn corrupt(page: u64, reason: &'static str) -> Error {
    Error::Corrupt {
        page: Some(page),
        reason,
        cause: None,
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use noether_wal::Error as Log;

    use super::*;

    #[test]
    fn errors_of_the_log_keep_their_meaning_and_cause() {
        let full = io::ErrorKind::StorageFull;
        assert!(matches!(from_log(Log::Failed(full)), Error::Failed(kind) if kind == full));
        assert!(matches!(from_log(Log::Io(full.into())), Error::Io(e) if e.kind() == full));
        let version = from_log(Log::UnsupportedVersion);
        assert!(matches!(version, Error::UnsupportedVersion));
        let damage = from_log(Log::Corrupt {
            segment: 7,
            offset: 4096,
            reason: "segment is missing",
        });
        let reason = "segment is missing";
        assert!(matches!(damage, Error::Corrupt { page: None, reason: r, .. } if r == reason));
        // Where it is, for whoever has to look at the files.
        for text in [damage.to_string(), damage.source().unwrap().to_string()] {
            assert!(text.contains("segment 7, offset 4096: segment is missing"));
        }
        let other = from_log(Log::WrongDatabase);
        assert!(matches!(other, Error::Corrupt { page: None, .. }));
        let renamed = from_log(Log::UnexpectedName("1 (1).wal".into()));
        assert!(matches!(renamed, Error::Corrupt { page: None, .. }));
        assert!(renamed.to_string().contains(r#""1 (1).wal""#));
        let internal = from_log(Log::InvalidRecordSize(0));
        assert!(matches!(internal, Error::Internal(_)));
        let cause = internal.source().unwrap().to_string();
        assert!(cause.contains("record size") && internal.to_string().contains(&cause));
    }
}
