use std::fmt;
use std::io::ErrorKind;

use noether_protocol::ErrorCode;

/// Why a request failed. It never has names, keys, values or passwords.
///
/// For a write, only [`Error::UnknownOutcome`] leaves in doubt whether it was made. All the
/// others mean that it had no effect.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The address is not of this computer. Nothing was sent.
    NotLoopback,
    /// Connecting failed.
    Io(ErrorKind),
    /// The request is over a limit, and was not sent.
    Invalid(ErrorCode),
    /// The server refused the request, or could not do it.
    Refused(ErrorCode),
    /// The same, with a code that this version of the client does not know.
    RefusedWithUnknownCode(u8),
    /// The deadline ended.
    Timeout,
    /// The connection is closed.
    Disconnected,
    /// The server closed the connection, for this reason.
    Closed(ErrorCode),
    /// The server sent something that does not follow the protocol, or does not answer what
    /// was asked. The connection is closed.
    Protocol,
    /// The write may or may not have been made, or may still be made. The reason is inside.
    ///
    /// Repeating the same write is safe only if the key does not change again while the first
    /// one can still be made. A late one undoes a newer change, even a confirmed one, without
    /// any warning. A busy server is enough for that, and there is no known limit for how
    /// long it takes. Neither closing the connection nor reading the key first avoids it.
    UnknownOutcome(Box<Error>),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::NotLoopback => f.write_str("the address is not of this computer"),
            Error::Io(kind) => write!(f, "could not connect: {kind}"),
            Error::Invalid(code) => write!(f, "invalid request: {code}"),
            Error::Refused(code) => write!(f, "the server refused: {code}"),
            Error::RefusedWithUnknownCode(code) => {
                write!(f, "the server refused with the unknown code {code}")
            }
            Error::Timeout => f.write_str("the deadline ended"),
            Error::Disconnected => f.write_str("the connection is closed"),
            Error::Closed(code) => write!(f, "the server closed the connection: {code}"),
            Error::Protocol => f.write_str("the server did not follow the protocol"),
            Error::UnknownOutcome(cause) => {
                write!(f, "the write may or may not have been made: {cause}")
            }
        }
    }
}

// The reason is already in the text, so `source` does not repeat it.
impl std::error::Error for Error {}
