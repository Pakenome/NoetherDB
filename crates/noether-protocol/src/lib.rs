//! Messages between the clients and the server of NoetherDB, as bytes. Nothing here does
//! I/O.
//!
//! Every frame has this header, with integers in little-endian order:
//!
//! | Bytes | Field |
//! | --- | --- |
//! | 4 | Length of the rest of the frame |
//! | 1 | Version, [`VERSION`] |
//! | 1 | Kind of request or response |
//! | 8 | Request identifier, chosen by the client. Zero is not allowed |
//!
//! The rest depends on the kind. Each message has exactly one valid encoding, and
//! extra bytes are an error. The place of the length and of the version never
//! changes, so that any version can refuse another.
//!
//! The rules of a conversation are in D11 of `docs/design.md`: a client waits for the
//! answer to its login before sending anything else, and does not repeat the
//! identifier of a request that is still without an answer. Answers may come in any
//! order.
//!
//! To read a frame, pass its first 4 bytes to [`frame_len`], which refuses a length
//! above the limit before any memory is reserved for it.
//!
//! Messages carry keys, values and passwords. Their `Debug` shows only sizes, and
//! errors never include contents.

use std::fmt;
use std::ops::Bound;

/// Version of the protocol.
pub const VERSION: u8 = 1;
/// Largest frame accepted before the login, with its length field.
pub const MAX_FRAME_BEFORE_LOGIN: usize = 4 << 10;
/// Largest frame of all, with its length field.
pub const MAX_FRAME: usize = 128 << 10;
/// Bytes of the length field.
pub const LEN: usize = 4;
/// Largest namespace name, in bytes. It cannot be empty.
pub const MAX_NAME: usize = 255;
/// Largest key, in bytes. It cannot be empty.
pub const MAX_KEY: usize = 512;
/// Largest value, in bytes.
pub const MAX_VALUE: usize = 64 << 10;
/// Largest number of items that a scan can ask for.
pub const MAX_SCAN: usize = 1000;
/// Largest user name, in bytes. It cannot be empty.
pub const MAX_USER: usize = 64;
/// Largest password, in bytes. It cannot be empty.
pub const MAX_PASSWORD: usize = 1024;
/// Keys and values that fit in the answer to a scan, in bytes, however many items
/// they are split into. It is more than the largest key and value together.
pub const MAX_SCAN_BYTES: usize = MAX_FRAME - LEN - HEADER - 3 - MAX_SCAN * (2 + 4);

/// Version, kind and identifier.
const HEADER: usize = 1 + 1 + 8;

const LOGIN: u8 = 1;
const GET: u8 = 2;
const PUT: u8 = 3;
const DELETE: u8 = 4;
const SCAN: u8 = 5;

const DONE: u8 = 1;
const VALUE: u8 = 2;
const NOT_FOUND: u8 = 3;
const ITEMS: u8 = 4;
const ERROR: u8 = 5;

/// What a client asks for. It borrows from the frame.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Request<'a> {
    /// Identifies the user of the connection.
    Login {
        /// Name of the user, without control characters.
        user: &'a str,
        /// Password, as typed.
        password: &'a str,
    },
    /// Reads a value.
    Get {
        /// Namespace of the key.
        namespace: &'a [u8],
        /// Key to read.
        key: &'a [u8],
    },
    /// Inserts or replaces a value.
    Put {
        /// Namespace of the key.
        namespace: &'a [u8],
        /// Key to write.
        key: &'a [u8],
        /// New value.
        value: &'a [u8],
    },
    /// Removes a key. The answer does not tell whether it existed.
    Delete {
        /// Namespace of the key.
        namespace: &'a [u8],
        /// Key to remove.
        key: &'a [u8],
    },
    /// Reads a range, in key order.
    Scan {
        /// Namespace of the keys.
        namespace: &'a [u8],
        /// Where the range starts.
        start: Bound<&'a [u8]>,
        /// Where the range ends.
        end: Bound<&'a [u8]>,
        /// Largest number of items to return.
        limit: u32,
    },
}

/// What the server answers. It borrows from the frame.
#[derive(Clone, PartialEq, Eq)]
pub enum Response<'a> {
    /// The login was accepted, or the write is durable.
    Done,
    /// The value of the key.
    Value(&'a [u8]),
    /// The key does not exist.
    NotFound,
    /// Part of a range.
    Items {
        /// Keys and values, in key order.
        items: Vec<(&'a [u8], &'a [u8])>,
        /// There may be more items. To continue, start after the last key.
        more: bool,
    },
    /// The request was refused or failed.
    Error(ErrorCode),
    /// The same, with a code that this version of the client does not know.
    UnknownError(u8),
}

macro_rules! error_codes {
    ($($(#[$doc:meta])+ $name:ident = $code:literal, $text:literal;)+) => {
        /// Why a request was refused.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        #[non_exhaustive]
        #[repr(u8)]
        pub enum ErrorCode { $($(#[$doc])+ $name = $code,)+ }

        impl ErrorCode {
            /// Every code.
            pub const ALL: &[ErrorCode] = &[$(ErrorCode::$name),+];

            fn from_byte(byte: u8) -> Option<Self> {
                match byte { $($code => Some(ErrorCode::$name),)+ _ => None }
            }
        }

        impl fmt::Display for ErrorCode {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(match self { $(ErrorCode::$name => $text,)+ })
            }
        }
    };
}

error_codes! {
    /// The frame does not follow the protocol. The connection is closed.
    Malformed = 1, "the message does not follow the protocol";
    /// The frame is above the limit. The connection is closed.
    FrameTooLarge = 2, "the message is too large";
    /// The server does not know this version. The connection is closed.
    UnsupportedVersion = 3, "unsupported protocol version";
    /// The server does not know this kind of request.
    UnknownRequest = 4, "unknown request";
    /// The key is empty or too large.
    InvalidKey = 5, "the key is empty or too large";
    /// The value is too large.
    ValueTooLarge = 6, "the value is too large";
    /// The scan limit is zero or too large.
    InvalidLimit = 7, "the scan limit is zero or too large";
    /// The connection has not logged in yet.
    LoginRequired = 8, "login required";
    /// Wrong user or password. It does not tell which one.
    LoginFailed = 9, "wrong user or password";
    /// The namespace does not exist, or the user has no permission on it. It does
    /// not tell which one.
    NoAccess = 10, "the namespace does not exist or there is no permission";
    /// The server has too much to do. The request had no effect.
    Busy = 11, "the server is busy";
    /// There is too little free space on the disk. The write had no effect.
    DiskFull = 12, "too little free space on the disk";
    /// The server failed. A write may or may not have taken effect.
    Internal = 13, "internal server error";
    /// The write needs more space than the quota of the namespace has left. It had no
    /// effect. Reading and removing still work.
    QuotaExceeded = 14, "the quota of the namespace is used up";
}

impl std::error::Error for ErrorCode {}

impl ErrorCode {
    /// The two sides no longer agree on where frames begin or what they mean, so
    /// the connection cannot go on.
    pub fn closes_connection(self) -> bool {
        matches!(
            self,
            ErrorCode::Malformed | ErrorCode::FrameTooLarge | ErrorCode::UnsupportedVersion
        )
    }
}

/// A frame that was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused {
    /// Request to answer, or zero if it is not known.
    pub id: u64,
    /// Why it was refused.
    pub code: ErrorCode,
}

/// The limit of [`frame_len`], for whoever skips it.
fn check_size(frame: &[u8]) -> Result<(), ErrorCode> {
    match frame.len() <= MAX_FRAME - LEN {
        true => Ok(()),
        false => Err(ErrorCode::FrameTooLarge),
    }
}

/// Checks the length field, and returns how many bytes of the frame come after it.
///
/// `max` is the largest whole frame: [`MAX_FRAME_BEFORE_LOGIN`] or [`MAX_FRAME`].
pub fn frame_len(field: [u8; LEN], max: usize) -> Result<usize, ErrorCode> {
    let len = u32::from_le_bytes(field) as usize;
    if len > max - LEN {
        Err(ErrorCode::FrameTooLarge)
    } else if len == 0 {
        Err(ErrorCode::Malformed)
    } else {
        Ok(len)
    }
}

impl<'a> Request<'a> {
    /// Reads a request from a frame, without its length field.
    pub fn decode(frame: &'a [u8]) -> Result<(u64, Self), Refused> {
        let (id, kind, mut body) = header(frame)?;
        Self::body(kind, &mut body)
            .map_err(|code| Refused { id, code })
            .map(|r| (id, r))
    }

    fn body(kind: u8, body: &mut Reader<'a>) -> Result<Self, ErrorCode> {
        // The whole body is read before any limit is checked, so that a frame that
        // makes no sense is never taken for one that is just over a limit.
        let request = match kind {
            LOGIN => {
                let (user, password) = (body.short()?, body.medium()?);
                body.finish()?;
                let text = |bytes| str::from_utf8(bytes).map_err(|_| ErrorCode::LoginFailed);
                Request::Login {
                    user: text(user)?,
                    password: text(password)?,
                }
            }
            GET => Request::Get {
                namespace: body.short()?,
                key: body.medium()?,
            },
            PUT => Request::Put {
                namespace: body.short()?,
                key: body.medium()?,
                value: body.long()?,
            },
            DELETE => Request::Delete {
                namespace: body.short()?,
                key: body.medium()?,
            },
            SCAN => Request::Scan {
                namespace: body.short()?,
                start: body.bound()?,
                end: body.bound()?,
                limit: u32::from_le_bytes(body.array()?),
            },
            _ => return Err(ErrorCode::UnknownRequest),
        };
        body.finish()?;
        request.check()?;
        Ok(request)
    }

    /// Checks the limits, as [`Request::encode`] and [`Request::decode`] do.
    pub fn check(&self) -> Result<(), ErrorCode> {
        let within = |bytes: &[u8], max, code| match bytes.len() {
            len if len == 0 || len > max => Err(code),
            _ => Ok(()),
        };
        let key = |key| within(key, MAX_KEY, ErrorCode::InvalidKey);
        // No namespace has such a name, so the answer is the same as for any other
        // that does not exist.
        let name = |name| within(name, MAX_NAME, ErrorCode::NoAccess);
        match *self {
            Request::Login { user, password } => {
                within(user.as_bytes(), MAX_USER, ErrorCode::LoginFailed)?;
                // A line break in a name could forge lines in a log.
                if user.chars().any(char::is_control) {
                    return Err(ErrorCode::LoginFailed);
                }
                within(password.as_bytes(), MAX_PASSWORD, ErrorCode::LoginFailed)
            }
            Request::Get { namespace, key: k } | Request::Delete { namespace, key: k } => {
                name(namespace)?;
                key(k)
            }
            Request::Put {
                namespace,
                key: k,
                value,
            } => {
                name(namespace)?;
                key(k)?;
                if value.len() > MAX_VALUE {
                    return Err(ErrorCode::ValueTooLarge);
                }
                Ok(())
            }
            Request::Scan {
                namespace,
                start,
                end,
                limit,
            } => {
                name(namespace)?;
                for bound in [start, end] {
                    if let Bound::Included(k) | Bound::Excluded(k) = bound {
                        key(k)?;
                    }
                }
                if limit == 0 || limit as usize > MAX_SCAN {
                    return Err(ErrorCode::InvalidLimit);
                }
                Ok(())
            }
        }
    }

    /// Adds the whole frame to `out`. If the request breaks a limit, `out` stays as
    /// it was.
    ///
    /// A login needs its own buffer, to be wiped after it is sent: when a buffer
    /// grows, the password stays behind in the memory it used before. This function
    /// reserves the space first, so it never leaves such a copy.
    ///
    /// # Panics
    ///
    /// If `id` is zero.
    pub fn encode(&self, id: u64, out: &mut Vec<u8>) -> Result<(), ErrorCode> {
        assert_ne!(id, 0, "zero is not a request identifier");
        self.check()?;
        if let Request::Login { user, password } = self {
            out.reserve(LEN + HEADER + 1 + user.len() + 2 + password.len());
        }
        let kind = match self {
            Request::Login { .. } => LOGIN,
            Request::Get { .. } => GET,
            Request::Put { .. } => PUT,
            Request::Delete { .. } => DELETE,
            Request::Scan { .. } => SCAN,
        };
        frame(out, kind, id, |out| match *self {
            Request::Login { user, password } => {
                put_short(out, user.as_bytes());
                put_medium(out, password.as_bytes());
            }
            Request::Get { namespace, key } | Request::Delete { namespace, key } => {
                put_short(out, namespace);
                put_medium(out, key);
            }
            Request::Put {
                namespace,
                key,
                value,
            } => {
                put_short(out, namespace);
                put_medium(out, key);
                put_long(out, value);
            }
            Request::Scan {
                namespace,
                start,
                end,
                limit,
            } => {
                put_short(out, namespace);
                put_bound(out, start);
                put_bound(out, end);
                out.extend(limit.to_le_bytes());
            }
        })
    }
}

impl<'a> Response<'a> {
    /// Reads a response from a frame, without its length field.
    ///
    /// The identifier is zero if the server could not tell which request it
    /// answers. That only comes with an error that closes the connection.
    pub fn decode(frame: &'a [u8]) -> Result<(u64, Self), ErrorCode> {
        check_size(frame)?;
        let mut body = Reader(frame);
        let (kind, id) = body.header()?;
        let response = match kind {
            DONE => Response::Done,
            VALUE => Response::Value(body.long()?),
            NOT_FOUND => Response::NotFound,
            ITEMS => {
                let count = u16::from_le_bytes(body.array()?) as usize;
                let more = match body.byte()? {
                    0 => false,
                    1 => true,
                    _ => return Err(ErrorCode::Malformed),
                };
                // Without items, there is no key to continue from.
                if count > MAX_SCAN || (more && count == 0) {
                    return Err(ErrorCode::Malformed);
                }
                let mut items = Vec::with_capacity(count);
                for _ in 0..count {
                    items.push((body.medium()?, body.long()?));
                }
                Response::Items { items, more }
            }
            ERROR => {
                let byte = body.byte()?;
                match ErrorCode::from_byte(byte) {
                    Some(code) => Response::Error(code),
                    None => Response::UnknownError(byte),
                }
            }
            _ => return Err(ErrorCode::Malformed),
        };
        body.finish()?;
        if !response.is_valid() || (id == 0 && !response.closes_connection()) {
            return Err(ErrorCode::Malformed);
        }
        Ok((id, response))
    }

    fn closes_connection(&self) -> bool {
        matches!(self, Response::Error(code) if code.closes_connection())
    }

    fn is_valid(&self) -> bool {
        match self {
            Response::Value(value) => value.len() <= MAX_VALUE,
            Response::UnknownError(byte) => *byte != 0 && ErrorCode::from_byte(*byte).is_none(),
            Response::Items { items, more } => {
                items.len() <= MAX_SCAN
                    && !(*more && items.is_empty())
                    && items.iter().all(|(key, value)| {
                        (1..=MAX_KEY).contains(&key.len()) && value.len() <= MAX_VALUE
                    })
            }
            _ => true,
        }
    }

    /// Adds the whole frame to `out`. If the response breaks a limit, `out` stays as
    /// it was, and the error is [`ErrorCode::Internal`]. That does not happen with
    /// what the storage returns, if scans ask for up to [`MAX_SCAN_BYTES`].
    ///
    /// # Panics
    ///
    /// If `id` is zero, except in an error that closes the connection.
    pub fn encode(&self, id: u64, out: &mut Vec<u8>) -> Result<(), ErrorCode> {
        assert!(
            id != 0 || self.closes_connection(),
            "zero is not a request identifier"
        );
        if !self.is_valid() {
            return Err(ErrorCode::Internal);
        }
        let kind = match self {
            Response::Done => DONE,
            Response::Value(_) => VALUE,
            Response::NotFound => NOT_FOUND,
            Response::Items { .. } => ITEMS,
            Response::Error(_) | Response::UnknownError(_) => ERROR,
        };
        // The exact size, because a buffer that grows can take up twice as much.
        out.reserve_exact(match self {
            Response::Value(value) => LEN + HEADER + 4 + value.len(),
            Response::Items { items, .. } => {
                let sizes = items.iter().map(|(k, v)| 2 + k.len() + 4 + v.len());
                LEN + HEADER + 3 + sizes.sum::<usize>()
            }
            _ => LEN + HEADER + 1,
        });
        frame(out, kind, id, |out| match self {
            Response::Done | Response::NotFound => {}
            Response::Value(value) => put_long(out, value),
            Response::Items { items, more } => {
                out.extend((items.len() as u16).to_le_bytes());
                out.push(u8::from(*more));
                for (key, value) in items {
                    put_medium(out, key);
                    put_long(out, value);
                }
            }
            Response::Error(code) => out.push(*code as u8),
            Response::UnknownError(byte) => out.push(*byte),
        })
        .map_err(|_| ErrorCode::Internal)
    }
}

/// Shows only sizes, so that user data does not end up in a log.
impl fmt::Debug for Request<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Request::Login { .. } => f.write_str("Login"),
            Request::Get { key, .. } => write!(f, "Get({}-byte key)", key.len()),
            Request::Put { key, value, .. } => {
                write!(f, "Put({}-byte key, {}-byte value)", key.len(), value.len())
            }
            Request::Delete { key, .. } => write!(f, "Delete({}-byte key)", key.len()),
            Request::Scan { limit, .. } => write!(f, "Scan(up to {limit} items)"),
        }
    }
}

/// Shows only sizes, so that user data does not end up in a log.
impl fmt::Debug for Response<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Response::Done => f.write_str("Done"),
            Response::Value(value) => write!(f, "Value({} bytes)", value.len()),
            Response::NotFound => f.write_str("NotFound"),
            Response::Items { items, more } => {
                write!(f, "Items({} items, more: {more})", items.len())
            }
            Response::Error(code) => write!(f, "Error({code:?})"),
            Response::UnknownError(byte) => write!(f, "UnknownError({byte})"),
        }
    }
}

fn header(frame: &[u8]) -> Result<(u64, u8, Reader<'_>), Refused> {
    let refused = |code| Refused { id: 0, code };
    check_size(frame).map_err(refused)?;
    let mut body = Reader(frame);
    let (kind, id) = body.header().map_err(refused)?;
    if id == 0 {
        let code = ErrorCode::Malformed;
        return Err(Refused { id, code });
    }
    Ok((id, kind, body))
}

/// What is left to read. Every method fails if there are too few bytes.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn header(&mut self) -> Result<(u8, u64), ErrorCode> {
        // Before anything else, because the rest may be different in other versions.
        if self.byte()? != VERSION {
            return Err(ErrorCode::UnsupportedVersion);
        }
        Ok((self.byte()?, u64::from_le_bytes(self.array()?)))
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], ErrorCode> {
        let (taken, rest) = self.0.split_at_checked(len).ok_or(ErrorCode::Malformed)?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], ErrorCode> {
        let (taken, rest) = self.0.split_first_chunk().ok_or(ErrorCode::Malformed)?;
        self.0 = rest;
        Ok(*taken)
    }

    fn byte(&mut self) -> Result<u8, ErrorCode> {
        self.array().map(|[byte]| byte)
    }

    fn short(&mut self) -> Result<&'a [u8], ErrorCode> {
        let len = self.byte()?;
        self.take(len.into())
    }

    fn medium(&mut self) -> Result<&'a [u8], ErrorCode> {
        let len = u16::from_le_bytes(self.array()?);
        self.take(len.into())
    }

    fn long(&mut self) -> Result<&'a [u8], ErrorCode> {
        let len = u32::from_le_bytes(self.array()?);
        self.take(len as usize)
    }

    fn bound(&mut self) -> Result<Bound<&'a [u8]>, ErrorCode> {
        match self.byte()? {
            0 => Ok(Bound::Unbounded),
            1 => Ok(Bound::Included(self.medium()?)),
            2 => Ok(Bound::Excluded(self.medium()?)),
            _ => Err(ErrorCode::Malformed),
        }
    }

    fn finish(&self) -> Result<(), ErrorCode> {
        match self.0 {
            [] => Ok(()),
            _ => Err(ErrorCode::Malformed),
        }
    }
}

fn frame(
    out: &mut Vec<u8>,
    kind: u8,
    id: u64,
    body: impl FnOnce(&mut Vec<u8>),
) -> Result<(), ErrorCode> {
    let start = out.len();
    out.extend([0; LEN]);
    out.extend([VERSION, kind]);
    out.extend(id.to_le_bytes());
    body(out);
    let len = out.len() - start;
    if len > MAX_FRAME {
        out.truncate(start);
        return Err(ErrorCode::FrameTooLarge);
    }
    out[start..start + LEN].copy_from_slice(&((len - LEN) as u32).to_le_bytes());
    Ok(())
}

// The limits checked before keep every length within its field.

fn put_short(out: &mut Vec<u8>, bytes: &[u8]) {
    out.push(bytes.len() as u8);
    out.extend(bytes);
}

fn put_medium(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u16).to_le_bytes());
    out.extend(bytes);
}

fn put_long(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend((bytes.len() as u32).to_le_bytes());
    out.extend(bytes);
}

fn put_bound(out: &mut Vec<u8>, bound: Bound<&[u8]>) {
    match bound {
        Bound::Unbounded => out.push(0),
        Bound::Included(key) => {
            out.push(1);
            put_medium(out, key);
        }
        Bound::Excluded(key) => {
            out.push(2);
            put_medium(out, key);
        }
    }
}

const _: () = {
    assert!(MAX_SCAN_BYTES >= MAX_KEY + MAX_VALUE);
    assert!(MAX_NAME <= u8::MAX as usize);
    assert!(MAX_USER <= u8::MAX as usize);
    assert!(MAX_KEY <= u16::MAX as usize);
    assert!(MAX_PASSWORD <= u16::MAX as usize);
    assert!(MAX_SCAN <= u16::MAX as usize);
    assert!(LEN + HEADER + 1 + MAX_USER + 2 + MAX_PASSWORD <= MAX_FRAME_BEFORE_LOGIN);
};
