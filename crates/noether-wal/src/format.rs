//! On-disk format. All integers are little-endian.
//!
//! Batch, always starting at a multiple of [`ALIGNMENT`]:
//!
//! | offset | size | field |
//! | --- | --- | --- |
//! | 0 | 6 | magic |
//! | 6 | 2 | format version |
//! | 8 | 16 | database id |
//! | 24 | 8 | segment |
//! | 32 | 8 | sequence |
//! | 40 | 8 | LSN of the first record |
//! | 48 | 4 | payload length |
//! | 52 | 4 | number of records |
//! | 56 | 4 | zero |
//! | 60 | 4 | CRC32 of bytes 0 to 60 and the payload |
//! | 64 | | payload: for each record, a 4-byte length and its bytes |
//!
//! Bytes 0 to 24 are the same in every version, so that any of them can tell a batch of
//! another one from an interrupted write. Changing them would make older versions cut
//! acknowledged data.

use std::io;

use crate::{Error, LogFile, Result};

/// Every batch starts at a multiple of this many bytes.
pub const ALIGNMENT: u64 = 4096;
/// Largest record accepted, in bytes.
pub const MAX_RECORD: usize = 1 << 20;

pub(crate) const HEADER: usize = 64;
/// Start of the header that is the same in every version.
pub(crate) const FIXED: usize = 24;
pub(crate) const RECORD_PREFIX: usize = 4;
/// Largest payload of a batch. Recovery rejects anything above it before allocating.
pub(crate) const MAX_PAYLOAD: usize = 4 << 20;

const MAGIC: &[u8; 6] = b"NTRWAL";
const VERSION: u16 = 1;
const SUFFIX: &str = ".wal";

#[derive(Clone, Copy, Debug)]
pub(crate) struct Header {
    pub segment: u64,
    pub sequence: u64,
    pub first_lsn: u64,
    pub records: u32,
}

pub(crate) struct Batch {
    pub header: Header,
    pub payload: Vec<u8>,
}

impl Batch {
    /// Bytes the batch takes on disk, padding included.
    pub fn disk_len(&self) -> u64 {
        padded(HEADER + self.payload.len())
    }

    pub fn next_lsn(&self) -> u64 {
        // `read_batch` checked that this fits.
        self.header.first_lsn + u64::from(self.header.records)
    }

    pub fn records(&self) -> impl Iterator<Item = (u64, &[u8])> {
        // `parse` checked the structure, so the splits cannot go out of bounds.
        let mut rest = &self.payload[..];
        (self.header.first_lsn..self.next_lsn()).map(move |lsn| {
            let (record, tail) = split_record(rest).unwrap_or_default();
            rest = tail;
            (lsn, record)
        })
    }
}

pub(crate) enum Parsed {
    Valid(Batch),
    /// Intact, but written by another database. Only reported at offset 0.
    Foreign,
    /// Header of a format version this code does not know. Its batch may be incomplete.
    OtherVersion,
    /// Intact, but the position after its last record does not fit in a number.
    LsnTooLarge,
    Invalid,
}

/// What is after the damaged end of a segment.
pub(crate) enum Later {
    Nothing,
    /// Header of a later batch, even if that one is damaged.
    Batch,
    /// Header of a format version this code does not know.
    OtherVersion,
}

/// Header at `offset`, with zeros after the end of the file. `None` if there is not
/// even its fixed part.
fn read_header(file: &impl LogFile, size: u64, offset: u64) -> io::Result<Option<[u8; HEADER]>> {
    let len = size.saturating_sub(offset).min(HEADER as u64) as usize;
    let mut h = [0; HEADER];
    if len < FIXED {
        return Ok(None);
    }
    file.read_exact_at(&mut h[..len], offset)?;
    Ok(Some(h))
}

fn is_other_version(h: &[u8; HEADER]) -> bool {
    &h[..6] == MAGIC && h[6..8] != VERSION.to_le_bytes()
}

fn is_of(h: &[u8; HEADER], database: &[u8; 16]) -> bool {
    &h[8..FIXED] == database
}

fn padded(len: usize) -> u64 {
    (len as u64).next_multiple_of(ALIGNMENT)
}

/// Fills the header and padding of `buf`, whose payload starts at [`HEADER`].
pub(crate) fn seal(buf: &mut Vec<u8>, database: &[u8; 16], header: Header) {
    let payload_len = (buf.len() - HEADER) as u32;
    let h = &mut buf[..HEADER];
    h[0..6].copy_from_slice(MAGIC);
    h[6..8].copy_from_slice(&VERSION.to_le_bytes());
    h[8..24].copy_from_slice(database);
    h[24..32].copy_from_slice(&header.segment.to_le_bytes());
    h[32..40].copy_from_slice(&header.sequence.to_le_bytes());
    h[40..48].copy_from_slice(&header.first_lsn.to_le_bytes());
    h[48..52].copy_from_slice(&payload_len.to_le_bytes());
    h[52..56].copy_from_slice(&header.records.to_le_bytes());
    h[56..60].fill(0);
    let crc = checksum(&buf[..60], &buf[HEADER..]);
    buf[60..64].copy_from_slice(&crc.to_le_bytes());
    buf.resize(padded(buf.len()) as usize, 0);
}

/// Reads the batch at `offset` of a file with `size` bytes.
///
/// I/O errors are returned as such: they say nothing about the contents.
pub(crate) fn read_batch(
    file: &impl LogFile,
    size: u64,
    offset: u64,
    database: &[u8; 16],
) -> io::Result<Parsed> {
    let available = size.saturating_sub(offset);
    let Some(h) = read_header(file, size, offset)? else {
        return Ok(Parsed::Invalid);
    };
    let ours = is_of(&h, database);
    if &h[..6] != MAGIC || (!ours && offset > 0) {
        // Only offset 0 is sure to be a header. Elsewhere this can be user data,
        // which must not make recovery read a payload for every block, nor refuse
        // the log because of a version.
        return Ok(Parsed::Invalid);
    }
    if is_other_version(&h) {
        return Ok(Parsed::OtherVersion);
    }
    if available < HEADER as u64 {
        return Ok(Parsed::Invalid);
    }
    let payload_len = u32_at(&h, 48) as usize;
    if payload_len > MAX_PAYLOAD || padded(HEADER + payload_len) > available {
        return Ok(Parsed::Invalid);
    }
    let mut payload = vec![0; payload_len];
    file.read_exact_at(&mut payload, offset + HEADER as u64)?;
    if checksum(&h[..60], &payload) != u32_at(&h, 60) {
        return Ok(Parsed::Invalid);
    }
    if !ours {
        return Ok(Parsed::Foreign);
    }
    let batch = Batch {
        header: Header {
            segment: u64_at(&h, 24),
            sequence: u64_at(&h, 32),
            first_lsn: u64_at(&h, 40),
            records: u32_at(&h, 52),
        },
        payload,
    };
    let Header {
        first_lsn, records, ..
    } = batch.header;
    Ok(if !well_formed(&batch) {
        Parsed::Invalid
    } else if first_lsn.checked_add(records.into()).is_none() {
        Parsed::LsnTooLarge
    } else {
        Parsed::Valid(batch)
    })
}

/// Whether the damaged end of a file is more than one interrupted write.
///
/// Only one batch is written at a time, so nothing can follow an unfinished one.
pub(crate) fn exceeds_one_batch(
    file: &impl LogFile,
    size: u64,
    offset: u64,
    database: &[u8; 16],
    sequence: Option<u64>,
) -> io::Result<bool> {
    let available = size - offset;
    if available > padded(HEADER + MAX_PAYLOAD) {
        return Ok(true);
    }
    if available < HEADER as u64 {
        return Ok(false);
    }
    let mut h = [0; HEADER];
    file.read_exact_at(&mut h, offset)?;
    let is_header = &h[0..6] == MAGIC
        && &h[8..24] == database
        && sequence.is_none_or(|sequence| u64_at(&h, 32) == sequence);
    Ok(is_header && padded(HEADER + u32_at(&h, 48) as usize) < available)
}

/// Looks at `offset` for a header of this segment, later than `sequence`, or of another
/// version, where only the fixed part means something.
///
/// The database identifier is secret, so user data cannot imitate one.
pub(crate) fn find_later(
    file: &impl LogFile,
    size: u64,
    offset: u64,
    database: &[u8; 16],
    segment: u64,
    sequence: Option<u64>,
) -> io::Result<Later> {
    let Some(h) = read_header(file, size, offset)? else {
        return Ok(Later::Nothing);
    };
    Ok(if !is_of(&h, database) {
        Later::Nothing
    } else if is_other_version(&h) {
        Later::OtherVersion
    } else if u64_at(&h, 24) == segment && u64_at(&h, 32) > sequence.unwrap_or(0) {
        Later::Batch
    } else {
        Later::Nothing
    })
}

fn well_formed(batch: &Batch) -> bool {
    let Header {
        first_lsn, records, ..
    } = batch.header;
    if first_lsn == 0 || records == 0 {
        return false;
    }
    let mut rest = &batch.payload[..];
    for _ in 0..records {
        match split_record(rest) {
            Some((_, tail)) => rest = tail,
            None => return false,
        }
    }
    rest.is_empty()
}

fn split_record(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, rest) = bytes.split_first_chunk::<RECORD_PREFIX>()?;
    let len = u32::from_le_bytes(*len) as usize;
    if len == 0 || len > MAX_RECORD {
        return None;
    }
    rest.split_at_checked(len)
}

fn checksum(header: &[u8], payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(header);
    hasher.update(payload);
    hasher.finalize()
}

fn u32_at(b: &[u8; HEADER], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

fn u64_at(b: &[u8; HEADER], at: usize) -> u64 {
    u64::from(u32_at(b, at)) | u64::from(u32_at(b, at + 4)) << 32
}

pub(crate) fn segment_name(number: u64) -> String {
    format!("{number:016x}{SUFFIX}")
}

/// Whether a file in the directory of the log is a segment, by its name.
///
/// Fails if the name ends with `.wal`, also in uppercase, as some systems take both for
/// the same, but the log never gives it. The file can be a segment that was renamed.
///
/// The exception is the name of a segment after `._`. On disks such as exFAT, macOS can
/// keep in a file with that name what the disk has no place for. It is not a segment.
pub fn is_segment(name: &str) -> Result<bool> {
    let is_of_macos = || {
        let name = name.strip_prefix("._");
        name.is_some_and(|name| segment_number(name).is_some())
    };
    if segment_number(name).is_some() {
        Ok(true)
    } else if !name.to_ascii_lowercase().ends_with(SUFFIX) || is_of_macos() {
        Ok(false)
    } else {
        Err(Error::UnexpectedName(name.into()))
    }
}

pub(crate) fn segment_number(name: &str) -> Option<u64> {
    let number = u64::from_str_radix(name.strip_suffix(SUFFIX)?, 16).ok()?;
    (number > 0 && segment_name(number) == name).then_some(number)
}
