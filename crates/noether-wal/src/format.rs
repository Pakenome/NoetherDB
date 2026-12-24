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

use std::io;

use crate::LogFile;

/// Every batch starts at a multiple of this many bytes.
pub const ALIGNMENT: u64 = 4096;
/// Largest record accepted, in bytes.
pub const MAX_RECORD: usize = 1 << 20;

pub(crate) const HEADER: usize = 64;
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
    /// Header of a format version this code does not know.
    OtherVersion,
    Invalid,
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
    if available < HEADER as u64 {
        return Ok(Parsed::Invalid);
    }
    let mut h = [0; HEADER];
    file.read_exact_at(&mut h, offset)?;
    if &h[0..6] != MAGIC {
        return Ok(Parsed::Invalid);
    }
    if h[6..8] != VERSION.to_le_bytes() {
        return Ok(Parsed::OtherVersion);
    }
    let ours = &h[8..24] == database;
    if !ours && offset > 0 {
        // Only offset 0 is sure to be a header. Elsewhere this can be user data,
        // which must not make recovery read a payload for every block.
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
    Ok(if well_formed(&batch) {
        Parsed::Valid(batch)
    } else {
        Parsed::Invalid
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

/// Whether a header of this segment, later than `sequence`, is at `offset`, even
/// if its batch is damaged.
///
/// The database identifier is secret, so user data cannot imitate one.
pub(crate) fn has_later_header(
    file: &impl LogFile,
    offset: u64,
    database: &[u8; 16],
    segment: u64,
    sequence: Option<u64>,
) -> io::Result<bool> {
    let mut h = [0; HEADER];
    file.read_exact_at(&mut h, offset)?;
    Ok(
        &h[8..24] == database
            && u64_at(&h, 24) == segment
            && u64_at(&h, 32) > sequence.unwrap_or(0),
    )
}

fn well_formed(batch: &Batch) -> bool {
    let Header {
        first_lsn, records, ..
    } = batch.header;
    if first_lsn == 0 || records == 0 || first_lsn.checked_add(records.into()).is_none() {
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

pub(crate) fn segment_number(name: &str) -> Option<u64> {
    let number = u64::from_str_radix(name.strip_suffix(SUFFIX)?, 16).ok()?;
    (number > 0 && segment_name(number) == name).then_some(number)
}
