use crate::format::{
    self, ALIGNMENT, Later, Parsed, exceeds_one_batch, find_later, looks_like_segment, read_batch,
    segment_name, segment_number,
};
use crate::{Dir, Error, LogFile, Lsn, Result};

/// End of the log that was cut off when it was opened.
///
/// This is normal after a crash in the middle of a write. It can also be damage
/// to the last acknowledged batch, which looks the same, so it should be logged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Discarded {
    /// Segment where the cut was made.
    pub segment: u64,
    /// Offset of the cut in that segment.
    pub offset: u64,
    /// Bytes removed.
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Segment {
    pub number: u64,
    /// LSN of the first record, or `None` while the segment is empty.
    pub first_lsn: Option<u64>,
    pub size: u64,
}

pub(crate) struct Recovered<F> {
    pub segments: Vec<Segment>,
    pub active: F,
    pub next_sequence: u64,
    pub next_lsn: u64,
    pub discarded: Option<Discarded>,
}

struct Scan {
    segments: Vec<Segment>,
    /// Sequence and LSN the next batch must have, once one was seen.
    next: Option<(u64, u64)>,
    /// Offset of the last valid batch, in the last segment that has one.
    last_batch: Option<(u64, u64)>,
    /// Index of the segment and offset where the valid part ends early.
    broken: Option<(usize, u64)>,
}

/// Checks the whole log, cuts an incomplete tail and gets it ready for writes.
///
/// Changes the disk only after everything was checked.
pub(crate) fn recover<D: Dir>(
    dir: &D,
    database: &[u8; 16],
    redo: Lsn,
) -> Result<Recovered<D::File>> {
    let numbers = segment_numbers(dir)?;

    let mut scan = scan(dir, database, &numbers)?;
    check_redo(&scan, redo)?;

    let mut discarded = None;
    if let Some((index, offset)) = scan.broken {
        let last_number = *numbers.last().unwrap_or(&0);
        let segment = scan.segments[index];
        ensure_interrupted_write(dir, database, &scan, last_number, segment, offset)?;
        discarded = Some(cut(dir, &mut scan.segments[index], offset)?);
    }

    let active = match scan.segments.last() {
        Some(last) => dir.open(&segment_name(last.number))?,
        None => {
            scan.segments.push(Segment {
                number: 1,
                first_lsn: None,
                size: 0,
            });
            dir.create(&segment_name(1))?
        }
    };
    if let (Some((number, offset)), Some(last)) = (scan.last_batch, scan.segments.last())
        && number == last.number
    {
        // The last batch may have been read from the system's cache after a failed
        // sync, which leaves it marked as clean. Writing the same bytes again makes
        // the sync below cover it.
        let mut batch = vec![0; (last.size - offset) as usize];
        active.read_exact_at(&mut batch, offset)?;
        active.write_all_at(&batch, offset)?;
    }
    active.sync()?;
    dir.sync()?;

    let (next_sequence, next_lsn) = scan.next.unwrap_or((1, Lsn::FIRST.0));
    Ok(Recovered {
        segments: scan.segments,
        active,
        next_sequence,
        next_lsn,
        discarded,
    })
}

/// Refuses a file that ends with `.wal` and has a name that the log never gives, as
/// [`crate::Wal::open`] does. It only looks, so it can come before anything is changed.
pub fn check_names<D: Dir>(dir: &D) -> Result<()> {
    segment_numbers(dir).map(drop)
}

/// Numbers of the segments, in order.
///
/// Refuses a file that seems to be a segment and has another name. Without it, the log
/// could look whole, or even new, while it lacks acknowledged data.
fn segment_numbers<D: Dir>(dir: &D) -> Result<Vec<u64>> {
    let mut names = dir.list()?;
    names.retain(|name| looks_like_segment(name));
    // In the order of the names, so that the error is always the same.
    names.sort_unstable();
    let number = |name: String| segment_number(&name).ok_or(Error::UnexpectedName(name));
    names.into_iter().map(number).collect()
}

fn scan<D: Dir>(dir: &D, database: &[u8; 16], numbers: &[u64]) -> Result<Scan> {
    let mut scan = Scan {
        segments: Vec::with_capacity(numbers.len()),
        next: None,
        last_batch: None,
        broken: None,
    };
    for (index, &number) in numbers.iter().enumerate() {
        if index > 0 && number != numbers[index - 1] + 1 {
            return Err(corrupt(numbers[index - 1] + 1, 0, "segment is missing"));
        }
        let file = dir.open(&segment_name(number))?;
        let size = file.size()?;
        let mut segment = Segment {
            number,
            first_lsn: None,
            size,
        };
        let mut offset = 0;
        while offset < size {
            let batch = match read_batch(&file, size, offset, database)? {
                Parsed::Valid(batch) => batch,
                Parsed::Foreign => return Err(Error::WrongDatabase),
                Parsed::OtherVersion => return Err(Error::UnsupportedVersion),
                // An interrupted write would not have the right checksum.
                Parsed::LsnTooLarge => {
                    return Err(corrupt(number, offset, "position is too large"));
                }
                Parsed::Invalid => {
                    scan.segments.push(segment);
                    scan.broken = Some((index, offset));
                    return Ok(scan);
                }
            };
            let header = batch.header;
            let expected = scan.next.unwrap_or((header.sequence, header.first_lsn));
            if header.segment != number || (header.sequence, header.first_lsn) != expected {
                return Err(corrupt(number, offset, "batch out of order"));
            }
            // Never written, because no batch could come after it.
            let Some(next_sequence) = header.sequence.checked_add(1) else {
                return Err(corrupt(number, offset, "sequence number is too large"));
            };
            segment.first_lsn.get_or_insert(header.first_lsn);
            scan.next = Some((next_sequence, batch.next_lsn()));
            scan.last_batch = Some((number, offset));
            offset += batch.disk_len();
        }
        scan.segments.push(segment);
    }
    Ok(scan)
}

/// The log must cover everything from the redo point on.
fn check_redo(scan: &Scan, redo: Lsn) -> Result<()> {
    let first = scan.segments.iter().find_map(|s| s.first_lsn);
    if let (None, Some(oldest)) = (first, scan.segments.first())
        && oldest.number > 1
    {
        // Older segments are removed only while a newer one has records.
        return Err(corrupt(oldest.number, 0, "no valid records left"));
    }
    let next = scan.next.map_or(Lsn::FIRST.0, |(_, lsn)| lsn);
    if redo.0 < first.unwrap_or(Lsn::FIRST.0) {
        let number = scan.segments.first().map_or(1, |s| s.number);
        return Err(corrupt(
            number,
            0,
            "records after the redo point are missing",
        ));
    }
    if redo.0 > next {
        let (number, offset) = match (scan.broken, scan.segments.last()) {
            (Some((index, offset)), _) => (scan.segments[index].number, offset),
            (None, Some(last)) => (last.number, last.size),
            (None, None) => (1, 0),
        };
        return Err(corrupt(number, offset, "log ends before the redo point"));
    }
    Ok(())
}

/// Accepts the damage only if it can be a single interrupted write.
///
/// A batch is written, and a segment created, only after everything before it is
/// durable. Anything after the damage proves that acknowledged data was lost.
fn ensure_interrupted_write<D: Dir>(
    dir: &D,
    database: &[u8; 16],
    scan: &Scan,
    last_number: u64,
    broken: Segment,
    offset: u64,
) -> Result<()> {
    let refuse = |reason| Err(corrupt(broken.number, offset, reason));
    if broken.number != last_number {
        return refuse("damaged batch followed by another segment");
    }
    let sequence = scan.next.map(|(sequence, _)| sequence);
    let file = dir.open(&segment_name(broken.number))?;
    if exceeds_one_batch(&file, broken.size, offset, database, sequence)? {
        return refuse("more than one damaged batch");
    }
    let mut next = offset + ALIGNMENT;
    while next < broken.size {
        match find_later(&file, broken.size, next, database, broken.number, sequence)? {
            Later::Nothing => {}
            Later::Batch => return refuse("damaged batch followed by another one"),
            Later::OtherVersion => return Err(Error::UnsupportedVersion),
        }
        next += ALIGNMENT;
    }
    Ok(())
}

fn cut<D: Dir>(dir: &D, segment: &mut Segment, offset: u64) -> Result<Discarded> {
    let file = dir.open(&segment_name(segment.number))?;
    file.set_size(offset)?;
    file.sync()?;
    let bytes = segment.size - offset;
    segment.size = offset;
    Ok(Discarded {
        segment: segment.number,
        offset,
        bytes,
    })
}

fn corrupt(segment: u64, offset: u64, reason: &'static str) -> Error {
    Error::Corrupt {
        segment,
        offset,
        reason,
    }
}

/// Calls `visit` with each record from `from` up to, but not including, `end`.
pub(crate) fn replay<D: Dir>(
    dir: &D,
    database: &[u8; 16],
    segments: &[Segment],
    from: u64,
    end: u64,
    mut visit: impl FnMut(Lsn, &[u8]) -> Result<()>,
) -> Result<()> {
    for (i, segment) in segments.iter().enumerate() {
        let next = segments.get(i + 1).and_then(|s| s.first_lsn);
        if segment.first_lsn.is_none() || next.is_some_and(|lsn| lsn <= from) {
            continue;
        }
        let file = dir.open(&format::segment_name(segment.number))?;
        let mut offset = 0;
        while offset < segment.size {
            let Parsed::Valid(batch) = read_batch(&file, segment.size, offset, database)? else {
                return Err(corrupt(
                    segment.number,
                    offset,
                    "batch changed after opening",
                ));
            };
            for (lsn, record) in batch.records() {
                if lsn >= end {
                    return Ok(());
                }
                if lsn >= from {
                    visit(Lsn(lsn), record)?;
                }
            }
            offset += batch.disk_len();
        }
    }
    Ok(())
}
