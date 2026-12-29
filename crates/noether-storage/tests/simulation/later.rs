//! Files of a later version of the format: the ones of this version, with a higher
//! number. It reads the files on its own, without the code of the database.

use crate::common::{Disk, Rng};
use crate::plan::Later;

const SLOT: usize = 4096;
const HEADER: usize = 64;
/// End of the part of a batch that is the same in every version.
const FIXED: usize = 24;

/// A change that was made to a file, and what the database should do about it.
pub struct Raised {
    pub in_log: bool,
    pub name: String,
    pub before: Vec<u8>,
    /// Name of the case.
    pub what: &'static str,
    pub is_refused: bool,
    /// Where the log is cut even though it is refused, since its incomplete end comes
    /// before the records are looked at (D8).
    pub cut: Option<(String, usize)>,
}

struct Batch {
    segment: usize,
    at: usize,
    end: usize,
    first_lsn: u64,
}

struct Record {
    batch: usize,
    at: usize,
    lsn: u64,
}

fn u32_at(bytes: &[u8], at: usize) -> usize {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn control_crc(slot: &[u8]) -> [u8; 4] {
    crc32fast::hash(&slot[..44]).to_le_bytes()
}

/// The CRC32 of the header, without itself, and of the payload.
fn batch_crc(batch: &[u8]) -> [u8; 4] {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&batch[..60]);
    hasher.update(&batch[HEADER..]);
    hasher.finalize().to_le_bytes()
}

/// The slots of the control file that are whole.
fn slots(control: &[u8]) -> Vec<usize> {
    let starts = (0..control.len()).step_by(SLOT);
    let is_whole = |at: &usize| {
        let slot = &control[*at..];
        slot.len() >= 48 && slot[..6] == *b"NTRCTL" && slot[44..48] == control_crc(slot)
    };
    starts.filter(is_whole).collect()
}

/// End of the batch at `at`, without the padding, if it is whole.
fn whole(segment: &[u8], at: usize) -> Option<usize> {
    let rest = &segment[at..];
    if rest.len() < HEADER || rest[..6] != *b"NTRWAL" {
        return None;
    }
    let len = HEADER.checked_add(u32_at(rest, 48))?;
    let is_whole =
        len.next_multiple_of(SLOT) <= rest.len() && rest[60..64] == batch_crc(&rest[..len]);
    is_whole.then_some(at + len)
}

struct Files {
    control: Vec<u8>,
    segments: Vec<(String, Vec<u8>)>,
    batches: Vec<Batch>,
    /// Segment and offset of what is after the last whole batch, if there is something.
    tail: Option<(usize, usize)>,
}

impl Files {
    fn read(disks: &(Disk, Disk)) -> Files {
        let mut names = disks.1.names();
        names.retain(|name| name.ends_with(".wal"));
        let segments = names.into_iter().map(|name| {
            let bytes = disks.1.contents(&name);
            (name, bytes)
        });
        let mut files = Files {
            control: disks.0.contents("control"),
            segments: segments.collect(),
            batches: Vec::new(),
            tail: None,
        };
        for (segment, (_, bytes)) in files.segments.iter().enumerate() {
            let mut at = 0;
            while at < bytes.len() {
                let Some(end) = whole(bytes, at) else {
                    files.tail = Some((segment, at));
                    break;
                };
                files.batches.push(Batch {
                    segment,
                    at,
                    end,
                    first_lsn: u64_at(bytes, at + 40),
                });
                at = end.next_multiple_of(SLOT);
            }
        }
        files
    }

    fn records(&self) -> Vec<Record> {
        let mut records = Vec::new();
        for (i, batch) in self.batches.iter().enumerate() {
            let bytes = &self.segments[batch.segment].1;
            let mut at = batch.at + HEADER;
            let mut lsn = batch.first_lsn;
            while at < batch.end {
                records.push(Record {
                    batch: i,
                    at: at + 4,
                    lsn,
                });
                at += 4 + u32_at(bytes, at);
                lsn += 1;
            }
        }
        records
    }

    /// Whether recovery has to apply this record.
    fn needs(&self, lsn: u64) -> bool {
        let slots = slots(&self.control);
        let newest = slots
            .into_iter()
            .max_by_key(|at| u64_at(&self.control, at + 32));
        let slot = &self.control[newest.expect("no slot is whole")..];
        slot[40] == 0 && lsn >= u64_at(slot, 24)
    }

    fn control(&self, disks: &(Disk, Disk), rng: &mut Rng) -> Raised {
        let mut slots = slots(&self.control);
        // One is enough, and it may be the older one.
        if rng.below(3) > 0 {
            slots = vec![slots[rng.below(slots.len())]];
        }
        let mut control = self.control.clone();
        let version = version(rng);
        for at in slots {
            let slot = &mut control[at..];
            slot[6..8].copy_from_slice(&version);
            let crc = control_crc(slot);
            slot[44..48].copy_from_slice(&crc);
        }
        disks.0.set_contents("control", control);
        Raised {
            in_log: false,
            name: "control".into(),
            before: self.control.clone(),
            what: "later_control",
            is_refused: true,
            cut: None,
        }
    }

    fn batch(&self, disks: &(Disk, Disk), rng: &mut Rng) -> Option<Raised> {
        // The incomplete one too, if enough of it is there to tell its version.
        let unfinished = self.tail.filter(|(segment, at)| {
            let rest = &self.segments[*segment].1[*at..];
            let database = &self.control[slots(&self.control)[0] + 8..][..16];
            rest.len() >= FIXED && rest[..6] == *b"NTRWAL" && rest[8..FIXED] == *database
        });
        let (segment, at, end) = match (unfinished, self.batches.len()) {
            (Some((segment, at)), n) if n == 0 || rng.below(4) > 0 => (segment, at, None),
            (_, 0) => return None,
            (_, n) => {
                let batch = &self.batches[near_the_end(rng, n)];
                (batch.segment, batch.at, Some(batch.end))
            }
        };
        let (name, before) = &self.segments[segment];
        let mut bytes = before.clone();
        bytes[at + 6..at + 8].copy_from_slice(&version(rng));
        if let Some(end) = end {
            seal(&mut bytes[at..end]);
        }
        disks.1.set_contents(name, bytes);
        Some(Raised {
            in_log: true,
            name: name.clone(),
            before: before.clone(),
            what: match end {
                Some(_) => "later_batch",
                None => "later_unfinished_batch",
            },
            is_refused: true,
            cut: None,
        })
    }

    fn record(&self, disks: &(Disk, Disk), rng: &mut Rng) -> Option<Raised> {
        let mut records = self.records();
        // Mostly one that matters.
        if rng.below(4) > 0 && records.iter().any(|record| self.needs(record.lsn)) {
            records.retain(|record| self.needs(record.lsn));
        }
        if records.is_empty() {
            return None;
        }
        let record = &records[rng.below(records.len())];
        let batch = &self.batches[record.batch];
        let (name, before) = &self.segments[batch.segment];
        let mut bytes = before.clone();
        bytes[record.at] = [2, 3, u8::MAX][rng.below(3)];
        seal(&mut bytes[batch.at..batch.end]);
        disks.1.set_contents(name, bytes);
        let is_refused = self.needs(record.lsn);
        let cut = self
            .tail
            .map(|(segment, at)| (self.segments[segment].0.clone(), at));
        Some(Raised {
            in_log: true,
            name: name.clone(),
            before: before.clone(),
            what: match (is_refused, &cut) {
                (false, _) => "later_record_not_needed",
                (true, None) => "later_record",
                (true, Some(_)) => "later_record_and_cut_tail",
            },
            is_refused,
            cut,
        })
    }
}

/// Some of them have the low byte of this version.
fn version(rng: &mut Rng) -> [u8; 2] {
    [2, 3, 0x0101, 0xff01, u16::MAX][rng.below(5)].to_le_bytes()
}

fn near_the_end(rng: &mut Rng, len: usize) -> usize {
    match rng.coin() {
        true => len - 1 - rng.below(len.min(3)),
        false => rng.below(len),
    }
}

fn seal(batch: &mut [u8]) {
    let crc = batch_crc(batch);
    batch[60..64].copy_from_slice(&crc);
}

/// Raises a version in the files of a database that is not open. `None` if there is
/// nothing to raise.
pub fn raise(disks: &(Disk, Disk), later: Later, seed: u64) -> Option<Raised> {
    let mut rng = Rng(seed);
    let files = Files::read(disks);
    match later {
        Later::Control => Some(files.control(disks, &mut rng)),
        Later::Batch => files.batch(disks, &mut rng),
        Later::Record => files.record(disks, &mut rng),
    }
}

/// Every file, first the ones of the data and then the ones of the log.
pub fn all_contents(disks: &(Disk, Disk)) -> [Vec<(String, Vec<u8>)>; 2] {
    [&disks.0, &disks.1].map(|disk| {
        let names = disk.names().into_iter();
        names
            .map(|name| (name.clone(), disk.contents(&name)))
            .collect()
    })
}
