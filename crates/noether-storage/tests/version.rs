//! A log with records of a later version of the storage.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::io;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use common::{Disk, SimFile};
use noether_storage::{Db, Error, Options};
use noether_wal::{Dir, LogFile, Lsn, Wal};

type Disks = (Disk, Disk);

fn open(disks: &Disks) -> Result<Db<Disk>, Error> {
    let options = Options::default().with_cache_pages(256);
    Db::open_in(disks.0.clone(), disks.1.clone(), options)
}

/// A database with changes that are only in the log, as after a crash.
fn unclean() -> Disks {
    let disks = Disks::default();
    let db = open(&disks).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    for i in 0..600u16 {
        space.put(&i.to_be_bytes(), &[1; 3000]).unwrap();
    }
    disks.0.crash_both(&disks.1, &mut common::Rng(1))
}

/// Adds records to the log, each in its own batch.
fn append(log: &Disk, records: &[&[u8]]) {
    let first = log.contents(&log.names()[0]);
    let database = first[8..24].try_into().unwrap();
    let options = noether_wal::Options::default();
    let wal = Wal::open(log.clone(), database, Lsn::FIRST, options).unwrap();
    for record in records {
        let lsn = wal.append(record).unwrap();
        wal.wait_durable(lsn).unwrap();
    }
    wal.close().unwrap();
}

fn all_contents(disks: &Disks) -> Vec<(String, Vec<u8>)> {
    let of = |disk: &Disk| {
        let names = disk.names().into_iter();
        names
            .map(|name| (name.clone(), disk.contents(&name)))
            .collect::<Vec<_>>()
    };
    [of(&disks.0), of(&disks.1)].concat()
}

#[test]
fn a_record_of_a_later_version_is_refused_and_nothing_changes() {
    let start = unclean();
    // The second case has one of this version after it, that changes nothing.
    for records in [&[&[2u8, 9, 9][..]][..], &[&[0xff], &[1]]] {
        let disks = (start.0.snapshot(), start.1.snapshot());
        append(&disks.1, records);
        let before = all_contents(&disks);
        for _ in 0..2 {
            let result = open(&disks);
            assert!(matches!(result, Err(Error::UnsupportedVersion)));
            drop(result);
            assert!(all_contents(&disks) == before, "the disks changed");
        }
    }
}

/// The version is told apart from a record that makes no sense.
#[test]
fn a_malformed_record_of_this_version_is_still_damage() {
    let disks = unclean();
    append(&disks.1, &[&[1, 9, 9]]);
    assert!(matches!(open(&disks), Err(Error::Corrupt { .. })));
}

/// The log discards an incomplete batch at its end before the storage sees the records.
/// That one was never acknowledged, and nothing else is lost.
#[test]
fn an_incomplete_end_after_a_later_record_loses_nothing_acknowledged() {
    let disks = unclean();
    append(&disks.1, &[&[2, 9, 9], &[2, 8, 8]]);
    let acknowledged = all_contents(&disks);
    let last = disks.1.names().pop().unwrap();
    let whole = disks.1.contents(&last);
    append(&disks.1, &[&[1; 5000]]);
    let with_end = disks.1.contents(&last);
    assert!(with_end.len() > whole.len(), "it went to another segment");
    for cut in [whole.len() + 1, whole.len() + 100, with_end.len() - 1] {
        let disks = (disks.0.snapshot(), disks.1.snapshot());
        disks.1.set_contents(&last, with_end[..cut].to_vec());
        for _ in 0..2 {
            assert!(matches!(open(&disks), Err(Error::UnsupportedVersion)));
            assert!(all_contents(&disks) == acknowledged, "cut at {cut}");
        }
    }
}

/// Even in one of its two copies, and even if the log has an end to discard.
#[test]
fn a_later_control_file_is_refused_before_the_log_is_touched() {
    let start = unclean();
    let last = start.1.names().pop().unwrap();
    let mut log = start.1.contents(&last);
    log.extend([7; 100]);
    start.1.set_contents(&last, log);
    let control = start.0.contents("control");
    assert_eq!(control.len(), 2 * 4096);
    for copy in 0..2 {
        let disks = (start.0.snapshot(), start.1.snapshot());
        let mut control = control.clone();
        let slot = &mut control[copy * 4096..];
        slot[6..8].copy_from_slice(&2u16.to_le_bytes());
        let crc = crc32fast::hash(&slot[..44]);
        slot[44..48].copy_from_slice(&crc.to_le_bytes());
        disks.0.set_contents("control", control);
        let before = all_contents(&disks);
        assert!(matches!(open(&disks), Err(Error::UnsupportedVersion)));
        assert!(all_contents(&disks) == before, "the disks changed");
    }
    // Without that, the end is discarded.
    let before = all_contents(&start);
    assert!(open(&start).unwrap().discarded().is_some());
    assert!(all_contents(&start) != before);
}

/// The reads of both disks.
struct Reads {
    /// Left before one fails.
    left: AtomicUsize,
    /// What was left at each read of the last blocks of a file, where the last batch is.
    at_the_end: Mutex<Vec<usize>>,
}

/// One read fails, on either disk. Counts them.
#[derive(Clone)]
struct Faulty(Disk, Arc<Reads>);

struct FaultyFile(SimFile, Arc<Reads>);

impl Dir for Faulty {
    type File = FaultyFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.0.list()
    }

    fn create(&self, name: &str) -> io::Result<FaultyFile> {
        Ok(FaultyFile(self.0.create(name)?, Arc::clone(&self.1)))
    }

    fn open(&self, name: &str) -> io::Result<FaultyFile> {
        Ok(FaultyFile(self.0.open(name)?, Arc::clone(&self.1)))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.0.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        Dir::sync(&self.0)
    }

    fn free_space(&self) -> io::Result<u64> {
        self.0.free_space()
    }
}

impl LogFile for FaultyFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let left = self.1.left.fetch_sub(1, SeqCst);
        if offset + buf.len() as u64 + 3 * 4096 > self.0.size()? {
            self.1.at_the_end.lock().unwrap().push(left);
        }
        match left {
            // It wraps around, so the ones after this one work.
            0 => Err(io::Error::other("injected failure")),
            _ => self.0.read_exact_at(buf, offset),
        }
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.0.write_all_at(buf, offset)
    }

    fn size(&self) -> io::Result<u64> {
        self.0.size()
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.0.set_size(size)
    }

    fn sync(&self) -> io::Result<()> {
        LogFile::sync(&self.0)
    }
}

/// A read that fails tells nothing about the version, and no failure lets a later
/// version through or changes a file.
#[test]
fn a_failed_read_does_not_hide_a_later_version() {
    let fail_after = |disks: &Disks, reads| {
        let counter = Arc::new(Reads {
            left: AtomicUsize::new(reads),
            at_the_end: Mutex::default(),
        });
        let dir = |disk: &Disk| Faulty(disk.clone(), Arc::clone(&counter));
        let options = Options::default().with_cache_pages(256);
        let result = Db::open_in(dir(&disks.0), dir(&disks.1), options);
        let at_the_end = std::mem::take(&mut *counter.at_the_end.lock().unwrap());
        // The counter wraps around after the failure.
        let index = |left: &usize| reads.wrapping_sub(*left);
        let at_the_end: Vec<_> = at_the_end.iter().map(index).collect();
        (result.map(drop), counter.left.load(SeqCst), at_the_end)
    };
    let start = unclean();
    // In a batch of its own, as a whole batch, or only as a record.
    let record = (start.0.snapshot(), start.1.snapshot());
    append(&record.1, &[&[2, 9, 9]]);
    let batch = (start.0.snapshot(), start.1.snapshot());
    let last = batch.1.names().pop().unwrap();
    let mut bytes = batch.1.contents(&last);
    let mut later = bytes[..4096].to_vec();
    later[6] = 2;
    later[24..].fill(0xee);
    bytes.extend(later);
    batch.1.set_contents(&last, bytes);
    for disks in [record, batch] {
        let before = all_contents(&disks);
        let (result, left, at_the_end) = fail_after(&disks, 1 << 30);
        assert!(matches!(result, Err(Error::UnsupportedVersion)));
        let reads = (1 << 30) - left;
        assert!(reads > 10, "{reads}");
        // The log is read last, so every one of the last reads, every one of the end of a
        // file, each time it is read, and some of the others.
        let matters = |after: &usize| after + 25 > reads || at_the_end.contains(after);
        for after in (0..reads).filter(|after| after % 41 == 0 || matters(after)) {
            let (result, ..) = fail_after(&disks, after);
            let is_failure = !matches!(result, Ok(_) | Err(Error::UnsupportedVersion));
            assert!(is_failure, "{after}: {result:?}");
            assert!(all_contents(&disks) == before, "{after}: the disks changed");
        }
    }
    // Without one, the database opens as soon as the disk works.
    let (result, left, _) = fail_after(&start, 1 << 30);
    result.unwrap();
    let start = unclean();
    for after in (0..(1 << 30) - left).step_by(41) {
        let disks = (start.0.snapshot(), start.1.snapshot());
        let (result, ..) = fail_after(&disks, after);
        assert!(!matches!(result, Err(Error::UnsupportedVersion)), "{after}");
        let db = open(&disks).unwrap();
        assert_eq!(db.verify_shared().unwrap().keys, 600);
    }
}
