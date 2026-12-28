//! A log with records of a later version of the storage.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use common::Disk;
use noether_storage::{Db, Error, Options};
use noether_wal::{Lsn, Wal};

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
