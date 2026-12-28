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
