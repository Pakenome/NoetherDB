//! Behavior of the log in normal use and when it refuses to open.

mod common;

use std::sync::Arc;
use std::thread;

use common::Disk;
use noether_wal::{ALIGNMENT, Error, Lsn, MAX_RECORD, Options, StdDir, Wal};

const DB: [u8; 16] = *b"0123456789abcdef";

fn small() -> Options {
    let mut options = Options::default();
    options.segment_size = 2 * ALIGNMENT;
    options
}

fn open(disk: &Disk) -> Result<Wal<Disk>, Error> {
    Wal::open(disk.clone(), DB, Lsn::FIRST, small())
}

fn put(wal: &Wal<Disk>, record: &[u8]) -> Lsn {
    let lsn = wal.append(record).unwrap();
    wal.wait_durable(lsn).unwrap();
    lsn
}

fn read<D: noether_wal::Dir>(wal: &Wal<D>, from: Lsn) -> Vec<(u64, Vec<u8>)> {
    let mut records = Vec::new();
    wal.replay(from, |lsn, r| {
        records.push((lsn.0, r.to_vec()));
        Ok(())
    })
    .unwrap();
    records
}

fn is_corrupt(result: Result<Wal<Disk>, Error>) -> bool {
    matches!(result, Err(Error::Corrupt { .. }))
}

/// One batch per record, two batches per segment.
fn filled(records: u64) -> Disk {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    for i in 1..=records {
        assert_eq!(put(&wal, &i.to_le_bytes()), Lsn(i));
    }
    wal.close().unwrap();
    disk
}

#[test]
fn records_survive_reopening_across_segments() {
    let disk = filled(7);
    assert_eq!(disk.names().len(), 4);
    let wal = open(&disk).unwrap();
    assert_eq!(wal.discarded(), None);
    let expected: Vec<_> = (1..=7u64).map(|i| (i, i.to_le_bytes().to_vec())).collect();
    assert_eq!(read(&wal, Lsn(1)), expected);
    assert_eq!(read(&wal, Lsn(4)), expected[3..]);
    assert_eq!(read(&wal, Lsn(8)), []);
    assert_eq!(put(&wal, b"next"), Lsn(8));
}

#[test]
fn accepts_only_records_within_the_limits() {
    let wal = open(&Disk::default()).unwrap();
    assert!(matches!(wal.append(b""), Err(Error::InvalidRecordSize(0))));
    let mut big = vec![7; MAX_RECORD + 1];
    assert!(matches!(wal.append(&big), Err(Error::InvalidRecordSize(_))));
    big.pop();
    assert_eq!(put(&wal, &big), Lsn(1));
    assert_eq!(read(&wal, Lsn(1)), [(1, big)]);
}

#[test]
fn positions_never_assigned_are_errors_instead_of_endless_waits() {
    let wal = open(&Disk::default()).unwrap();
    assert!(matches!(
        wal.wait_durable(Lsn(1)),
        Err(Error::UnknownLsn(_))
    ));
    assert!(matches!(
        wal.remove_before(Lsn(2)),
        Err(Error::UnknownLsn(_))
    ));
    assert!(matches!(
        wal.replay(Lsn(2), |_, _| Ok(())),
        Err(Error::UnknownLsn(_))
    ));
}

#[test]
fn removes_only_segments_before_the_redo_point() {
    let disk = filled(7);
    let wal = open(&disk).unwrap();
    assert_eq!(wal.remove_before(Lsn(4)).unwrap(), 1);
    assert_eq!(read(&wal, Lsn(4)).len(), 4);
    assert_eq!(wal.remove_before(Lsn(8)).unwrap(), 2);
    assert_eq!(wal.disk_size(), ALIGNMENT);
    wal.close().unwrap();

    // The older records are gone, so an older redo point must be refused.
    assert!(is_corrupt(open(&disk)));
    let wal = Wal::open(disk, DB, Lsn(8), small()).unwrap();
    assert_eq!(put(&wal, b"next"), Lsn(8));
}

#[test]
fn refuses_a_log_that_ends_before_the_redo_point() {
    let result = Wal::open(filled(3), DB, Lsn(5), small());
    assert!(is_corrupt(result));
    let result = Wal::open(Disk::default(), DB, Lsn(2), small());
    assert!(is_corrupt(result));
}

#[test]
fn refuses_missing_segments() {
    for (name, redo) in [("01", 1), ("02", 1), ("04", 8)] {
        let disk = filled(7);
        disk.delete(&format!("{name:0>16}.wal"));
        assert!(
            is_corrupt(Wal::open(disk, DB, Lsn(redo), small())),
            "{name}"
        );
    }
}

#[test]
fn refuses_another_database_without_touching_it() {
    let disk = filled(3);
    let before: Vec<_> = disk.names().iter().map(|n| disk.contents(n)).collect();
    let result = Wal::open(disk.clone(), [9; 16], Lsn::FIRST, small());
    assert!(matches!(result, Err(Error::WrongDatabase)));
    let after: Vec<_> = disk.names().iter().map(|n| disk.contents(n)).collect();
    assert_eq!(before, after);
}

#[test]
fn concurrent_writers_get_unique_ordered_positions() {
    let disk = Disk::default();
    let wal = Arc::new(open(&disk).unwrap());
    let threads: Vec<_> = (0..8u8)
        .map(|t| {
            let wal = Arc::clone(&wal);
            thread::spawn(move || {
                let write = |i: u8| (put(&wal, &[t, i]).0, vec![t, i]);
                (0..100).map(write).collect::<Vec<_>>()
            })
        })
        .collect();
    let mut acknowledged = Vec::new();
    for thread in threads {
        let records = thread.join().unwrap();
        assert!(records.is_sorted());
        acknowledged.extend(records);
    }
    acknowledged.sort();
    assert_eq!(read(&wal, Lsn(1)), acknowledged);
    drop(wal);
    assert_eq!(read(&open(&disk).unwrap(), Lsn(1)), acknowledged);
}

#[test]
fn works_on_the_real_file_system_and_locks_the_directory() {
    let path = std::env::temp_dir().join(format!("noether-wal-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    let wal = Wal::open(StdDir::open(&path).unwrap(), DB, Lsn::FIRST, small()).unwrap();
    let busy = StdDir::open(&path).unwrap_err();
    assert_eq!(busy.kind(), std::io::ErrorKind::WouldBlock);
    for i in 1..=5u8 {
        let lsn = wal.append(&[i]).unwrap();
        wal.wait_durable(lsn).unwrap();
    }
    assert_eq!(wal.remove_before(Lsn(4)).unwrap(), 1);
    wal.close().unwrap();

    let wal = Wal::open(StdDir::open(&path).unwrap(), DB, Lsn(4), small()).unwrap();
    assert_eq!(read(&wal, Lsn(4)), [(4, vec![4]), (5, vec![5])]);
    drop(wal);

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode();
        assert_eq!(mode(&path) & 0o077, 0);
        for entry in std::fs::read_dir(&path).unwrap() {
            assert_eq!(mode(&entry.unwrap().path()) & 0o077, 0);
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o750)).unwrap();
        let open_to_others = StdDir::open(&path).unwrap_err();
        assert_eq!(open_to_others.kind(), std::io::ErrorKind::PermissionDenied);
    }
    std::fs::remove_dir_all(&path).unwrap();
}
