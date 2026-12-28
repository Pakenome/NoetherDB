//! The log without a thread of its own, for simulations.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

use common::Disk;
use noether_wal::{Error, Lsn, MAX_RECORD, Options, Wal};

fn open(disk: &Disk) -> Wal<Disk> {
    Wal::open_inline(disk.clone(), [1; 16], Lsn::FIRST, Options::default()).unwrap()
}

fn records(disk: &Disk) -> Vec<Vec<u8>> {
    let mut found = Vec::new();
    let keep = |_, record: &[u8]| {
        found.push(record.to_vec());
        Ok(())
    };
    open(disk).replay(Lsn::FIRST, keep).unwrap();
    found
}

#[test]
fn nothing_is_written_until_someone_waits() {
    let disk = Disk::default();
    let wal = open(&disk);
    let writes = disk.writes();
    let told = Arc::new(AtomicUsize::new(0));
    for i in 0..10 {
        let lsn = wal.append(&[i]).unwrap();
        let told = Arc::clone(&told);
        wal.on_durable(lsn, move |result| {
            result.unwrap();
            told.fetch_add(1, SeqCst);
        });
    }
    assert_eq!((disk.writes(), told.load(SeqCst)), (writes, 0));
    // All in one batch.
    wal.wait_durable(Lsn(3)).unwrap();
    assert_eq!((disk.writes(), told.load(SeqCst)), (writes + 1, 10));
    assert!(wal.is_durable(Lsn(10)));
    wal.append(&[10]).unwrap();
    wal.write_pending();
    assert!(wal.is_durable(Lsn(11)));
    wal.append(&[11]).unwrap();
    drop(wal);
    assert_eq!(records(&disk), (0..12).map(|i| [i]).collect::<Vec<_>>());
}

#[test]
fn a_full_batch_makes_room_for_the_next() {
    let disk = Disk::default();
    let wal = open(&disk);
    let record = vec![7; MAX_RECORD];
    for _ in 0..10 {
        wal.append(&record).unwrap();
    }
    wal.close().unwrap();
    assert_eq!(records(&disk), vec![record; 10]);
}

#[test]
fn a_failure_is_told_and_stops_the_log() {
    let disk = Disk::default();
    let wal = open(&disk);
    let lsn = wal.append(b"a").unwrap();
    disk.fail_sync_after(0);
    assert!(matches!(wal.wait_durable(lsn), Err(Error::Failed(_))));
    disk.heal();
    let writes = disk.writes();
    assert!(matches!(wal.append(b"b"), Err(Error::Failed(_))));
    assert!(matches!(wal.wait_durable(lsn), Err(Error::Failed(_))));
    assert!(matches!(wal.close(), Err(Error::Failed(_))));
    assert_eq!(disk.writes(), writes);
}
