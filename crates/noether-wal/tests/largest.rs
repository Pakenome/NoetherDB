//! Logs with the largest positions and segment numbers, which only a damaged log has.

mod common;

use std::io::ErrorKind;
use std::sync::mpsc::channel;

use common::Disk;
use noether_wal::{Error, Lsn, Options, Wal};

const DB: [u8; 16] = *b"0123456789abcdef";
const BLOCK: usize = 4096;
const FIRST: &str = "0000000000000001.wal";

fn open(disk: &Disk, redo: u64) -> Result<Wal<Disk>, Error> {
    // Each batch takes one block, so each segment has two of them.
    let mut options = Options::default();
    options.segment_size = 2 * BLOCK as u64;
    Wal::open(disk.clone(), DB, Lsn(redo), options)
}

fn put(wal: &Wal<Disk>, record: &[u8]) -> Result<Lsn, Error> {
    let lsn = wal.append(record)?;
    wal.wait_durable(lsn)?;
    Ok(lsn)
}

fn read(wal: &Wal<Disk>, from: u64) -> Vec<(u64, Vec<u8>)> {
    let mut records = Vec::new();
    wal.replay(Lsn(from), |lsn, record| {
        records.push((lsn.0, record.to_vec()));
        Ok(())
    })
    .unwrap();
    records
}

fn contents(disk: &Disk) -> Vec<(String, Vec<u8>)> {
    let names = disk.names().into_iter();
    names
        .map(|name| (name.clone(), disk.contents(&name)))
        .collect()
}

/// Log with a batch of one record and then one of three. The first record has the
/// position `lsn`, and the segment the number `segment`. The checksums are right.
fn log(lsn: u64, segment: u64) -> Disk {
    let disk = Disk::default();
    let wal = open(&disk, 1).unwrap();
    disk.hold_syncs();
    wal.append(b"0").unwrap();
    disk.wait_for_held_sync();
    // These wait for that sync, so they go together.
    let last = [b"1", b"2", b"3"].map(|record| wal.append(record).unwrap())[2];
    disk.release_syncs();
    wal.wait_durable(last).unwrap();
    wal.close().unwrap();

    let mut bytes = disk.contents(FIRST);
    assert_eq!(bytes.len(), 2 * BLOCK);
    for (batch, records) in bytes.chunks_mut(BLOCK).zip([1u32, 3]) {
        assert_eq!(batch[52..56], records.to_le_bytes());
        let first = lsn + u64::from(records == 3);
        batch[24..32].copy_from_slice(&segment.to_le_bytes());
        batch[40..48].copy_from_slice(&first.to_le_bytes());
        let end = 64 + u32::from_le_bytes(batch[48..52].try_into().unwrap()) as usize;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&batch[..60]);
        crc.update(&batch[64..end]);
        batch[60..64].copy_from_slice(&crc.finalize().to_le_bytes());
    }
    disk.delete(FIRST);
    disk.set_contents(&format!("{segment:016x}.wal"), bytes);
    disk
}

/// Its checksum is right, so it is not an interrupted write, which would be cut.
#[test]
fn a_batch_past_the_largest_position_is_damage() {
    // The last batch passes it with its first record, in the middle, or with its last one.
    for lsn in [u64::MAX - 1, u64::MAX - 2, u64::MAX - 3] {
        let disk = log(lsn, 1);
        let before = contents(&disk);
        match open(&disk, lsn) {
            Err(Error::Corrupt {
                segment, offset, ..
            }) => assert_eq!((segment, offset), (1, BLOCK as u64)),
            Err(e) => panic!("{lsn}: {e}"),
            Ok(wal) => panic!("{lsn}: opened, and cut {:?}", wal.discarded()),
        }
        assert!(contents(&disk) == before, "{lsn}: the log changed");
    }
}

#[test]
fn the_last_positions_are_used_and_then_none_is_given() {
    // Without room for one more, and with room for a last one.
    for room in [0, 1] {
        let lsn = u64::MAX - 4 - room;
        let disk = log(lsn, 1);
        let wal = open(&disk, lsn).unwrap();
        assert_eq!(wal.discarded(), None);
        if room == 1 {
            disk.hold_syncs();
            let last = wal.append(b"last").unwrap();
            assert_eq!(last.0, u64::MAX - 1);
            disk.wait_for_held_sync();
        }
        for _ in 0..2 {
            let result = wal.append(b"none left");
            assert!(
                matches!(result, Err(Error::Failed(ErrorKind::InvalidData))),
                "{result:?}"
            );
        }
        // The record from before is still confirmed.
        let (tell, told) = channel();
        wal.on_durable(Lsn(u64::MAX - 1), move |result| {
            tell.send(result.is_ok()).unwrap();
        });
        disk.release_syncs();
        assert!(told.recv().unwrap());
        assert_eq!(wal.next_lsn(), Lsn(u64::MAX));
        wal.close().unwrap();

        let before = contents(&disk);
        let wal = open(&disk, lsn).unwrap();
        assert_eq!(wal.discarded(), None);
        let records = read(&wal, lsn);
        assert_eq!(records.len() as u64, 4 + room);
        assert_eq!(records.last().unwrap().0, u64::MAX - 1);
        // A checkpoint at the end of everything.
        drop(wal);
        let wal = open(&disk, u64::MAX).unwrap();
        assert!(read(&wal, u64::MAX).is_empty());
        drop(wal);
        assert!(contents(&disk) == before, "the log changed");
    }
}

/// The next number would be zero, which no segment has, so the next opening would not
/// see what was confirmed there.
#[test]
fn no_segment_comes_after_the_largest_number() {
    let disk = log(1, u64::MAX);
    let before = contents(&disk);
    let wal = open(&disk, 1).unwrap();
    let result = put(&wal, b"no segment left");
    assert!(
        matches!(result, Err(Error::Failed(ErrorKind::InvalidData))),
        "{result:?}"
    );
    assert!(put(&wal, b"again").is_err());
    drop(wal);
    assert!(contents(&disk) == before, "the log changed");
    let wal = open(&disk, 1).unwrap();
    assert_eq!((wal.discarded(), read(&wal, 1).len()), (None, 4));
}

#[test]
fn the_largest_segment_number_is_used() {
    let disk = log(1, u64::MAX - 1);
    let wal = open(&disk, 1).unwrap();
    for i in 0..2 {
        assert_eq!(put(&wal, b"new").unwrap(), Lsn(5 + i));
    }
    let result = put(&wal, b"no segment left");
    assert!(
        matches!(result, Err(Error::Failed(ErrorKind::InvalidData))),
        "{result:?}"
    );
    drop(wal);
    let names = ["fffffffffffffffe.wal", "ffffffffffffffff.wal"];
    assert_eq!(disk.names(), names);
    let wal = open(&disk, 1).unwrap();
    assert_eq!((wal.discarded(), read(&wal, 1).len()), (None, 6));
}
