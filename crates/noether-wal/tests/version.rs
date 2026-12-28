//! Logs that a later version of the format wrote. Whatever it changes, the first 24
//! bytes of a batch stay the same, and nothing of it can be cut as if it were an
//! interrupted write.

mod common;

use common::Disk;
use noether_wal::{ALIGNMENT, Error, Lsn, Options, Wal};

const DB: [u8; 16] = *b"0123456789abcdef";
const BLOCK: usize = ALIGNMENT as usize;
const FIXED: usize = 24;

fn open(disk: &Disk) -> Result<Wal<Disk>, Error> {
    let mut options = Options::default();
    options.segment_size = 4 * ALIGNMENT;
    Wal::open(disk.clone(), DB, Lsn::FIRST, options)
}

fn put(wal: &Wal<Disk>, record: &[u8]) {
    let lsn = wal.append(record).unwrap();
    wal.wait_durable(lsn).unwrap();
}

fn count(wal: &Wal<Disk>) -> usize {
    let mut count = 0;
    wal.replay(Lsn::FIRST, |_, _| {
        count += 1;
        Ok(())
    })
    .unwrap();
    count
}

fn segment(number: u64) -> String {
    format!("{number:016x}.wal")
}

/// Records in batches of one block each, four in a segment.
fn filled(batches: usize) -> Disk {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    for _ in 0..batches {
        put(&wal, &[7; 3000]);
    }
    wal.close().unwrap();
    disk
}

/// Two blocks, with only what all versions have in common.
fn later_batch(database: &[u8; 16], version: u16) -> Vec<u8> {
    let mut batch = vec![0xee; 2 * BLOCK];
    batch[..6].copy_from_slice(b"NTRWAL");
    batch[6..8].copy_from_slice(&version.to_le_bytes());
    batch[8..FIXED].copy_from_slice(database);
    batch
}

/// Puts the bytes there and ends the file with them.
fn put_at(disk: &Disk, number: u64, offset: usize, bytes: &[u8]) {
    let mut contents = match disk.names().contains(&segment(number)) {
        true => disk.contents(&segment(number)),
        false => Vec::new(),
    };
    contents.resize(offset, 0);
    contents.extend_from_slice(bytes);
    disk.set_contents(&segment(number), contents);
}

fn all_contents(disk: &Disk) -> Vec<(String, Vec<u8>)> {
    let names = disk.names().into_iter();
    names.map(|n| (n.clone(), disk.contents(&n))).collect()
}

fn assert_refused(disk: &Disk, context: &str) {
    let before = all_contents(disk);
    // The second time too, so the first one left nothing behind.
    for _ in 0..2 {
        match open(disk) {
            Err(Error::UnsupportedVersion) => {}
            Err(e) => panic!("{context}: unexpected error: {e}"),
            Ok(_) => panic!("{context}: it was opened"),
        }
        assert!(all_contents(disk) == before, "{context}: the disk changed");
    }
}

#[test]
fn a_later_batch_is_refused_wherever_it_is() {
    for version in [0, 2, 0x100, u16::MAX] {
        let batch = later_batch(&DB, version);
        // At the start of the log, after other batches, and at the start of a segment.
        for (batches, number, offset) in [(0, 1, 0), (1, 1, 1), (3, 1, 3), (4, 2, 0), (5, 2, 1)] {
            let disk = filled(batches);
            put_at(&disk, number, offset * BLOCK, &batch);
            let context = format!("version {version} after {batches} batches");
            assert_refused(&disk, &context);
            // With more after it, also of this version.
            let same = filled(1).contents(&segment(1));
            put_at(&disk, number, (offset + 2) * BLOCK, &same);
            assert_refused(&disk, &format!("{context}, with another after it"));
        }
    }
}

/// Up to where nothing tells what it was.
#[test]
fn an_incomplete_later_batch_is_refused_too() {
    let batch = later_batch(&DB, 2);
    for len in 1..=batch.len() {
        let disk = filled(2);
        put_at(&disk, 1, 2 * BLOCK, &batch[..len]);
        if len >= FIXED {
            assert_refused(&disk, &format!("{len} bytes"));
            continue;
        }
        let wal = open(&disk).unwrap();
        assert_eq!(count(&wal), 2);
        assert_eq!(wal.discarded().unwrap().bytes, len as u64);
    }
}

#[test]
fn a_later_batch_after_a_damaged_one_is_refused() {
    for len in [FIXED, 40, 64, 100, 2 * BLOCK] {
        // The mark, the length, which becomes too large, and the record.
        for damage in [0, 50, 100] {
            let disk = Disk::default();
            let wal = open(&disk).unwrap();
            put(&wal, b"first");
            put(&wal, &[7; 5000]);
            wal.close().unwrap();
            put_at(&disk, 1, 3 * BLOCK, &later_batch(&DB, 2)[..len]);
            let mut bytes = disk.contents(&segment(1));
            bytes[BLOCK + damage] ^= 0x80;
            disk.set_contents(&segment(1), bytes);
            let before = all_contents(&disk);
            // If the damaged one still tells its length, that something follows it is
            // noticed first.
            let result = open(&disk);
            match damage {
                100 => assert!(matches!(result, Err(Error::Corrupt { .. }))),
                _ => assert!(matches!(result, Err(Error::UnsupportedVersion))),
            }
            assert!(all_contents(&disk) == before);
        }
    }
}

/// A user can store these bytes, but does not know the identifier.
#[test]
fn user_data_that_imitates_a_later_version_does_not_block_recovery() {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    put(&wal, b"first");
    let mut record = vec![0; BLOCK - 64 - 4];
    record.extend(later_batch(&[9; 16], 2));
    put(&wal, &record);
    wal.close().unwrap();
    assert_eq!(count(&open(&disk).unwrap()), 2);
    // The sector with the real header never reached the disk.
    let mut bytes = disk.contents(&segment(1));
    bytes[BLOCK..BLOCK + 512].fill(0);
    disk.set_contents(&segment(1), bytes);
    let wal = open(&disk).unwrap();
    assert_eq!(count(&wal), 1);
    assert!(wal.discarded().is_some());
    drop(wal);

    // Nor right where a batch would start.
    let disk = filled(1);
    put_at(&disk, 1, BLOCK, &later_batch(&[9; 16], 2));
    let wal = open(&disk).unwrap();
    assert_eq!(count(&wal), 1);
    assert!(wal.discarded().is_some());
}
