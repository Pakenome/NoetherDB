//! Later versions of the log, when the disk fails or the write was interrupted.

mod common;

use common::{Disk, Rng};
use noether_wal::{Error, Lsn, Options, Wal};

const DB: [u8; 16] = *b"0123456789abcdef";
const BLOCK: usize = 4096;
const NAME: &str = "0000000000000001.wal";

fn open(disk: &Disk) -> Result<Wal<Disk>, Error> {
    Wal::open(disk.clone(), DB, Lsn::FIRST, Options::default())
}

fn put(wal: &Wal<Disk>, record: &[u8]) {
    let lsn = wal.append(record).unwrap();
    wal.wait_durable(lsn).unwrap();
}

fn count(wal: &Wal<Disk>) -> usize {
    let mut count = 0;
    let add = |_, _: &[u8]| {
        count += 1;
        Ok(())
    };
    wal.replay(Lsn::FIRST, add).unwrap();
    count
}

/// With any of its sectors missing, a batch of this version is cut, and what came
/// before it stays. Its record imitates batches of any version, without the identifier.
#[test]
fn an_interrupted_batch_that_imitates_others_is_only_cut() {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    put(&wal, b"first");
    let mut record = vec![5; 3 * BLOCK];
    for (block, version) in [(1, 2), (2, 1), (3, 0)] {
        // After the header of the batch and the length of the record.
        let header = &mut record[block * BLOCK - 68..][..24];
        header[..6].copy_from_slice(b"NTRWAL");
        header[6..8].copy_from_slice(&[version, 0]);
        header[8..].fill(9);
    }
    put(&wal, &record);
    wal.close().unwrap();
    let whole = disk.contents(NAME);
    let mut rng = Rng(1);
    for round in 0..1000 {
        let mut bytes = whole.clone();
        bytes.truncate(BLOCK + 1 + rng.below(whole.len() - BLOCK));
        for sector in bytes[BLOCK..].chunks_mut(512) {
            if rng.coin() {
                sector.fill(0);
            }
        }
        // Zeros at the end are only padding, so they can be the whole batch.
        let mut padded = bytes.clone();
        padded.resize(whole.len(), 0);
        let is_whole = bytes.len() == whole.len() && padded == whole;
        let disk = Disk::default();
        disk.set_contents(NAME, bytes);
        let wal = open(&disk).unwrap_or_else(|e| panic!("round {round}: {e}"));
        assert_eq!(count(&wal), 1 + usize::from(is_whole));
        assert_eq!(wal.discarded().is_some(), !is_whole);
        // It goes on as before.
        put(&wal, b"next");
        wal.close().unwrap();
        assert_eq!(count(&open(&disk).unwrap()), 2 + usize::from(is_whole));
    }
}
