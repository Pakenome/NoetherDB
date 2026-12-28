//! Batches with the largest sequence numbers, which only a damaged log has.

mod common;

use common::Disk;
use noether_wal::{Error, Lsn, Options, Wal};

const DB: [u8; 16] = *b"0123456789abcdef";
const BLOCK: usize = 4096;
const NAME: &str = "0000000000000001.wal";

fn open(disk: &Disk) -> Result<Wal<Disk>, Error> {
    Wal::open(disk.clone(), DB, Lsn::FIRST, Options::default())
}

fn put(wal: &Wal<Disk>, record: &[u8]) -> Result<(), Error> {
    wal.wait_durable(wal.append(record)?)
}

/// Log with `count` batches, whose numbers go up to `last`, all with a right checksum.
fn log(count: usize, last: u64) -> Disk {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    for _ in 0..count {
        put(&wal, b"record").unwrap();
    }
    wal.close().unwrap();
    let mut bytes = disk.contents(NAME);
    for (i, batch) in bytes.chunks_mut(BLOCK).enumerate() {
        let sequence = last - (count - 1 - i) as u64;
        batch[32..40].copy_from_slice(&sequence.to_le_bytes());
        let end = 64 + u32::from_le_bytes(batch[48..52].try_into().unwrap()) as usize;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&batch[..60]);
        crc.update(&batch[64..end]);
        batch[60..64].copy_from_slice(&crc.finalize().to_le_bytes());
    }
    disk.set_contents(NAME, bytes);
    disk
}

#[test]
fn a_batch_with_the_largest_sequence_is_damage() {
    for count in 1..=3 {
        let disk = log(count, u64::MAX);
        let before = disk.contents(NAME);
        let Err(Error::Corrupt {
            segment, offset, ..
        }) = open(&disk)
        else {
            panic!("{count} batches: not refused as damage");
        };
        assert_eq!((segment, offset), (1, ((count - 1) * BLOCK) as u64));
        assert!(disk.contents(NAME) == before, "the log changed");
    }
}

/// Otherwise a write would be confirmed and the next opening would refuse the log.
#[test]
fn the_largest_sequence_is_never_written() {
    let disk = log(2, u64::MAX - 2);
    let wal = open(&disk).unwrap();
    put(&wal, b"the last one").unwrap();
    let before = disk.contents(NAME);
    let result = put(&wal, b"no number left");
    assert!(matches!(result, Err(Error::Failed(_))), "{result:?}");
    assert!(put(&wal, b"again").is_err());
    drop(wal);
    assert!(disk.contents(NAME) == before, "the log changed");

    let wal = open(&disk).unwrap();
    let mut records = Vec::new();
    wal.replay(Lsn::FIRST, |_, record| {
        records.push(record.to_vec());
        Ok(())
    })
    .unwrap();
    assert_eq!(records, [&b"record"[..], b"record", b"the last one"]);
}
