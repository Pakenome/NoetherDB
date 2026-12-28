//! Power cuts, damaged bytes and disk failures.

mod common;

use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use common::{Disk, Rng};
use noether_wal::{ALIGNMENT, Error, Lsn, Options, Wal};
use proptest::prelude::*;

const DB: [u8; 16] = *b"0123456789abcdef";
const HEADER: usize = 64;

fn open(disk: &Disk) -> Result<Wal<Disk>, Error> {
    let mut options = Options::default();
    options.segment_size = 2 * ALIGNMENT;
    Wal::open(disk.clone(), DB, Lsn::FIRST, options)
}

fn put(wal: &Wal<Disk>, record: &[u8]) -> Lsn {
    let lsn = wal.append(record).unwrap();
    wal.wait_durable(lsn).unwrap();
    lsn
}

fn read(wal: &Wal<Disk>) -> Vec<Vec<u8>> {
    let mut records = Vec::new();
    wal.replay(Lsn::FIRST, |lsn, r| {
        records.push(r.to_vec());
        assert_eq!(lsn.0, records.len() as u64);
        Ok(())
    })
    .unwrap();
    records
}

fn segment(number: u64) -> String {
    format!("{number:016x}.wal")
}

/// A write cut at every possible byte: earlier batches stay, the last one is
/// there only if it was written completely.
#[test]
fn a_write_cut_at_any_byte_is_all_or_nothing() {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    put(&wal, b"first");
    put(&wal, &[7; 5000]); // Two blocks, in a new segment.
    wal.close().unwrap();
    let whole = disk.contents(&segment(2));
    assert_eq!(whole.len(), 2 * ALIGNMENT as usize);

    for cut in 0..=whole.len() {
        let disk = disk.snapshot();
        disk.set_contents(&segment(2), whole[..cut].to_vec());
        let wal = open(&disk).unwrap();
        let complete = cut == whole.len();
        assert_eq!(read(&wal).len(), 1 + usize::from(complete), "cut at {cut}");
        assert_eq!(wal.discarded().is_some(), cut > 0 && !complete);
        // The log keeps working and the result is stable.
        put(&wal, b"after");
        let records = read(&wal);
        drop(wal);
        assert_eq!(read(&open(&disk).unwrap()), records);
    }
}

/// One damaged byte is never returned as data. It stops the log from opening,
/// except in the last batch, where it looks like an interrupted write.
#[test]
fn damage_to_acknowledged_batches_is_never_silent() {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    let records: Vec<Vec<u8>> = (1..=4u8).map(|i| vec![i; 40]).collect();
    for record in &records {
        put(&wal, record);
    }
    wal.close().unwrap();
    let used = HEADER + 4 + 40;

    for batch in 0..4usize {
        let name = segment(batch as u64 / 2 + 1);
        let start = batch % 2 * ALIGNMENT as usize;
        for at in 0..used {
            let disk = disk.snapshot();
            let mut bytes = disk.contents(&name);
            bytes[start + at] ^= 0x10;
            disk.set_contents(&name, bytes.clone());
            match open(&disk) {
                Ok(wal) => {
                    assert_eq!(batch, 3, "damage in batch {batch}, byte {at} was hidden");
                    assert!(!(6..8).contains(&at));
                    assert_eq!(read(&wal), records[..3]);
                    assert!(wal.discarded().is_some());
                }
                Err(Error::Corrupt { .. }) => {
                    assert!(batch < 3);
                    assert_eq!(disk.contents(&name), bytes, "a refused log was changed");
                }
                // Another version is never taken for an interrupted write.
                Err(Error::UnsupportedVersion) => {
                    assert!((6..8).contains(&at));
                    assert_eq!(disk.contents(&name), bytes, "a refused log was changed");
                }
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        // Padding is not data.
        let disk = disk.snapshot();
        let mut bytes = disk.contents(&name);
        bytes[start + used] ^= 0x10;
        disk.set_contents(&name, bytes);
        assert_eq!(read(&open(&disk).unwrap()), records);
    }
}

/// Only one batch is written at a time, so damage beyond it is never a crash.
#[test]
fn damage_to_more_than_an_interrupted_write_is_refused() {
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    for i in 1..=4u8 {
        put(&wal, &[i; 40]);
    }
    wal.close().unwrap();
    let damage = |disk: &Disk, name: &str, at: usize| {
        let mut bytes = disk.contents(name);
        bytes[at] ^= 0x10;
        disk.set_contents(name, bytes);
    };
    let block = ALIGNMENT as usize;

    // Both batches of the last segment.
    let both = disk.snapshot();
    damage(&both, &segment(2), HEADER + 10);
    damage(&both, &segment(2), block + HEADER + 10);
    assert!(matches!(open(&both), Err(Error::Corrupt { .. })));

    // The last batch, when an empty segment was already created after it.
    let rotated = disk.snapshot();
    damage(&rotated, &segment(2), block + HEADER + 10);
    rotated.set_contents(&segment(3), Vec::new());
    assert!(matches!(open(&rotated), Err(Error::Corrupt { .. })));
    assert_eq!(rotated.names().len(), 3);
}

/// A user can store bytes that look like a batch. Without the database id,
/// they must not be able to stop recovery after a torn write.
#[test]
fn user_data_that_imitates_a_batch_does_not_block_recovery() {
    let other = Disk::default();
    let wal = Wal::open(other.clone(), [9; 16], Lsn::FIRST, Options::default()).unwrap();
    for _ in 0..3 {
        put(&wal, b"forged");
    }
    wal.close().unwrap();
    let forged = other.contents(&segment(1));

    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    put(&wal, b"first");
    // Places the forged batches exactly on block boundaries.
    let mut record = vec![0; ALIGNMENT as usize - HEADER - 4];
    record.extend_from_slice(&forged);
    put(&wal, &record);
    wal.close().unwrap();

    let mut bytes = disk.contents(&segment(2));
    bytes[..512].fill(0); // The sector with the real header never hit the disk.
    disk.set_contents(&segment(2), bytes);
    let wal = open(&disk).unwrap();
    assert_eq!(read(&wal), [b"first".to_vec()]);
}

#[test]
fn nothing_is_acknowledged_before_the_sync_and_waiting_records_share_the_next() {
    let disk = Disk::default();
    let wal = Arc::new(open(&disk).unwrap());
    let before = disk.syncs();
    disk.hold_syncs();
    let first = wal.append(b"a").unwrap();
    disk.wait_for_held_sync();
    for _ in 0..49 {
        wal.append(b"b").unwrap();
    }
    let last = wal.append(b"b").unwrap();

    let (sender, acknowledged) = mpsc::channel();
    let waiter = thread::spawn({
        let wal = Arc::clone(&wal);
        move || {
            wal.wait_durable(first).unwrap();
            sender.send(()).unwrap();
        }
    });
    assert!(
        acknowledged
            .recv_timeout(Duration::from_millis(100))
            .is_err()
    );
    assert!(!wal.is_durable(first));

    disk.release_syncs();
    wal.wait_durable(last).unwrap();
    acknowledged.recv().unwrap();
    waiter.join().unwrap();
    assert_eq!(disk.syncs() - before, 2);
}

#[test]
fn a_disk_failure_stops_the_log_without_retrying() {
    type Break = fn(&Disk);
    let failures: [Break; 3] = [
        |d| d.fail_sync_after(0),
        |d| d.fail_write_after(0),
        |d| d.panic_on_write(),
    ];
    for fail in failures {
        let disk = Disk::default();
        let wal = open(&disk).unwrap();
        put(&wal, b"safe");
        fail(&disk);
        let lsn = wal.append(b"lost").unwrap();
        assert!(matches!(wal.wait_durable(lsn), Err(Error::Failed(_))));
        let writes = disk.writes();
        assert!(matches!(wal.append(b"more"), Err(Error::Failed(_))));
        assert!(!wal.is_durable(lsn));
        wal.wait_durable(Lsn(1)).unwrap();
        assert!(matches!(wal.close(), Err(Error::Failed(_))));
        assert_eq!(disk.writes(), writes);
    }
}

/// After a failed sync, the system can keep the batch in its cache marked as
/// clean. Reopening without a reboot must not build on top of it.
#[test]
fn a_batch_left_only_in_the_cache_is_made_durable_when_reopening() {
    for seed in 0..64 {
        let disk = Disk::default();
        let wal = open(&disk).unwrap();
        put(&wal, b"safe");
        disk.fail_sync_after(0);
        wal.append(b"cached").unwrap();
        assert!(wal.close().is_err());
        disk.heal();

        let wal = open(&disk).unwrap();
        put(&wal, b"after");
        let expected = read(&wal);
        drop(wal);
        let wal = open(&disk.crash(&mut Rng(seed))).unwrap();
        assert_eq!(read(&wal), expected);
    }
}

#[derive(Clone, Debug)]
enum Step {
    Append(usize),
    /// Waits for everything appended so far.
    Wait,
    Crash(u64),
    /// The disk fails after this many syncs, then the power goes out.
    FailAndCrash(usize, u64),
}

fn step() -> impl Strategy<Value = Step> {
    prop_oneof![
        6 => (1usize..9000).prop_map(Step::Append),
        3 => Just(Step::Wait),
        1 => any::<u64>().prop_map(Step::Crash),
        1 => (0usize..3, any::<u64>()).prop_map(|(n, seed)| Step::FailAndCrash(n, seed)),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::with_cases(512) })]

    /// After any sequence of crashes, the log has a prefix of what was appended
    /// and everything that was acknowledged.
    #[test]
    fn crashes_never_lose_acknowledged_records(steps in prop::collection::vec(step(), 1..40)) {
        let mut disk = Disk::default();
        let mut wal = open(&disk).unwrap();
        let mut model: Vec<Vec<u8>> = Vec::new();
        let mut acknowledged = 0;
        for (i, step) in steps.into_iter().enumerate() {
            let seed = match step {
                Step::Append(len) => {
                    let record = vec![i as u8; len];
                    if wal.append(&record).is_ok() {
                        model.push(record);
                    }
                    continue;
                }
                Step::Wait => {
                    if !model.is_empty() && wal.wait_durable(Lsn(model.len() as u64)).is_ok() {
                        acknowledged = model.len();
                    }
                    continue;
                }
                Step::Crash(seed) => seed,
                Step::FailAndCrash(syncs, seed) => {
                    disk.fail_sync_after(syncs);
                    for _ in 0..3 {
                        if wal.append(b"during failure").is_ok() {
                            model.push(b"during failure".to_vec());
                        }
                        if wal.wait_durable(Lsn(model.len() as u64)).is_ok() {
                            acknowledged = model.len();
                        }
                    }
                    seed
                }
            };
            let mut rng = Rng(seed);
            let durable = wal.durable_end().0 as usize - 1;
            let crashed = disk.crash(&mut rng);
            drop(wal);
            disk = crashed;
            if rng.coin() {
                // The power goes out again during recovery.
                drop(open(&disk).unwrap());
                disk = disk.crash(&mut rng);
            }
            wal = open(&disk).unwrap();
            let records = read(&wal);
            prop_assert!(records.len() >= acknowledged.max(durable));
            prop_assert!(records.len() <= model.len());
            prop_assert_eq!(&records[..], &model[..records.len()]);
            model = records;
            acknowledged = model.len();
        }
    }
}
