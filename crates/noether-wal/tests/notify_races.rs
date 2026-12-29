//! News about records while others are added, fail or use the log again.

mod common;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::SeqCst};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use common::{Disk, Rng};
use noether_wal::{Lsn, Options, Wal};

const PATIENCE: Duration = Duration::from_secs(20);

fn open(disk: &Disk) -> Wal<Disk> {
    Wal::open(disk.clone(), [7; 16], Lsn::FIRST, Options::default()).unwrap()
}

/// Records are added at any moment of a batch, and the disk fails at any sync. Each
/// one gets one answer, and a success is still there after a power cut.
#[test]
fn every_record_gets_one_true_answer() {
    const THREADS: usize = 4;
    const RECORDS: usize = 150;
    let mut failures = 0;
    for seed in 0..400u64 {
        // How many failures are reached depends on the computer.
        if seed >= 40 && failures > 5 {
            break;
        }
        let disk = Disk::default();
        let wal = open(&disk);
        disk.fail_sync_after(Rng(seed).below(8));
        let answers = Arc::new(Mutex::new(Vec::new()));
        let added = AtomicUsize::new(0);
        thread::scope(|scope| {
            for t in 0..THREADS {
                let (wal, answers, added) = (&wal, &answers, &added);
                scope.spawn(move || {
                    let mut rng = Rng(seed * 100 + t as u64);
                    for _ in 0..RECORDS {
                        let Ok(lsn) = wal.append(&[t as u8; 50]) else {
                            return;
                        };
                        added.fetch_add(1, SeqCst);
                        if rng.coin() {
                            thread::yield_now();
                        }
                        let answers = Arc::clone(answers);
                        wal.on_durable(lsn, move |result| {
                            answers.lock().unwrap().push((lsn, result.is_ok()));
                        });
                    }
                });
            }
        });
        failures += usize::from(wal.close().is_err());
        let answers = answers.lock().unwrap();
        assert_eq!(answers.len(), added.into_inner(), "seed {seed}");
        let after = open(&disk.crash(&mut Rng(seed)));
        for (lsn, confirmed) in answers.iter() {
            assert!(!confirmed || *lsn < after.next_lsn(), "seed {seed}: lost");
        }
    }
    assert!(failures > 5, "only {failures} failures");
}

/// The news is told without any lock, so it can lead to more records, even while the
/// log closes or after it failed.
#[test]
fn the_news_can_use_the_log() {
    for fails in [false, true] {
        let disk = Disk::default();
        let wal = Arc::new(open(&disk));
        disk.hold_syncs();
        let first = wal.append(b"first").unwrap();
        disk.wait_for_held_sync();
        let (tell, told) = channel();
        let weak = Arc::downgrade(&wal);
        wal.on_durable(first, move |result| {
            // The test keeps the log until it hears of this.
            let wal = weak.upgrade().unwrap();
            let _ = (wal.unwritten(), wal.written(), wal.is_durable(first));
            let second = wal.try_append(b"second");
            assert_eq!(second.is_err(), result.is_err());
            let lsn = second.ok().flatten().unwrap_or(first);
            let again = tell.clone();
            wal.on_durable(lsn, move |result| again.send(result.is_ok()).unwrap());
            drop(wal);
            tell.send(result.is_ok()).unwrap();
        });
        if fails {
            disk.fail_sync_after(0);
        }
        disk.release_syncs();
        for _ in 0..2 {
            assert_eq!(told.recv_timeout(PATIENCE).unwrap(), !fails);
        }
        assert!(told.recv_timeout(PATIENCE).is_err(), "told again");
    }
}

/// At any moment, what was added is in one of the two counts.
#[test]
fn no_byte_is_ever_missing_from_the_counts() {
    let disk = Disk::default();
    let wal = open(&disk);
    let (added, done) = (AtomicU64::new(0), AtomicBool::new(false));
    thread::scope(|scope| {
        scope.spawn(|| {
            for i in 0..3000 {
                wal.append(&[1; 3000]).unwrap();
                added.fetch_add(3000, SeqCst);
                if i % 3 == 0 {
                    thread::yield_now();
                }
            }
            done.store(true, SeqCst);
        });
        scope.spawn(|| {
            while !done.load(SeqCst) {
                let added = added.load(SeqCst);
                // In the order that the storage uses.
                let unwritten = wal.unwritten();
                let counted = unwritten + wal.written();
                assert!(counted >= added, "{} bytes missing", added - counted);
            }
        });
    });
}
