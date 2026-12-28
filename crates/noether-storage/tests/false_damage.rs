//! A healthy database is never told as damaged, wherever the power goes out.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::thread;

use common::{Disk, Rng};
use noether_storage::{Db, Error, Options};

const THREADS: u8 = 4;
const KEYS: u64 = 500;

fn open(disks: &(Disk, Disk)) -> Result<Db<Disk>, Error> {
    let mut options = Options::default();
    // Far fewer pages than the data has, so they go to the disk and back all the time.
    options.cache_pages = 256;
    options.max_log_size = 1 << 20;
    Db::open_in(disks.0.clone(), disks.1.clone(), options)
}

/// Opens it and reads every page. Returns whether the end of the log was cut.
fn check(disks: &(Disk, Disk), what: &str) -> bool {
    let db = open(disks).unwrap_or_else(|e| panic!("{what}: {e}"));
    for name in 0..THREADS {
        let space = db.namespace(&[name]).unwrap().unwrap();
        let all = space.range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX);
        all.unwrap_or_else(|e| panic!("{what}: {e}"));
    }
    db.verify_shared().unwrap_or_else(|e| panic!("{what}: {e}"));
    db.discarded().is_some()
}

#[test]
fn a_healthy_database_is_never_told_as_damaged() {
    let mut disks = <(Disk, Disk)>::default();
    let db = open(&disks).unwrap();
    for name in 0..THREADS {
        let space = db.create_namespace(&[name]).unwrap();
        for key in 0..KEYS {
            space.put(&key.to_be_bytes(), &[name; 1500]).unwrap();
        }
    }
    drop(db);
    let mut rng = Rng(1);
    let (mut cuts, mut interrupted) = (0, 0);
    let mut rounds = 0;
    // Usually a few rounds. It goes on only until some end of the log was cut, which
    // depends on the threads: with two cores, it was about one round in ten.
    while rounds < 3 || (cuts == 0 && rounds < 100) {
        let round = rounds;
        rounds += 1;
        let db = open(&disks).unwrap();
        let (stop, writes) = (AtomicBool::new(false), AtomicU64::new(0));
        let crashed = thread::scope(|scope| {
            for name in 0..THREADS {
                let (db, stop, writes) = (&db, &stop, &writes);
                scope.spawn(move || {
                    let mut rng = Rng(round * 10 + u64::from(name) + 1);
                    let space = db.namespace(&[name]).unwrap().unwrap();
                    while !stop.load(Relaxed) {
                        let key = (rng.next() % KEYS).to_be_bytes();
                        let value = vec![round as u8; rng.below(6000)];
                        // Some are not waited for, so the cut finds them on the way.
                        drop(space.start_put(&key, &value).unwrap());
                        space.get(&(rng.next() % KEYS).to_be_bytes()).unwrap();
                        writes.fetch_add(1, Relaxed);
                    }
                });
            }
            let wanted = 200 + rng.next() % 1500;
            while writes.load(Relaxed) < wanted {
                thread::yield_now();
            }
            let crashed = disks.0.crash_both(&disks.1, &mut rng);
            stop.store(true, Relaxed);
            crashed
        });
        drop(db);
        let copy = || (crashed.0.snapshot(), crashed.1.snapshot());
        let was_cut = check(&copy(), "after the cut");
        cuts += u32::from(was_cut);
        if round >= 3 && !was_cut {
            // Only the cut is still missing, so the slow part is not repeated.
            disks = crashed;
            continue;
        }
        // The power goes out again during the recovery, or just after it.
        for after in [0, 1, 2, 3, 5, 9, 20, 60, 200] {
            for which in 0..2 {
                for sync in [false, true] {
                    let disks = copy();
                    let disk = [&disks.0, &disks.1][which];
                    if sync {
                        disk.fail_sync_after(after);
                    } else {
                        disk.fail_write_after(after);
                    }
                    let opened = open(&disks);
                    interrupted += u32::from(opened.is_err());
                    if let Err(e) = &opened {
                        assert!(!matches!(e, Error::Corrupt { .. }), "{e}");
                    }
                    let again = disks.0.crash_both(&disks.1, &mut rng);
                    drop(opened);
                    let what = format!("round {round}, {which} {sync} {after}");
                    check(&again, &what);
                }
            }
        }
        disks = crashed;
    }
    // Otherwise it proves nothing.
    assert!(cuts > 0 && interrupted > 0, "{cuts} {interrupted}");
    println!("{rounds} rounds, {cuts} cuts of the log, {interrupted} interrupted openings");
}
