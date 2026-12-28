//! Operations that do not wait, against a disk that fails or loses its power.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::thread;

use common::{Disk, Rng};
use noether_storage::{Db, Error, Options};

const WRITERS: u64 = 3;
const KEYS: u64 = 12;
/// The disk fails before this many syncs, when it does.
const SYNCS: u64 = 170;

fn open(disk: &Disk) -> Db<Disk> {
    let mut options = Options::default();
    options.cache_pages = 256;
    // Checkpoints happen during the test.
    options.max_log_size = 1 << 20;
    Db::open_in(disk.clone(), disk.clone(), options).unwrap()
}

fn key(writer: u64, key: u64) -> [u8; 2] {
    [writer as u8, key as u8]
}

/// The version that a value starts with.
fn version(value: &[u8]) -> u64 {
    u64::from_le_bytes(value[..8].try_into().unwrap())
}

/// Highest version of each key that someone was told about, by a write or a read.
type Known = Arc<Mutex<Vec<u64>>>;

fn learn(known: &Known, writer: u64, key: u64, version: u64) {
    let highest = &mut known.lock().unwrap()[(writer * KEYS + key) as usize];
    *highest = version.max(*highest);
}

/// Nobody hears of a change, not even through a read, that a power cut can undo. The
/// cut happens at any moment, or after a sync that failed.
#[test]
fn nothing_that_was_told_is_ever_undone() {
    let mut told_in_total = 0;
    for seed in 0..24u64 {
        let disk = Disk::default();
        let db = open(&disk);
        db.create_namespace(b"a").unwrap();
        let fails = seed % 2 == 0;
        if fails {
            disk.fail_sync_after(20 + Rng(seed).below(SYNCS as usize - 20));
        }
        let known: Known = Arc::new(Mutex::new(vec![0; (WRITERS * KEYS) as usize]));
        let (started, told) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
        let (stopped, undone) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
        let crashed = thread::scope(|scope| {
            for t in 0..WRITERS + 2 {
                let (db, known, started, told, stopped) = (&db, &known, &started, &told, &stopped);
                let (undone, disk) = (&undone, &disk);
                scope.spawn(move || {
                    let mut rng = Rng(seed * 1000 + t);
                    let mut run = || -> Result<(), Error> {
                        let a = db.namespace(b"a")?.unwrap();
                        for i in 1..=300 + SYNCS {
                            // How many syncs these take depends on the computer. Then the
                            // writers wait for each write, which takes at least one sync,
                            // until the disk fails.
                            let waits = i > 300;
                            if waits && (t >= WRITERS || !fails || disk.failures() > 0) {
                                break;
                            }
                            let (known, told) = (Arc::clone(known), Arc::clone(told));
                            let undone = Arc::clone(undone);
                            let k = rng.next() % KEYS;
                            if t < WRITERS {
                                let mut value = vec![t as u8; 8 + rng.below(4000)];
                                value[..8].copy_from_slice(&i.to_le_bytes());
                                let put = a.start_put(&key(t, k), &value)?;
                                started.fetch_add(1, SeqCst);
                                put.then(move |result| {
                                    told.fetch_add(1, SeqCst);
                                    undone.fetch_add(usize::from(result.is_err()), SeqCst);
                                    if result.is_ok() {
                                        learn(&known, t, k, i);
                                    }
                                });
                                if waits {
                                    // Returns once the write is durable.
                                    a.get(&key(t, k))?;
                                }
                                continue;
                            }
                            let w = rng.next() % WRITERS;
                            if t == WRITERS {
                                let get = a.start_get(&key(w, k))?;
                                started.fetch_add(1, SeqCst);
                                get.then(move |result| {
                                    told.fetch_add(1, SeqCst);
                                    undone.fetch_add(usize::from(result.is_err()), SeqCst);
                                    if let Ok(Some(value)) = result {
                                        learn(&known, w, k, version(&value));
                                    }
                                });
                                continue;
                            }
                            let (from, to) = (key(w, 0), key(w, u8::MAX.into()));
                            let (from, to) = (Bound::Included(&from[..]), Bound::Included(&to[..]));
                            let scan = a.start_range_scan(from, to, 100, usize::MAX)?;
                            started.fetch_add(1, SeqCst);
                            scan.then(move |result| {
                                told.fetch_add(1, SeqCst);
                                undone.fetch_add(usize::from(result.is_err()), SeqCst);
                                for (key, value) in result.into_iter().flat_map(|s| s.items) {
                                    learn(&known, w, key[1].into(), version(&value));
                                }
                            });
                        }
                        Ok(())
                    };
                    if let Err(e) = run() {
                        assert!(fails && matches!(e, Error::Failed(_)), "{e}");
                        stopped.fetch_add(1, SeqCst);
                    }
                });
            }
            if fails {
                return None;
            }
            while told.load(SeqCst) < 100 * (1 + seed as usize % 9) {
                thread::yield_now();
            }
            let before = known.lock().unwrap().clone();
            Some((before, disk.crash(&mut Rng(seed))))
        });
        let closed = db.close();
        // The failure can come after every operation started, or even while closing.
        let failed = stopped.into_inner() + undone.load(SeqCst) > 0;
        assert!(closed.is_err() || !failed, "seed {seed}: hidden failure");
        assert_eq!(disk.failures() > 0, fails, "seed {seed}: not reached");
        assert_eq!(closed.is_err(), fails, "seed {seed}: {closed:?}");
        assert_eq!(told.load(SeqCst), started.into_inner(), "seed {seed}");
        let (known, crashed) = crashed.unwrap_or_else(|| {
            let known = known.lock().unwrap().clone();
            (known, disk.crash(&mut Rng(seed)))
        });
        let db = open(&crashed);
        db.verify_shared().unwrap();
        let a = db.namespace(b"a").unwrap().unwrap();
        for w in 0..WRITERS {
            for k in 0..KEYS {
                let expected = known[(w * KEYS + k) as usize];
                let value = a.get(&key(w, k)).unwrap();
                let found = value.map_or(0, |value| version(&value));
                assert!(found >= expected, "seed {seed}: {found} < {expected}");
                told_in_total += expected;
            }
        }
    }
    assert!(told_in_total > 0);
}

/// What is missing can also be a change that is not durable yet.
#[test]
fn an_absence_that_can_be_undone_is_pending() {
    let disk = Disk::default();
    let db = open(&disk);
    let a = db.create_namespace(b"a").unwrap();
    a.put(b"k", b"1").unwrap();
    disk.hold_syncs();
    let first = a.start_delete(b"k").unwrap();
    // Changes nothing, but its success says that the key is gone.
    let second = a.start_delete(b"k").unwrap();
    let get = a.start_get(b"k").unwrap();
    let scan = a.start_range_scan(Bound::Unbounded, Bound::Unbounded, 10, 100);
    let scan = scan.unwrap();
    assert!(!first.is_durable() && !second.is_durable());
    assert!(!get.is_durable() && !scan.is_durable());
    disk.release_syncs();
    second.wait().unwrap();
    assert_eq!(get.wait().unwrap(), None);
    assert!(scan.wait().unwrap().items.is_empty());
    first.wait().unwrap();
}
