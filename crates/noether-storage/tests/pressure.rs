//! A cache much smaller than the work, and space that was set aside for writes
//! that did not happen.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::io;
use std::ops::Bound;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use common::{Disk, Rng, SimFile};
use noether_storage::{Db, Error, Options};
use noether_wal::Dir;

const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
/// Longer than an answer about the free space is reused.
const NOTICE: Duration = Duration::from_millis(600);

type Values = BTreeMap<Vec<u8>, Vec<u8>>;

fn open<D: Dir + Clone>(dir: &D, max_log_size: u64, cache_pages: usize) -> Result<Db<D>, Error> {
    let mut options = Options::default();
    options.cache_pages = cache_pages;
    options.max_log_size = max_log_size;
    options.reserve = RESERVE;
    Db::open_in(dir.clone(), dir.clone(), options)
}

/// Fails a whole test instead of blocking forever.
fn within(seconds: u64, test: impl FnOnce() + Send + 'static) {
    let (sender, finished) = mpsc::channel();
    let thread = thread::spawn(move || {
        test();
        let _ = sender.send(());
    });
    match finished.recv_timeout(Duration::from_secs(seconds)) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("still running after {seconds} s"),
        _ => thread.join().unwrap(),
    }
}

fn check(db: &Db<Disk>, expected: &Values, context: &str) {
    let space = db.namespace(b"a").unwrap().unwrap();
    for (key, value) in expected {
        assert!(space.get(key).unwrap().as_ref() == Some(value), "{context}");
    }
    let report = db.verify_shared().unwrap();
    let keys = expected.len() as u64;
    assert_eq!((report.keys, report.leaked), (keys, 0), "{context}");
}

/// Long keys that differ at the end, so that the tree gets several levels.
fn key(t: u8, i: usize) -> Vec<u8> {
    let mut key = vec![7; 500];
    key.extend_from_slice(&(i as u16).to_be_bytes());
    key.push(t);
    key
}

/// Many threads share the smallest cache, and each operation needs many pages. No
/// checkpoint is due, so only they can clean it.
#[test]
fn the_smallest_cache_serves_many_threads() {
    within(100, || {
        for threads in [16u8, 64, 200] {
            let disk = Disk::default();
            let db = open(&disk, 1024 * MIB, 256).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            let mut expected = Values::new();
            for round in 0..3u64 {
                let writers = thread::scope(|scope| {
                    let run = |t: u8| {
                        let space = &space;
                        move || {
                            let mut rng = Rng(round << 8 | u64::from(t));
                            let mut mine = Values::new();
                            for i in 0..2400 / usize::from(threads) {
                                let key = key(t, rng.below(40));
                                match rng.below(10) {
                                    0..6 => {
                                        let len = [10, 1000, 60_000][rng.below(3)];
                                        let value = vec![i as u8; len];
                                        space.put(&key, &value).unwrap();
                                        mine.insert(key, value);
                                    }
                                    6 => {
                                        space.put(&key, b"x").unwrap();
                                        space.delete(&key).unwrap();
                                        mine.insert(key, Vec::new());
                                    }
                                    7 => {
                                        let from = Bound::Included(&key[..]);
                                        let to = Bound::Unbounded;
                                        space.range_scan(from, to, 20, 1 << 18).unwrap();
                                    }
                                    _ => {
                                        let found = space.get(&key).unwrap();
                                        if let Some(value) = mine.get(&key) {
                                            let value = Some(value).filter(|v| !v.is_empty());
                                            assert!(found.as_ref() == value);
                                        }
                                    }
                                }
                            }
                            mine
                        }
                    };
                    let writers: Vec<_> = (0..threads).map(|t| scope.spawn(run(t))).collect();
                    let results = writers.into_iter().map(|w| w.join().unwrap());
                    results.collect::<Vec<_>>()
                });
                expected.extend(writers.into_iter().flatten());
                expected.retain(|_, value| !value.is_empty());
                if round == 1 {
                    // Nothing is left to write, so reads must not wait for that.
                    db.checkpoint().unwrap();
                    let writes = disk.writes();
                    check(&db, &expected, "after a checkpoint");
                    assert_eq!(disk.writes(), writes);
                }
                check(&db, &expected, &format!("{threads} threads, round {round}"));
            }
            let crashed = disk.crash(&mut Rng(u64::from(threads)));
            drop(db);
            check(&open(&crashed, MIB, 256).unwrap(), &expected, "crash");
        }
    });
}

/// The log changes far more pages than the cache holds, and the power goes out
/// again in the middle of reading it.
#[test]
fn recovery_of_a_log_much_larger_than_the_cache() {
    within(100, || {
        for seed in 0..4 {
            let mut rng = Rng(seed);
            let disk = Disk::default();
            let db = open(&disk, 1024 * MIB, 16 << 10).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            let mut expected = Values::new();
            for i in 0..2500u32 {
                if i == 300 {
                    db.checkpoint().unwrap();
                }
                let key = key(0, rng.below(900));
                if rng.below(5) == 0 {
                    space.delete(&key).unwrap();
                    expected.remove(&key);
                } else {
                    let value = vec![i as u8; [10, 1000, 9000, 60_000][rng.below(4)]];
                    space.put(&key, &value).unwrap();
                    expected.insert(key, value);
                }
            }
            let log: usize = disk
                .names()
                .iter()
                .filter(|name| name.ends_with(".wal"))
                .map(|name| disk.contents(name).len())
                .sum();
            assert!(log > 20 << 20, "the log only has {log} bytes");
            let mut crashed = disk.crash(&mut rng);
            drop(db);
            for writes in [30, 700, 2000] {
                crashed.fail_write_after(writes);
                assert!(open(&crashed, MIB, 256).is_err(), "{writes} writes");
                crashed = crashed.crash(&mut rng);
            }
            let db = open(&crashed, MIB, 256).unwrap();
            check(&db, &expected, &format!("seed {seed}"));
            db.close().unwrap();
            check(&open(&crashed, MIB, 256).unwrap(), &expected, "closed");
        }
    });
}

/// Disk on which the question about the free space can fail.
#[derive(Clone, Default)]
struct Asked {
    disk: Disk,
    /// 0 to answer, 1 to fail, 2 to panic.
    how: Arc<AtomicU8>,
}

impl Dir for Asked {
    type File = SimFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.disk.list()
    }

    fn create(&self, name: &str) -> io::Result<SimFile> {
        self.disk.create(name)
    }

    fn open(&self, name: &str) -> io::Result<SimFile> {
        self.disk.open(name)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.disk.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        self.disk.sync()
    }

    fn free_space(&self) -> io::Result<u64> {
        match self.how.load(Ordering::Relaxed) {
            0 => self.disk.free_space(),
            1 => Err(io::Error::other("injected failure")),
            _ => panic!("injected panic"),
        }
    }
}

/// Every way for a write to fail gives back the space it was going to use. If one
/// did not, the last writes, with room for a single one, would be refused.
#[test]
fn failed_writes_give_their_space_back() {
    const TIMES: usize = 300;
    let dir = Asked::default();
    let db = open(&dir, MIB, 256).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"k", b"1").unwrap();
    let leave = |free| {
        dir.disk.set_free_space(Some(free));
        thread::sleep(NOTICE);
    };
    let works = |what: &str| {
        db.checkpoint().unwrap();
        leave(RESERVE / 2 + 200 * KIB);
        let result = space.put(b"k", b"2");
        assert!(result.is_ok(), "after {what}: {result:?}");
        leave(RESERVE + 600 * KIB);
        // Needs the file to grow, once the free pages end.
        for i in 0..5u8 {
            let result = space.put(&[i], &[i; 60_000]);
            assert!(result.is_ok(), "after {what}, growing: {result:?}");
            space.delete(&[i]).unwrap();
        }
    };
    works("nothing");

    leave(0);
    for i in 0..TIMES {
        assert!(matches!(space.put(b"k", b"3"), Err(Error::DiskFull)));
        assert!(matches!(space.delete(b"k"), Err(Error::DiskFull)));
        let name = i.to_be_bytes();
        let created = db.create_namespace(&name).map(drop);
        assert!(matches!(created, Err(Error::DiskFull)));
    }
    works("refusals");

    // Enough for the log, but not for the file.
    leave(RESERVE - MIB);
    let mut refused = 0;
    for i in 0..TIMES as u32 {
        match space.put(&i.to_be_bytes(), &[1; 60_000]) {
            Err(Error::DiskFull) => refused += 1,
            result => result.unwrap(),
        }
    }
    assert!(refused > TIMES / 2);
    works("refused growths");

    leave(0);
    for how in [1, 2] {
        dir.how.store(how, Ordering::Relaxed);
        for _ in 0..TIMES {
            let result = catch_unwind(AssertUnwindSafe(|| space.put(b"k", b"4")));
            match how {
                1 => assert!(matches!(result, Ok(Err(_)))),
                _ => assert!(result.is_err()),
            }
        }
        dir.how.store(0, Ordering::Relaxed);
        works(if how == 1 { "errors" } else { "panics" });
        leave(0);
    }
    db.verify_shared().unwrap();
}

/// The log just moved to its second segment, whose first batch is still being
/// written. The first one can be removed right after that.
#[test]
fn a_write_during_a_segment_change_waits_for_the_old_one() {
    within(30, || {
        let disk = Disk::default();
        // Segments of 4 MiB.
        let db = open(&disk, 64 * MIB, 4096).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        let segments = || {
            let names = disk.names();
            names.iter().filter(|name| name.ends_with(".wal")).count()
        };
        // The next write of this size does not fit in the first segment.
        while disk.contents("0000000000000001.wal").len() < (4 << 20) - 60_000 {
            space.put(b"k", &[1; 60_000]).unwrap();
        }
        assert_eq!(segments(), 1);
        thread::scope(|scope| {
            disk.hold_syncs();
            scope.spawn(|| space.put(b"k", &[2; 60_000]).unwrap());
            while segments() < 2 {
                thread::sleep(Duration::from_millis(1));
            }
            disk.wait_for_held_sync();
            disk.set_free_space(Some(RESERVE / 2 - MIB));
            thread::sleep(NOTICE);
            let small = scope.spawn(|| space.put(b"other", b"small"));
            thread::sleep(Duration::from_millis(300));
            disk.release_syncs();
            let result = small.join().unwrap();
            db.checkpoint().unwrap();
            space.put(b"other", b"small").unwrap();
            assert!(
                result.is_ok(),
                "{result:?}, although a checkpoint was enough"
            );
        });
    });
}
