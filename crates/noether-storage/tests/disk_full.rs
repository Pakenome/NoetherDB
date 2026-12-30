//! The disk fills up at any moment: nothing is done by halves, reads go on, and
//! everything acknowledged survives a crash.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::io;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use common::{Disk, Rng, SimFile};
use noether_storage::{Db, Error, Options};
use noether_wal::{Dir, LogFile};

const PAGE: usize = 4096;
const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
/// Longer than an answer about the free space is reused.
const NOTICE: Duration = Duration::from_millis(600);

type Model = BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, Vec<u8>>>;

fn open<D: Dir + Clone>(dir: &D, max_log_size: u64) -> Result<Db<D>, Error> {
    open_with(dir, max_log_size, 256)
}

fn open_with<D: Dir + Clone>(dir: &D, max_log_size: u64, cache: usize) -> Result<Db<D>, Error> {
    let mut options = Options::default();
    options.cache_pages = cache;
    options.max_log_size = max_log_size;
    options.reserve = RESERVE;
    Db::open_in(dir.clone(), dir.clone(), options)
}

/// Whether it was refused for lack of space. No other error is accepted.
fn is_full<T>(result: Result<T, Error>, context: &str) -> bool {
    match result {
        Ok(_) => false,
        Err(Error::DiskFull) => true,
        Err(e) => panic!("{context}: {e}"),
    }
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

/// Compares every key by scan and by get, and the pages in use with the bitmaps.
fn check<D: Dir>(db: &Db<D>, model: &Model, context: &str) {
    let mut keys = 0;
    for (name, expected) in model {
        let space = db.namespace(name).unwrap().expect(context);
        let scan = space
            .range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX)
            .unwrap_or_else(|e| panic!("{context}: scan: {e}"));
        assert!(!scan.more);
        let found: BTreeMap<_, _> = scan.items.into_iter().collect();
        assert!(found == *expected, "{context}: wrong contents");
        for (key, value) in expected {
            let found = space.get(key).unwrap_or_else(|e| panic!("{context}: {e}"));
            assert!(found.as_ref() == Some(value), "{context}: wrong value");
        }
        keys += expected.len() as u64;
    }
    let report = db
        .verify_shared()
        .unwrap_or_else(|e| panic!("{context}: {e}"));
    assert_eq!((report.keys, report.leaked), (keys, 0), "{context}");
}

fn random_free_space(rng: &mut Rng) -> Option<u64> {
    let near = rng.below(600) as u64 * KIB;
    Some(match rng.below(8) {
        0 => 0,
        1 => near,
        2 => RESERVE / 4 + near,
        3 => RESERVE / 2 - near,
        4 => RESERVE / 2 + near,
        5 => RESERVE - near,
        6 => RESERVE + near,
        _ => return None,
    })
}

#[derive(Default)]
struct Seen {
    refused: AtomicUsize,
    accepted_low: AtomicUsize,
    crashes: AtomicUsize,
}

fn random_run(seed: u64, seen: &Seen) {
    let mut rng = Rng(seed);
    let mut disk = Disk::default();
    let mut db = open(&disk, MIB).unwrap();
    let mut model = Model::new();
    db.create_namespace(b"0").unwrap();
    model.insert(b"0".to_vec(), BTreeMap::new());
    let mut free = None;
    for step in 0..400 {
        let context = format!("seed {seed}, step {step}, free {free:?}");
        let names: Vec<_> = model.keys().cloned().collect();
        let name = &names[rng.below(names.len())];
        let key = vec![rng.below(60) as u8 + 1; 1 + rng.below(3) * 200];
        match rng.below(100) {
            0..55 => {
                let len = [10, 900, 3000, 9000, 60_000][rng.below(5)];
                let value = vec![rng.next() as u8; len];
                let space = db.namespace(name).unwrap().unwrap();
                if is_full(space.put(&key, &value), &context) {
                    seen.refused.fetch_add(1, Ordering::Relaxed);
                    let old = model[name].get(&key);
                    assert!(space.get(&key).unwrap().as_ref() == old, "{context}");
                } else {
                    if free.is_some_and(|free| free < RESERVE) {
                        seen.accepted_low.fetch_add(1, Ordering::Relaxed);
                    }
                    model.get_mut(name).unwrap().insert(key, value);
                }
            }
            55..75 => {
                let space = db.namespace(name).unwrap().unwrap();
                if is_full(space.delete(&key), &context) {
                    seen.refused.fetch_add(1, Ordering::Relaxed);
                    let old = model[name].get(&key);
                    assert!(space.get(&key).unwrap().as_ref() == old, "{context}");
                } else {
                    model.get_mut(name).unwrap().remove(&key);
                }
            }
            75..83 => {
                let mut name = vec![b'n'; 200];
                name.extend_from_slice(&(step as u32).to_be_bytes());
                if is_full(db.create_namespace(&name).map(drop), &context) {
                    seen.refused.fetch_add(1, Ordering::Relaxed);
                    assert!(db.namespace(&name).unwrap().is_none(), "{context}");
                } else {
                    model.insert(name, BTreeMap::new());
                }
            }
            83..91 => {
                free = random_free_space(&mut rng);
                disk.set_free_space(free);
                disk.wait_for_question();
            }
            91..94 => {
                let before = disk.contents("data").len();
                db.checkpoint().unwrap_or_else(|e| panic!("{context}: {e}"));
                assert_eq!(disk.contents("data").len(), before, "{context}");
            }
            94..96 => {
                let before = disk.contents("data").len();
                db.close().unwrap_or_else(|e| panic!("{context}: {e}"));
                db = open(&disk, MIB).unwrap_or_else(|e| panic!("{context}: {e}"));
                assert_eq!(disk.contents("data").len(), before, "{context}");
                check(&db, &model, &context);
            }
            96..99 => {
                seen.crashes.fetch_add(1, Ordering::Relaxed);
                let before = disk.contents("data").len();
                let crashed = disk.crash(&mut rng);
                drop(db);
                disk = crashed;
                let kept = disk.contents("data").len();
                free = if rng.coin() {
                    Some(rng.below(300) as u64 * KIB)
                } else {
                    random_free_space(&mut rng)
                };
                disk.set_free_space(free);
                db = match open(&disk, MIB) {
                    Ok(db) => db,
                    Err(Error::DiskFull) if kept < before => {
                        free = None;
                        disk.set_free_space(free);
                        open(&disk, MIB).unwrap_or_else(|e| panic!("{context}: {e}"))
                    }
                    Err(e) => panic!("{context}: kept {kept} of {before}: {e}"),
                };
                if kept == before {
                    assert_eq!(disk.contents("data").len(), before, "{context}");
                }
                check(&db, &model, &context);
            }
            _ => check(&db, &model, &context),
        }
    }
    check(&db, &model, &format!("seed {seed}, end"));
}

#[test]
fn random_operations_match_a_model_with_any_free_space() {
    let seeds: u64 = std::env::var("SEEDS").map_or(24, |n| n.parse().unwrap());
    let first: u64 = std::env::var("FIRST_SEED").map_or(0, |n| n.parse().unwrap());
    within(100, move || {
        let (seen, next) = (Seen::default(), AtomicUsize::new(0));
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    loop {
                        let seed = next.fetch_add(1, Ordering::Relaxed) as u64;
                        if seed >= seeds {
                            break;
                        }
                        random_run(first + seed, &seen);
                    }
                });
            }
        });
        for (what, count) in [
            ("refused", seen.refused),
            ("accepted below the reserve", seen.accepted_low),
            ("crashes", seen.crashes),
        ] {
            let count = count.into_inner();
            println!("{what}: {count}");
            assert!(count > 0, "never {what}");
        }
    });
}

/// The crash loses any part of the growth since the last checkpoint, and there is
/// little space or none to repeat it. Openings are refused, or interrupted by other
/// crashes, until there is space.
#[test]
fn growth_lost_in_a_crash_is_repeated_or_refused() {
    let (mut refused, mut opened) = (0, 0);
    for seed in 0..150 {
        let mut rng = Rng(seed);
        let disk = Disk::default();
        let db = open(&disk, 16 * MIB).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        let mut values = BTreeMap::new();
        let mut put = |count: usize, rng: &mut Rng| {
            for _ in 0..count {
                let key = vec![rng.below(40) as u8];
                let value = vec![rng.next() as u8; [100, 3000, 30_000][rng.below(3)]];
                space.put(&key, &value).unwrap();
                values.insert(key, value);
            }
        };
        put(rng.below(30), &mut rng);
        db.checkpoint().unwrap();
        let synced = disk.contents("data").len();
        put(1 + rng.below(40), &mut rng);
        let mut crashed = disk.crash(&mut rng);
        drop(db);
        let model = Model::from([(b"a".to_vec(), values)]);
        for attempt in 0..4 {
            let context = format!("seed {seed}, attempt {attempt}");
            let mut data = crashed.contents("data");
            let len = synced + rng.below(data.len() - synced + 1);
            data.truncate(len);
            crashed.set_contents("data", data);
            let free = rng.below(700) as u64 * KIB;
            crashed.set_free_space((attempt < 3).then_some(free));
            match open(&crashed, 16 * MIB) {
                Ok(db) => {
                    opened += 1;
                    check(&db, &model, &context);
                }
                Err(Error::DiskFull) if attempt < 3 => refused += 1,
                Err(e) => panic!("{context}: {e}"),
            }
            crashed = crashed.crash(&mut rng);
        }
    }
    println!("refused {refused}, opened {opened}");
    assert!(refused > 20 && opened > 200);
}

/// Bytes written before the failure, and its kind.
type Failure = Mutex<Option<(usize, io::ErrorKind)>>;

/// Disk where the next write that makes the data file grow stops halfway.
#[derive(Clone, Default)]
struct Short {
    disk: Disk,
    next: Arc<Failure>,
}

struct ShortFile {
    file: SimFile,
    next: Option<Arc<Failure>>,
}

impl Short {
    fn wrap(&self, name: &str, file: SimFile) -> ShortFile {
        let next = (name == "data").then(|| Arc::clone(&self.next));
        ShortFile { file, next }
    }
}

impl Dir for Short {
    type File = ShortFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.disk.list()
    }

    fn create(&self, name: &str) -> io::Result<ShortFile> {
        Ok(self.wrap(name, self.disk.create(name)?))
    }

    fn open(&self, name: &str) -> io::Result<ShortFile> {
        Ok(self.wrap(name, self.disk.open(name)?))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.disk.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        self.disk.sync()
    }

    fn free_space(&self) -> io::Result<u64> {
        self.disk.free_space()
    }
}

impl LogFile for ShortFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.file.read_exact_at(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        if let Some(next) = &self.next
            && offset + buf.len() as u64 > self.file.size()?
            && let Some((len, kind)) = next.lock().unwrap().take()
        {
            self.file.write_all_at(&buf[..len.min(buf.len())], offset)?;
            return Err(kind.into());
        }
        self.file.write_all_at(buf, offset)
    }

    fn size(&self) -> io::Result<u64> {
        self.file.size()
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.file.set_size(size)
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync()
    }
}

/// Puts until the armed failure happens. Returns its error and the key.
fn put_until_failure(db: &Db<Short>, model: &mut Model, from: u8) -> (Error, u8) {
    let space = db.namespace(b"a").unwrap().unwrap();
    for i in from..=255 {
        let value = vec![i; 30_000];
        if let Err(e) = space.put(&[i], &value) {
            return (e, i);
        }
        model.get_mut(&b"a"[..]).unwrap().insert(vec![i], value);
    }
    panic!("the file did not grow");
}

#[test]
fn a_growth_that_stops_halfway_has_no_effect() {
    use io::ErrorKind::{Other, QuotaExceeded, StorageFull, WriteZero};
    for kind in [StorageFull, QuotaExceeded, WriteZero, Other] {
        for len in [0, 1, 511, PAGE, PAGE + 1, 100_000, 64 * PAGE - 1, 64 * PAGE] {
            for seed in 0..3 {
                let context = format!("{kind:?} after {len} bytes, seed {seed}");
                let dir = Short::default();
                let db = open(&dir, MIB).unwrap();
                db.create_namespace(b"a").unwrap();
                let mut model = Model::from([(b"a".to_vec(), BTreeMap::new())]);
                let mut key = 0;
                for _ in 0..2 {
                    *dir.next.lock().unwrap() = Some((len, kind));
                    let (error, at) = put_until_failure(&db, &mut model, key);
                    key = at;
                    if kind == Other {
                        assert!(matches!(error, Error::Failed(Other)), "{context}: {error}");
                        let space = db.namespace(b"a");
                        assert!(matches!(space, Err(Error::Failed(_))), "{context}");
                        break;
                    }
                    assert!(matches!(error, Error::DiskFull), "{context}: {error}");
                    check(&db, &model, &context);
                }
                if kind != Other && seed > 0 {
                    // The same write works now, over what was left.
                    let value = vec![key; 30_000];
                    let space = db.namespace(b"a").unwrap().unwrap();
                    space.put(&[key], &value).unwrap();
                    model.get_mut(&b"a"[..]).unwrap().insert(vec![key], value);
                }
                let mut disk = dir.disk.clone();
                if seed > 0 {
                    disk = disk.crash(&mut Rng(seed));
                }
                drop(db);
                let db = open(&disk, MIB).unwrap_or_else(|e| panic!("{context}: {e}"));
                check(&db, &model, &context);
                let space = db.namespace(b"a").unwrap().unwrap();
                space.put(b"after", &[1; 60_000]).unwrap();
                db.verify_shared().unwrap();
            }
        }
    }
}

/// A new database needs a few pages. Without them, it can be created later.
#[test]
fn creation_without_space_can_be_repeated() {
    let mut refused = 0;
    for free in (0..40 * KIB).step_by(1000) {
        let disk = Disk::default();
        disk.set_free_space(Some(free));
        refused += usize::from(open(&disk, MIB).is_err());
        disk.set_free_space(None);
        let db = open(&disk, MIB).unwrap_or_else(|e| panic!("{free}: {e}"));
        db.create_namespace(b"a").unwrap();
        db.verify_shared().unwrap();
    }
    assert!(refused > 5);
}

/// Threads race for the last pages, creating namespaces, while others read. Each
/// one knows what its own keys must have.
#[test]
fn threads_racing_for_the_last_pages_leave_nothing_behind() {
    within(60, || {
        for round in 0..6u64 {
            let disk = Disk::default();
            let db = open(&disk, 4 * MIB).unwrap();
            let shared = db.create_namespace(b"shared").unwrap();
            shared.put(b"fixed", &[9; 50_000]).unwrap();
            disk.set_free_space(Some(RESERVE + round * 512 * KIB));
            // Otherwise a fast computer ends before the database notices.
            thread::sleep(NOTICE);
            let stop = AtomicBool::new(false);
            let refused = AtomicUsize::new(0);
            let mut model = Model::new();
            thread::scope(|scope| {
                for _ in 0..2 {
                    scope.spawn(|| {
                        while !stop.load(Ordering::Relaxed) {
                            let value = shared.get(b"fixed").unwrap();
                            assert!(value.unwrap() == [9; 50_000]);
                            let (from, to) = (Bound::Unbounded, Bound::Unbounded);
                            shared.range_scan(from, to, 50, 1 << 20).unwrap();
                        }
                    });
                }
                let writers: Vec<_> = (0..8u8)
                    .map(|t| {
                        let (db, shared, refused) = (&db, &shared, &refused);
                        scope.spawn(move || {
                            let mut rng = Rng(round * 100 + u64::from(t));
                            let mut names = Vec::new();
                            let mut mine = BTreeMap::new();
                            for i in 0..150u32 {
                                if rng.below(3) == 0 {
                                    let mut name = vec![t; 220];
                                    name.extend_from_slice(&i.to_be_bytes());
                                    if is_full(db.create_namespace(&name).map(drop), "create") {
                                        assert!(db.namespace(&name).unwrap().is_none());
                                        refused.fetch_add(1, Ordering::Relaxed);
                                    } else {
                                        names.push(name);
                                    }
                                    continue;
                                }
                                let key = vec![t, rng.below(12) as u8];
                                if rng.below(4) == 0 {
                                    shared.delete(&key).unwrap();
                                    mine.remove(&key);
                                    continue;
                                }
                                let value = vec![i as u8; [100, 3000, 40_000][rng.below(3)]];
                                if is_full(shared.put(&key, &value), "put") {
                                    refused.fetch_add(1, Ordering::Relaxed);
                                } else {
                                    mine.insert(key.clone(), value);
                                }
                                assert!(shared.get(&key).unwrap().as_ref() == mine.get(&key));
                            }
                            (names, mine)
                        })
                    })
                    .collect();
                let mut all = BTreeMap::from([(b"fixed".to_vec(), vec![9; 50_000])]);
                for writer in writers {
                    let (names, mine) = writer.join().unwrap();
                    all.extend(mine);
                    model.extend(names.into_iter().map(|name| (name, BTreeMap::new())));
                }
                stop.store(true, Ordering::Relaxed);
                model.insert(b"shared".to_vec(), all);
            });
            assert!(refused.into_inner() > 0, "round {round}: never full");
            check(&db, &model, &format!("round {round}"));
            let crashed = disk.crash(&mut Rng(round));
            drop(db);
            check(&open(&crashed, 4 * MIB).unwrap(), &model, "after a crash");
        }
    });
}

/// The log has far more to give back than the threads need, so nobody may be
/// refused, however they take turns.
#[test]
fn nobody_is_refused_while_the_log_can_shrink() {
    within(90, || {
        for threads in [8, 48] {
            let disk = Disk::default();
            let db = open(&disk, 256 * MIB).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            let refused = AtomicUsize::new(0);
            let write = |bytes: u64| {
                let rounds = bytes / 60_000 / threads;
                thread::scope(|scope| {
                    for t in 0..threads {
                        let (space, refused) = (&space, &refused);
                        scope.spawn(move || {
                            for i in 0..rounds {
                                let full =
                                    is_full(space.put(&[t as u8], &[i as u8; 60_000]), "put");
                                refused.fetch_add(usize::from(full), Ordering::Relaxed);
                            }
                        });
                    }
                });
            };
            write(60 * MIB);
            for floor in [RESERVE / 2, RESERVE / 2 + MIB] {
                disk.set_free_space(Some(floor));
                thread::sleep(NOTICE);
                write(100 * MIB);
                disk.set_free_space(None);
                thread::sleep(NOTICE);
                write(40 * MIB);
            }
            assert_eq!(refused.into_inner(), 0, "with {threads} threads");
            db.verify_shared().unwrap();
        }
    });
}

/// The log has two segments and only the last is in use, so a checkpoint gives the
/// first one back. A write that needs it must wait for that instead of failing.
#[test]
fn the_older_of_two_segments_makes_room() {
    let disk = Disk::default();
    // Segments of 16 MiB.
    let db = open(&disk, 256 * MIB).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    let segments = || {
        let names = disk.names();
        names.iter().filter(|name| name.ends_with(".wal")).count()
    };
    while segments() < 2 {
        space.put(b"k", &[1; 60_000]).unwrap();
    }
    disk.set_free_space(Some(RESERVE / 2 - MIB));
    thread::sleep(NOTICE);
    let first = is_full(space.put(b"k", b"small"), "put");
    let before = segments();
    db.checkpoint().unwrap();
    assert_eq!((before, segments()), (if first { 2 } else { 1 }, 1));
    space.put(b"k", b"small").unwrap();
    assert!(!first, "refused, although a checkpoint was enough");
}

/// Every write was admitted, so the log must have space for all of them, even if
/// the disk is slow and they pile up.
#[test]
fn admitted_writes_always_fit_in_the_log() {
    for threads in [64u32, 256, 700] {
        let disk = Disk::default();
        let db = open_with(&disk, 256 * MIB, 32 << 10).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        // Leaves free pages in the file, so that no write needs it to grow.
        for i in 0..threads + 50 {
            space.put(&i.to_be_bytes(), &[1; 60_000]).unwrap();
        }
        for i in 0..threads + 50 {
            space.delete(&i.to_be_bytes()).unwrap();
        }
        db.checkpoint().unwrap();
        disk.set_free_space(Some(RESERVE / 2 + MIB));
        thread::sleep(NOTICE);
        disk.hold_syncs();
        thread::scope(|scope| {
            for i in 0..threads {
                let space = &space;
                scope.spawn(move || {
                    let _ = space.put(&i.to_be_bytes(), &[2; 60_000]);
                });
            }
            thread::sleep(Duration::from_millis(1500));
            disk.release_syncs();
        });
        let read = space.get(b"k");
        assert!(read.is_ok(), "{threads} threads: {read:?}");
    }
}
