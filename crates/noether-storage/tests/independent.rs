//! Failures at every disk operation, a crowded cache, linearizability, growth
//! and the second bitmap page.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::collections::{BTreeMap, HashSet};
use std::io;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread;
use std::time::Duration;

use common::{Disk, Rng, SimFile};
use noether_storage::{Db, Error, Namespace, Options};
use noether_wal::{Dir, LogFile};

const PAGE: usize = 4096;
const BITMAP_PAGES: usize = (PAGE - 40) * 8;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// One operation fails and the disk recovers.
    Once,
    /// Nothing works from that operation on, as when the power goes out.
    Forever,
}

#[derive(Default)]
struct Plan {
    fault: Option<(usize, Fault)>,
    operations: usize,
    fail_data_reads: bool,
    /// The next read of the data file waits while this is set.
    hold_next_read: bool,
    held: bool,
    /// Control file as the last successful sync left it.
    durable_control: Vec<u8>,
    control_sync_failed: bool,
    /// Write of the control file that was interrupted.
    torn_control: Option<(usize, Vec<u8>)>,
}

/// Disk that fails at the chosen operation, whatever its kind.
#[derive(Clone, Default)]
struct Faulty {
    disk: Disk,
    plan: Arc<(Mutex<Plan>, Condvar)>,
}

struct FaultyFile {
    owner: Faulty,
    file: SimFile,
    is_data: bool,
    is_control: bool,
}

impl Faulty {
    fn new(disk: Disk) -> Self {
        let dir = Faulty {
            disk,
            plan: Arc::default(),
        };
        if dir.disk.names().iter().any(|name| name == "control") {
            dir.plan().durable_control = dir.disk.contents("control");
        }
        dir
    }

    fn plan(&self) -> std::sync::MutexGuard<'_, Plan> {
        self.plan.0.lock().unwrap()
    }

    /// Restarts the count and sets which operation fails.
    fn arm(&self, at: usize, fault: Fault) {
        let mut plan = self.plan();
        plan.fault = Some((at, fault));
        plan.operations = 0;
    }

    /// Whether the armed operation was reached.
    fn fired(&self) -> bool {
        let plan = self.plan();
        plan.fault.is_some_and(|(at, _)| plan.operations > at)
    }

    fn fails(&self) -> bool {
        let mut plan = self.plan();
        let now = plan.operations;
        plan.operations += 1;
        match plan.fault {
            Some((at, Fault::Once)) => now == at,
            Some((at, Fault::Forever)) => now >= at,
            None => false,
        }
    }

    fn check(&self) -> io::Result<()> {
        if self.fails() {
            return Err(io::Error::other("injected failure"));
        }
        Ok(())
    }

    fn wrap(&self, name: &str, file: SimFile) -> FaultyFile {
        FaultyFile {
            owner: self.clone(),
            file,
            is_data: name == "data",
            is_control: name == "control",
        }
    }

    fn wait_for_held_read(&self) {
        let mut plan = self.plan();
        while !plan.held {
            plan = self.plan.1.wait(plan).unwrap();
        }
    }

    fn release_read(&self) {
        self.plan().held = false;
        self.plan.1.notify_all();
    }
}

impl Dir for Faulty {
    type File = FaultyFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.check()?;
        self.disk.list()
    }

    fn create(&self, name: &str) -> io::Result<FaultyFile> {
        self.check()?;
        Ok(self.wrap(name, self.disk.create(name)?))
    }

    fn open(&self, name: &str) -> io::Result<FaultyFile> {
        self.check()?;
        Ok(self.wrap(name, self.disk.open(name)?))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.check()?;
        self.disk.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        self.check()?;
        self.disk.sync()
    }

    fn free_space(&self) -> io::Result<u64> {
        self.disk.free_space()
    }
}

impl LogFile for FaultyFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        self.owner.check()?;
        if self.is_data {
            let mut plan = self.owner.plan();
            if plan.fail_data_reads {
                return Err(io::Error::other("injected failure"));
            }
            if std::mem::take(&mut plan.hold_next_read) {
                plan.held = true;
                self.owner.plan.1.notify_all();
                while plan.held {
                    plan = self.owner.plan.1.wait(plan).unwrap();
                }
            }
        }
        self.file.read_exact_at(buf, offset)
    }

    /// A failed write leaves half of the bytes behind.
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        if self.owner.fails() {
            if self.is_control {
                self.owner.plan().torn_control = Some((offset as usize, buf.to_vec()));
            }
            self.file.write_all_at(&buf[..buf.len() / 2], offset)?;
            return Err(io::Error::other("injected failure"));
        }
        self.file.write_all_at(buf, offset)
    }

    fn size(&self) -> io::Result<u64> {
        self.owner.check()?;
        self.file.size()
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.owner.check()?;
        self.file.set_size(size)
    }

    /// A failed sync makes the system forget what was pending.
    fn sync(&self) -> io::Result<()> {
        if self.owner.fails() {
            self.owner.disk.fail_sync_after(0);
            let result = self.file.sync();
            self.owner.disk.heal();
            self.owner.plan().control_sync_failed |= self.is_control;
            return result;
        }
        self.file.sync()?;
        if self.is_control {
            self.owner.plan().durable_control = self.owner.disk.contents("control");
        }
        Ok(())
    }
}

/// Opens with the data and the log in one disk, so that a crash is one instant.
fn open<D: Dir + Clone>(dir: &D) -> Result<Db<D>, Error> {
    let mut options = Options::default();
    options.cache_pages = 256;
    options.max_log_size = 1 << 20;
    Db::open_in(dir.clone(), dir.clone(), options)
}

fn space<D: Dir>(db: &Db<D>) -> Namespace<'_, D> {
    match db.namespace(b"a").unwrap() {
        Some(space) => space,
        None => db.create_namespace(b"a").unwrap(),
    }
}

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn contents<D: Dir>(db: &Db<D>) -> Model {
    let scan = space(db)
        .range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX)
        .unwrap();
    assert!(!scan.more);
    scan.items.into_iter().collect()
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

/// Runs `action` with a failure at each of its disk operations. The database must
/// then open, work, and keep everything after a power cut.
fn interrupt(name: &str, start: &Disk, expected: &Model, action: impl Fn(&Faulty)) {
    for fault in [Fault::Once, Fault::Forever] {
        for at in 0.. {
            let mut fired = false;
            for seed in 0..4 {
                let context = format!("{name}, {fault:?} at {at}, seed {seed}");
                let refused = |e| panic!("{context}: {e}");
                let mut rng = Rng(seed);
                let mut disk = start.snapshot();
                let dir = Faulty::new(disk.clone());
                dir.plan().fault = Some((at, fault));
                action(&dir);
                fired = dir.fired();
                if fault == Fault::Forever {
                    disk = disk.crash(&mut rng);
                }
                let db = open(&disk).unwrap_or_else(refused);
                assert_eq!(contents(&db), *expected, "{context}");
                space(&db).put(b"after", b"1").unwrap();
                let crashed = disk.crash(&mut rng);
                drop(db);
                let db = open(&crashed).unwrap_or_else(refused);
                let mut expected = expected.clone();
                expected.insert(b"after".to_vec(), b"1".to_vec());
                assert_eq!(contents(&db), expected, "{context}");
                db.verify_shared().unwrap();
            }
            if !fired {
                assert!(at > 8, "{name}: only {at} operations were tested");
                break;
            }
        }
    }
}

/// A closed database, one that was running, and what both have.
fn samples() -> (Disk, Disk, Model) {
    let disk = Disk::default();
    let db = open(&disk).unwrap();
    let mut model = Model::new();
    for i in 0..30u8 {
        if i == 15 {
            db.checkpoint().unwrap();
        }
        let value = vec![i; usize::from(i) * 200];
        space(&db).put(&[i], &value).unwrap();
        model.insert(vec![i], value);
    }
    let running = disk.snapshot();
    db.close().unwrap();
    (disk, running, model)
}

#[test]
fn creation_can_fail_at_any_operation() {
    interrupt("creation", &Disk::default(), &Model::new(), |dir| {
        drop(open(dir))
    });
}

#[test]
fn opening_after_a_clean_shutdown_can_fail_at_any_operation() {
    let (closed, _, model) = samples();
    interrupt("clean opening", &closed, &model, |dir| drop(open(dir)));
}

#[test]
fn recovery_can_fail_at_any_operation() {
    let (_, running, model) = samples();
    interrupt("recovery", &running, &model, |dir| drop(open(dir)));
}

/// Opens without failures, and then `action` finds the one that was set.
fn interrupt_open(name: &str, action: impl Fn(Db<Faulty>)) {
    let (_, running, model) = samples();
    interrupt(name, &running, &model, |dir| {
        let (at, fault) = dir.plan().fault.take().unwrap();
        let db = open(dir).unwrap();
        dir.arm(at, fault);
        action(db);
    });
}

#[test]
fn a_checkpoint_can_fail_at_any_operation() {
    interrupt_open("checkpoint", |db| {
        let _ = db.checkpoint();
    });
}

#[test]
fn closing_can_fail_at_any_operation() {
    interrupt_open("closing", |db| {
        let _ = db.close();
    });
}

/// The power goes out while the control file is written, at every byte that
/// matters, after up to two openings that failed to sync it. What those openings
/// left in the system's cache does not count: the other slot must be good.
#[test]
fn a_torn_control_file_never_loses_the_database() {
    const USED: usize = 48;
    let (closed, running, model) = samples();
    let starts = [
        ("new", Disk::default(), Model::new()),
        ("closed", closed, model.clone()),
        ("running", running, model),
    ];
    for (name, start, expected) in starts {
        // Operations that fail, one in each opening, before the power cut.
        let mut pending = vec![Vec::new()];
        let mut torn = 0;
        while let Some(failures) = pending.pop() {
            for at in 0.. {
                let replay = || {
                    let dir = Faulty::new(start.snapshot());
                    for &failure in &failures {
                        dir.arm(failure, Fault::Once);
                        assert!(open(&dir).is_err());
                    }
                    dir
                };
                let dir = replay();
                dir.arm(at, Fault::Forever);
                drop(open(&dir));
                if !dir.fired() {
                    break;
                }
                let torn_control = dir.plan().torn_control.take();
                if let Some((offset, new)) = torn_control {
                    torn += 1;
                    for cut in 0..=USED {
                        let context = format!("{name}, {failures:?}, then {at}, {cut} bytes");
                        let crashed = dir.disk.crash(&mut Rng(cut as u64));
                        let mut control = dir.plan().durable_control.clone();
                        control.resize(2 * PAGE, 0);
                        control[offset..offset + cut].copy_from_slice(&new[..cut]);
                        crashed.set_contents("control", control);
                        let db = open(&crashed).unwrap_or_else(|e| panic!("{context}: {e}"));
                        assert_eq!(contents(&db), expected, "{context}");
                    }
                }
                if failures.len() < 2 {
                    let dir = replay();
                    dir.plan().control_sync_failed = false;
                    dir.arm(at, Fault::Once);
                    drop(open(&dir));
                    if dir.plan().control_sync_failed {
                        let mut failures = failures.clone();
                        failures.push(at);
                        pending.push(failures);
                    }
                }
            }
        }
        assert!(torn >= 10, "{name}: only {torn} torn writes");
    }
}

/// Two operations fail, one in each of two openings, and the third one works.
#[test]
fn two_openings_in_a_row_can_fail() {
    let (closed, _, model) = samples();
    for first in 0.. {
        let mut fired = false;
        for second in 0.. {
            let disk = closed.snapshot();
            let dir = Faulty::new(disk.clone());
            dir.arm(first, Fault::Once);
            drop(open(&dir));
            fired = dir.fired();
            dir.arm(second, Fault::Once);
            drop(open(&dir));
            let ended = !dir.fired();
            let context = format!("{first}, then {second}");
            let db = open(&disk).unwrap_or_else(|e| panic!("{context}: {e}"));
            space(&db).put(b"after", b"1").unwrap();
            let crashed = disk.crash(&mut Rng(second as u64));
            drop(db);
            let db = open(&crashed).unwrap_or_else(|e| panic!("{context}: {e}"));
            assert_eq!(contents(&db).len(), model.len() + 1, "{context}");
            if ended {
                break;
            }
        }
        if !fired {
            break;
        }
    }
}

/// A page with a good checksum can still be nonsense. Cells that overlap must be
/// an error, not a panic nor a key that is returned twice.
#[test]
fn overlapping_cells_are_refused() {
    for repeated in [1000, 2] {
        let disk = Disk::default();
        let db = open(&disk).unwrap();
        for i in 0..4u8 {
            space(&db).put(&[i], &[i; 20]).unwrap();
        }
        db.close().unwrap();
        let mut data = disk.contents("data");
        // The root of the namespace is the only leaf with four cells.
        let root = data
            .chunks(PAGE)
            .position(|page| page[4] == 1 && page[6] == 4)
            .unwrap();
        let page = &mut data[root * PAGE..][..PAGE];
        let slot = [page[40], page[41]];
        page[6..8].copy_from_slice(&(repeated as u16).to_le_bytes());
        for i in 0..repeated {
            page[40 + i * 2..][..2].copy_from_slice(&slot);
        }
        let checksum = crc32fast::hash(&page[4..]);
        page[..4].copy_from_slice(&checksum.to_le_bytes());
        disk.set_contents("data", data);
        let db = open(&disk).unwrap();
        let scan = space(&db).range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX);
        match scan {
            Err(Error::Corrupt { .. }) => {}
            Err(e) => panic!("{repeated} cells: unexpected error: {e}"),
            Ok(scan) => panic!("one cell was returned {} times", scan.items.len()),
        }
    }
}

/// A put that fails before reaching the log also takes an identity. After
/// reopening, no new value can have the identity of an old one, or a reader that
/// is still following the old reference gets the new value.
#[test]
fn identities_are_not_reused_after_reopening() {
    const FAILED: usize = 20;
    let disk = Disk::default();
    let db = open(&disk).unwrap();
    space(&db);
    db.close().unwrap();

    let dir = Faulty::new(disk.clone());
    let db = open(&dir).unwrap();
    let a = space(&db);
    dir.plan().fail_data_reads = true;
    for _ in 0..FAILED {
        assert!(matches!(a.put(b"2", &[0; 3000]), Err(Error::Io(_))));
    }
    dir.plan().fail_data_reads = false;
    a.put(b"1", &[1; 3000]).unwrap();
    a.put(b"2", &[2; 3000]).unwrap();
    db.close().unwrap();

    for earlier in 0..FAILED + 5 {
        let dir = Faulty::new(disk.snapshot());
        let db = open(&dir).unwrap();
        let a = space(&db);
        for _ in 0..earlier {
            a.put(b"4", &[4; 3000]).unwrap();
        }
        a.get(b"2").unwrap();
        thread::scope(|scope| {
            // The scan has the references of the leaf and waits for value 1.
            dir.plan().hold_next_read = true;
            let scan = scope
                .spawn(|| a.range_scan(Bound::Unbounded, Bound::Included(b"2"), 10, usize::MAX));
            dir.wait_for_held_read();
            a.delete(b"2").unwrap();
            a.put(b"3", &[3; 3000]).unwrap();
            dir.release_read();
            for (key, value) in scan.join().unwrap().unwrap().items {
                let expected = key[0] - b'0';
                assert!(
                    value.iter().all(|&b| b == expected),
                    "after {earlier} puts, key {expected} was read with the value of key {}",
                    value[0]
                );
            }
        });
    }
}

/// Many more pages than frames, and many more threads than processors. Nothing
/// may block, and every thread must read back its own writes.
#[test]
fn a_crowded_cache_never_blocks_or_loses_writes() {
    within(60, || {
        const THREADS: u8 = 32;
        const KEYS: usize = 24;
        let disk = Disk::default();
        let db = open(&disk).unwrap();
        space(&db);
        let done = AtomicBool::new(false);
        let models: Vec<Model> = thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    db.checkpoint().unwrap();
                }
            });
            for _ in 0..2 {
                scope.spawn(|| {
                    while !done.load(Ordering::Relaxed) {
                        let all = (Bound::Unbounded, Bound::Unbounded);
                        let scan = space(&db).range_scan(all.0, all.1, 1000, 1 << 20).unwrap();
                        assert!(scan.items.is_sorted_by(|a, b| a.0 < b.0));
                    }
                });
            }
            let writers: Vec<_> = (0..THREADS)
                .map(|t| {
                    let db = &db;
                    scope.spawn(move || {
                        let a = space(db);
                        let mut rng = Rng(t.into());
                        let mut model = Model::new();
                        for _ in 0..150 {
                            // Threads meet in the leaves, but not in the keys.
                            let key = vec![rng.below(KEYS) as u8, t];
                            match rng.below(8) {
                                0 | 1 => {
                                    a.delete(&key).unwrap();
                                    model.remove(&key);
                                }
                                n => {
                                    let len = rng.below(if n == 2 { 30_000 } else { 995 });
                                    let value = vec![rng.next() as u8; len];
                                    a.put(&key, &value).unwrap();
                                    model.insert(key, value);
                                }
                            }
                            let key = vec![rng.below(KEYS) as u8, t];
                            assert!(a.get(&key).unwrap() == model.get(&key).cloned());
                        }
                        model
                    })
                })
                .collect();
            let models: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
            done.store(true, Ordering::Relaxed);
            models.into_iter().map(|m| m.unwrap()).collect()
        });
        let expected: Model = models.into_iter().flatten().collect();
        assert!(contents(&db) == expected);
        assert_eq!(db.verify_shared().unwrap().leaked, 0);
        let crashed = disk.crash(&mut Rng(1));
        drop(db);
        let db = open(&crashed).unwrap();
        assert!(contents(&db) == expected);
        db.verify_shared().unwrap();
    });
}

/// Most pages are not in the cache, so frames change pages all the time. A thread
/// that holds a latch and waits for a frame must not depend on whoever took the
/// frame for another page.
///
/// This depends on when threads are paused, so passing once proves little.
#[test]
fn threads_do_not_block_each_other_while_frames_change_pages() {
    within(60, || {
        const THREADS: u64 = 48;
        const KEYS: usize = 4000;
        let db = open(&Disk::default()).unwrap();
        let a = space(&db);
        thread::scope(|scope| {
            for t in 0..8 {
                let a = &a;
                scope.spawn(move || {
                    for i in (t..KEYS as u16).step_by(8) {
                        a.put(&i.to_be_bytes(), &[1; 900]).unwrap();
                    }
                });
            }
        });
        let done = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    db.checkpoint().unwrap();
                }
            });
            let threads: Vec<_> = (0..THREADS)
                .map(|t| {
                    let a = &a;
                    scope.spawn(move || {
                        let mut rng = Rng(t);
                        for _ in 0..500 {
                            let key = (rng.below(KEYS) as u16).to_be_bytes();
                            match rng.below(6) {
                                0 => a.put(&key, &vec![1; 1100 + rng.below(9000)]).unwrap(),
                                1 => a.delete(&key).unwrap(),
                                2 => a.put(&key, &[1; 900]).unwrap(),
                                _ => drop(a.get(&key).unwrap()),
                            }
                        }
                    })
                })
                .collect();
            let results: Vec<_> = threads.into_iter().map(|t| t.join()).collect();
            done.store(true, Ordering::Relaxed);
            results.into_iter().for_each(|r| r.unwrap());
        });
        assert_eq!(db.verify_shared().unwrap().leaked, 0);
    });
}

/// Every page in the cache but one ends up changed, and no checkpoint is due. An
/// operation that needs two more pages must not wait forever for that one frame,
/// losing each page to bring the other.
#[test]
fn a_cache_full_of_changes_does_not_block_a_single_thread() {
    within(30, || {
        let disk = Disk::default();
        let mut options = Options::default();
        options.cache_pages = 256;
        let db = Db::open_in(disk.clone(), disk, options).unwrap();
        for i in 0..400u32 {
            space(&db).put(&i.to_be_bytes(), &[1; 60_000]).unwrap();
        }
    });
}

/// The tree grows several levels and is emptied in different orders, by several
/// threads. Every page comes back, and the space is used again.
#[test]
fn a_tree_that_grows_and_empties_returns_every_page() {
    within(60, || {
        let disk = Disk::default();
        let db = open(&disk).unwrap();
        let a = space(&db);
        // Long keys that differ only at the end, so that inner pages have few.
        let key = |i: u16| {
            let mut key = vec![7; 500];
            key.extend_from_slice(&i.to_be_bytes());
            key
        };
        let empty = db.verify_shared().unwrap();
        let mut largest = Vec::new();
        for round in 0..3u64 {
            let mut order: Vec<u16> = (0..600).collect();
            for grow in [true, false] {
                match (round, grow) {
                    (1, false) => order.reverse(),
                    (2, _) => {
                        let mut rng = Rng(round);
                        (1..order.len()).for_each(|i| order.swap(i, rng.below(i + 1)));
                    }
                    _ => {}
                }
                thread::scope(|scope| {
                    for t in 0..4 {
                        let (a, order) = (&a, &order);
                        scope.spawn(move || {
                            for &i in order.iter().skip(t).step_by(4) {
                                if grow {
                                    a.put(&key(i), &[i as u8; 400]).unwrap();
                                } else {
                                    a.delete(&key(i)).unwrap();
                                }
                            }
                        });
                    }
                });
                let report = db.verify_shared().unwrap();
                if grow {
                    assert_eq!((report.keys, report.leaked), (600, 0));
                    largest.push(report.pages);
                } else {
                    assert_eq!(report, empty);
                }
            }
        }
        assert!(largest[0] > 100, "the tree was too small");
        let limit = 2 * *largest.iter().max().unwrap() as usize;
        db.close().unwrap();
        assert!(disk.contents("data").len() / PAGE < limit);
    });
}

/// The first bitmap page describes 32,448 pages. Marks almost all as in use, so
/// that the next ones need the second bitmap.
#[test]
fn the_second_bitmap_page_works_and_survives_a_crash() {
    const FREE: usize = 12;
    let disk = Disk::default();
    let db = open(&disk).unwrap();
    space(&db);
    db.close().unwrap();
    let mut data = disk.contents("data");
    let used = data.len() / PAGE;
    for bit in used..BITMAP_PAGES - FREE {
        data[40 + bit / 8] |= 1 << (bit % 8);
    }
    let checksum = crc32fast::hash(&data[4..PAGE]);
    data[..4].copy_from_slice(&checksum.to_le_bytes());
    disk.set_contents("data", data);

    let db = open(&disk).unwrap();
    let a = space(&db);
    let marked = db.verify_shared().unwrap().leaked;
    let value = |i: u8| vec![i; 11_000];
    // Three pages each, so one of the values goes across the two bitmaps.
    a.put(&[200], &[200; 3000]).unwrap();
    for i in 0..10u8 {
        a.put(&[i], &value(i)).unwrap();
    }
    assert_eq!(db.verify_shared().unwrap().leaked, marked);
    let crashed = disk.crash(&mut Rng(3));
    drop(db);

    let db = open(&crashed).unwrap();
    let a = space(&db);
    for i in 0..10u8 {
        assert!(a.get(&[i]).unwrap().unwrap() == value(i));
    }
    for i in 0..10u8 {
        a.delete(&[i]).unwrap();
    }
    a.delete(&[200]).unwrap();
    assert_eq!(db.verify_shared().unwrap().leaked, marked);
    // The pages of both bitmaps are used again.
    for i in 0..10u8 {
        a.put(&[i], &value(i)).unwrap();
    }
    assert_eq!(db.verify_shared().unwrap().leaked, marked);
    db.close().unwrap();
    assert!(crashed.contents("data").len() < (BITMAP_PAGES + 40) * PAGE);
    let db = open(&crashed).unwrap();
    assert_eq!(contents(&db).len(), 10);
    assert_eq!(db.verify_shared().unwrap().leaked, marked);
}

#[derive(Clone, Copy, Debug)]
enum Action {
    /// A put, or a delete if `None`.
    Write(Option<u32>),
    Read(Option<u32>),
}

#[derive(Clone, Copy, Debug)]
struct Event {
    start: u64,
    end: u64,
    action: Action,
}

/// Looks for an order that respects real time and explains every read.
fn is_linearizable(events: &[Event]) -> bool {
    let all = (1u64 << events.len()) - 1;
    let mut seen = HashSet::new();
    let mut pending = vec![(0u64, None)];
    while let Some((done, value)) = pending.pop() {
        if done == all {
            return true;
        }
        if !seen.insert((done, value)) {
            continue;
        }
        let left = || (0..events.len()).filter(move |i| done & (1 << i) == 0);
        let first_end = left().map(|i| events[i].end).min().unwrap_or(0);
        for i in left().filter(|&i| events[i].start < first_end) {
            match events[i].action {
                Action::Write(new) => pending.push((done | 1 << i, new)),
                Action::Read(read) if read == value => pending.push((done | 1 << i, value)),
                Action::Read(_) => {}
            }
        }
    }
    false
}

#[test]
fn the_linearizability_check_notices_a_stale_read() {
    let event = |start, end, action| Event { start, end, action };
    let write = event(0, 1, Action::Write(Some(1)));
    assert!(is_linearizable(&[
        write,
        event(2, 3, Action::Read(Some(1)))
    ]));
    assert!(!is_linearizable(&[write, event(2, 3, Action::Read(None))]));
    let slow = event(0, 9, Action::Write(Some(1)));
    let (new, old) = (Action::Read(Some(1)), Action::Read(None));
    assert!(is_linearizable(&[slow, event(1, 2, old), event(3, 4, new)]));
    assert!(!is_linearizable(&[
        slow,
        event(1, 2, new),
        event(3, 4, old)
    ]));
}

/// Several threads read, write and remove the same key, while its leaf splits
/// and vanishes and pages leave the cache.
#[test]
fn operations_on_one_key_are_linearizable() {
    within(60, || {
        const THREADS: u32 = 5;
        const EACH: u32 = 10;
        let db = open(&Disk::default()).unwrap();
        let a = space(&db);
        let clock = AtomicU64::new(0);
        let now = || clock.fetch_add(1, Ordering::SeqCst);
        for round in 0..150u32 {
            let key = [100, round as u8];
            let done = AtomicBool::new(false);
            let mut events: Vec<Event> = thread::scope(|scope| {
                scope.spawn(|| {
                    // Comes back to the start, as a slow machine can need many.
                    for n in (0..=u8::MAX).cycle() {
                        if done.load(Ordering::Relaxed) {
                            return;
                        }
                        let near = [100, round as u8, n % 8];
                        a.put(&near, &[n; 900]).unwrap();
                        a.delete(&[100, round as u8, (n % 8 + 5) % 8]).unwrap();
                    }
                });
                let threads: Vec<_> = (0..THREADS)
                    .map(|t| {
                        let (a, now) = (&a, &now);
                        scope.spawn(move || {
                            let mut rng = Rng(u64::from(round * THREADS + t));
                            let mut events = Vec::new();
                            for i in 0..EACH {
                                let id = t * EACH + i;
                                let start = now();
                                let action = match rng.below(5) {
                                    0 | 1 => {
                                        let len = 1 + rng.below(3000);
                                        a.put(&key, &id.to_le_bytes().repeat(len)).unwrap();
                                        Action::Write(Some(id))
                                    }
                                    2 => {
                                        a.delete(&key).unwrap();
                                        Action::Write(None)
                                    }
                                    _ => Action::Read(a.get(&key).unwrap().map(|value| {
                                        let (ids, _) = value.as_chunks::<4>();
                                        assert!(ids.iter().all(|id| *id == ids[0]));
                                        u32::from_le_bytes(ids[0])
                                    })),
                                };
                                let end = now();
                                events.push(Event { start, end, action });
                            }
                            events
                        })
                    })
                    .collect();
                let results: Vec<_> = threads.into_iter().map(|t| t.join()).collect();
                done.store(true, Ordering::Relaxed);
                results.into_iter().flat_map(|r| r.unwrap()).collect()
            });
            events.sort_by_key(|e| e.start);
            assert!(is_linearizable(&events), "round {round}: {events:?}");
            a.delete(&key).unwrap();
        }
    });
}
