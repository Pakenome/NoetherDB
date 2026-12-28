//! Limits, crashes, damage, disk failures and concurrency.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::io;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;

use common::{Disk, Rng, SimFile};
use noether_storage::{Db, Error, MAX_KEY, MAX_NAME, MAX_SCAN, MAX_VALUE, Options};
use noether_wal::Dir;

type Disks = (Disk, Disk);
const ALL: (Bound<&[u8]>, Bound<&[u8]>) = (Bound::Unbounded, Bound::Unbounded);
const PAGE: usize = 4096;

fn options() -> Options {
    let mut options = Options::default();
    options.cache_pages = 256;
    options.max_log_size = 1 << 20;
    options
}

fn open(disks: &Disks) -> Result<Db<Disk>, Error> {
    Db::open_in(disks.0.clone(), disks.1.clone(), options())
}

fn new() -> (Disks, Db<Disk>) {
    let disks = Disks::default();
    let db = open(&disks).unwrap();
    db.create_namespace(b"a").unwrap();
    (disks, db)
}

fn snapshot(disks: &Disks) -> Disks {
    disks.0.snapshot_both(&disks.1)
}

fn is_corrupt<T>(result: Result<T, Error>) -> bool {
    matches!(result, Err(Error::Corrupt { .. }))
}

#[test]
fn enforces_limits() {
    let (_, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    for key in [vec![], vec![1; MAX_KEY + 1]] {
        assert!(matches!(space.get(&key), Err(Error::InvalidKey)));
        assert!(matches!(space.put(&key, b""), Err(Error::InvalidKey)));
        assert!(matches!(space.delete(&key), Err(Error::InvalidKey)));
    }
    let long = [1; MAX_KEY + 1];
    let bounds = [
        (Bound::Included(&long[..]), ALL.1),
        (ALL.0, Bound::Excluded(&long[..])),
    ];
    for (start, end) in bounds {
        let scan = space.range_scan(start, end, 1, 1);
        assert!(matches!(scan, Err(Error::InvalidKey)));
    }
    let big = vec![1; MAX_VALUE + 1];
    assert!(matches!(space.put(b"k", &big), Err(Error::ValueTooLarge)));
    space.put(&long[1..], &big[1..]).unwrap();
    assert_eq!(space.get(&long[1..]).unwrap().unwrap(), &big[1..]);
    for limit in [0, MAX_SCAN + 1] {
        let scan = space.range_scan(ALL.0, ALL.1, limit, 1);
        assert!(matches!(scan, Err(Error::InvalidLimit)));
    }
    for name in [vec![], vec![1; MAX_NAME + 1]] {
        assert!(matches!(db.namespace(&name), Err(Error::InvalidName)));
        assert!(matches!(
            db.create_namespace(&name),
            Err(Error::InvalidName)
        ));
    }
    assert!(matches!(
        db.create_namespace(b"a"),
        Err(Error::NamespaceExists)
    ));
    assert!(db.namespace(b"b").unwrap().is_none());
}

#[test]
fn a_scan_stops_at_the_byte_limit_but_always_advances() {
    let (_, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    for i in 0..10u8 {
        space.put(&[i], &[i; 2999]).unwrap();
    }
    let count = |bytes| {
        let scan = space.range_scan(ALL.0, ALL.1, 100, bytes).unwrap();
        (scan.items.len(), scan.more)
    };
    assert_eq!(count(0), (1, true));
    assert_eq!(count(8999), (2, true));
    assert_eq!(count(9000), (3, true));
    assert_eq!(count(30000), (10, false));
}

#[test]
fn every_size_around_the_inline_and_page_limits_is_stored() {
    let (_, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    let steps = (0..=16).flat_map(|n| (0..20).map(move |d| 4040 + n * 4032 - 10 + d));
    let sizes: Vec<usize> = (980..1010)
        .chain(steps)
        .filter(|&n| n <= MAX_VALUE)
        .collect();
    for (i, &len) in sizes.iter().enumerate() {
        let value: Vec<u8> = (0..len).map(|at| (at / 251 + at) as u8).collect();
        let key = (i as u16).to_be_bytes();
        space.put(&key, &value).unwrap();
        assert!(space.get(&key).unwrap().unwrap() == value, "{len} bytes");
    }
    assert_eq!(db.verify_shared().unwrap().leaked, 0);
    for i in 0..sizes.len() {
        space.delete(&(i as u16).to_be_bytes()).unwrap();
    }
    // Only the catalog and the empty root are left.
    let report = db.verify_shared().unwrap();
    assert_eq!((report.keys, report.pages, report.leaked), (0, 2, 0));
}

/// Data much larger than the cache and the log, so pages leave the cache and
/// checkpoints happen on their own.
#[test]
fn works_with_more_data_than_cache_and_log() {
    let (disks, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    let mut rng = Rng(1);
    let mut order: Vec<u32> = (0..3000).collect();
    for i in (1..order.len()).rev() {
        order.swap(i, rng.below(i + 1));
    }
    thread::scope(|scope| {
        for part in order.chunks(375) {
            let space = &space;
            scope.spawn(move || {
                for i in part {
                    space.put(&i.to_be_bytes(), &[*i as u8; 900]).unwrap();
                }
            });
        }
    });
    // A checkpoint can delete a segment at any moment.
    let log = disks.1.snapshot();
    let log: usize = log.names().iter().map(|n| log.contents(n).len()).sum();
    assert!(log < 3 << 20, "the log has {log} bytes");
    assert_eq!(db.verify_shared().unwrap().keys, 3000);
    db.close().unwrap();
    let db = open(&disks).unwrap();
    let space = db.namespace(b"a").unwrap().unwrap();
    for i in 0..3000u32 {
        assert_eq!(
            space.get(&i.to_be_bytes()).unwrap().unwrap(),
            [i as u8; 900]
        );
    }
}

/// Updates alone change every page in the cache, long before a checkpoint is due.
#[test]
fn updates_do_not_get_stuck_in_a_full_cache() {
    let mut options = options();
    options.max_log_size = 1 << 30;
    let db = Db::open_in(Disk::default(), Disk::default(), options).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    for round in 0..3u8 {
        for i in 0..3000u32 {
            space.put(&i.to_be_bytes(), &[round; 900]).unwrap();
        }
        db.checkpoint().unwrap();
    }
    assert_eq!(db.verify_shared().unwrap().keys, 3000);
}

/// Large writes leave most of the cleaning of the cache to themselves.
#[test]
fn a_read_does_not_pay_for_the_writes_of_others() {
    let mut options = options();
    options.max_log_size = 1 << 30;
    let disks = Disks::default();
    let db = Db::open_in(disks.0.clone(), disks.1.clone(), options).unwrap();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"old", &[1; 3000]).unwrap();
    for i in 0..300u32 {
        space.put(&i.to_be_bytes(), &[2; MAX_VALUE]).unwrap();
    }
    let before = disks.0.writes();
    assert_eq!(space.get(b"old").unwrap(), Some(vec![1; 3000]));
    let written = disks.0.writes() - before;
    assert!(written < 32, "a read wrote {written} pages");
}

/// The power goes out while several threads write and checkpoints run.
#[test]
fn acknowledged_writes_survive_a_crash_under_load() {
    const THREADS: usize = 4;
    for seed in 0..24 {
        // One disk for both, so that the crash is a single instant.
        let disk = Disk::default();
        let db = open(&(disk.clone(), disk.clone())).unwrap();
        db.create_namespace(b"a").unwrap();
        let done: Vec<AtomicU64> = (0..THREADS).map(|_| AtomicU64::new(0)).collect();
        let stop = AtomicBool::new(false);
        let mut rng = Rng(seed);
        let len = |n: u64| (n * 577 % 3000) as usize;
        let (crashed, acknowledged) = thread::scope(|scope| {
            for (t, done) in done.iter().enumerate() {
                let (db, stop) = (&db, &stop);
                scope.spawn(move || {
                    let space = db.namespace(b"a").unwrap().unwrap();
                    // Each key is written several times and its versions only grow.
                    for n in 1u64.. {
                        if stop.load(Ordering::Relaxed) {
                            return;
                        }
                        let mut value = n.to_le_bytes().to_vec();
                        value.resize(8 + len(n), n as u8);
                        space.put(&[(n % 50) as u8, t as u8], &value).unwrap();
                        done.store(n, Ordering::SeqCst);
                    }
                });
            }
            scope.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    db.checkpoint().unwrap();
                }
            });
            while done
                .iter()
                .any(|d| d.load(Ordering::SeqCst) < 60 + seed * 5)
            {
                thread::yield_now();
            }
            let acknowledged: Vec<u64> = done.iter().map(|d| d.load(Ordering::SeqCst)).collect();
            let crashed = disk.crash(&mut rng);
            stop.store(true, Ordering::Relaxed);
            (crashed, acknowledged)
        });
        drop(db);
        let db = open(&(crashed.clone(), crashed)).unwrap();
        let space = db.namespace(b"a").unwrap().unwrap();
        for (t, &last) in acknowledged.iter().enumerate() {
            for n in last.saturating_sub(49).max(1)..=last {
                let value = space.get(&[(n % 50) as u8, t as u8]).unwrap().unwrap();
                let version = u64::from_le_bytes(value[..8].try_into().unwrap());
                assert!(version >= n && version % 50 == n % 50);
                assert_eq!(value.len(), 8 + len(version));
                assert!(value[8..].iter().all(|&b| b == version as u8));
            }
        }
        db.verify_shared().unwrap();
    }
}

/// Readers never see parts of two values, keys out of order, or a missing key
/// that exists the whole time.
#[test]
fn concurrent_reads_and_scans_are_consistent() {
    let (_, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    for i in 0..200u8 {
        space.put(&[i, 0], &[0; 5000]).unwrap();
    }
    let stop = AtomicBool::new(false);
    thread::scope(|scope| {
        let writers: Vec<_> = (0..4u8)
            .map(|t| {
                let space = &space;
                scope.spawn(move || {
                    let mut rng = Rng(t.into());
                    for _ in 0..400 {
                        let i = rng.below(200) as u8;
                        let value = vec![rng.next() as u8; 1 + rng.below(20000)];
                        space.put(&[i, 0], &value).unwrap();
                        // Keys that come and go, so that leaves split and vanish.
                        space
                            .put(&[i, 1, t], &value[..value.len().min(900)])
                            .unwrap();
                        space.delete(&[rng.below(200) as u8, 1, t]).unwrap();
                    }
                })
            })
            .collect();
        for t in 0..3 {
            let (space, stop) = (&space, &stop);
            scope.spawn(move || {
                let mut rng = Rng(100 + t);
                while !stop.load(Ordering::Relaxed) {
                    let value = space.get(&[rng.below(200) as u8, 0]).unwrap().unwrap();
                    assert!(value.iter().all(|&b| b == value[0]));
                    let scan = space
                        .range_scan(ALL.0, ALL.1, MAX_SCAN, usize::MAX)
                        .unwrap();
                    assert!(scan.items.is_sorted_by(|a, b| a.0 < b.0));
                    let fixed = scan.items.iter().filter(|(key, _)| key[1] == 0);
                    assert!(scan.more || fixed.count() == 200);
                    for (_, value) in &scan.items {
                        assert!(value.iter().all(|&b| b == value[0]));
                    }
                }
            });
        }
        let results: Vec<_> = writers.into_iter().map(|w| w.join()).collect();
        stop.store(true, Ordering::Relaxed);
        results.into_iter().for_each(|r| r.unwrap());
    });
    assert_eq!(db.verify_shared().unwrap().leaked, 0);
}

/// A read must not show, not even as "not found", a change that a crash can undo.
#[test]
fn reads_wait_for_the_change_they_see() {
    let (disks, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    // Two leaves. Removing the second one only changes the pages above it.
    for i in 0..5u8 {
        space.put(&[i], &[i; 900]).unwrap();
    }
    for change in 0..2 {
        disks.1.hold_syncs();
        thread::scope(|scope| {
            let writer = scope.spawn(|| match change {
                0 => space.put(&[0], b"new").unwrap(),
                _ => space.delete(&[4]).unwrap(),
            });
            disks.1.wait_for_held_sync();
            let key = if change == 0 { [0] } else { [4] };
            let reader = scope.spawn({
                let space = &space;
                move || space.get(&key).unwrap()
            });
            thread::sleep(std::time::Duration::from_millis(50));
            assert!(!reader.is_finished() && !writer.is_finished());
            disks.1.release_syncs();
            let expected = (change == 0).then(|| b"new".to_vec());
            assert_eq!(reader.join().unwrap(), expected);
            writer.join().unwrap();
        });
    }
}

#[test]
fn a_disk_failure_stops_the_database() {
    let (disks, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    space.put(b"safe", b"1").unwrap();
    disks.1.fail_sync_after(0);
    assert!(matches!(space.put(b"lost", b"2"), Err(Error::Failed(_))));
    assert!(matches!(space.get(b"safe"), Err(Error::Failed(_))));
    assert!(matches!(db.close(), Err(Error::Failed(_))));
    disks.1.heal();
    let db = open(&disks).unwrap();
    let space = db.namespace(b"a").unwrap().unwrap();
    assert_eq!(space.get(b"safe").unwrap().unwrap(), b"1");

    type Break = fn(&Disk);
    for fail in [(|d| d.fail_sync_after(0)) as Break, |d| {
        d.fail_write_after(0)
    }] {
        let disks = snapshot(&disks);
        let db = open(&disks).unwrap();
        let space = db.namespace(b"a").unwrap().unwrap();
        space.put(b"more", b"3").unwrap();
        fail(&disks.0);
        assert!(matches!(db.checkpoint(), Err(Error::Failed(_))));
        assert!(matches!(space.put(b"x", b""), Err(Error::Failed(_))));
        drop(db);
        // What was acknowledged is still in the log.
        disks.0.heal();
        for seed in 0..8 {
            let mut rng = Rng(seed);
            let db = open(&disks.0.crash_both(&disks.1, &mut rng)).unwrap();
            let space = db.namespace(b"a").unwrap().unwrap();
            assert_eq!(space.get(b"more").unwrap().unwrap(), b"3");
            assert_eq!(space.get(b"safe").unwrap().unwrap(), b"1");
        }
    }
}

/// Creation can stop at any write or sync. The next opening starts over.
#[test]
fn creation_can_be_interrupted() {
    for step in 0..14 {
        for seed in 0..8 {
            let disks = Disks::default();
            if step % 2 == 0 {
                disks.0.fail_sync_after(step / 2);
            } else {
                disks.0.fail_write_after(step / 2);
            }
            let result = open(&disks);
            let opened = result.is_ok();
            drop(result);
            let mut rng = Rng(seed);
            let disks = disks.0.crash_both(&disks.1, &mut rng);
            let db = open(&disks).unwrap();
            db.create_namespace(b"a").unwrap().put(b"k", b"v").unwrap();
            // Two pages, and three writes of the control file.
            assert!(opened || step < 10);
        }
    }
}

/// It could make someone restore a backup of a database that is fine.
#[test]
fn a_failed_read_during_opening_is_not_told_as_damage() {
    for closed in [false, true] {
        let (disks, db) = new();
        let space = db.namespace(b"a").unwrap().unwrap();
        space.put(b"k", b"v").unwrap();
        let running = snapshot(&disks);
        db.close().unwrap();
        let disks = if closed { disks } else { running };
        for which in 0..2 {
            let mut failures = 0;
            for reads in 0.. {
                let disks = snapshot(&disks);
                let disk = [&disks.0, &disks.1][which];
                disk.fail_read_after(reads);
                let result = open(&disks);
                if disk.failures() == 0 {
                    result.unwrap();
                    break;
                }
                failures += 1;
                assert!(!is_corrupt(result), "{closed} {which} {reads}");
                disk.heal();
                let db = open(&disks).unwrap();
                let space = db.namespace(b"a").unwrap().unwrap();
                assert_eq!(space.get(b"k").unwrap().unwrap(), b"v");
            }
            assert!(failures > 2, "{failures}");
        }
    }
}

/// Fails to open the data file, for this reason.
struct Closed(Disk, io::ErrorKind);

impl Dir for Closed {
    type File = SimFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.0.list()
    }

    fn create(&self, name: &str) -> io::Result<SimFile> {
        self.0.create(name)
    }

    fn open(&self, name: &str) -> io::Result<SimFile> {
        match name {
            "data" => Err(self.1.into()),
            _ => self.0.open(name),
        }
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.0.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        Dir::sync(&self.0)
    }

    fn free_space(&self) -> io::Result<u64> {
        self.0.free_space()
    }
}

#[test]
fn a_data_file_that_cannot_be_opened_is_not_told_as_missing() {
    use io::ErrorKind::{NotFound, PermissionDenied};
    let (disks, db) = new();
    db.close().unwrap();
    let error = |kind| {
        let dir = |disk: &Disk| Closed(disk.snapshot(), kind);
        // The log has no file with that name.
        Db::open_in(dir(&disks.0), dir(&disks.1), options()).err()
    };
    assert!(matches!(error(PermissionDenied), Some(Error::Io(e)) if e.kind() == PermissionDenied));
    assert!(matches!(error(NotFound), Some(Error::Corrupt { .. })));
}

#[test]
fn lost_files_are_noticed() {
    let (disks, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    space.put(b"k", b"v").unwrap();
    let running = snapshot(&disks);
    db.close().unwrap();

    for disks in [&running, &disks] {
        for file in ["data", "control"] {
            let disks = snapshot(disks);
            disks.0.delete(file);
            assert!(is_corrupt(open(&disks)), "{file}");
        }
        let disks = snapshot(disks);
        disks.1.names().iter().for_each(|name| disks.1.delete(name));
        assert!(is_corrupt(open(&disks)));
    }

    // The data file of another database.
    let (other, db) = new();
    db.close().unwrap();
    disks.0.set_contents("data", other.0.contents("data"));
    assert!(is_corrupt(open(&disks)));

    // The end of the log is cut, but a page has a change from there.
    let (disks, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    space.put(b"k", b"1").unwrap();
    let old_log = disks.1.snapshot();
    let old_control = disks.0.contents("control");
    space.put(b"k", b"2").unwrap();
    db.checkpoint().unwrap();
    disks.0.set_contents("control", old_control);
    assert!(is_corrupt(open(&(disks.0.snapshot(), old_log))));
}

/// One damaged byte in the data file is never returned as data.
#[test]
fn damaged_pages_are_never_silent() {
    let (disks, db) = new();
    let space = db.namespace(b"a").unwrap().unwrap();
    let value = |i: u8| vec![i; usize::from(i) * 300];
    for i in 0..20 {
        space.put(&[i], &value(i)).unwrap();
    }
    db.close().unwrap();
    let whole = disks.0.contents("data");
    let mut noticed = 0;
    for at in (0..whole.len()).step_by(PAGE / 8 + 1) {
        let disks = snapshot(&disks);
        let mut bytes = whole.clone();
        bytes[at] ^= 0x10;
        disks.0.set_contents("data", bytes);
        let db = open(&disks).unwrap();
        let space = match db.namespace(b"a") {
            Ok(space) => space.unwrap(),
            Err(e) => {
                assert!(is_corrupt::<()>(Err(e)));
                noticed += 1;
                continue;
            }
        };
        let mut failed = false;
        for i in 0..20 {
            match space.get(&[i]) {
                Ok(found) => assert_eq!(found.unwrap(), value(i)),
                Err(e) => {
                    assert!(is_corrupt::<()>(Err(e)));
                    failed = true;
                }
            }
        }
        noticed += usize::from(failed);
    }
    assert!(noticed > whole.len() / PAGE);
}

#[test]
fn works_on_the_real_file_system() {
    let path = std::env::temp_dir().join(format!("noether-storage-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    for round in 0..3u8 {
        let db = Db::open(&path, options()).unwrap();
        assert!(matches!(Db::open(&path, options()), Err(Error::InUse)));
        let space = match db.namespace(b"a").unwrap() {
            Some(space) => space,
            None => db.create_namespace(b"a").unwrap(),
        };
        for i in 0..round {
            assert_eq!(space.get(&[i, 1]).unwrap().unwrap(), vec![i; 10_000]);
        }
        space.put(&[round, 1], &vec![round; 10_000]).unwrap();
        if round == 1 {
            db.close().unwrap();
        }
    }
    std::fs::remove_dir_all(&path).unwrap();
}

/// Files on a real disk, whose errors are not the ones of the simulated one.
#[test]
fn a_damaged_data_file_is_still_told_as_damage() {
    let folder = std::env::temp_dir().join(format!("noether-damage-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    let open = || Db::open(&folder, options());
    let db = open().unwrap();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"k", b"v").unwrap();
    db.close().unwrap();
    let path = folder.join("data");
    let good = std::fs::read(&path).unwrap();
    let read = || match open() {
        Ok(db) => {
            let found = db
                .namespace(b"a")
                .and_then(|space| space.unwrap().get(b"k"));
            db.close().unwrap();
            found
        }
        Err(e) => Err(e),
    };
    for len in [0, 1, PAGE - 1, PAGE, PAGE + 1, 2 * PAGE, 2 * PAGE + 1] {
        std::fs::write(&path, &good[..len]).unwrap();
        assert!(is_corrupt(read()), "{len}");
    }
    std::fs::remove_file(&path).unwrap();
    assert!(is_corrupt(read()));
    let used = good
        .chunks(PAGE)
        .take_while(|page| page.iter().any(|b| *b != 0));
    for at in 1..used.count() {
        let mut bytes = good.clone();
        bytes[at * PAGE + 100] ^= 1;
        std::fs::write(&path, bytes).unwrap();
        assert!(is_corrupt(read()), "page {at}");
    }
    std::fs::write(&path, good).unwrap();
    assert_eq!(read().unwrap().unwrap(), b"v");
    std::fs::remove_dir_all(&folder).unwrap();
}

/// Another program holds the file, which says nothing about what is in it.
#[cfg(windows)]
#[test]
fn a_data_file_in_use_by_another_program_is_not_told_as_damage() {
    use std::fs::OpenOptions;
    use std::os::windows::fs::OpenOptionsExt;
    let folder = std::env::temp_dir().join(format!("noether-held-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    let open = || Db::open(&folder, options());
    let db = open().unwrap();
    let space = db.create_namespace(b"a").unwrap();
    space.put(b"k", b"v").unwrap();
    db.close().unwrap();
    // It cannot be opened, and then it can be opened but not read.
    for is_shared in [false, true] {
        let mut how = OpenOptions::new();
        how.read(true).write(true);
        if !is_shared {
            how.share_mode(0);
        }
        let held = how.open(folder.join("data")).unwrap();
        if is_shared {
            held.lock().unwrap();
        }
        assert!(matches!(open(), Err(Error::Io(_))), "{is_shared}");
        drop(held);
        let db = open().unwrap();
        let space = db.namespace(b"a").unwrap().unwrap();
        assert_eq!(space.get(b"k").unwrap().unwrap(), b"v");
        db.close().unwrap();
    }
    std::fs::remove_dir_all(&folder).unwrap();
}
