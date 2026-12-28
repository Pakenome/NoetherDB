//! Namespaces that are removed, and what is left of them.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::cell::Cell;
use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::thread;
use std::time::{Duration, Instant};

use common::{Disk, Rng};
use noether_storage::{Db, Error, Namespace, Options, Result};

const PATIENCE: Duration = Duration::from_secs(60);
const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
/// Of an empty database: the first bitmap is not counted.
const CATALOG: u64 = 1;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn open(data: &Disk, log: &Disk) -> Result<Db<Disk>> {
    open_with(data, log, 4 * MIB)
}

fn open_with(data: &Disk, log: &Disk, max_log_size: u64) -> Result<Db<Disk>> {
    let mut options = Options::default();
    options.cache_pages = 512;
    options.max_log_size = max_log_size;
    options.reserve = RESERVE;
    Db::open_in(data.clone(), log.clone(), options)
}

fn space<'a>(db: &'a Db<Disk>, name: &[u8]) -> Namespace<'a, Disk> {
    db.namespace(name).unwrap().unwrap()
}

fn contents(space: &Namespace<'_, Disk>) -> Result<Model> {
    let scan = space.range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX)?;
    assert!(!scan.more);
    Ok(scan.items.into_iter().collect())
}

/// Several levels, with small values and some that take many pages.
fn fill(space: &Namespace<'_, Disk>, seed: u8, keys: u16) -> Model {
    let mut model = Model::new();
    for i in 0..keys {
        let mut key = vec![seed; 300];
        key.extend_from_slice(&i.to_be_bytes());
        let len = if i % 9 == 0 { 20_000 } else { 200 };
        let value = vec![seed ^ i as u8; len];
        space.put(&key, &value).unwrap();
        model.insert(key, value);
    }
    model
}

/// Nothing is lost at any moment, and in the end only `pages` are in use.
fn wait_until_freed(db: &Db<Disk>, pages: u64, context: &str) {
    let start = Instant::now();
    loop {
        let report = db.verify_shared().unwrap();
        assert_eq!(report.leaked, 0, "{context}");
        if report.pages == pages {
            return;
        }
        assert!(start.elapsed() < PATIENCE, "{context}: {report:?}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// The power goes out for both disks at once. They are copied in turns, and without this
/// a checkpoint between the two would delete log that the first copy still needs.
fn power_cut(data: &Disk, log: &Disk, rng: &mut Rng) -> (Disk, Disk) {
    for disk in [log, data] {
        disk.fail_write_after(0);
        disk.fail_sync_after(0);
    }
    data.crash_both(log, rng)
}

fn is_removed<T>(result: Result<T>) -> bool {
    matches!(result, Err(Error::NamespaceRemoved))
}

#[test]
fn a_removed_namespace_is_gone_and_its_name_starts_empty() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    assert!(!db.remove_namespace(b"a").unwrap());
    assert!(matches!(
        db.remove_namespace(&[1; 256]),
        Err(Error::InvalidName)
    ));
    let old = db.create_namespace(b"a").unwrap();
    fill(&old, 1, 200);
    let same = space(&db, b"a");
    assert!(db.remove_namespace(b"a").unwrap());
    assert!(!db.remove_namespace(b"a").unwrap());
    assert!(db.namespace(b"a").unwrap().is_none());
    let new = db.create_namespace(b"a").unwrap();
    assert!(contents(&new).unwrap().is_empty());
    new.put(b"k", b"new").unwrap();
    for old in [&old, &same] {
        assert!(is_removed(old.get(b"k")));
        assert!(is_removed(old.put(b"k", b"old")));
        assert!(is_removed(old.put(b"k", &[1; 9000])));
        assert!(is_removed(old.delete(b"k")));
        assert!(is_removed(contents(old)));
    }
    wait_until_freed(&db, CATALOG + 1, "one namespace left");
    assert_eq!(new.get(b"k").unwrap().as_deref(), Some(&b"new"[..]));
    // Its root is probably the one of the first, now.
    let other = db.create_namespace(b"b").unwrap();
    other.put(b"k", b"other").unwrap();
    assert!(is_removed(old.get(b"k")));
    db.close().unwrap();
    let db = open(&data, &log).unwrap();
    assert_eq!(contents(&space(&db, b"a")).unwrap().len(), 1);
}

/// The error of an old reference is also something that a crash could undo.
#[test]
fn nobody_hears_of_a_removal_before_it_is_durable() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    let a = db.create_namespace(b"a").unwrap();
    log.hold_syncs();
    let before = a.start_put(b"k", b"v").unwrap();
    thread::scope(|scope| {
        let removing = scope.spawn(|| db.remove_namespace(b"a"));
        let start = Instant::now();
        let late = loop {
            let found = Cell::new(false);
            let get = a.start_get(b"k").unwrap().map(|_| found.set(true));
            if !found.get() {
                break get;
            }
            assert!(start.elapsed() < PATIENCE);
            thread::yield_now();
        };
        let too_early = late.is_durable() || late.is_ready() || removing.is_finished();
        // Before any failure here, or the removal would never end.
        log.release_syncs();
        assert!(!too_early);
        assert!(is_removed(late.wait()));
        // It was written, and then removed with all the rest.
        before.wait().unwrap();
        assert!(removing.join().unwrap().unwrap());
    });
}

/// The disk stops, and then the power goes out, at any point of the removal and of
/// freeing the pages.
#[test]
fn a_crash_leaves_the_namespace_whole_or_removed() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    let kept = fill(&db.create_namespace(b"kept").unwrap(), 1, 60);
    let kept_pages = db.verify_shared().unwrap().pages;
    let gone = fill(&db.create_namespace(b"gone").unwrap(), 2, 400);
    let all_pages = db.verify_shared().unwrap().pages;
    db.close().unwrap();
    let counts = [const { AtomicUsize::new(0) }; 3];
    let [whole, partial, finished] = &counts;
    let run = |round: usize| {
        let (data, log) = data.snapshot_both(&log);
        let db = open(&data, &log).unwrap();
        let which = if round % 5 == 4 { &data } else { &log };
        let after = round % 60 / 4;
        match round % 2 {
            0 => which.fail_write_after(after),
            _ => which.fail_sync_after(after),
        }
        let result = db.remove_namespace(b"gone");
        // Until the disk stops, or there is nothing left to do.
        while let Ok(report) = db.verify_shared()
            && report.pages > kept_pages
        {
            thread::yield_now();
        }
        let mut rng = Rng(round as u64);
        let (data, log) = power_cut(&data, &log, &mut rng);
        drop(db);
        let db = open(&data, &log).unwrap();
        let context = format!("round {round}, {result:?}");
        let report = db.verify_shared().unwrap();
        assert_eq!(report.leaked, 0, "{context}");
        assert_eq!(contents(&space(&db, b"kept")).unwrap(), kept, "{context}");
        match db.namespace(b"gone").unwrap() {
            Some(found) => {
                assert!(result.is_err(), "{context}: it came back");
                assert_eq!(contents(&found).unwrap(), gone, "{context}");
                assert_eq!(report.pages, all_pages, "{context}");
                assert!(db.remove_namespace(b"gone").unwrap());
                whole.fetch_add(1, SeqCst);
            }
            None if report.pages == kept_pages => _ = finished.fetch_add(1, SeqCst),
            None => _ = partial.fetch_add(1, SeqCst),
        }
        wait_until_freed(&db, kept_pages, &context);
    };
    thread::scope(|scope| {
        for first in 0..4 {
            let run = &run;
            // What is left at the cut depends on the computer, so it can take more rounds.
            let is_enough = || whole.load(SeqCst) > 0 && partial.load(SeqCst) > 0;
            scope.spawn(move || {
                (first..600)
                    .step_by(4)
                    .take_while(|round| *round < 60 || !is_enough())
                    .for_each(run)
            });
        }
    });
    let [whole, partial, finished] = counts.map(AtomicUsize::into_inner);
    println!("whole {whole}, partial {partial}, finished {finished}");
    assert!(whole > 0 && partial > 0);
}

/// Random operations on a few names, against a model.
#[test]
fn behaves_like_a_map_of_maps() {
    for seed in 0..25u64 {
        let mut rng = Rng(seed);
        let (mut data, mut log) = <(Disk, Disk)>::default();
        let mut db = open(&data, &log).unwrap();
        let mut model: BTreeMap<u8, Model> = BTreeMap::new();
        for step in 0..150u32 {
            let context = format!("seed {seed}, step {step}");
            let name = rng.below(5) as u8;
            match rng.below(20) {
                0..4 => {
                    let created = db.create_namespace(&[name]).map(drop);
                    match model.contains_key(&name) {
                        true => assert!(matches!(created, Err(Error::NamespaceExists))),
                        false => created.unwrap(),
                    }
                    model.entry(name).or_default();
                }
                4..7 => {
                    let old = db.namespace(&[name]).unwrap();
                    let existed = db.remove_namespace(&[name]).unwrap();
                    assert_eq!(existed, model.remove(&name).is_some(), "{context}");
                    assert!(old.is_none_or(|old| is_removed(old.get(b"k"))));
                }
                7..17 => {
                    let Some(model) = model.get_mut(&name) else {
                        assert!(db.namespace(&[name]).unwrap().is_none());
                        continue;
                    };
                    let space = space(&db, &[name]);
                    for _ in 0..30 {
                        let key = vec![rng.below(80) as u8; 1 + rng.below(400)];
                        if rng.below(4) == 0 {
                            space.delete(&key).unwrap();
                            model.remove(&key);
                        } else {
                            let len = [10, 700, 5000, 30_000][rng.below(4)];
                            let value = vec![step as u8; len];
                            space.put(&key, &value).unwrap();
                            model.insert(key, value);
                        }
                    }
                }
                17 => db.checkpoint().unwrap(),
                18 => {
                    db.close().unwrap();
                    db = open(&data, &log).unwrap();
                }
                _ => {
                    (data, log) = power_cut(&data, &log, &mut rng);
                    drop(db);
                    db = open(&data, &log).unwrap();
                }
            }
            if step % 10 == 0 {
                let report = db.verify_shared().unwrap();
                let keys: usize = model.values().map(BTreeMap::len).sum();
                let found = (report.keys, report.leaked);
                assert_eq!(found, (keys as u64, 0), "{context}");
            }
        }
        for name in 0..5u8 {
            let found = db.namespace(&[name]).unwrap();
            let found = found.map(|space| contents(&space).unwrap());
            assert_eq!(found.as_ref(), model.get(&name), "seed {seed}");
            db.remove_namespace(&[name]).unwrap();
        }
        wait_until_freed(&db, CATALOG, &format!("seed {seed}"));
    }
}

/// Each value says which namespace it was written to. Whoever has an old reference
/// gets an error, and never sees or changes what now uses the same pages.
#[test]
fn operations_during_a_removal_never_reach_another_namespace() {
    const ROUNDS: u32 = 60;
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    let stable = db.create_namespace(b"stable").unwrap();
    let expected = fill(&stable, 9, 100);
    let done = AtomicBool::new(false);
    let (worked, refused) = (AtomicUsize::new(0), AtomicUsize::new(0));
    // Tells apart the namespaces that had the same name.
    let generation = |space: &Namespace<'_, Disk>| space.get(b"\0");
    thread::scope(|scope| {
        for t in 0..6u64 {
            let (db, done, worked, refused) = (&db, &done, &worked, &refused);
            scope.spawn(move || {
                let mut rng = Rng(t);
                while !done.load(SeqCst) {
                    let name = [rng.below(2) as u8];
                    let Some(space) = db.namespace(&name).unwrap() else {
                        continue;
                    };
                    let mut run = || -> Result<()> {
                        let Some(mine) = generation(&space)? else {
                            // Just created.
                            return Ok(());
                        };
                        loop {
                            let key = vec![1 + rng.below(100) as u8; 200];
                            let len = [10, 100, 1500][rng.below(3)];
                            match rng.below(4) {
                                0 | 1 => space.put(&key, &mine.repeat(len))?,
                                2 => space.delete(&key)?,
                                _ => {
                                    let all = contents(&space)?.into_values();
                                    let one = space.get(&key)?;
                                    for value in all.chain(one) {
                                        assert!(value.chunks(5).all(|part| part == mine));
                                    }
                                }
                            }
                            worked.fetch_add(1, SeqCst);
                        }
                    };
                    match run() {
                        Ok(()) => {}
                        Err(Error::NamespaceRemoved) => _ = refused.fetch_add(1, SeqCst),
                        Err(e) => panic!("{e}"),
                    }
                }
            });
        }
        for round in 0..ROUNDS {
            let name = [round as u8 % 2];
            db.remove_namespace(&name).unwrap();
            let space = db.create_namespace(&name).unwrap();
            let mine = [&name[..], &round.to_le_bytes()].concat();
            space.put(b"\0", &mine).unwrap();
            // Some work happens in each one.
            let (before, start) = (worked.load(SeqCst), Instant::now());
            while worked.load(SeqCst) < before + 20 && start.elapsed() < PATIENCE {
                thread::yield_now();
            }
        }
        done.store(true, SeqCst);
        // So that everyone stops.
        for name in [[0], [1]] {
            db.remove_namespace(&name).unwrap();
        }
    });
    assert!(refused.into_inner() > 0);
    assert_eq!(contents(&stable).unwrap(), expected);
    db.remove_namespace(b"stable").unwrap();
    wait_until_freed(&db, CATALOG, "all removed");
}

#[test]
fn the_pages_are_used_again() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    let mut size = 0;
    for round in 0..6u8 {
        fill(&db.create_namespace(b"a").unwrap(), round, 300);
        db.checkpoint().unwrap();
        match round {
            0 => size = data.contents("data").len(),
            _ => assert_eq!(data.contents("data").len(), size, "round {round}"),
        }
        db.remove_namespace(b"a").unwrap();
        wait_until_freed(&db, CATALOG, "removed");
    }
}

/// Freeing pages does not log their contents.
#[test]
fn removing_much_writes_little_to_the_log() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    fill(&db.create_namespace(b"a").unwrap(), 1, 2000);
    let tree = db.verify_shared().unwrap().pages * 4096;
    db.close().unwrap();
    let db = open(&data, &log).unwrap();
    let size = || -> usize {
        let names = log.names().into_iter();
        let segments = names.filter(|name| name.ends_with(".wal"));
        let segments = segments.map(|name| log.contents(&name));
        // Each write to the log is filled with zeros up to a whole block. How many
        // writes there are depends on how fast the disk is.
        let data = |block: &[u8]| block.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
        segments
            .map(|all| all.chunks(4096).map(data).sum::<usize>())
            .sum()
    };
    let before = size();
    db.remove_namespace(b"a").unwrap();
    wait_until_freed(&db, CATALOG, "removed");
    let written = (size() - before) as u64;
    println!("{written} bytes for a tree of {tree}");
    assert!(written < tree / 10, "{written} bytes for a tree of {tree}");
}

/// The pages of the tree take more log than what is allowed at once. The others go on
/// working while they are freed.
#[test]
fn a_large_tree_does_not_fill_the_log() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open_with(&data, &log, MIB).unwrap();
    let kept = db.create_namespace(b"kept").unwrap();
    kept.put(b"k", b"v").unwrap();
    let kept_pages = db.verify_shared().unwrap().pages;
    fill(&db.create_namespace(b"a").unwrap(), 1, 3000);
    db.remove_namespace(b"a").unwrap();
    let start = Instant::now();
    let (mut meanwhile, mut largest) = (0, 0);
    loop {
        kept.put(b"k", b"v").unwrap();
        assert_eq!(kept.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
        meanwhile += 1;
        // A checkpoint can delete a segment at any moment.
        let log = log.snapshot();
        let names = log.names().into_iter();
        let segments = names.filter(|name| name.ends_with(".wal"));
        largest = largest.max(segments.map(|name| log.contents(&name).len()).sum());
        if db.verify_shared().unwrap().pages == kept_pages {
            break;
        }
        assert!(start.elapsed() < PATIENCE);
    }
    println!("{meanwhile} writes, at most {largest} bytes of log");
    // The limit is checked before each write, and they are small.
    assert!(largest as u64 <= MIB + MIB / 4, "{largest} bytes");
}

/// No page is free, and the file cannot grow for any other reason.
#[test]
fn removing_works_with_little_space() {
    // With one of these, the catalog needs one more page.
    for names in 11..=16u8 {
        let context = format!("{names} names");
        let (data, log) = <(Disk, Disk)>::default();
        let db = open(&data, &log).unwrap();
        let name = |n: u8| vec![n; 250];
        for n in 0..names {
            db.create_namespace(&name(n)).unwrap();
        }
        let full = space(&db, &name(0));
        let leave = |free| {
            for disk in [&data, &log] {
                disk.set_free_space(Some(free));
            }
            data.wait_for_question();
        };
        leave(RESERVE / 2 + 8 * MIB);
        let mut key = 0u16;
        let value = [1; 3000];
        while let Ok(()) = full.put(&key.to_be_bytes(), &value) {
            key += 1;
        }
        let result = full.put(&key.to_be_bytes(), &value);
        assert!(matches!(result, Err(Error::DiskFull)), "{context}");

        leave(RESERVE / 4 + 2 * MIB);
        assert!(matches!(full.put(b"k", b"v"), Err(Error::DiskFull)));
        for n in 0..names {
            let removed = db.remove_namespace(&name(n));
            assert!(matches!(removed, Ok(true)), "{context}: {removed:?}");
        }
        wait_until_freed(&db, CATALOG, &context);

        // The pages are there for others, although the file still cannot grow.
        leave(RESERVE / 2 + 8 * MIB);
        let other = db.create_namespace(b"other").unwrap();
        for i in 0..key / 2 {
            other.put(&i.to_be_bytes(), &value).unwrap();
        }

        leave(RESERVE / 4 - MIB);
        let removed = db.remove_namespace(b"other");
        assert!(matches!(removed, Err(Error::DiskFull)), "{context}");
        assert_eq!(contents(&other).unwrap().len(), usize::from(key / 2));
    }
}
