//! Namespaces that are removed and created with the least of everything: cache, log,
//! disk and luck.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use common::{Disk, Rng};
use noether_storage::{Db, Error, MAX_VALUE, Namespace, Options, Result};

const PATIENCE: Duration = Duration::from_secs(60);
const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
/// Of an empty database.
const CATALOG: u64 = 1;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn options() -> Options {
    let mut options = Options::default();
    options.cache_pages = 256;
    options.max_log_size = MIB;
    options.reserve = RESERVE;
    options
}

fn open(data: &Disk, log: &Disk) -> Result<Db<Disk>> {
    Db::open_in(data.clone(), log.clone(), options())
}

fn contents(space: &Namespace<'_, Disk>) -> Result<Model> {
    let scan = space.range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX)?;
    assert!(!scan.more);
    Ok(scan.items.into_iter().collect())
}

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

/// Runs in another thread, so that a deadlock is a failure and not an endless test.
fn must_end(what: &str, run: impl FnOnce() + Send + 'static) {
    let (end, ended) = mpsc::channel();
    let thread = thread::spawn(move || {
        run();
        let _ = end.send(());
    });
    match ended.recv_timeout(2 * PATIENCE) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("{what} never ends"),
        _ => thread.join().unwrap(),
    }
}

/// The power goes out many times in a row, always before the pages of the last removal
/// are all free, and the same names are created and removed meanwhile.
#[test]
fn many_crashes_in_a_row_lose_no_page_and_mix_nothing() {
    let crashes = AtomicUsize::new(0);
    let run = |seed: u64| {
        let mut rng = Rng(seed);
        let (mut data, mut log) = <(Disk, Disk)>::default();
        // What each name can have: more than one after an operation without an answer.
        let mut model: BTreeMap<u8, Vec<Option<Model>>> = BTreeMap::new();
        for round in 0..14u8 {
            let context = format!("seed {seed}, round {round}");
            let db = open(&data, &log).unwrap();
            // Checked with the pages of the last removals still being freed.
            assert_eq!(db.verify_shared().unwrap().leaked, 0, "{context}");
            for (name, possible) in &mut model {
                let found = db.namespace(&[*name]).unwrap();
                let found = found.map(|space| contents(&space).unwrap());
                assert!(possible.contains(&found), "{context}, name {name}");
                *possible = vec![found];
            }
            let which = if rng.below(4) == 0 { &data } else { &log };
            let after = rng.below(60);
            match rng.coin() {
                true => which.fail_write_after(after),
                false => which.fail_sync_after(after),
            }
            for step in 0..200u32 {
                let name = rng.below(3) as u8;
                let possible = model.entry(name).or_insert_with(|| vec![None]);
                let now = possible[0].clone();
                let (next, result) = match (&now, rng.below(6)) {
                    (None, _) => (Some(Model::new()), db.create_namespace(&[name]).map(drop)),
                    (Some(_), 0) => (None, db.remove_namespace(&[name]).map(|was| assert!(was))),
                    (Some(now), _) => {
                        let mut next = now.clone();
                        let key = vec![rng.below(60) as u8; 1 + rng.below(500)];
                        let len = [10, 900, 5000, MAX_VALUE][rng.below(4)];
                        let value = vec![round ^ step as u8; len];
                        next.insert(key.clone(), value.clone());
                        let space = db.namespace(&[name]);
                        let result = space.and_then(|space| space.unwrap().put(&key, &value));
                        (Some(next), result)
                    }
                };
                match result {
                    Ok(()) => *possible = vec![next],
                    Err(Error::Failed(_)) => {
                        possible.push(next);
                        break;
                    }
                    Err(e) => panic!("{context}: {e}"),
                }
            }
            // The power goes out for both at once, although they are copied in turns.
            for disk in [&log, &data] {
                disk.fail_write_after(0);
                disk.fail_sync_after(0);
            }
            (data, log) = data.crash_both(&log, &mut rng);
            drop(db);
            crashes.fetch_add(1, SeqCst);
        }
        let db = open(&data, &log).unwrap();
        for name in 0..3u8 {
            db.remove_namespace(&[name]).unwrap();
        }
        wait_until_freed(&db, CATALOG, &format!("seed {seed}"));
    };
    thread::scope(|scope| {
        for first in 0..4 {
            let run = &run;
            scope.spawn(move || (first..24).step_by(4).for_each(run));
        }
    });
    assert!(crashes.into_inner() > 300);
}

/// Everything at the same time, with writes that are not waited for, and then the
/// database closes with pages still to be freed. Each value says whose it is.
#[test]
fn nothing_gets_stuck_or_mixed_with_the_least_of_everything() {
    for round in 0..6u64 {
        must_end(&format!("round {round}"), move || {
            let (data, log) = <(Disk, Disk)>::default();
            let mut options = options();
            options.max_write_delay = Duration::from_millis([1, 40, 300][round as usize % 3]);
            let db = Db::open_in(data.clone(), log.clone(), options).unwrap();
            // Sometimes, close to where writes are refused.
            let tight = round % 2 == 1;
            if tight {
                // The file cannot grow anymore, so it needs free pages.
                let first = db.create_namespace(b"first").unwrap();
                for i in 0..200u8 {
                    first.put(&[i], &[0; 20_000]).unwrap();
                }
                db.remove_namespace(b"first").unwrap();
                wait_until_freed(&db, CATALOG, "before");
                for disk in [&data, &log] {
                    disk.set_free_space(Some(RESERVE / 2 + 6 * MIB));
                }
            }
            let done = AtomicBool::new(false);
            let next = AtomicUsize::new(0);
            let (started, told, removals) = (
                AtomicUsize::new(0),
                Arc::new(AtomicUsize::new(0)),
                AtomicUsize::new(0),
            );
            thread::scope(|scope| {
                for t in 0..3u64 {
                    let (db, done, started, told) = (&db, &done, &started, &told);
                    scope.spawn(move || {
                        let mut rng = Rng(round * 10 + t);
                        while !done.load(SeqCst) {
                            let space = db.namespace(&[rng.below(3) as u8]).unwrap();
                            let Some(space) = space else { continue };
                            let mine = match space.get(b"\0") {
                                Ok(Some(mine)) => mine,
                                Ok(None) | Err(Error::NamespaceRemoved) => continue,
                                Err(e) => panic!("{e}"),
                            };
                            let is_mine = |value: &[u8]| value.chunks(8).all(|c| c == mine);
                            for _ in 0..rng.below(40) {
                                let key = vec![1 + rng.below(50) as u8; 300];
                                let write = match rng.below(5) {
                                    0 => match contents(&space) {
                                        Ok(all) => {
                                            assert!(all.values().all(|value| is_mine(value)));
                                            continue;
                                        }
                                        Err(Error::NamespaceRemoved) => break,
                                        Err(e) => panic!("{e}"),
                                    },
                                    1 => space.start_delete(&key),
                                    _ => {
                                        let times = [1, 100, 1000, MAX_VALUE / 8][rng.below(4)];
                                        space.start_put(&key, &mine.repeat(times))
                                    }
                                };
                                match write {
                                    Ok(write) => {
                                        started.fetch_add(1, SeqCst);
                                        let told = Arc::clone(told);
                                        write.then(move |result| {
                                            let is_right = matches!(
                                                result,
                                                Ok(()) | Err(Error::NamespaceRemoved)
                                            );
                                            assert!(is_right);
                                            told.fetch_add(1, SeqCst);
                                        });
                                    }
                                    Err(Error::DiskFull) if tight => {}
                                    Err(e) => panic!("{e}"),
                                }
                            }
                        }
                    });
                }
                for t in 0..2u64 {
                    let (db, done, next, removals) = (&db, &done, &next, &removals);
                    scope.spawn(move || {
                        let mut rng = Rng(round * 10 + 7 + t);
                        while !done.load(SeqCst) {
                            let name = [rng.below(3) as u8];
                            match db.remove_namespace(&name) {
                                Ok(was) => _ = removals.fetch_add(usize::from(was), SeqCst),
                                Err(Error::DiskFull) if tight => {}
                                Err(e) => panic!("{e}"),
                            }
                            match db.create_namespace(&name) {
                                Ok(space) => {
                                    let mine = next.fetch_add(1, SeqCst) as u64;
                                    match space.put(b"\0", &mine.to_le_bytes()) {
                                        Ok(()) | Err(Error::NamespaceRemoved) => {}
                                        Err(Error::DiskFull) if tight => {}
                                        Err(e) => panic!("{e}"),
                                    }
                                }
                                Err(Error::NamespaceExists) => {}
                                Err(Error::DiskFull) if tight => {}
                                Err(e) => panic!("{e}"),
                            }
                            thread::sleep(Duration::from_millis(rng.below(20) as u64));
                        }
                    });
                }
                scope.spawn(|| {
                    while !done.load(SeqCst) {
                        db.checkpoint().unwrap();
                        thread::sleep(Duration::from_millis(7));
                    }
                });
                thread::sleep(Duration::from_millis(1500));
                done.store(true, SeqCst);
            });
            // Closes or drops it with all this still to be freed.
            for name in 0..3u8 {
                db.remove_namespace(&[name]).unwrap();
            }
            match round % 3 {
                0 => drop(db),
                _ => db.close().unwrap(),
            }
            assert_eq!(told.load(SeqCst), started.load(SeqCst));
            println!("{started:?} writes, {removals:?} removals");
            assert!(started.into_inner() > 20 && removals.into_inner() > 0);
            for disk in [&data, &log] {
                disk.set_free_space(None);
            }
            let db = open(&data, &log).unwrap();
            wait_until_freed(&db, CATALOG, &format!("round {round}"));
        });
    }
}

/// Writes from before a removal keep their own result, whether the disk works or not,
/// and nobody is told twice.
#[test]
fn writes_from_before_a_removal_are_told_once() {
    for fails in [false, true] {
        must_end("a removal", move || {
            let (data, log) = <(Disk, Disk)>::default();
            let db = open(&data, &log).unwrap();
            let space = db.create_namespace(b"a").unwrap();
            space.put(b"k", b"old").unwrap();
            log.hold_syncs();
            let (tell, told) = mpsc::channel();
            for i in 0..20u8 {
                let tell = tell.clone();
                let write = space.start_put(&[i], &[i; 3000]).unwrap();
                write.then(move |result| tell.send((i, result)).unwrap());
            }
            let read = space.start_get(b"k").unwrap();
            thread::scope(|scope| {
                let removal = scope.spawn(|| db.remove_namespace(b"a"));
                // Until the removal is in the log.
                let late = loop {
                    let late = space.start_put(b"late", b"x").unwrap();
                    let (tell, found) = mpsc::channel();
                    let late = late.map(move |()| tell.send(()).unwrap());
                    if found.try_recv().is_err() {
                        break late;
                    }
                };
                assert!(told.try_recv().is_err() && !late.is_ready());
                if fails {
                    log.fail_sync_after(0);
                }
                log.release_syncs();
                match (removal.join().unwrap(), late.wait(), read.wait()) {
                    (Ok(true), Err(Error::NamespaceRemoved), Ok(Some(value))) if !fails => {
                        assert_eq!(value, b"old");
                    }
                    (Err(Error::Failed(_)), Err(Error::Failed(_)), Err(Error::Failed(_)))
                        if fails => {}
                    other => panic!("{:?}", (other.0, other.1)),
                }
            });
            assert_eq!(db.close().is_err(), fails);
            drop(tell);
            let mut all: Vec<_> = told.into_iter().collect();
            assert!(all.iter().all(|(_, result)| result.is_err() == fails));
            all.sort_unstable_by_key(|(i, _)| *i);
            assert!(all.into_iter().map(|(i, _)| i).eq(0..20));
        });
    }
}

/// The disk breaks while pages are freed. Nobody waits forever, and it goes on after
/// reopening.
#[test]
fn a_disk_failure_while_freeing_stops_the_database_and_nothing_else() {
    for round in 0..24usize {
        must_end("the freeing", move || {
            let (data, log) = <(Disk, Disk)>::default();
            let db = open(&data, &log).unwrap();
            let kept = db.create_namespace(b"kept").unwrap();
            kept.put(b"k", b"v").unwrap();
            let kept_pages = db.verify_shared().unwrap().pages;
            let gone = db.create_namespace(b"gone").unwrap();
            for i in 0..300u16 {
                let key = i.to_be_bytes().repeat(200);
                gone.start_put(&key, &[1; 5000][..if i % 3 == 0 { 5000 } else { 400 }])
                    .unwrap()
                    .then(drop);
            }
            assert!(db.remove_namespace(b"gone").unwrap());
            let which = if round % 3 == 0 { &data } else { &log };
            match round % 2 {
                0 => which.fail_write_after(round / 3),
                _ => which.fail_sync_after(round / 3),
            }
            while kept.put(b"k", b"v").is_ok() {}
            let _ = db.checkpoint();
            assert!(kept.get(b"k").is_err());
            assert!(db.close().is_err());
            data.heal();
            log.heal();
            let db = open(&data, &log).unwrap();
            let kept = db.namespace(b"kept").unwrap().unwrap();
            assert_eq!(kept.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
            assert!(db.namespace(b"gone").unwrap().is_none());
            wait_until_freed(&db, kept_pages, &format!("round {round}"));
        });
    }
}

/// With any page damaged, no page of a namespace that exists is freed by mistake.
#[test]
fn damage_never_frees_what_is_in_use() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    // More than one page of names.
    let name = |i: u8| vec![i; 250];
    for i in 0..30 {
        let space = db.create_namespace(&name(i)).unwrap();
        space.put(b"k", &[i; 5000]).unwrap();
    }
    let gone = db.create_namespace(b"gone").unwrap();
    for i in 0..2000u16 {
        gone.start_put(&i.to_be_bytes().repeat(200), b"v")
            .unwrap()
            .then(drop);
    }
    db.remove_namespace(b"gone").unwrap();
    // The purge stops here, with a part done.
    db.close().unwrap();
    let bytes = data.contents("data");
    let (mut opened, mut refused) = (0, 0);
    for page in 0..bytes.len() / 4096 {
        if bytes[page * 4096..][..4096].iter().all(|&byte| byte == 0) || page % 7 > 1 && page > 12 {
            continue;
        }
        let (data, log) = (data.snapshot(), log.snapshot());
        let mut damaged = bytes.clone();
        damaged[page * 4096 + 2000] ^= 1;
        data.set_contents("data", damaged);
        let Ok(db) = open(&data, &log) else {
            refused += 1;
            continue;
        };
        opened += 1;
        thread::sleep(Duration::from_millis(5));
        // New data would take the place of what was freed by mistake.
        if let Ok(space) = db.create_namespace(b"new") {
            for i in 0..40u8 {
                let _ = space.put(&[i], &[200; 20_000]);
            }
        }
        for i in 0..30 {
            let found = db.namespace(&name(i));
            match found.and_then(|space| space.expect("a lost name").get(b"k")) {
                Ok(value) => assert!(value == Some(vec![i; 5000]), "page {page}, name {i}"),
                Err(Error::Corrupt { .. }) => {}
                Err(e) => panic!("page {page}, name {i}: {e}"),
            }
        }
        drop(db);
    }
    println!("{opened} opened, {refused} refused");
    // Whoever has other names to read can still do it.
    assert!(opened > 10 && refused == 0);
}

/// Names made of the byte that marks a removed tree are still only names.
#[test]
fn names_like_the_mark_of_a_removed_tree_are_kept() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log).unwrap();
    let names: Vec<_> = (245..=255).map(|len| vec![255u8; len]).collect();
    for name in &names {
        let space = db.create_namespace(name).unwrap();
        space.put(b"k", name).unwrap();
    }
    for name in names.iter().step_by(2) {
        assert!(db.remove_namespace(name).unwrap());
    }
    drop(db);
    let db = open(&data, &log).unwrap();
    for (i, name) in names.iter().enumerate() {
        let found = db.namespace(name).unwrap();
        let found = found.and_then(|space| space.get(b"k").unwrap());
        assert_eq!(found.as_ref(), (i % 2 == 1).then_some(name));
    }
    wait_until_freed(&db, CATALOG + 5, "half of them");
}

/// Pages are freed no faster than the log takes them, and not at all while there is too
/// little space. Then it goes on by itself.
#[test]
fn freeing_waits_for_the_log_and_for_space() {
    must_end("the freeing", || {
        let (data, log) = <(Disk, Disk)>::default();
        let db = open(&data, &log).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        for i in 0..1000u16 {
            let key = i.to_be_bytes().repeat(200);
            space.start_put(&key, &[1; 400]).unwrap().then(drop);
        }
        space.get(b"last").unwrap();
        let pages = || db.verify_shared().unwrap().pages;
        let all = pages();
        assert!(all > 200, "{all}");
        // Enough for it to stop, if it does.
        let stops = || {
            let start = Instant::now();
            while pages() == all && start.elapsed() < PATIENCE {
                thread::yield_now();
            }
            thread::sleep(Duration::from_millis(300));
            let left = pages();
            assert!(left > all / 2, "{left} of {all}");
            left
        };
        log.hold_syncs();
        thread::scope(|scope| {
            let removal = scope.spawn(|| db.remove_namespace(b"a"));
            stops();
            for disk in [&data, &log] {
                disk.set_free_space(Some(RESERVE / 4 - 4 * MIB));
            }
            data.wait_for_question();
            log.release_syncs();
            assert!(removal.join().unwrap().unwrap());
        });
        let left = stops();
        thread::sleep(Duration::from_millis(300));
        assert_eq!(pages(), left);
        for disk in [&data, &log] {
            disk.set_free_space(None);
        }
        wait_until_freed(&db, CATALOG, "there is space again");
    });
}

/// A single leaf can have more values than what fits in the smallest cache.
#[test]
fn many_large_values_in_a_leaf_are_freed_with_the_smallest_cache() {
    must_end("the freeing", || {
        let (data, log) = <(Disk, Disk)>::default();
        let db = open(&data, &log).unwrap();
        for round in 0..3u8 {
            let space = db.create_namespace(b"a").unwrap();
            for i in 0..=255u8 {
                let write = space.start_put(&[i], &[round; 5000]).unwrap();
                write.then(drop);
            }
            db.remove_namespace(b"a").unwrap();
            wait_until_freed(&db, CATALOG, &format!("round {round}"));
        }
    });
}
