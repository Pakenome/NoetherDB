//! Listing of the namespaces.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::collections::BTreeSet;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::thread;
use std::time::{Duration, Instant};

use common::{Disk, Rng};
use noether_storage::{Db, Error, MAX_SCAN, Options, Result};

type Names = BTreeSet<Vec<u8>>;

fn open(data: &Disk, log: &Disk) -> Db<Disk> {
    let mut options = Options::default();
    options.cache_pages = 512;
    Db::open_in(data.clone(), log.clone(), options).unwrap()
}

/// All of them, `limit` at a time. Checks the order and the size of each part.
fn list(db: &Db<Disk>, limit: usize) -> Result<Vec<Vec<u8>>> {
    let mut all: Vec<Vec<u8>> = Vec::new();
    loop {
        let start = match all.last() {
            Some(last) => Bound::Excluded(&last[..]),
            None => Bound::Unbounded,
        };
        let list = db.list_namespaces(start, limit)?;
        assert!(list.names.len() <= limit);
        assert!(!list.more || list.names.len() == limit);
        all.extend(list.names);
        assert!(all.is_sorted_by(|a, b| a < b));
        if !list.more {
            return Ok(all);
        }
    }
}

/// Unique, long enough to need many pages, and not created in order.
fn name(i: u16) -> Vec<u8> {
    let mut name = i.wrapping_mul(40503).to_be_bytes().to_vec();
    name.resize(2 + usize::from(i) % 253, i as u8);
    name
}

#[test]
fn lists_every_name_in_order_and_in_parts() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    let empty = db.list_namespaces(Bound::Unbounded, 1).unwrap();
    assert!(empty.names.is_empty() && !empty.more);

    let mut names = Names::new();
    // Names that look like the internal ones of the server and of the catalog.
    let special = [vec![0], vec![0, 1], vec![255; 255], vec![255; 248]];
    for name in (0..1200).map(name).chain(special) {
        db.create_namespace(&name).unwrap();
        names.insert(name);
    }
    for i in (0..1200).step_by(5) {
        assert!(db.remove_namespace(&name(i)).unwrap());
        names.remove(&name(i));
    }
    let check = |db: &Db<Disk>| {
        for limit in [1, 7, names.len() - 1, names.len(), MAX_SCAN] {
            assert!(list(db, limit).unwrap().iter().eq(&names), "limit {limit}");
        }
        // Exactly at the end, there is nothing more.
        let all = db.list_namespaces(Bound::Unbounded, names.len()).unwrap();
        assert!(!all.more);
        // From a name that exists, and from one that was removed.
        for start in [name(1), name(5)] {
            for bound in [Bound::Included(&start[..]), Bound::Excluded(&start[..])] {
                let list = db.list_namespaces(bound, 3).unwrap();
                let expected = names.range::<[u8], _>((bound, Bound::Unbounded)).take(3);
                assert!(list.names.iter().eq(expected));
            }
        }
    };
    check(&db);
    db.close().unwrap();
    let db = open(&data, &log);
    check(&db);
    // And after the power goes out.
    let mut rng = Rng(1);
    let (data, log) = (data.crash(&mut rng), log.crash(&mut rng));
    drop(db);
    check(&open(&data, &log));
}

#[test]
fn refuses_limits_and_names_that_are_not_valid() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    for limit in [0, MAX_SCAN + 1, usize::MAX] {
        let result = db.list_namespaces(Bound::Unbounded, limit);
        assert!(matches!(result, Err(Error::InvalidLimit)));
    }
    let long = [1; 256];
    for start in [Bound::Included(&long[..]), Bound::Excluded(&long[..])] {
        let result = db.list_namespaces(start, 1);
        assert!(matches!(result, Err(Error::InvalidName)));
    }
}

/// The ones that exist all the time are always there, once. The others can be there or
/// not, but never after their removal is confirmed.
#[test]
fn lists_while_namespaces_come_and_go() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    let stable: Names = (0..300).step_by(2).map(name).collect();
    for name in &stable {
        db.create_namespace(name).unwrap();
    }
    let done = AtomicBool::new(false);
    thread::scope(|scope| {
        for t in 0..3 {
            let (db, stable, done) = (&db, &stable, &done);
            scope.spawn(move || {
                while !done.load(SeqCst) {
                    let found: Names = list(db, [1, 10, 200][t]).unwrap().into_iter().collect();
                    assert!(found.is_superset(stable));
                    let known = |found: &Vec<u8>| (0..300).any(|i| name(i) == *found);
                    assert!(found.difference(stable).all(known));
                }
            });
        }
        let mut rng = Rng(7);
        for _ in 0..150 {
            let name = name(1 + 2 * rng.below(150) as u16);
            db.create_namespace(&name).unwrap();
            assert!(list(&db, 50).unwrap().contains(&name));
            assert!(db.remove_namespace(&name).unwrap());
            assert!(!list(&db, 50).unwrap().contains(&name));
        }
        done.store(true, SeqCst);
    });
    assert!(list(&db, 1000).unwrap().iter().eq(&stable));
}

/// What a crash could still undo is not told, neither a new name nor a missing one.
#[test]
fn does_not_tell_what_is_not_durable() {
    for removing in [false, true] {
        let (data, log) = <(Disk, Disk)>::default();
        let db = open(&data, &log);
        let old = db.create_namespace(b"old").unwrap();
        log.hold_syncs();
        thread::scope(|scope| {
            let change = scope.spawn(|| match removing {
                true => db.remove_namespace(b"old").map(drop),
                false => db.create_namespace(b"new").map(drop),
            });
            // Until the change is in the log.
            log.wait_for_held_sync();
            if removing {
                while old.start_get(b"k").unwrap().is_durable() {
                    thread::yield_now();
                }
            }
            let listing = scope.spawn(|| db.list_namespaces(Bound::Unbounded, 10));
            // Only so that a wrong answer has time to come.
            let start = Instant::now();
            while !listing.is_finished() && start.elapsed() < Duration::from_millis(100) {
                thread::yield_now();
            }
            log.fail_sync_after(0);
            log.release_syncs();
            assert!(change.join().unwrap().is_err());
            assert!(listing.join().unwrap().is_err(), "removing: {removing}");
        });
    }
}

/// Lets the threads that wait go on, also when a check fails.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

/// What is listed survives a crash right after, with names created and removed by
/// others, at any moment.
#[test]
fn what_was_listed_survives_a_crash() {
    let mut seen = 0;
    for seed in 0..40 {
        let mut rng = Rng(seed);
        let (data, log) = <(Disk, Disk)>::default();
        let db = open(&data, &log);
        for i in 0..20 {
            db.create_namespace(&name(i)).unwrap();
        }
        // Before any failure: with none at all, every name would seem to be removed.
        let first = list(&db, 7).unwrap();
        let after = rng.below(40);
        match rng.coin() {
            true => log.fail_write_after(after),
            false => log.fail_sync_after(after),
        }
        // Each thread has its own names, so nobody else can change them again.
        // In half of the rounds, each change waits for a list that started after the one
        // before it. Otherwise a slow computer could list nothing between the changes.
        let (lists, stopped) = (AtomicUsize::new(0), AtomicBool::new(seed % 2 == 1));
        let last = thread::scope(|scope| {
            let changes = [0u16, 10].map(|first| {
                let (db, lists, stopped) = (&db, &lists, &stopped);
                scope.spawn(move || {
                    for i in (first..first + 10).chain([first]) {
                        let before = lists.load(SeqCst);
                        while lists.load(SeqCst) < before + 2 && !stopped.load(SeqCst) {
                            thread::yield_now();
                        }
                        if db.remove_namespace(&name(i)).is_err()
                            || db.create_namespace(&name(100 + i)).is_err()
                        {
                            return;
                        }
                    }
                })
            });
            let _stop = Stop(&stopped);
            let mut last = first;
            while let Ok(names) = list(&db, 7) {
                last = names;
                lists.fetch_add(1, SeqCst);
                if changes.iter().all(|thread| thread.is_finished()) {
                    break;
                }
            }
            last
        });
        for disk in [&log, &data] {
            disk.fail_write_after(0);
            disk.fail_sync_after(0);
        }
        let (data, log) = (data.crash(&mut rng), log.crash(&mut rng));
        drop(db);
        let db = open(&data, &log);
        let found: Names = list(&db, 1000).unwrap().into_iter().collect();
        for i in 0..20 {
            let (old, new) = (name(i), name(100 + i));
            // Removed, and then created. Neither goes back.
            if !last.contains(&old) {
                assert!(!found.contains(&old), "seed {seed}: {i} came back");
                seen += 1;
            }
            if last.contains(&new) {
                assert!(found.contains(&new), "seed {seed}: {i} was lost");
            }
        }
    }
    assert!(seen > 20, "{seen}");
}
