//! Limits on the pages of each namespace.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::thread;
use std::time::{Duration, Instant};

use common::{Disk, Rng};
use noether_storage::{Db, Error, Namespace, Options, Quota, Result};

const PATIENCE: Duration = Duration::from_secs(60);
const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
/// Of the largest value.
const LARGEST: u64 = 17;

type Model = BTreeMap<Vec<u8>, Vec<u8>>;
/// What the last write of each key can have left.
type Told = BTreeMap<Vec<u8>, Vec<Option<Vec<u8>>>>;

fn open(data: &Disk, log: &Disk) -> Db<Disk> {
    let mut options = Options::default();
    options.cache_pages = 512;
    options.max_log_size = 4 * MIB;
    options.reserve = RESERVE;
    Db::open_in(data.clone(), log.clone(), options).unwrap()
}

fn space<'a>(db: &'a Db<Disk>, name: &[u8]) -> Namespace<'a, Disk> {
    db.namespace(name).unwrap().unwrap()
}

fn contents(space: &Namespace<'_, Disk>) -> Model {
    let scan = space.range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX);
    let scan = scan.unwrap();
    assert!(!scan.more);
    scan.items.into_iter().collect()
}

fn quota(space: &Namespace<'_, Disk>) -> Quota {
    space.quota().unwrap().unwrap()
}

/// Whether there was room. Any other error is a failure.
fn fits(result: Result<()>) -> bool {
    match result {
        Ok(()) => true,
        Err(Error::QuotaExceeded) => false,
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn a_quota_limits_the_pages() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    let a = db.create_namespace(b"a").unwrap();
    let free = db.create_namespace(b"free").unwrap();
    assert_eq!(a.quota().unwrap(), None);
    a.set_quota(Some(6)).unwrap();
    let found = quota(&a);
    assert_eq!((found.limit, found.used), (6, 1));
    // Three pages each.
    a.put(b"1", &[1; 10_000]).unwrap();
    assert_eq!(quota(&a).used, 4);
    assert!(!fits(a.put(b"2", &[2; 10_000])));
    assert_eq!((a.get(b"2").unwrap(), quota(&a).used), (None, 4));
    // What needs no more pages still works, and so does what fits exactly.
    a.put(b"1", &[3; 10_000]).unwrap();
    a.put(b"small", b"value").unwrap();
    a.put(b"2", &[2; 5000]).unwrap();
    assert_eq!(quota(&a).used, 6);
    assert!(!fits(a.put(b"3", &[3; 2000])));
    a.put(b"1", &[4; 10_000]).unwrap();
    a.put(b"1", &[5; 5000]).unwrap();
    assert_eq!(quota(&a).used, 5);
    // The others are not limited.
    free.put(b"1", &[1; 60_000]).unwrap();
    assert_eq!(free.quota().unwrap(), None);

    // Below what is in use.
    a.set_quota(Some(2)).unwrap();
    assert!(!fits(a.put(b"3", &[3; 2000])));
    a.put(b"1", &[6; 5000]).unwrap();
    a.delete(b"1").unwrap();
    a.delete(b"2").unwrap();
    let found = quota(&a);
    assert_eq!((found.limit, found.used), (2, 1));
    a.put(b"3", &[3; 2000]).unwrap();
    db.verify_shared().unwrap();

    db.close().unwrap();
    let db = open(&data, &log);
    let a = space(&db, b"a");
    let found = quota(&a);
    assert_eq!((found.limit, found.used), (2, 2));
    assert!(!fits(a.put(b"4", &[3; 2000])));
    a.set_quota(None).unwrap();
    a.set_quota(None).unwrap();
    a.put(b"4", &[3; 60_000]).unwrap();
    assert_eq!(a.quota().unwrap(), None);
    // Counts what was already there.
    a.set_quota(Some(100)).unwrap();
    assert_eq!(quota(&a).used, 2 + 15);
    db.verify_shared().unwrap();
}

#[test]
fn a_new_namespace_with_the_same_name_has_no_quota() {
    let (data, log) = <(Disk, Disk)>::default();
    let mut db = open(&data, &log);
    for round in 0..20 {
        let old = db.create_namespace(b"a").unwrap();
        assert_eq!(old.quota().unwrap(), None);
        old.set_quota(Some(3)).unwrap();
        assert!(!fits(old.put(b"k", &[1; 20_000])));
        assert!(db.remove_namespace(b"a").unwrap());
        assert!(matches!(old.quota(), Err(Error::NamespaceRemoved)));
        for limit in [None, Some(9)] {
            let result = old.set_quota(limit);
            assert!(matches!(result, Err(Error::NamespaceRemoved)));
        }
        let new = db.create_namespace(b"a").unwrap();
        assert_eq!(new.quota().unwrap(), None);
        new.put(b"k", &[1; 20_000]).unwrap();
        db.verify_shared().unwrap();
        assert!(db.remove_namespace(b"a").unwrap());
        if round % 5 == 4 {
            db.close().unwrap();
            db = open(&data, &log);
        }
    }
    // Neither the pages nor the entries stay.
    let start = Instant::now();
    while db.verify_shared().unwrap().pages > 1 {
        assert!(start.elapsed() < PATIENCE);
        thread::yield_now();
    }
}

/// Random operations, crashes and reopenings, against maps. `verify` compares the count
/// of each quota with the pages.
#[test]
fn behaves_like_maps_with_limits() {
    let refused = AtomicUsize::new(0);
    let run = |seed: u64| {
        let mut rng = Rng(seed);
        let (mut data, mut log) = <(Disk, Disk)>::default();
        let mut db = open(&data, &log);
        let mut model: BTreeMap<u8, (Option<u64>, Model)> = BTreeMap::new();
        for step in 0..150u32 {
            let context = format!("seed {seed}, step {step}");
            let name = rng.below(3) as u8;
            let Some((limit, model_keys)) = model.get_mut(&name) else {
                db.create_namespace(&[name]).unwrap();
                model.insert(name, Default::default());
                continue;
            };
            match rng.below(20) {
                0 => {
                    assert!(db.remove_namespace(&[name]).unwrap());
                    model.remove(&name);
                }
                1..5 => {
                    *limit = match rng.below(5) {
                        0 => None,
                        _ => Some(rng.below(150) as u64),
                    };
                    space(&db, &[name]).set_quota(*limit).unwrap();
                }
                5..17 => {
                    let space = space(&db, &[name]);
                    for _ in 0..25 {
                        let key = vec![rng.below(80) as u8; 1 + rng.below(400)];
                        let before = space.quota().unwrap();
                        if rng.below(4) == 0 {
                            space.delete(&key).unwrap();
                            model_keys.remove(&key);
                            let after = space.quota().unwrap();
                            assert!(after.map(|q| q.used) <= before.map(|q| q.used));
                            continue;
                        }
                        let len = [10, 700, 5000, 60_000][rng.below(4)];
                        let value = vec![step as u8; len];
                        let is_in = fits(space.put(&key, &value));
                        let after = space.quota().unwrap();
                        assert_eq!(after.map(|q| q.limit), *limit, "{context}");
                        let (Some(before), Some(after)) = (before, after) else {
                            assert!(is_in, "{context}: refused without a quota");
                            model_keys.insert(key, value);
                            continue;
                        };
                        if is_in {
                            model_keys.insert(key, value);
                            let may = after.limit.max(before.used);
                            assert!(after.used <= may, "{context}");
                        } else {
                            refused.fetch_add(1, SeqCst);
                            assert_eq!(after, before, "{context}");
                            // The value, and a split at every level.
                            let most = before.used + LARGEST + 6;
                            assert!(most > before.limit, "{context}: {before:?}");
                        }
                    }
                }
                17 => db.checkpoint().unwrap(),
                18 => {
                    db.close().unwrap();
                    db = open(&data, &log);
                }
                _ => {
                    (data, log) = data.crash_both(&log, &mut rng);
                    drop(db);
                    db = open(&data, &log);
                }
            }
            if step % 5 == 0 {
                assert_eq!(db.verify_shared().unwrap().leaked, 0, "{context}");
            }
        }
        for (name, (limit, keys)) in &model {
            let space = space(&db, &[*name]);
            assert_eq!(&contents(&space), keys, "seed {seed}");
            assert_eq!(space.quota().unwrap().map(|q| q.limit), *limit);
        }
        db.verify_shared().unwrap();
    };
    thread::scope(|scope| {
        for first in 0..4 {
            let run = &run;
            scope.spawn(move || (first..24).step_by(4).for_each(run));
        }
    });
    assert!(refused.into_inner() > 0);
}

/// Together, the writes never go over the limit, and each one is there or not as told.
#[test]
fn writes_at_the_same_time_never_go_over_the_limit() {
    const LIMIT: u64 = 60;
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    let limited = db.create_namespace(b"limited").unwrap();
    limited.set_quota(Some(LIMIT)).unwrap();
    // Uses the same leaf of the catalog.
    let other = db.create_namespace(b"other").unwrap();
    other.set_quota(Some(1000)).unwrap();
    let (accepted, refused) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let done = AtomicBool::new(false);
    let mut expected = Model::new();
    thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(SeqCst) {
                assert!(quota(&limited).used <= LIMIT);
                // The latches of the catalog are taken here too.
                db.create_namespace(b"new").unwrap();
                db.remove_namespace(b"new").unwrap();
            }
        });
        let threads: Vec<_> = (0..8u8)
            .map(|t| {
                let (limited, other) = (&limited, &other);
                let (accepted, refused) = (&accepted, &refused);
                scope.spawn(move || {
                    let mut rng = Rng(t.into());
                    let mut mine = Model::new();
                    for i in 0..250u32 {
                        // Next to the keys of the others, in the same leaves.
                        let mut key = vec![rng.below(12) as u8; 300];
                        key.push(t);
                        if rng.below(3) == 0 {
                            limited.delete(&key).unwrap();
                            mine.remove(&key);
                            continue;
                        }
                        let value = vec![i as u8; [100, 600, 9000, 20_000][rng.below(4)]];
                        if fits(limited.put(&key, &value)) {
                            accepted.fetch_add(1, SeqCst);
                            mine.insert(key.clone(), value.clone());
                        } else {
                            refused.fetch_add(1, SeqCst);
                        }
                        assert!(fits(other.put(&key, &value)));
                    }
                    mine
                })
            })
            .collect();
        for thread in threads {
            expected.extend(thread.join().unwrap());
        }
        done.store(true, SeqCst);
    });
    assert!(accepted.into_inner() > 0 && refused.into_inner() > 0);
    assert_eq!(contents(&limited), expected);
    db.verify_shared().unwrap();
}

/// The first count is right although others keep writing, and the namespace can be
/// removed at any moment of it.
#[test]
fn a_quota_can_come_and_go_while_others_write() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    for round in 0..4 {
        let a = db.create_namespace(b"a").unwrap();
        for i in 0..300u16 {
            let len = if i % 9 == 0 { 9000 } else { 300 };
            a.put(&i.to_be_bytes().repeat(100), &vec![1; len]).unwrap();
        }
        let done = AtomicBool::new(false);
        let set = AtomicUsize::new(0);
        thread::scope(|scope| {
            for t in 0..4 {
                let (a, done) = (&a, &done);
                scope.spawn(move || {
                    let mut rng = Rng(t);
                    while !done.load(SeqCst) {
                        let key = (rng.below(400) as u16).to_be_bytes().repeat(100);
                        let result = match rng.below(3) {
                            0 => a.delete(&key),
                            _ => a.put(&key, &vec![2; [10, 900, 9000][rng.below(3)]]),
                        };
                        match result {
                            Err(Error::NamespaceRemoved) => return,
                            result => assert!(fits(result)),
                        }
                    }
                });
            }
            scope.spawn(|| {
                loop {
                    for limit in [Some(100_000), None] {
                        match a.set_quota(limit) {
                            Ok(()) => _ = set.fetch_add(1, SeqCst),
                            Err(Error::NamespaceRemoved) => return,
                            Err(e) => panic!("{e}"),
                        }
                    }
                    if set.load(SeqCst) >= 20 && round % 2 == 0 {
                        a.set_quota(Some(100_000)).unwrap();
                        done.store(true, SeqCst);
                        return;
                    }
                }
            });
            if round % 2 == 1 {
                let start = Instant::now();
                while set.load(SeqCst) < 3 + round {
                    assert!(start.elapsed() < PATIENCE);
                    thread::yield_now();
                }
                assert!(db.remove_namespace(b"a").unwrap());
                done.store(true, SeqCst);
            }
        });
        // Compares the count with the pages.
        assert_eq!(db.verify_shared().unwrap().leaked, 0);
        if round % 2 == 0 {
            assert!(quota(&a).used > 1);
            assert!(db.remove_namespace(b"a").unwrap());
        }
    }
}

/// A crash could undo the write that used up the quota, and then there would be room.
#[test]
fn a_refusal_is_told_only_when_its_reason_is_durable() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    let a = db.create_namespace(b"a").unwrap();
    a.set_quota(Some(4)).unwrap();
    // On another leaf than the count, so only the count can hold it back.
    log.hold_syncs();
    let first = a.start_put(b"1", &[1; 10_000]).unwrap();
    let second = a.start_put(b"2", &[2; 10_000]).unwrap();
    let too_early = first.is_durable() || second.is_durable();
    log.release_syncs();
    assert!(!too_early);
    first.wait().unwrap();
    assert!(!fits(second.wait()));
}

/// With little space, a quota can still change, and removing keys frees the pages.
#[test]
fn quotas_work_with_little_space() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    let a = db.create_namespace(b"a").unwrap();
    for i in 0..20u8 {
        a.put(&[i], &[1; 9000]).unwrap();
    }
    let leave = |free| {
        for disk in [&data, &log] {
            disk.set_free_space(Some(free));
        }
        data.wait_for_question();
    };
    leave(RESERVE / 4 + 2 * MIB);
    a.set_quota(Some(10)).unwrap();
    let before = quota(&a).used;
    a.set_quota(Some(20)).unwrap();
    a.delete(&[0]).unwrap();
    assert_eq!(quota(&a).used, before - 3);
    leave(RESERVE / 4 - MIB);
    assert!(matches!(a.set_quota(None), Err(Error::DiskFull)));
    assert_eq!(quota(&a).limit, 20);
    leave(1 << 40);
    a.set_quota(None).unwrap();
    db.verify_shared().unwrap();
}

/// The power goes out while many threads write and the limit goes up and down. The count
/// is still right, nothing that was told is lost, and the highest limit held.
#[test]
fn a_crash_while_many_write_never_goes_over_the_limit() {
    const LIMITS: [u64; 3] = [40, 25, 40];
    let (cut, refused) = (AtomicUsize::new(0), AtomicUsize::new(0));
    for seed in 0..40u64 {
        let mut rng = Rng(seed);
        let (data, log) = <(Disk, Disk)>::default();
        let db = open(&data, &log);
        let a = db.create_namespace(b"a").unwrap();
        a.set_quota(Some(LIMITS[0])).unwrap();
        match rng.coin() {
            true => log.fail_write_after(5 + rng.below(150)),
            false => log.fail_sync_after(5 + rng.below(150)),
        }
        let tried = AtomicUsize::new(0);
        // Each thread tells what it knows.
        let told: Vec<Told> = thread::scope(|scope| {
            let threads: Vec<_> = (0..4u8)
                .map(|t| {
                    let (a, cut, refused, tried) = (&a, &cut, &refused, &tried);
                    scope.spawn(move || {
                        let mut rng = Rng(seed * 10 + u64::from(t));
                        let mut mine = Told::new();
                        for i in 0..80u8 {
                            let mut key = vec![rng.below(8) as u8; 300];
                            key.push(t);
                            let old = mine.entry(key.clone()).or_insert_with(|| vec![None]);
                            let new = match rng.below(3) {
                                0 => None,
                                _ => Some(vec![i; [100, 900, 9000, 20_000][rng.below(4)]]),
                            };
                            let result = match &new {
                                Some(value) => a.put(&key, value),
                                None => a.delete(&key),
                            };
                            tried.fetch_add(1, SeqCst);
                            match result {
                                Ok(()) => *old = vec![new],
                                Err(Error::QuotaExceeded) => {
                                    assert!(new.is_some(), "a delete was refused");
                                    refused.fetch_add(1, SeqCst);
                                }
                                Err(_) => {
                                    cut.fetch_add(1, SeqCst);
                                    old.push(new);
                                    break;
                                }
                            }
                        }
                        mine
                    })
                })
                .collect();
            for limit in LIMITS.iter().cycle() {
                // Otherwise the new limits alone could take the disk to its failure, on a
                // computer that runs few threads at once.
                let before = tried.load(SeqCst);
                while tried.load(SeqCst) < before + 4 && !threads.iter().all(|t| t.is_finished()) {
                    thread::yield_now();
                }
                if a.set_quota(Some(*limit)).is_err() || threads.iter().all(|t| t.is_finished()) {
                    break;
                }
                if let Ok(Some(found)) = a.quota() {
                    assert!(found.used <= LIMITS[0], "seed {seed}: {found:?}");
                }
            }
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        for disk in [&log, &data] {
            disk.fail_write_after(0);
            disk.fail_sync_after(0);
        }
        let (data, log) = data.crash_both(&log, &mut rng);
        drop(db);
        let db = open(&data, &log);
        // Compares the count with the pages.
        assert_eq!(db.verify_shared().unwrap().leaked, 0, "seed {seed}");
        let a = space(&db, b"a");
        let found = quota(&a);
        assert!(LIMITS.contains(&found.limit) && found.used <= LIMITS[0]);
        for (key, may) in told.into_iter().flatten() {
            let value = a.get(&key).unwrap();
            assert!(may.contains(&value), "seed {seed}");
        }
        // It goes on from there.
        a.set_quota(Some(0)).unwrap();
        for key in contents(&a).keys() {
            a.delete(key).unwrap();
        }
        assert_eq!(quota(&a).used, 1);
        assert!(!fits(a.put(b"k", &[1; 2000])));
        a.put(b"k", b"small").unwrap();
        db.verify_shared().unwrap();
    }
    let (cut, refused) = (cut.into_inner(), refused.into_inner());
    assert!(cut > 20 && refused > 100, "{cut} {refused}");
}

/// Deletes, equal pages and new limits, exactly at the limit and past both ends of it.
#[test]
fn everything_but_growing_works_at_any_limit() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log);
    let a = db.create_namespace(b"a").unwrap();
    a.set_quota(Some(u64::MAX)).unwrap();
    // Many leaves, and one more level.
    let key = |i: u16| [&i.to_be_bytes()[..], &[7; 500]].concat();
    for i in 0..120 {
        a.put(&key(i), &[1; 5000]).unwrap();
    }
    let full = quota(&a).used;
    for limit in [full, full - 1, 1, 0] {
        a.set_quota(Some(limit)).unwrap();
        assert_eq!(quota(&a).used, full);
        // The same number of pages, less, and then the same again.
        a.put(&key(5), &[2; 5000]).unwrap();
        a.put(&key(5), &[3; 4500]).unwrap();
        assert!(!fits(a.put(&key(5), &[4; 9000])));
        assert_eq!(a.get(&key(5)).unwrap(), Some(vec![3; 4500]));
        assert_eq!(quota(&a).used, full);
    }
    // One page of room is one page, and not two.
    a.set_quota(Some(full + 1)).unwrap();
    assert!(!fits(a.put(&key(5), &[5; 13_000])));
    a.put(&key(5), &[5; 9000]).unwrap();
    assert_eq!(quota(&a).used, full + 1);
    a.set_quota(Some(0)).unwrap();
    let mut before = full + 1;
    for i in 0..120 {
        a.delete(&key(i)).unwrap();
        let now = quota(&a).used;
        assert!(now < before);
        before = now;
    }
    assert_eq!(before, 1);
    db.verify_shared().unwrap();
}
