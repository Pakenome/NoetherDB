//! Writes while the log is close to its limit and the checkpoint is slow.
//!
//! The longest delay is one hour, so nothing here ends just because time passed, and
//! the checkpoint ends only when the test lets it.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::ops::Bound;
use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::thread;
use std::time::Duration;

use common::{Disk, Rng};
use noether_storage::{Db, Error, Namespace, Options, Result};

const PATIENCE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(60 * 60);
const MAX_LOG: usize = 4 << 20;
/// Takes about a hundredth of the log.
const VALUE: usize = 40_000;

fn options(delay: Duration) -> Options {
    let mut options = Options::default();
    options.cache_pages = 4096;
    options.max_log_size = MAX_LOG as u64;
    options.max_write_delay = delay;
    options
}

fn open(data: &Disk, log: &Disk, delay: Duration) -> Db<Disk> {
    Db::open_in(data.clone(), log.clone(), options(delay)).unwrap()
}

fn space(db: &Db<Disk>) -> Namespace<'_, Disk> {
    db.namespace(b"a").unwrap().unwrap()
}

fn log_size(log: &Disk) -> usize {
    let names = log.names().into_iter();
    let segments = names.filter(|name| name.ends_with(".wal"));
    segments.map(|name| log.contents(&name).len()).sum()
}

type Told = Receiver<Result<()>>;

fn start_put(db: &Db<Disk>, key: u16, len: usize) -> Told {
    let (tell, told) = channel();
    let put = space(db).start_put(&key.to_be_bytes(), &vec![key as u8; len]);
    // Not every test listens to every write.
    put.unwrap().then(move |result| _ = tell.send(result));
    told
}

fn is_silent(told: &Told) -> bool {
    matches!(told.try_recv(), Err(TryRecvError::Empty))
}

fn answer(told: &Told) -> Result<()> {
    told.recv_timeout(PATIENCE).expect("never told")
}

/// A database whose checkpoint does not end, with these writes held back.
struct Braked {
    data: Disk,
    log: Disk,
    db: Db<Disk>,
    held: Vec<(u16, Told)>,
}

fn braked() -> Braked {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log, HOUR);
    db.create_namespace(b"a").unwrap();
    data.hold_syncs();
    let mut held = Vec::new();
    for key in 0.. {
        let before = log_size(&log);
        if before > MAX_LOG / 100 * 90 {
            break;
        }
        let told = start_put(&db, key, VALUE);
        // Returns once the write is durable, held back or not.
        space(&db).get(&key.to_be_bytes()).unwrap().unwrap();
        let after = log_size(&log);
        assert!(after - before < MAX_LOG / 50, "{} bytes", after - before);
        if after <= MAX_LOG / 4 * 3 {
            answer(&told).unwrap();
        } else if before > MAX_LOG / 100 * 80 {
            held.push((key, told));
        }
    }
    data.wait_for_held_sync();
    assert!(held.len() > 3);
    thread::sleep(Duration::from_millis(50));
    assert!(held.iter().all(|(_, told)| is_silent(told)));
    Braked {
        data,
        log,
        db,
        held,
    }
}

fn check(db: &Db<Disk>, held: &[(u16, Told)]) {
    for (key, _) in held {
        let value = space(db).get(&key.to_be_bytes()).unwrap();
        assert!(value == Some(vec![*key as u8; VALUE]), "lost {key}");
    }
}

#[test]
fn writes_are_held_until_the_checkpoint_ends_and_reads_are_not() {
    let Braked { data, db, held, .. } = braked();
    // What was just written is there for everyone, as it is durable.
    check(&db, &held);
    let (from, to) = (Bound::Unbounded, Bound::Unbounded);
    let scan = space(&db).start_range_scan(from, to, 1000, usize::MAX);
    assert!(scan.unwrap().is_ready());
    let get = space(&db);
    let get = get.start_get(&held[0].0.to_be_bytes()).unwrap();
    assert!(get.is_ready());
    let delete = space(&db);
    let delete = delete.start_delete(b"nothing").unwrap();
    assert!(delete.is_durable() && !delete.is_ready());
    thread::scope(|scope| {
        let blocking = [
            scope.spawn(|| space(&db).put(b"k", b"1")),
            scope.spawn(|| space(&db).delete(b"other")),
            scope.spawn(|| delete.wait()),
        ];
        thread::sleep(Duration::from_millis(50));
        assert!(blocking.iter().all(|write| !write.is_finished()));
        assert!(held.iter().all(|(_, told)| is_silent(told)));
        data.release_syncs();
        for write in blocking {
            write.join().unwrap().unwrap();
        }
    });
    for (_, told) in &held {
        answer(told).unwrap();
    }
    // The log is small again.
    answer(&start_put(&db, 0, 10)).unwrap();
    db.close().unwrap();
}

/// The writes are durable, so they succeeded, although nothing else works.
#[test]
fn a_failed_checkpoint_releases_the_writes_with_their_true_result() {
    let Braked {
        data,
        log,
        db,
        held,
    } = braked();
    data.fail_sync_after(0);
    data.release_syncs();
    for (_, told) in &held {
        answer(told).unwrap();
    }
    assert!(matches!(db.namespace(b"a"), Err(Error::Failed(_))));
    drop(db);
    let (data, log) = (data.crash(&mut Rng(1)), log.crash(&mut Rng(2)));
    check(&open(&data, &log, HOUR), &held);
}

#[test]
fn a_failed_log_releases_the_writes_with_their_true_result() {
    let Braked {
        data,
        log,
        db,
        held,
    } = braked();
    log.fail_sync_after(0);
    let failed = start_put(&db, u16::MAX, 10);
    assert!(matches!(answer(&failed), Err(Error::Failed(_))));
    for (_, told) in &held {
        answer(told).unwrap();
    }
    data.release_syncs();
    drop(db);
    let (data, log) = (data.crash(&mut Rng(1)), log.crash(&mut Rng(2)));
    check(&open(&data, &log, HOUR), &held);
}

#[test]
fn closing_or_dropping_releases_the_writes_at_once() {
    for closes in [false, true] {
        let Braked {
            data,
            log,
            db,
            held,
        } = braked();
        // Its confirmation only comes after the closing started.
        log.hold_syncs();
        let late = start_put(&db, u16::MAX, 10);
        let ending = thread::spawn(move || match closes {
            true => db.close().unwrap(),
            false => drop(db),
        });
        // Even with the checkpoint still in the middle.
        for (_, told) in &held {
            answer(told).unwrap();
        }
        assert!(is_silent(&late));
        log.release_syncs();
        answer(&late).unwrap();
        assert!(!ending.is_finished());
        data.release_syncs();
        ending.join().unwrap();
        check(&open(&data, &log, HOUR), &held);
    }
}

/// A checkpoint that never ends does not hold a write for longer than its delay.
#[test]
fn the_delay_always_ends() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = open(&data, &log, Duration::from_millis(20));
    db.create_namespace(b"a").unwrap();
    data.hold_syncs();
    let mut waiting = Vec::new();
    for key in 0.. {
        if log_size(&log) > MAX_LOG / 100 * 90 {
            break;
        }
        waiting.push(start_put(&db, key, VALUE));
        space(&db).put(b"k", b"1").unwrap();
    }
    for told in &waiting {
        answer(told).unwrap();
    }
    data.release_syncs();
    db.close().unwrap();
}

#[test]
fn the_delay_cannot_be_turned_off_or_endless() {
    for delay in [Duration::ZERO, HOUR + Duration::from_nanos(1)] {
        let result = Db::open_in(Disk::default(), Disk::default(), options(delay));
        assert!(matches!(result, Err(Error::InvalidOption(_))));
    }
}
