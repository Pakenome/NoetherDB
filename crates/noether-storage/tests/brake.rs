//! Writes while the log is close to its limit and the checkpoint is slow.
//!
//! The longest delay is one hour, so nothing here ends just because time passed, and
//! the checkpoint ends only when the test lets it.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::ops::Bound;
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError, channel};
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
    braked_with(4096)
}

fn braked_with(cache_pages: usize) -> Braked {
    let (data, log) = <(Disk, Disk)>::default();
    let mut options = options(HOUR);
    options.cache_pages = cache_pages;
    let db = Db::open_in(data.clone(), log.clone(), options).unwrap();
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
        if before >= MAX_LOG / 2 {
            // This write asked for the checkpoint. If it started later, on a busy computer,
            // it would write the pages of the next ones too, and leave the cache clean.
            data.wait_for_held_sync();
        }
    }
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

/// Only a write that blocks hears of the failure, and that is enough for the others.
#[test]
fn a_blocking_write_that_fails_releases_the_others() {
    let Braked {
        data,
        log,
        db,
        held,
    } = braked();
    log.fail_sync_after(0);
    let failed = space(&db).put(b"k", b"1");
    let released = held
        .iter()
        .all(|(_, told)| matches!(told.recv_timeout(PATIENCE), Ok(Ok(()))));
    data.release_syncs();
    assert!(matches!(failed, Err(Error::Failed(_))));
    assert!(released, "a write was still held back");
}

/// Nobody hears of the failure, and that is enough for the others.
#[test]
fn a_write_that_fails_with_nobody_waiting_releases_the_others() {
    let Braked {
        data,
        log,
        db,
        held,
    } = braked();
    log.fail_sync_after(0);
    drop(space(&db).start_put(b"k", b"1").unwrap());
    let released = held
        .iter()
        .all(|(_, told)| matches!(told.recv_timeout(PATIENCE), Ok(Ok(()))));
    // Before the assertion, as the database only ends once the disk works again.
    data.release_syncs();
    assert!(released, "a write was still held back");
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

/// The page that has to leave the cache cannot be written, so the database stops,
/// while the checkpoint is still waiting for the disk.
#[test]
fn a_failure_outside_the_checkpoint_releases_the_writes() {
    let Braked { data, db, held, .. } = braked_with(256);
    data.fail_write_after(0);
    let mut failed = false;
    for key in 0..10u16 {
        let space = db.namespace(b"a").map(|space| space.unwrap());
        let put = space.and_then(|space| space.start_put(&key.to_be_bytes(), &[1; VALUE]));
        match put {
            Ok(put) => put.then(drop),
            Err(Error::Failed(_)) => failed = true,
            Err(e) => panic!("{e}"),
        }
        if failed {
            break;
        }
    }
    // Before any assertion, as the database only ends once the disk works again.
    let released = held
        .iter()
        .all(|(_, told)| matches!(told.recv_timeout(PATIENCE), Ok(Ok(()))));
    data.release_syncs();
    assert!(
        failed,
        "no write failed, disk failures: {}",
        data.failures()
    );
    assert!(released, "a write was still held back");
}

/// Threads write while the disk stops working at any moment. Each write is answered
/// once, and what was confirmed is there after a power cut.
#[test]
fn every_write_has_one_true_answer_whenever_the_disk_fails() {
    const THREADS: u16 = 6;
    let mut failures = 0;
    for round in 0..400u64 {
        // How many failures are reached depends on the computer.
        if round >= 40 && failures > 3 {
            break;
        }
        let (data, log) = <(Disk, Disk)>::default();
        let mut options = options(Duration::from_millis(1 + round % 4 * 10));
        options.max_log_size = 1 << 20;
        options.cache_pages = 512;
        let db = Db::open_in(data.clone(), log.clone(), options).unwrap();
        db.create_namespace(b"a").unwrap();
        let which = if round % 2 == 0 { &data } else { &log };
        let mut rng = Rng(round);
        match round % 3 {
            0 => which.fail_sync_after(rng.below(12)),
            1 => which.fail_write_after(rng.below(300)),
            _ => {}
        }
        let answers: Vec<Vec<(u16, u32, Result<()>)>> = thread::scope(|scope| {
            let threads: Vec<_> = (0..THREADS)
                .map(|t| {
                    let db = &db;
                    scope.spawn(move || {
                        let (tell, told) = channel();
                        let mut started = 0;
                        for n in 1..=80u32 {
                            // Several on the same key are on their way together.
                            let key = t * 4 + (n % 3) as u16;
                            let value = n.to_le_bytes().repeat(2000);
                            let space = match db.namespace(b"a") {
                                Ok(space) => space.unwrap(),
                                Err(_) => break,
                            };
                            let put = space.start_put(&key.to_be_bytes(), &value);
                            let Ok(put) = put else { break };
                            started += 1;
                            let tell = tell.clone();
                            if n % 5 == 0 {
                                tell.send((key, n, put.wait())).unwrap();
                            } else {
                                put.then(move |r| tell.send((key, n, r)).unwrap());
                            }
                        }
                        drop(tell);
                        let answers: Vec<_> =
                            std::iter::from_fn(|| match told.recv_timeout(PATIENCE) {
                                Ok(answer) => Some(answer),
                                Err(RecvTimeoutError::Disconnected) => None,
                                Err(RecvTimeoutError::Timeout) => panic!("never told"),
                            })
                            .collect();
                        assert_eq!(answers.len(), started, "round {round}");
                        answers
                    })
                })
                .collect();
            threads.into_iter().map(|t| t.join().unwrap()).collect()
        });
        failures += usize::from(answers.iter().flatten().any(|(_, _, r)| r.is_err()));
        drop(db);
        let (data, log) = data.crash_both(&log, &mut rng);
        let db = open(&data, &log, HOUR);
        for (key, n, _) in answers.iter().flatten().filter(|(_, _, r)| r.is_ok()) {
            let value = space(&db).get(&key.to_be_bytes()).unwrap();
            let value = value.unwrap_or_else(|| panic!("round {round}: lost {key}"));
            let (parts, _) = value.as_chunks::<4>();
            assert!(parts.iter().all(|part| *part == parts[0]));
            // Later ones replace it, and never the other way around.
            assert!(
                u32::from_le_bytes(parts[0]) >= *n,
                "round {round}: key {key}"
            );
        }
    }
    assert!(failures > 3, "{failures}");
}
