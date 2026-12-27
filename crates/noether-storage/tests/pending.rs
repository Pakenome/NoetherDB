//! Operations that do not wait for the disk, and what they tell later.

#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;

use std::ops::Bound;
use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use common::{Disk, Rng};
use noether_storage::{Db, Error, Namespace, Options, Pending, Result};

const PATIENCE: Duration = Duration::from_secs(20);
const MIB: u64 = 1 << 20;

fn open(data: &Disk, log: &Disk) -> Db<Disk> {
    let mut options = Options::default();
    options.cache_pages = 256;
    options.reserve = 64 * MIB;
    Db::open_in(data.clone(), log.clone(), options).unwrap()
}

/// With the namespaces `a` and `b`, and the key `old` in both.
fn new(data: &Disk, log: &Disk) -> Db<Disk> {
    let db = open(data, log);
    for name in [b"a", b"b"] {
        let space = db.create_namespace(name).unwrap();
        space.put(b"old", b"1").unwrap();
    }
    db
}

fn space<'a>(db: &'a Db<Disk>, name: &[u8]) -> Namespace<'a, Disk> {
    db.namespace(name).unwrap().unwrap()
}

fn listen<T: Send + 'static>(pending: Pending<'_, T, Disk>) -> Receiver<Result<T>> {
    let (tell, told) = channel();
    pending.then(move |result| tell.send(result).unwrap());
    told
}

fn is_silent<T>(told: &Receiver<T>) -> bool {
    matches!(told.try_recv(), Err(TryRecvError::Empty))
}

#[test]
fn one_thread_can_have_many_writes_waiting() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = new(&data, &log);
    let (a, b) = (space(&db, b"a"), space(&db, b"b"));
    log.hold_syncs();
    let put = |i: u16| listen(a.start_put(&i.to_be_bytes(), b"new").unwrap());
    let writes: Vec<_> = (0..500).map(put).collect();
    let delete = listen(a.start_delete(b"old").unwrap());
    // What these found depends on the writes.
    let found = listen(a.start_get(&[0, 1]).unwrap());
    let missing = listen(a.start_get(b"old").unwrap());
    let (from, to) = (Bound::Unbounded, Bound::Unbounded);
    let scan = listen(a.start_range_scan(from, to, 1000, usize::MAX).unwrap());
    // This one does not.
    let other = b.start_get(b"old").unwrap();
    assert!(other.is_durable());
    assert_eq!(other.wait().unwrap().as_deref(), Some(&b"1"[..]));

    thread::sleep(Duration::from_millis(50));
    assert!(writes.iter().all(is_silent) && is_silent(&delete));
    assert!(is_silent(&found) && is_silent(&missing) && is_silent(&scan));
    log.release_syncs();
    for told in writes.iter().chain([&delete]) {
        told.recv_timeout(PATIENCE).unwrap().unwrap();
    }
    let found = found.recv_timeout(PATIENCE).unwrap().unwrap();
    assert_eq!(found.as_deref(), Some(&b"new"[..]));
    assert_eq!(missing.recv_timeout(PATIENCE).unwrap().unwrap(), None);
    let scan = scan.recv_timeout(PATIENCE).unwrap().unwrap();
    assert_eq!(scan.items.len(), 500);
    db.close().unwrap();
}

#[test]
fn a_failed_sync_reaches_every_waiting_operation_and_stops_the_database() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = new(&data, &log);
    let (a, b) = (space(&db, b"a"), space(&db, b"b"));
    log.hold_syncs();
    let put = |i: u16| listen(a.start_put(&i.to_be_bytes(), b"new").unwrap());
    let writes: Vec<_> = (0..200).map(put).collect();
    let read = listen(a.start_get(b"old").unwrap());
    log.fail_sync_after(0);
    log.release_syncs();
    for told in &writes {
        let result = told.recv_timeout(PATIENCE).unwrap();
        assert!(matches!(result, Err(Error::Failed(_))));
        // By the time that anyone knows, nothing else works, not even reads of
        // data that was already in memory and durable.
        assert!(matches!(b.get(b"old"), Err(Error::Failed(_))));
    }
    let read = read.recv_timeout(PATIENCE).unwrap();
    assert!(matches!(read, Err(Error::Failed(_))));
    assert!(matches!(a.start_put(b"k", b""), Err(Error::Failed(_))));
    assert!(matches!(db.close(), Err(Error::Failed(_))));
}

#[test]
fn closing_or_dropping_waits_for_what_is_pending() {
    for closes in [false, true] {
        let (data, log) = <(Disk, Disk)>::default();
        let db = new(&data, &log);
        log.hold_syncs();
        let put = |i: u16| listen(space(&db, b"a").start_put(&i.to_be_bytes(), b"x").unwrap());
        let writes: Vec<_> = (0..200).map(put).collect();
        let ending = thread::spawn(move || match closes {
            true => db.close().unwrap(),
            false => drop(db),
        });
        thread::sleep(Duration::from_millis(50));
        assert!(!ending.is_finished());
        assert!(writes.iter().all(is_silent));
        log.release_syncs();
        ending.join().unwrap();
        for told in &writes {
            told.try_recv().expect("ended without telling").unwrap();
        }
        let db = open(&data, &log);
        for i in 0..200u16 {
            let value = space(&db, b"a").get(&i.to_be_bytes()).unwrap();
            assert_eq!(value.as_deref(), Some(&b"x"[..]));
        }
    }
}

/// Everything confirmed before a power cut is there after it.
#[test]
fn a_crash_never_loses_what_was_confirmed() {
    let mut confirmed_in_total = 0;
    for seed in 0..20 {
        let (data, log) = <(Disk, Disk)>::default();
        let db = new(&data, &log);
        let confirmed = Arc::new(Mutex::new(Vec::new()));
        let mut rng = Rng(seed);
        for i in 0..300u16 {
            let value = vec![i as u8; rng.below(3000)];
            let pending = space(&db, b"a").start_put(&i.to_be_bytes(), &value);
            let confirmed = Arc::clone(&confirmed);
            pending.unwrap().then(move |result| {
                result.unwrap();
                confirmed.lock().unwrap().push((i, value));
            });
        }
        // The data goes first, as it only has what is already durable in the log.
        let known = confirmed.lock().unwrap().clone();
        let data = data.crash(&mut rng);
        let log = log.crash(&mut rng);
        confirmed_in_total += known.len();
        let after = open(&data, &log);
        for (i, value) in known {
            let found = space(&after, b"a").get(&i.to_be_bytes()).unwrap();
            assert!(found == Some(value), "seed {seed}: lost {i}");
        }
        after.verify().unwrap();
    }
    assert!(confirmed_in_total > 0, "nothing was confirmed in time");
}

/// Waiting writes only use the space of their records, so many of them do not make
/// the disk look full.
#[test]
fn many_waiting_writes_do_not_look_like_a_full_disk() {
    let (data, log) = <(Disk, Disk)>::default();
    let db = new(&data, &log);
    data.set_free_space(Some(100 * MIB));
    log.set_free_space(Some(100 * MIB));
    data.wait_for_question();
    log.hold_syncs();
    let a = space(&db, b"a");
    let put = |i: u16| listen(a.start_put(&i.to_be_bytes(), b"new").unwrap());
    let writes: Vec<_> = (0..2000).map(put).collect();
    log.release_syncs();
    for told in &writes {
        told.recv_timeout(PATIENCE).unwrap().unwrap();
    }
}
