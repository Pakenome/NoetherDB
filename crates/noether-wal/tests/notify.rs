//! Whoever waits for a record without a thread hears the truth, exactly once.

mod common;

use std::sync::mpsc::{Receiver, TryRecvError, channel};
use std::thread;
use std::time::Duration;

use common::Disk;
use noether_wal::{ALIGNMENT, Error, Lsn, Options, Result, Wal};

const PATIENCE: Duration = Duration::from_secs(20);

fn open(disk: &Disk) -> Wal<Disk> {
    Wal::open(disk.clone(), [7; 16], Lsn::FIRST, Options::default()).unwrap()
}

/// Adds a record and returns where its news arrives.
fn add(wal: &Wal<Disk>) -> (Lsn, Receiver<Result<()>>) {
    let lsn = wal.append(b"record").unwrap();
    (lsn, listen(wal, lsn))
}

fn listen(wal: &Wal<Disk>, lsn: Lsn) -> Receiver<Result<()>> {
    let (tell, told) = channel();
    wal.on_durable(lsn, move |result| tell.send(result).unwrap());
    told
}

fn is_silent(told: &Receiver<Result<()>>) -> bool {
    matches!(told.try_recv(), Err(TryRecvError::Empty))
}

/// Exactly one call: the channel closes right after it.
fn only_answer(told: &Receiver<Result<()>>) -> Result<()> {
    let result = told.recv_timeout(PATIENCE).expect("never told");
    assert!(told.recv_timeout(PATIENCE).is_err(), "told twice");
    result
}

#[test]
fn nobody_is_told_before_the_sync_ends() {
    let disk = Disk::default();
    let wal = open(&disk);
    disk.hold_syncs();
    let mut waiting = vec![add(&wal)];
    disk.wait_for_held_sync();
    waiting.extend((0..500).map(|_| add(&wal)));
    thread::sleep(Duration::from_millis(50));
    assert!(waiting.iter().all(|(_, told)| is_silent(told)));
    disk.release_syncs();
    for (lsn, told) in &waiting {
        only_answer(told).unwrap();
        assert!(wal.is_durable(*lsn));
    }
    // Already known, so it is told before the call returns.
    assert!(matches!(listen(&wal, Lsn(1)).try_recv(), Ok(Ok(()))));
    let future = listen(&wal, wal.next_lsn()).try_recv();
    assert!(matches!(future, Ok(Err(Error::UnknownLsn(_)))));
}

/// The sync that ends says nothing about the records that came after it started.
#[test]
fn a_batch_does_not_confirm_the_next_one() {
    let disk = Disk::default();
    let wal = open(&disk);
    disk.hold_syncs();
    let (_, first) = add(&wal);
    disk.wait_for_held_sync();
    let (_, second) = add(&wal);
    disk.fail_sync_after(1);
    disk.release_syncs();
    only_answer(&first).unwrap();
    assert!(matches!(only_answer(&second), Err(Error::Failed(_))));
}

#[test]
fn a_failure_reaches_everyone_who_waits() {
    for panics in [false, true] {
        let disk = Disk::default();
        let wal = open(&disk);
        disk.hold_syncs();
        let mut waiting = vec![add(&wal)];
        disk.wait_for_held_sync();
        waiting.extend((0..50).map(|_| add(&wal)));
        match panics {
            // In the next batch, since the first one was already written.
            true => disk.panic_on_write(),
            false => disk.fail_sync_after(0),
        }
        disk.release_syncs();
        let mut results = waiting.iter().map(|(_, told)| only_answer(told));
        assert_eq!(results.next().unwrap().is_ok(), panics);
        assert!(results.all(|result| matches!(result, Err(Error::Failed(_)))));
        // It is too late to wait, but not to know.
        let (lsn, _) = waiting[50];
        let late = listen(&wal, lsn).try_recv();
        assert!(matches!(late, Ok(Err(Error::Failed(_)))));
    }
}

#[test]
fn closing_tells_everyone_first() {
    for fails in [false, true] {
        let disk = Disk::default();
        let wal = open(&disk);
        disk.hold_syncs();
        let mut waiting = vec![add(&wal)];
        disk.wait_for_held_sync();
        waiting.extend((0..50).map(|_| add(&wal)));
        if fails {
            disk.fail_sync_after(0);
        }
        let closing = thread::spawn(move || wal.close());
        thread::sleep(Duration::from_millis(50));
        assert!(!closing.is_finished());
        assert!(waiting.iter().all(|(_, told)| is_silent(told)));
        disk.release_syncs();
        assert_eq!(closing.join().unwrap().is_err(), fails);
        for (_, told) in &waiting {
            let result = told.try_recv().expect("closed without telling");
            assert_eq!(result.is_err(), fails);
        }
    }
}

#[test]
fn a_panic_of_one_does_not_affect_the_others() {
    let disk = Disk::default();
    let wal = open(&disk);
    disk.hold_syncs();
    let lsn = wal.append(b"record").unwrap();
    wal.on_durable(lsn, |_| panic!("injected panic"));
    let told = listen(&wal, lsn);
    disk.release_syncs();
    only_answer(&told).unwrap();
    only_answer(&add(&wal).1).unwrap();
    wal.close().unwrap();
}

/// Whoever limits the use of the disk has to know about bytes on their way.
#[test]
fn bytes_on_their_way_are_always_counted() {
    let disk = Disk::default();
    let wal = open(&disk);
    assert_eq!(wal.unwritten(), 0);
    disk.hold_syncs();
    wal.append(b"record").unwrap();
    disk.wait_for_held_sync();
    assert_eq!(wal.unwritten(), ALIGNMENT);
    let last = wal.append(&[1; 5000]).unwrap();
    assert_eq!(wal.unwritten(), 3 * ALIGNMENT);
    assert_eq!(wal.written(), 0);
    disk.release_syncs();
    wal.wait_durable(last).unwrap();
    assert_eq!((wal.unwritten(), wal.written()), (0, 3 * ALIGNMENT));
}
