//! Whoever waits for a record without a thread hears the truth, exactly once.

mod common;

use std::io::ErrorKind;
use std::sync::mpsc::{Receiver, RecvTimeoutError, TryRecvError, channel};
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

/// Where the news of a failure of the log arrives.
fn listen_for_failure(wal: &Wal<Disk>) -> Receiver<ErrorKind> {
    let (tell, told) = channel();
    wal.on_failure(move |kind| tell.send(kind).unwrap());
    told
}

#[test]
fn a_failure_is_told_even_if_nobody_waits_for_a_record() {
    for panics in [false, true] {
        let disk = Disk::default();
        let wal = open(&disk);
        let failure = listen_for_failure(&wal);
        let lsn = wal.append(b"record").unwrap();
        wal.wait_durable(lsn).unwrap();
        assert!(matches!(failure.try_recv(), Err(TryRecvError::Empty)));
        match panics {
            true => disk.panic_on_write(),
            false => disk.fail_write_after(0),
        }
        wal.append(b"record").unwrap();
        assert_eq!(failure.recv_timeout(PATIENCE), Ok(ErrorKind::Other));
        // Exactly once: the channel closes.
        let end = failure.recv_timeout(PATIENCE);
        assert_eq!(end, Err(RecvTimeoutError::Disconnected));
        // Whoever asks too late hears it before the call returns.
        while wal.append(b"record").is_ok() {
            thread::yield_now();
        }
        assert_eq!(listen_for_failure(&wal).try_recv(), Ok(ErrorKind::Other));
    }
}

/// While it is being told, nobody else can know.
#[test]
fn a_failure_is_told_before_anyone_else_can_see_it() {
    let disk = Disk::default();
    let wal = open(&disk);
    let (tell, told) = channel();
    let (go, gate) = channel::<()>();
    wal.on_failure(move |_| {
        tell.send(()).unwrap();
        gate.recv_timeout(PATIENCE).unwrap();
    });
    disk.fail_write_after(0);
    let (lsn, waiting) = add(&wal);
    told.recv_timeout(PATIENCE).unwrap();
    thread::scope(|scope| {
        let waits = scope.spawn(|| wal.wait_durable(lsn));
        thread::sleep(Duration::from_millis(100));
        assert!(is_silent(&waiting));
        assert!(!waits.is_finished());
        wal.append(b"record").unwrap();
        go.send(()).unwrap();
        assert!(matches!(waits.join().unwrap(), Err(Error::Failed(_))));
    });
    assert!(matches!(only_answer(&waiting), Err(Error::Failed(_))));
}

type Use = fn(&Wal<Disk>);

/// Whoever hears of the failure can need a lock that another thread has while it uses the
/// log. If a lock of the log were held meanwhile, both could wait forever.
#[test]
fn no_lock_of_the_log_is_held_while_a_failure_is_told() {
    for is_late in [false, true] {
        let disk = Disk::default();
        let wal = open(&disk);
        let (tell, told) = channel();
        let (go, gate) = channel::<()>();
        let watcher = move |_| {
            tell.send(()).unwrap();
            // Longer than the test waits for the answers.
            let _ = gate.recv_timeout(2 * PATIENCE);
        };
        disk.fail_write_after(0);
        thread::scope(|scope| {
            if is_late {
                let (_, failed) = add(&wal);
                only_answer(&failed).unwrap_err();
                scope.spawn(|| wal.on_failure(watcher));
            } else {
                wal.on_failure(watcher);
                wal.append(b"record").unwrap();
            }
            told.recv_timeout(PATIENCE).unwrap();
            // One for each lock that others can take.
            let uses: [(&str, Use); 4] = [
                ("queue", |wal| _ = wal.next_lsn()),
                ("segments", |wal| _ = wal.disk_size()),
                ("removal", |wal| _ = wal.remove_before(Lsn::FIRST)),
                ("failure", |wal| wal.on_failure(|_| {})),
            ];
            let wal = &wal;
            let answers = uses.map(|(name, using)| {
                let (done, answer) = channel();
                scope.spawn(move || {
                    using(wal);
                    let _ = done.send(());
                });
                (name, answer)
            });
            let blocked: Vec<_> = answers
                .iter()
                .filter(|(_, answer)| answer.recv_timeout(PATIENCE / 4).is_err())
                .map(|(name, _)| name)
                .collect();
            // Before the assertion, which waits for the threads.
            let _ = go.send(());
            assert!(blocked.is_empty(), "late: {is_late}, held: {blocked:?}");
        });
    }
}

#[test]
fn a_panic_while_telling_a_failure_keeps_nobody_waiting() {
    for disk_panics in [false, true] {
        let disk = Disk::default();
        let wal = open(&disk);
        wal.on_failure(|_| panic!("injected panic"));
        match disk_panics {
            // One panic during another would end the whole process.
            true => disk.panic_on_write(),
            false => disk.fail_write_after(0),
        }
        let (lsn, waiting) = add(&wal);
        assert!(matches!(only_answer(&waiting), Err(Error::Failed(_))));
        assert!(matches!(wal.wait_durable(lsn), Err(Error::Failed(_))));
    }
}

#[test]
fn closing_is_not_a_failure() {
    let wal = open(&Disk::default());
    let failure = listen_for_failure(&wal);
    wal.append(b"record").unwrap();
    wal.close().unwrap();
    assert_eq!(failure.try_recv(), Err(TryRecvError::Disconnected));
}
