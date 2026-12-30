//! Room that comes back while a write that would be refused asks for the free space.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::mpsc;
use std::time::Instant;

use super::*;
use crate::common::{Disk, SimFile};

const MIB: u64 = 1 << 20;
const RESERVE: u64 = 64 * MIB;
/// A `put` needs this much.
const HALF: u64 = RESERVE / 2;
/// Until the database asks again, and forgets the answers from before.
const NOTICE: Duration = Duration::from_millis(600);

/// The questions of one thread.
#[derive(Default)]
struct Gate {
    questions: usize,
    is_armed: bool,
    is_held: bool,
}

/// A disk that can hold the answer about the free space, after it was found out, until the
/// test lets it go. Each thread is known by its name.
#[derive(Clone, Default)]
struct Late {
    disk: Disk,
    gates: Arc<(Mutex<HashMap<String, Gate>>, Condvar)>,
}

impl Late {
    /// The next answer to this thread will be held.
    fn arm(&self, thread: &str) {
        let mut gates = lock(&self.gates.0);
        gates.entry(thread.into()).or_default().is_armed = true;
    }

    /// Waits until the answer to one of these threads is held, and tells which.
    fn wait_held<'a>(&self, threads: &[&'a str]) -> &'a str {
        let start = Instant::now();
        loop {
            let gates = lock(&self.gates.0);
            let is_held = |name: &&&str| gates.get(**name).is_some_and(|gate| gate.is_held);
            if let Some(name) = threads.iter().find(is_held) {
                return name;
            }
            drop(gates);
            assert!(start.elapsed() < Duration::from_secs(20), "nobody asked");
            thread::sleep(Duration::from_millis(1));
        }
    }

    fn release(&self, thread: &str) {
        lock(&self.gates.0).get_mut(thread).unwrap().is_held = false;
        self.gates.1.notify_all();
    }

    /// Times that the database asked in this thread. Each time it asks both disks.
    fn questions(&self, thread: &str) -> usize {
        let gates = lock(&self.gates.0);
        gates.get(thread).map_or(0, |gate| gate.questions) / 2
    }

    fn leave(&self, free: u64) {
        self.disk.set_free_space(Some(free));
        thread::sleep(NOTICE);
    }
}

impl Dir for Late {
    type File = SimFile;

    fn list(&self) -> io::Result<Vec<String>> {
        self.disk.list()
    }

    fn create(&self, name: &str) -> io::Result<SimFile> {
        self.disk.create(name)
    }

    fn open(&self, name: &str) -> io::Result<SimFile> {
        self.disk.open(name)
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.disk.remove(name)
    }

    fn sync(&self) -> io::Result<()> {
        self.disk.sync()
    }

    fn free_space(&self) -> io::Result<u64> {
        let answer = self.disk.free_space();
        let name = thread::current().name().unwrap_or("").to_string();
        let mut gates = lock(&self.gates.0);
        let gate = gates.entry(name.clone()).or_default();
        gate.questions += 1;
        if std::mem::take(&mut gate.is_armed) {
            gate.is_held = true;
            let limit = Duration::from_secs(60);
            let is_held = |gates: &mut HashMap<String, Gate>| gates[&name].is_held;
            drop(self.gates.1.wait_timeout_while(gates, limit, is_held));
        }
        answer
    }
}

fn open(dir: &Late) -> Db<Late> {
    let options = Options {
        cache_pages: 256,
        max_log_size: 256 * MIB,
        reserve: RESERVE,
        ..Options::default()
    };
    let db = Db::open_in(dir.clone(), dir.clone(), options).unwrap();
    db.create_namespace(b"a").unwrap();
    db
}

fn put(db: &Db<Late>) -> Result<()> {
    db.namespace(b"a")?.unwrap().put(b"k", b"small")
}

/// Makes about 40 MiB of log that a checkpoint can remove. Always the same key, so that the
/// data file stays small.
fn fill_log(db: &Db<Late>) {
    let space = db.namespace(b"a").unwrap().unwrap();
    for i in 0..700 {
        space.put(b"k", &[i as u8; 60_000]).unwrap();
    }
    assert!(db.core.pager.wal.has_old_segments());
}

/// Fails instead of blocking forever.
fn within_a_minute(test: impl FnOnce() + Send + 'static) {
    let (sender, finished) = mpsc::channel();
    let thread = thread::spawn(move || {
        test();
        let _ = sender.send(());
    });
    match finished.recv_timeout(Duration::from_secs(60)) {
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("still running"),
        _ => thread.join().unwrap(),
    }
}

/// Runs in a thread with this name.
fn start<'scope, T: Send + 'scope>(
    scope: &'scope thread::Scope<'scope, '_>,
    name: &str,
    run: impl FnOnce() -> T + Send + 'scope,
) -> thread::ScopedJoinHandle<'scope, T> {
    let thread = thread::Builder::new().name(name.into());
    thread.spawn_scoped(scope, run).unwrap()
}

#[test]
fn a_write_waits_for_the_checkpoint_that_gives_room() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        fill_log(&db);
        dir.leave(HALF - MIB);
        put(&db).unwrap();
    });
}

/// The minimal case: the checkpoint ends after the system answered, and before the write
/// decides.
#[test]
fn room_given_back_during_the_answer_is_seen() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        fill_log(&db);
        dir.leave(HALF - MIB);
        dir.arm("writer");
        thread::scope(|scope| {
            let writer = start(scope, "writer", || put(&db));
            dir.wait_held(&["writer"]);
            db.checkpoint().unwrap();
            assert!(dir.disk.free_space().unwrap() > HALF + MIB);
            assert!(!db.core.pager.wal.has_old_segments());
            dir.release("writer");
            writer.join().unwrap().unwrap();
        });
    });
}

/// The second write waits for its turn to ask, behind an answer from before the checkpoint.
#[test]
fn an_answer_to_another_write_refuses_nobody() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        fill_log(&db);
        dir.leave(HALF - MIB);
        dir.arm("first");
        thread::scope(|scope| {
            let first = start(scope, "first", || put(&db));
            dir.wait_held(&["first"]);
            let second = start(scope, "second", || put(&db));
            thread::sleep(Duration::from_millis(200));
            db.checkpoint().unwrap();
            let before = dir.questions("noether-space");
            dir.release("first");
            first.join().unwrap().unwrap();
            second.join().unwrap().unwrap();
            // The old one, and at least one more, which both can share. That one can come
            // from the background, which goes ahead of them.
            let questions = dir.questions("first") + dir.questions("second");
            let in_background = dir.questions("noether-space") - before;
            assert!(questions + in_background >= 2, "{questions}");
            assert!(questions <= 3, "{questions}");
        });
    });
}

/// There is room for one write, but not for two on their way. The answer that refuses the
/// first counts both, so it must not refuse the second.
#[test]
fn each_refusal_has_its_own_question() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        put(&db).unwrap();
        dir.leave(HALF + WRITE_COST * 3 / 2);
        // Until the other two are in line.
        dir.arm("noether-space");
        dir.wait_held(&["noether-space"]);
        // Uses up what is left of the last answer.
        put(&db).unwrap();
        let names = ["one", "two"];
        for name in names {
            dir.arm(name);
        }
        thread::scope(|scope| {
            let mut writes = names.map(|name| (name, Some(start(scope, name, || put(&db)))));
            thread::sleep(Duration::from_millis(200));
            dir.release("noether-space");
            let first = dir.wait_held(&names);
            dir.release(first);
            writes.sort_by_key(|(name, _)| *name != first);
            let [first, second] = writes.map(|(name, write)| (name, write.unwrap()));
            let refused = first.1.join().unwrap();
            assert!(matches!(refused, Err(Error::DiskFull)), "{refused:?}");
            dir.wait_held(&[second.0]);
            dir.release(second.0);
            second.1.join().unwrap().unwrap();
        });
        assert_eq!(names.map(|name| dir.questions(name)), [1, 1]);
    });
}

/// Pretends that a checkpoint ended.
fn finish_checkpoint(db: &Db<Late>) {
    lock(&db.core.signal).finished += 1;
    db.core.changed.notify_all();
}

/// After the second checkpoint a write is refused, but not with an answer from before it.
#[test]
fn the_second_checkpoint_can_end_during_the_answer() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        fill_log(&db);
        dir.leave(HALF - MIB);
        // No real one can end.
        let control = lock(&db.core.control);
        thread::scope(|scope| {
            let writer = start(scope, "writer", || put(&db));
            while dir.questions("writer") < 2 {
                thread::sleep(Duration::from_millis(1));
            }
            finish_checkpoint(&db);
            dir.arm("writer");
            dir.wait_held(&["writer"]);
            assert!(!writer.is_finished());
            dir.disk.set_free_space(Some(HALF + 8 * MIB));
            finish_checkpoint(&db);
            dir.release("writer");
            let result = writer.join().unwrap();
            drop(control);
            result.unwrap();
        });
    });
}

/// Checkpoints that never stop coming do not keep a write from its refusal.
#[test]
fn a_full_disk_refuses_even_if_checkpoints_never_stop() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        fill_log(&db);
        dir.leave(HALF - MIB);
        let control = lock(&db.core.control);
        let stop = AtomicBool::new(false);
        thread::scope(|scope| {
            scope.spawn(|| {
                while !stop.load(Relaxed) {
                    finish_checkpoint(&db);
                    thread::yield_now();
                }
            });
            let writer = start(scope, "writer", || put(&db));
            let start = Instant::now();
            while !writer.is_finished() && start.elapsed() < Duration::from_secs(20) {
                thread::sleep(Duration::from_millis(1));
            }
            let was_finished = writer.is_finished();
            stop.store(true, Relaxed);
            // Ends the wait of the writer in any case.
            db.core.pager.fail(io::ErrorKind::Other);
            drop(control);
            let result = writer.join().unwrap();
            assert!(was_finished, "still asking");
            assert!(matches!(result, Err(Error::DiskFull)), "{result:?}");
        });
    });
}

/// The database starts to close during the answer, and the last checkpoint gives room.
#[test]
fn closing_does_not_refuse_with_an_old_answer() {
    within_a_minute(|| {
        for closes_before in [false, true] {
            let dir = Late::default();
            let db = open(&dir);
            fill_log(&db);
            dir.leave(HALF - MIB);
            let close = || {
                lock(&db.core.signal).closing = true;
                db.core.changed.notify_all();
            };
            if closes_before {
                close();
            }
            dir.arm("writer");
            thread::scope(|scope| {
                let writer = start(scope, "writer", || put(&db));
                dir.wait_held(&["writer"]);
                if closes_before {
                    db.checkpoint().unwrap();
                } else {
                    // The segments stay, so that only the closing tells.
                    close();
                    dir.disk.set_free_space(Some(HALF + 8 * MIB));
                }
                dir.release("writer");
                let result = writer.join().unwrap();
                assert!(result.is_ok(), "closes before: {closes_before}, {result:?}");
            });
        }
    });
}

/// Without old segments before the answer nor after it, but with some in between.
#[test]
fn segments_that_came_and_went_during_the_answer_are_seen() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        dir.leave(HALF - MIB);
        let wal = &db.core.pager.wal;
        assert!(!wal.has_old_segments());
        dir.arm("writer");
        thread::scope(|scope| {
            let writer = start(scope, "writer", || put(&db));
            dir.wait_held(&["writer"]);
            // Nobody reads these records, because the database is not opened again.
            for _ in 0..200 {
                let lsn = wal.append(&[1; 60_000]).unwrap();
                wal.wait_durable(lsn).unwrap();
            }
            assert!(wal.has_old_segments());
            db.checkpoint().unwrap();
            assert!(!wal.has_old_segments());
            dir.disk.set_free_space(Some(HALF + 8 * MIB));
            dir.release("writer");
            writer.join().unwrap().unwrap();
        });
    });
}

/// Asking can take milliseconds.
#[test]
fn a_write_asks_once_to_be_refused_and_never_with_room() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        put(&db).unwrap();
        for (free, questions) in [(HALF + 8 * MIB, 0), (HALF - MIB, 1)] {
            dir.leave(free);
            let before = dir.questions("writer");
            let result = thread::scope(|scope| start(scope, "writer", || put(&db)).join().unwrap());
            assert_eq!(result.is_err(), questions > 0, "{result:?}");
            assert_eq!(dir.questions("writer") - before, questions);
        }
    });
}

#[test]
fn every_checkpoint_is_counted() {
    within_a_minute(|| {
        let db = open(&Late::default());
        let before = lock(&db.core.signal).finished;
        db.checkpoint().unwrap();
        assert_eq!(lock(&db.core.signal).finished, before + 1);
    });
}

/// The segments stay, because no other checkpoint will come.
#[test]
fn closing_refuses_at_once_with_segments_to_remove() {
    within_a_minute(|| {
        let dir = Late::default();
        let db = open(&dir);
        fill_log(&db);
        dir.leave(HALF - MIB);
        lock(&db.core.signal).closing = true;
        db.core.changed.notify_all();
        let result = put(&db);
        assert!(matches!(result, Err(Error::DiskFull)), "{result:?}");
    });
}
